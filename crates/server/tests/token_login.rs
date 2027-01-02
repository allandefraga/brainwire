//! Login with a signed token (docs/token-login.md), over Bolt.
use std::{
    path::Path,
    time::{Duration, SystemTime},
};

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use brainwire_bolt::packstream::PackValue;
use ring::signature::{Ed25519KeyPair, KeyPair};
use serde_json::{json, Value};

mod support;
use support::*;

const UNAUTHORIZED: &str = "Neo.ClientError.Security.Unauthorized";
const REMOVED: &str = "Neo.ClientError.Security.AuthorizationExpired";
const EXPIRED: &str = "Neo.ClientError.Security.TokenExpired";

fn now() -> u64 {
    let since = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    since.unwrap().as_secs()
}

struct Provider(&'static str, Ed25519KeyPair);

impl Provider {
    fn new(kid: &'static str) -> Self {
        let key = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).unwrap();
        Self(kid, Ed25519KeyPair::from_pkcs8(key.as_ref()).unwrap())
    }

    fn jwk(&self) -> Value {
        let x = URL_SAFE_NO_PAD.encode(self.1.public_key());
        json!({"kty":"OKP","crv":"Ed25519","use":"sig","alg":"EdDSA","kid":self.0,"x":x})
    }

    fn token(&self, subject: &str, expires: u64) -> String {
        let claims = json!({"iss":"https://idp.example.com/","aud":["graph"],"exp":expires,
            "iat":now(),"sub":"not-this-one","login":subject,"scope":"admin"});
        let header = json!({"alg":"EdDSA","kid":self.0,"typ":"at+jwt"});
        let part = |json: &Value| URL_SAFE_NO_PAD.encode(json.to_string());
        let signed = format!("{}.{}", part(&header), part(&claims));
        let signature = URL_SAFE_NO_PAD.encode(self.1.sign(signed.as_bytes()));
        format!("{signed}.{signature}")
    }
}

/// Never half a file for the server that watches it.
fn write(path: &Path, text: &str) {
    std::fs::write(path.with_extension("next"), text).unwrap();
    std::fs::rename(path.with_extension("next"), path).unwrap();
}

fn bearer(token: &str) -> PackValue {
    map(&[("scheme", "bearer"), ("credentials", token)])
}

/// RUN and PULL, without the RESET that a session that ended would not answer.
fn ask(bolt: &mut Bolt) -> String {
    let run = vec![PackValue::String("RETURN 1".into()), map(&[]), map(&[])];
    let ran = outcome(&bolt.ask(0x10, run));
    if ran != "ok" {
        return ran;
    }
    bolt.send(0x3f, vec![map(&[])]);
    loop {
        let answer = bolt.receive();
        if !matches!(answer, PackValue::Struct { tag: 0x71, .. }) {
            return outcome(&answer);
        }
    }
}

const JWT: [(&str, &str); 4] = [
    ("BRAINWIRE_JWT_JWKS_FILE", "jwks.json"),
    ("BRAINWIRE_JWT_ISSUER", "https://idp.example.com/"),
    ("BRAINWIRE_JWT_AUDIENCE", "graph"),
    ("BRAINWIRE_JWT_CLAIM", "login"),
];

#[test]
fn a_signed_token_opens_a_session_of_its_principal_until_it_or_its_key_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let log = dir.path().join("audit.log");
    let jwks = dir.path().join("jwks.json");
    let policy = format!(
        r#"{{"principals":[
          {{"id":"admin","token_sha256":"{ADMIN_HASH}","graphs":{{"*":"write"}},"instance_admin":true}},
          {{"id":"alice","jwt_subject":"subject-of-alice","token_sha256":"{READER_HASH}",
            "graphs":{{"tickets":"read"}},"instance_admin":false,
            "node_visibility":{{"principals":["user:s:alice"]}}}}]}}"#
    );
    write(&dir.path().join("policy.json"), &policy);
    let (one, two) = (Provider::new("one"), Provider::new("two"));
    write(&jwks, &json!({"keys":[one.jwk(), two.jwk()]}).to_string());
    let audit = [("BRAINWIRE_AUDIT_FILE", log.to_str().unwrap())];
    let server = start(dir.path(), &[&JWT[..], &audit[..]].concat());
    let login = |token: &str| Bolt::login_with(&server.1, bearer(token));

    let mut admin = Bolt::connect(&server, "admin", ADMIN);
    for query in [
        "CALL db.createLabel('Ticket')",
        "UNWIND ['t1', 't2'] AS id CREATE (:Ticket {entity_id: id})",
        "CALL db.setNodeAcl({label: 'Ticket', entityId: 't1', allow: ['user:s:alice'], deny: [], connectorIds: []}) YIELD updated RETURN updated",
        "CREATE DATABASE other",
    ] {
        assert_eq!(admin.run(query), "ok", "{query}");
    }

    let hour = now() + 3600;
    let token = one.token("subject-of-alice", hour);
    let count = |bolt: &mut Bolt| {
        let query = "MATCH (t:Ticket) RETURN count(t)";
        let answers = bolt.run_with(query, map(&[]), "tickets");
        let PackValue::Struct { fields, .. } = &answers[1] else {
            panic!("{answers:?}")
        };
        fields[0].clone()
    };
    let all_or_seen = [2, 1].map(|n| PackValue::List(vec![PackValue::Int(n)]));

    // What the policy lets this login do, whatever else the token says.
    let (mut alice, answer) = login(&token);
    assert_eq!(outcome(&answer), "ok");
    assert_eq!(count(&mut admin), all_or_seen[0]);
    assert_eq!(count(&mut alice), all_or_seen[1]);
    assert_eq!(alice.run("CREATE (:Ticket {entity_id: 't3'})"), FORBIDDEN);
    let elsewhere = alice.run_with("RETURN 1", map(&[]), "other");
    assert_eq!(outcome(&elsewhere[0]), FORBIDDEN);

    // One connection, another login each time (LOGOFF, LOGON).
    for (auth, seen) in [
        (basic("admin", ADMIN), &all_or_seen[0]),
        (
            bearer(&two.token("subject-of-alice", hour)),
            &all_or_seen[1],
        ),
        (basic("alice", READER), &all_or_seen[1]),
        (bearer(&token), &all_or_seen[1]),
    ] {
        assert_eq!(outcome(&alice.ask(0x6b, vec![])), "ok");
        assert_eq!(outcome(&alice.ask(0x6a, vec![auth])), "ok");
        assert_eq!(count(&mut alice), *seen);
    }

    // The client cannot tell one refusal from another.
    let stranger = Provider::new("one").token("subject-of-alice", hour);
    let unknown = one.token("admin", hour);
    let old = one.token("subject-of-alice", now() - 1);
    let long = "x".repeat(20_000);
    let refused = [stranger, unknown, old, long].map(|token| login(&token).1);
    assert_eq!(outcome(&refused[0]), UNAUTHORIZED);
    assert!(refused.iter().all(|answer| *answer == refused[0]));

    // It ends with its token. A machine too slow to use one that short gets a longer one.
    let ended = [5, 60, 600].into_iter().any(|life| {
        let expires = now() + life;
        let (mut bolt, answer) = login(&two.token("subject-of-alice", expires));
        if outcome(&answer) != "ok" || ask(&mut bolt) != "ok" {
            return false;
        }
        let end = loop {
            std::thread::sleep(Duration::from_millis(100));
            let asked = now();
            let answer = ask(&mut bolt);
            if answer != "ok" {
                break answer;
            }
            assert!(asked < expires, "outlived its token");
        };
        assert_eq!(end, EXPIRED);
        assert!(now() >= expires);
        true
    });
    assert!(ended);
    assert_eq!(ask(&mut alice), "ok");

    // A file that is not sound changes nothing; one without its key ends the session.
    write(&jwks, r#"{"keys":[{"#);
    wait_for(&log, |l| l["event"] == "keys" && l["outcome"] == "refused");
    assert_eq!(ask(&mut alice), "ok");
    write(&jwks, &json!({"keys":[two.jwk()]}).to_string());
    wait_for(&log, |l| l["event"] == "keys" && l["outcome"] == "reloaded");
    assert_eq!(ask(&mut alice), REMOVED);
    assert_eq!(outcome(&login(&token).1), UNAUTHORIZED);
    let (mut again, answer) = login(&two.token("subject-of-alice", hour));
    assert_eq!(outcome(&answer), "ok");
    // The same when the policy no longer accepts the subject.
    let other_subject = policy.replace("subject-of-alice", "subject-of-bob");
    write(&dir.path().join("policy.json"), &other_subject);
    wait_for(&log, |l| l["event"] == "policy");
    assert_eq!(ask(&mut again), REMOVED);
    assert_eq!(admin.run("RETURN 1"), "ok");
    drop((admin, alice, again));
    server.terminate();

    let told = lines(&log);
    let of = |outcome: &str| -> Vec<_> {
        let of = |l: &&Value| l["event"] == "login" && l["outcome"] == outcome;
        let text = |l: &Value| (l["login"].clone(), l["reason"].clone());
        told.iter().filter(of).map(text).collect()
    };
    let reasons = [
        "bad signature",
        "unknown login",
        "expired",
        "malformed",
        "unknown key",
    ];
    let refusals = of(UNAUTHORIZED);
    for reason in reasons {
        assert!(refusals.contains(&(Value::Null, reason.into())), "{reason}");
    }
    assert!(refusals.iter().all(|(login, _)| login.is_null()));
    assert_eq!(of(EXPIRED)[0], ("alice".into(), Value::Null));
    assert_eq!(of(REMOVED).len(), 2);
    for file in [&log, &dir.path().join("server.log")] {
        let raw = std::fs::read_to_string(file).unwrap();
        let mut secrets: Vec<&str> = token.split('.').collect();
        secrets.extend(["subject-of", "eyJ", "not-this-one", "xxxx"]);
        for secret in secrets {
            assert!(!raw.contains(secret), "{secret} in {file:?}");
        }
    }
}

#[test]
fn a_server_told_to_accept_tokens_does_not_start_without_sound_keys() {
    let dir = tempfile::tempdir().unwrap();
    let policy = format!(
        r#"{{"principals":[{{"id":"a","token_sha256":"{ADMIN_HASH}","graphs":{{"*":"read"}},"instance_admin":false}}]}}"#
    );
    write(&dir.path().join("policy.json"), &policy);
    let refused = |extra: &[(&str, &str)], why: &str| {
        let output = command(dir.path(), extra)
            .env("BRAINWIRE_SERVER_LISTEN", "127.0.0.1:0")
            .output()
            .unwrap();
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!output.status.success() && error.contains(why), "{error}");
    };
    refused(&JWT, "cannot open token key file");
    refused(&JWT[..2], "must be configured together");
    let mut private = Provider::new("one").jwk();
    private["d"] = "AAAA".into();
    let list = json!({ "keys": [private] }).to_string();
    write(&dir.path().join("jwks.json"), &list);
    refused(&JWT, "invalid token key file: it holds a private");
}
