//! Who may log in to a protected Bolt session, and to what.

use std::{
    collections::BTreeMap,
    marker::PhantomData,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, PoisonError, RwLock,
    },
};

use serde::{
    de::{Error, MapAccess, Visitor},
    Deserialize, Deserializer,
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::jwt::{Key, Keys, TokenRules};
use crate::packstream::PackValue;
use brainwire_core::acl::ReadVisibility;

#[derive(Clone)]
pub enum AuthMode {
    /// Development mode; never enable on an untrusted network.
    AllowAll,
    Required(Arc<AuthPolicy>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GraphAccess {
    Read,
    Write,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Principal {
    pub id: String,
    pub graphs: BTreeMap<String, GraphAccess>,
    pub instance_admin: bool,
    /// Trusted static service policy; absence preserves legacy graph-wide access.
    pub node_visibility: Option<ReadVisibility>,
    /// A trusted reader service that must send each transaction's caller visibility in
    /// `tx_metadata.brainwire_visibility`; omitting it rejects the transaction.
    pub visibility_delegate: bool,
}

impl Principal {
    /// The grant on `graph`: its own name's, else that of the longest `prefix*` it begins with.
    pub fn access(&self, graph: &str) -> Option<GraphAccess> {
        let prefixes = || {
            self.graphs
                .iter()
                .filter_map(|(name, access)| Some((name.strip_suffix('*')?, *access)))
                .filter(|(prefix, _)| graph.starts_with(prefix))
                .max_by_key(|(prefix, _)| prefix.len())
                .map(|(_, access)| access)
        };
        self.graphs.get(graph).copied().or_else(prefixes)
    }
}

// One per session: boxing the principal would save nothing.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessContext {
    Unrestricted,
    Authenticated(Principal),
    Unauthenticated,
}

#[derive(Debug, Clone, Copy, thiserror::Error)]
pub enum AuthError {
    #[error("invalid authentication policy")]
    InvalidPolicy,
    #[error("authentication failed")]
    AuthenticationFailed,
}

// Verifiers deliberately do not implement Debug or expose their digest.
#[derive(PartialEq, Eq)]
struct Verifier {
    principal: Principal,
    /// Of its static token.
    digest: Option<[u8; 32]>,
    /// What a signed token has to say to be this login.
    jwt_subject: Option<String>,
}

/// Who may log in, and to what. [`AuthPolicy::replace`] changes it under open sessions.
pub struct AuthPolicy {
    principals: RwLock<Arc<Vec<Arc<Verifier>>>>,
    /// `None` when nobody logs in with a signed token.
    tokens: Option<Tokens>,
    /// Grows after each replacement, so a session looks its login up only then.
    version: AtomicU64,
}

struct Tokens {
    rules: TokenRules,
    keys: RwLock<Arc<Keys>>,
}

/// What a session logged in with, to notice when the policy no longer says the same.
pub(crate) struct Login {
    verifier: Arc<Verifier>,
    /// The key that signed its token and when that expires, in seconds since 1970.
    token: Option<(Arc<Key>, u64)>,
    version: u64,
}

/// For the audit log only: a class of reason, and the login if it is one of ours.
pub(crate) type Refusal = (&'static str, Option<String>);

/// A clock that cannot be read lets no token in.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(u64::MAX, |now| now.as_secs())
}

impl Login {
    pub(crate) fn token_expired(&self) -> bool {
        self.token
            .as_ref()
            .is_some_and(|(_, expires)| unix_now() >= *expires)
    }

    #[cfg(test)]
    pub(crate) fn expire(&mut self) {
        self.token.as_mut().unwrap().1 = 0;
    }

    pub(crate) fn principal(&self) -> Principal {
        self.verifier.principal.clone()
    }

    pub(crate) fn id(&self) -> &str {
        &self.verifier.principal.id
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyFile {
    principals: Vec<PolicyPrincipal>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PolicyPrincipal {
    id: String,
    /// At least one of these two.
    #[serde(default, deserialize_with = "non_null")]
    token_sha256: Option<String>,
    #[serde(default, deserialize_with = "non_null")]
    jwt_subject: Option<String>,
    #[serde(deserialize_with = "unique")]
    graphs: BTreeMap<String, GraphAccess>,
    instance_admin: bool,
    #[serde(default, deserialize_with = "non_null")]
    node_visibility: Option<ReadVisibility>,
    #[serde(default)]
    visibility_delegate: bool,
    /// A read-only principal that reads the whole graph without a `node_visibility`, in a
    /// policy that delegates visibility. It must say so (see [`AuthPolicy::from_json`]).
    #[serde(default)]
    legacy_unrestricted: bool,
}

fn non_null<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

/// An object in which no name comes twice.
pub(crate) fn unique<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, T>, D::Error> {
    struct Unique<T>(PhantomData<T>);
    impl<'de, T: Deserialize<'de>> Visitor<'de> for Unique<T> {
        type Value = BTreeMap<String, T>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an object without duplicate names")
        }
        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut entries = BTreeMap::new();
            while let Some((name, value)) = map.next_entry::<String, T>()? {
                if entries.insert(name, value).is_some() {
                    return Err(M::Error::custom("duplicate name"));
                }
            }
            Ok(entries)
        }
    }
    deserializer.deserialize_map(Unique(PhantomData))
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
/// A graph's name, or `prefix*` for every graph whose name begins so, also those made later.
fn valid_grant(graph: &str) -> bool {
    graph == "*" || valid_name(graph.strip_suffix('*').unwrap_or(graph))
}
/// Compared as it is, so any text an identity provider may put there.
fn valid_subject(subject: &str) -> bool {
    (1..=256).contains(&subject.len()) && !subject.contains(char::is_control)
}
fn decode_hash(value: &str) -> Option<[u8; 32]> {
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut digest = [0; 32];
    for (out, pair) in digest.iter_mut().zip(value.as_bytes().as_chunks::<2>().0) {
        let digit = |b: u8| {
            if b.is_ascii_digit() {
                b - b'0'
            } else {
                b.to_ascii_lowercase() - b'a' + 10
            }
        };
        *out = digit(pair[0]) * 16 + digit(pair[1]);
    }
    Some(digest)
}

impl AuthPolicy {
    pub fn from_json(bytes: &[u8]) -> Result<Self, AuthError> {
        if bytes.len() > 1024 * 1024 {
            return Err(AuthError::InvalidPolicy);
        }
        let file: PolicyFile =
            serde_json::from_slice(bytes).map_err(|_| AuthError::InvalidPolicy)?;
        if file.principals.is_empty() || file.principals.len() > 1024 {
            return Err(AuthError::InvalidPolicy);
        }
        // Delegation in use means per-caller visibility matters: a read-only principal that
        // declares no `node_visibility` would read everything by omission. Fail closed: it must
        // declare one (`{"allow_all":true}` for a full reader) or `legacy_unrestricted`.
        let delegating = file.principals.iter().any(|p| p.visibility_delegate);
        let mut principals = Vec::<Arc<Verifier>>::new();
        for entry in file.principals {
            let reader = !entry.instance_admin
                && !entry.visibility_delegate
                && !entry.graphs.values().any(|a| *a == GraphAccess::Write);
            if (entry.legacy_unrestricted && entry.node_visibility.is_some())
                || (delegating
                    && reader
                    && entry.node_visibility.is_none()
                    && !entry.legacy_unrestricted)
            {
                return Err(AuthError::InvalidPolicy);
            }
            if !valid_name(&entry.id)
                || entry.graphs.is_empty()
                || entry.graphs.keys().any(|g| !valid_grant(g))
                || principals.iter().any(|v| v.principal.id == entry.id)
                // One subject is one login, and a login has some way to log in.
                || entry.jwt_subject.as_deref().is_some_and(|subject| {
                    !valid_subject(subject)
                        || principals.iter().any(|v| v.jwt_subject.as_deref() == Some(subject))
                })
                || (entry.jwt_subject.is_none() && entry.token_sha256.is_none())
                || entry
                    .node_visibility
                    .as_ref()
                    .is_some_and(|policy| policy.validate().is_err())
                // A delegate's visibility comes from each transaction: a static policy
                // too would make it ambiguous which one a transaction reads under.
                || (entry.visibility_delegate && entry.node_visibility.is_some())
            {
                return Err(AuthError::InvalidPolicy);
            }
            let digest = match entry.token_sha256 {
                Some(hash) => Some(decode_hash(&hash).ok_or(AuthError::InvalidPolicy)?),
                None => None,
            };
            principals.push(Arc::new(Verifier {
                principal: Principal {
                    id: entry.id,
                    graphs: entry.graphs,
                    instance_admin: entry.instance_admin,
                    node_visibility: entry.node_visibility,
                    visibility_delegate: entry.visibility_delegate,
                },
                digest,
                jwt_subject: entry.jwt_subject,
            }));
        }
        Ok(Self {
            principals: RwLock::new(Arc::new(principals)),
            tokens: None,
            version: AtomicU64::new(0),
        })
    }

    /// Let the principals with a `jwt_subject` log in with a token that one of `keys` signed.
    pub fn accept_tokens(mut self, rules: TokenRules, keys: Keys) -> Self {
        let keys = RwLock::new(Arc::new(keys));
        self.tokens = Some(Tokens { rules, keys });
        self
    }

    /// Like [`AuthPolicy::replace`], for the keys of [`AuthPolicy::accept_tokens`].
    pub fn replace_keys(&self, next: Keys) {
        if let Some(tokens) = &self.tokens {
            *tokens.keys.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(next);
            self.version.fetch_add(1, Ordering::Release);
        }
    }

    /// Put the principals of `next` in force: for new logins at once, for an open session at
    /// its next request.
    pub fn replace(&self, next: AuthPolicy) {
        let next = next
            .principals
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner);
        *self
            .principals
            .write()
            .unwrap_or_else(PoisonError::into_inner) = next;
        // After the list: who reads the new version also reads the new list.
        self.version.fetch_add(1, Ordering::Release);
    }

    /// The login named `id`, without logging in.
    pub fn principal(&self, id: &str) -> Option<Principal> {
        let principals = self.principals();
        let verifier = principals.iter().find(|v| v.principal.id == id)?;
        Some(verifier.principal.clone())
    }

    fn principals(&self) -> Arc<Vec<Arc<Verifier>>> {
        Arc::clone(
            &self
                .principals
                .read()
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    /// Whether the files still say about `login` exactly what they said when it logged in: the
    /// same ways to log in, graphs, administration and visibility, and the key of its token.
    pub(crate) fn holds(&self, login: &mut Login) -> bool {
        let version = self.version.load(Ordering::Acquire);
        if version == login.version {
            return true;
        }
        login.version = version;
        self.principals().contains(&login.verifier)
            && login
                .token
                .as_ref()
                .is_none_or(|(key, _)| self.keys().is_some_and(|keys| keys.has(key)))
    }

    fn keys(&self) -> Option<Arc<Keys>> {
        let keys = &self.tokens.as_ref()?.keys;
        Some(Arc::clone(
            &keys.read().unwrap_or_else(PoisonError::into_inner),
        ))
    }

    pub fn authenticate(&self, auth: &PackValue) -> Result<Principal, AuthError> {
        self.login(auth)
            .map(|login| login.principal())
            .map_err(|_| AuthError::AuthenticationFailed)
    }

    /// With a static token (`basic`) or a signed one (`bearer`).
    pub(crate) fn login(&self, auth: &PackValue) -> Result<Login, Refusal> {
        let field = |name| match auth.get(name) {
            Some(PackValue::String(text)) => Some(text.as_str()),
            _ => None,
        };
        if field("scheme") != Some("bearer") {
            return self.basic(auth).map_err(|_| self.refusal(auth));
        }
        let token = match (auth, field("credentials")) {
            (PackValue::Map(fields), Some(token)) if fields.len() == 2 => token,
            _ => return Err(("malformed", None)),
        };
        self.bearer(token).map_err(|why| (why, None))
    }

    fn bearer(&self, token: &str) -> Result<Login, &'static str> {
        // Before the keys and the list: a replacement in between makes the session look again.
        let version = self.version.load(Ordering::Acquire);
        let (Some(tokens), Some(keys)) = (&self.tokens, self.keys()) else {
            return Err("token login is off");
        };
        let token = tokens.rules.check(&keys, token, unix_now())?;
        let principals = self.principals();
        let verifier = principals
            .iter()
            .find(|v| v.jwt_subject.as_ref() == Some(&token.subject))
            .ok_or("unknown login")?;
        Ok(Login {
            verifier: Arc::clone(verifier),
            token: Some((token.key, token.expires)),
            version,
        })
    }

    /// Why [`AuthPolicy::basic`] refused, and the login if there is one of that name. Another
    /// name is not repeated: people paste a token there.
    fn refusal(&self, auth: &PackValue) -> Refusal {
        let Some(PackValue::String(id)) = auth.get("principal") else {
            return ("malformed", None);
        };
        match self.principals().iter().any(|v| v.principal.id == *id) {
            true => ("wrong token", Some(id.clone())),
            false => ("unknown login", None),
        }
    }

    fn basic(&self, auth: &PackValue) -> Result<Login, AuthError> {
        let PackValue::Map(fields) = auth else {
            return Err(AuthError::AuthenticationFailed);
        };
        if fields.len() != 3 {
            return Err(AuthError::AuthenticationFailed);
        }
        let (mut scheme, mut principal, mut credentials) = (None, None, None);
        for (key, value) in fields {
            let PackValue::String(value) = value else {
                return Err(AuthError::AuthenticationFailed);
            };
            let slot = match key.as_str() {
                "scheme" => &mut scheme,
                "principal" => &mut principal,
                "credentials" => &mut credentials,
                _ => return Err(AuthError::AuthenticationFailed),
            };
            if slot.replace(value.as_str()).is_some() {
                return Err(AuthError::AuthenticationFailed);
            }
        }
        let (Some("basic"), Some(id), Some(token)) = (scheme, principal, credentials) else {
            return Err(AuthError::AuthenticationFailed);
        };
        if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(AuthError::AuthenticationFailed);
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        // Before the list: a replacement in between only makes the session look again.
        let version = self.version.load(Ordering::Acquire);
        let principals = self.principals();
        let verifier = principals.iter().find(|v| v.principal.id == id);
        // Unknown identities still perform the digest comparison; no verifier is returned.
        let known = verifier.and_then(|v| v.digest.as_ref());
        let matches = bool::from(digest.ct_eq(known.unwrap_or(&[0; 32])));
        match verifier {
            Some(v) if matches && known.is_some() => Ok(Login {
                verifier: Arc::clone(v),
                token: None,
                version,
            }),
            _ => Err(AuthError::AuthenticationFailed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{message::Request, packstream::PackValue};

    const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    // SHA-256 of the exact ASCII token above, not its decoded hex bytes.
    const HASH: &str = "a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e";

    fn policy_json() -> String {
        format!(
            r#"{{"principals":[{{"id":"reader","token_sha256":"{HASH}","graphs":{{"tickets":"read"}},"instance_admin":false}}]}}"#
        )
    }
    fn auth(token: &str) -> PackValue {
        PackValue::Map(vec![
            ("scheme".into(), PackValue::String("basic".into())),
            ("principal".into(), PackValue::String("reader".into())),
            ("credentials".into(), PackValue::String(token.into())),
        ])
    }

    fn bearer(token: &str) -> PackValue {
        PackValue::Map(vec![
            ("scheme".into(), PackValue::String("bearer".into())),
            ("credentials".into(), PackValue::String(token.into())),
        ])
    }

    #[test]
    fn a_signed_token_is_the_principal_that_accepts_its_subject_and_no_other() {
        use crate::jwt::tests::{claims, rules, Provider};
        let policy = |on: bool| {
            let json = format!(
                r#"{{"principals":[
                  {{"id":"admin","token_sha256":"{HASH}","graphs":{{"*":"write"}},"instance_admin":true}},
                  {{"id":"alice","jwt_subject":"u-1","graphs":{{"tickets":"read"}},"instance_admin":false}},
                  {{"id":"both","jwt_subject":"admin@x","token_sha256":"{HASH}","graphs":{{"a":"read"}},"instance_admin":false}}]}}"#
            );
            let policy = AuthPolicy::from_json(json.as_bytes()).unwrap();
            let keys = Provider::new().keys(&["RS256"]);
            if on {
                policy.accept_tokens(rules(), keys)
            } else {
                policy
            }
        };
        let provider = Provider::new();
        let later = unix_now() + 3600;
        let token = |subject: &str| provider.token("RS256", &claims(subject, later));
        let on = policy(true);
        let refused = |auth: &PackValue| on.login(auth).err().unwrap();
        for (subject, id) in [("u-1", "alice"), ("admin@x", "both")] {
            assert_eq!(on.authenticate(&bearer(&token(subject))).unwrap().id, id);
        }
        // Not by the name of a principal, whether it accepts tokens or not.
        for subject in ["admin", "alice", "both", "U-1", "u-1 ", ""] {
            assert_eq!(refused(&bearer(&token(subject))), ("unknown login", None));
        }
        let off = policy(false).login(&bearer(&token("u-1"))).err().unwrap();
        assert_eq!(off, ("token login is off", None));
        // Nothing beside the token, and no token as a password.
        let PackValue::Map(fields) = bearer(&token("u-1")) else {
            unreachable!()
        };
        for extra in ["principal", "realm", "scheme", "credentials"] {
            let mut fields = fields.clone();
            fields.push((extra.into(), PackValue::String("admin".into())));
            assert_eq!(refused(&PackValue::Map(fields)).0, "malformed");
        }
        let basic = |id: &str, password: &str| {
            let PackValue::Map(mut fields) = auth(password) else {
                unreachable!()
            };
            fields[1].1 = PackValue::String(id.into());
            PackValue::Map(fields)
        };
        for id in ["admin", "both"] {
            assert_eq!(on.authenticate(&basic(id, TOKEN)).unwrap().id, id);
        }
        // A principal without a static token has none that is all zeros either.
        for password in [TOKEN, &token("u-1"), &"0".repeat(64)] {
            let why = refused(&basic("alice", password));
            assert_eq!(why, ("wrong token", Some("alice".into())));
        }
    }

    #[test]
    fn a_policy_says_who_logs_in_with_which_subject_once() {
        let policy = |first: &str, second: &str| {
            let entry = |id: &str, how: &str| {
                format!(r#"{{"id":"{id}",{how}"graphs":{{"a":"read"}},"instance_admin":false}}"#)
            };
            let json = format!(
                r#"{{"principals":[{},{}]}}"#,
                entry("one", first),
                entry("two", second)
            );
            AuthPolicy::from_json(json.as_bytes()).is_ok()
        };
        let subject = |text: &str| format!(r#""jwt_subject":{text},"#);
        let one = subject(r#""u|1 é""#);
        assert!(policy(&one, &subject(r#""u|2""#)));
        assert!(policy(&one, &format!(r#""token_sha256":"{HASH}","#)));
        for bad in [
            one.clone(),
            String::new(),
            r#""token_sha256":null,"#.into(),
            subject("null"),
            subject(r#""""#),
            subject(r#""a\n""#),
            subject("7"),
            subject(&format!("\"{}\"", "x".repeat(257))),
            format!(r#""token_sha256":"short",{}"#, subject(r#""u|2""#)),
        ] {
            assert!(!policy(&one, &bad), "{bad}");
        }
    }

    #[test]
    fn a_grant_can_name_every_graph_of_a_prefix() {
        let policy = |graphs: &str| {
            AuthPolicy::from_json(
                format!(
                    r#"{{"principals":[{{"id":"app","token_sha256":"{HASH}","graphs":{graphs},"instance_admin":false}}]}}"#
                )
                .as_bytes(),
            )
        };
        let policy_ok = policy(r#"{"bank_*":"read","bank_1*":"write","bank_13":"read"}"#).unwrap();
        let principal = &policy_ok.principals()[0].principal;
        for (graph, access) in [
            ("bank_2", Some(GraphAccess::Read)),
            ("bank_1", Some(GraphAccess::Write)),
            ("bank_12", Some(GraphAccess::Write)),
            ("bank_13", Some(GraphAccess::Read)),
            ("bank", None),
            ("xbank_1", None),
            ("", None),
        ] {
            assert_eq!(principal.access(graph), access, "{graph}");
        }
        assert!(policy(r#"{"*":"read"}"#).is_ok());
        for bad in ["*x", "a*b", "a**", "../*", ""] {
            assert!(policy(&format!(r#"{{"{bad}":"read"}}"#)).is_err(), "{bad}");
        }
    }

    #[test]
    fn authenticates_exact_ascii_token_and_returns_only_access_identity() {
        let policy = AuthPolicy::from_json(policy_json().as_bytes()).unwrap();
        let principal = policy.authenticate(&auth(TOKEN)).unwrap();
        assert_eq!(principal.id, "reader");
        assert_eq!(principal.graphs.get("tickets"), Some(&GraphAccess::Read));
        assert!(!principal.instance_admin);
        assert!(principal.node_visibility.is_none());
        assert!(!format!("{principal:?}").contains(TOKEN));
        assert!(!format!("{principal:?}").contains(HASH));
        assert!(policy.authenticate(&auth(&TOKEN.to_uppercase())).is_err());
    }

    #[test]
    fn static_node_visibility_is_trusted_validated_and_cannot_be_null() {
        let mut value: serde_json::Value = serde_json::from_str(&policy_json()).unwrap();
        value["principals"][0]["node_visibility"] =
            serde_json::json!({"principals":["user:tenant:alice"]});
        let policy = AuthPolicy::from_json(&serde_json::to_vec(&value).unwrap()).unwrap();
        assert_eq!(
            policy
                .authenticate(&auth(TOKEN))
                .unwrap()
                .node_visibility
                .unwrap()
                .principals,
            vec!["user:tenant:alice"]
        );
        value["principals"][0]["node_visibility"] = serde_json::json!({});
        let policy = AuthPolicy::from_json(&serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(policy
            .authenticate(&auth(TOKEN))
            .unwrap()
            .node_visibility
            .unwrap()
            .principals
            .is_empty());
        for invalid in [
            serde_json::Value::Null,
            serde_json::json!({"unknown":true}),
            serde_json::json!({"principals":[""]}),
            serde_json::json!({"principals":["x".repeat(257)]}),
        ] {
            value["principals"][0]["node_visibility"] = invalid;
            assert!(AuthPolicy::from_json(&serde_json::to_vec(&value).unwrap()).is_err());
        }
        let PackValue::Map(mut fields) = auth(TOKEN) else {
            unreachable!()
        };
        fields.push(("node_visibility".into(), PackValue::Map(vec![])));
        assert!(policy.authenticate(&PackValue::Map(fields)).is_err());
    }

    #[test]
    fn a_visibility_delegate_carries_no_static_policy() {
        let mut value: serde_json::Value = serde_json::from_str(&policy_json()).unwrap();
        value["principals"][0]["visibility_delegate"] = serde_json::json!(true);
        let policy = AuthPolicy::from_json(&serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(
            policy
                .authenticate(&auth(TOKEN))
                .unwrap()
                .visibility_delegate
        );
        value["principals"][0]["node_visibility"] = serde_json::json!({});
        assert!(AuthPolicy::from_json(&serde_json::to_vec(&value).unwrap()).is_err());
    }

    /// M7: with delegation in use, a read-only principal must declare what it reads.
    #[test]
    fn a_reader_without_visibility_is_refused_when_visibility_is_delegated() {
        let other = |extra: &str| {
            format!(
                r#"{{"id":"plain","token_sha256":"{HASH}","graphs":{{"tickets":"read"}},"instance_admin":false{extra}}}"#
            )
        };
        let delegate = format!(
            r#"{{"id":"app","token_sha256":"{HASH}","graphs":{{"tickets":"read"}},"instance_admin":false,"visibility_delegate":true}}"#
        );
        let policy = |entry: String| format!(r#"{{"principals":[{delegate},{entry}]}}"#);
        assert!(AuthPolicy::from_json(policy(other("")).as_bytes()).is_err());
        for ok in [
            r#","node_visibility":{"allow_all":true}"#,
            r#","node_visibility":{"principals":["user:a"]}"#,
            r#","legacy_unrestricted":true"#,
        ] {
            assert!(
                AuthPolicy::from_json(policy(other(ok)).as_bytes()).is_ok(),
                "{ok}"
            );
        }
        assert!(AuthPolicy::from_json(
            policy(other(r#","legacy_unrestricted":true,"node_visibility":{}"#)).as_bytes()
        )
        .is_err());
        // Writers and admins read everything by design; without delegation nothing changes.
        let writer = other("").replace("\"read\"", "\"write\"");
        assert!(AuthPolicy::from_json(policy(writer).as_bytes()).is_ok());
        let admin = other("").replace("\"instance_admin\":false", "\"instance_admin\":true");
        assert!(AuthPolicy::from_json(policy(admin).as_bytes()).is_ok());
        assert!(AuthPolicy::from_json(policy_json().as_bytes()).is_ok());
    }

    #[test]
    fn rejects_missing_wrong_duplicate_and_unsupported_auth_fields() {
        let policy = AuthPolicy::from_json(policy_json().as_bytes()).unwrap();
        assert!(policy.authenticate(&PackValue::Map(vec![])).is_err());
        assert!(policy.authenticate(&PackValue::Null).is_err());
        for token in ["wrong", &"a".repeat(64), &"g".repeat(64)] {
            let error = policy.authenticate(&auth(token)).unwrap_err();
            assert_eq!(error.to_string(), "authentication failed");
            assert!(!format!("{error:?}").contains(token));
        }
        let PackValue::Map(fields) = auth(TOKEN) else {
            unreachable!()
        };
        for key in ["realm", "parameters", "scheme", "credentials", "extra"] {
            let mut invalid = fields.clone();
            invalid.push((key.into(), PackValue::String(TOKEN.into())));
            assert!(policy.authenticate(&PackValue::Map(invalid)).is_err());
        }
        for (key, value) in [("scheme", "bearer"), ("principal", "unknown")] {
            let mut invalid = fields.clone();
            invalid.iter_mut().find(|(k, _)| k == key).unwrap().1 = PackValue::String(value.into());
            assert!(policy.authenticate(&PackValue::Map(invalid)).is_err());
        }
    }

    #[test]
    fn rejects_policy_ambiguity_unknown_fields_and_invalid_grants() {
        let good = policy_json();
        let principal = good
            .strip_prefix(r#"{"principals":["#)
            .unwrap()
            .strip_suffix("]}")
            .unwrap();
        let cases = [
            good.replace("\"read\"", "\"admin\""),
            good.replace("\"tickets\"", "\"../tickets\""),
            good.replace("\"tickets\":\"read\"", ""),
            good.replace(
                "\"tickets\":\"read\"",
                "\"tickets\":\"read\",\"tickets\":\"write\"",
            ),
            good.replace(
                "\"instance_admin\":false",
                "\"instance_admin\":false,\"extra\":true",
            ),
            good.replace(HASH, "bad"),
            good.replace("\"reader\"", "\"\""),
            format!(r#"{{"principals":[{principal},{principal}]}}"#),
            "{\"principals\":[]}".into(),
            format!(r#"{{"principals":[{}]}}"#, vec![principal; 65].join(",")),
        ];
        for invalid in cases {
            assert!(AuthPolicy::from_json(invalid.as_bytes()).is_err());
        }
    }

    #[test]
    fn hello_and_logon_debug_never_expose_auth_values() {
        for request in [
            Request::Logon { auth: auth(TOKEN) },
            Request::Hello { extra: auth(TOKEN) },
        ] {
            let debug = format!("{request:?}");
            assert!(!debug.contains(TOKEN));
            assert!(!debug.contains("reader"));
        }
    }
    #[test]
    fn policy_bounds_count_size_and_names() {
        let principal: serde_json::Value =
            serde_json::from_str::<serde_json::Value>(&policy_json()).unwrap()["principals"][0]
                .clone();
        let mut principals = Vec::new();
        for i in 0..1025 {
            let mut entry = principal.clone();
            entry["id"] = format!("reader{i}").into();
            principals.push(entry);
        }
        let policy = serde_json::json!({"principals":&principals[..1024]});
        assert!(AuthPolicy::from_json(&serde_json::to_vec(&policy).unwrap()).is_ok());
        let policy = serde_json::json!({"principals":principals});
        assert!(AuthPolicy::from_json(&serde_json::to_vec(&policy).unwrap()).is_err());
        assert!(AuthPolicy::from_json(&vec![b' '; 1024 * 1024 + 1]).is_err());
        for name in ["x".repeat(129), "graph.name".into(), "gráph".into()] {
            assert!(
                AuthPolicy::from_json(policy_json().replace("tickets", &name).as_bytes()).is_err()
            );
        }
        assert!(AuthPolicy::from_json(
            policy_json()
                .replace("tickets", &"x".repeat(128))
                .as_bytes()
        )
        .is_ok());
    }
}
