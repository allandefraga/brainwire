//! Login with a signed token (JWT) of an identity provider, checked against its public keys in
//! a local file (docs/token-login.md). A token only says which login of the policy it is.

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use ring::signature::{self, RsaPublicKeyComponents, UnparsedPublicKey};
use serde::{de::IgnoredAny, Deserialize};
use serde_json::Value;

/// A quarter of what a client may send before it logged in.
const MAX_TOKEN_BYTES: usize = 16 * 1024;
const MAX_KEY_FILE_BYTES: usize = 1024 * 1024;
/// Seconds the clock of the identity provider may be ahead of this one.
const LEEWAY: u64 = 60;
/// 65537, the only exponent identity providers use.
const RSA_EXPONENT: [u8; 3] = [1, 0, 1];

/// Each needs its own type of key, so a key has exactly one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Algorithm {
    Rs256,
    Es256,
    EdDsa,
}

impl Algorithm {
    fn name(self) -> &'static str {
        match self {
            Algorithm::Rs256 => "RS256",
            Algorithm::Es256 => "ES256",
            Algorithm::EdDsa => "EdDSA",
        }
    }
}

#[derive(PartialEq, Eq)]
pub(crate) struct Key {
    kid: String,
    algorithm: Algorithm,
    /// The modulus of an RSA key, else the point as `ring` reads it.
    public: Vec<u8>,
}

impl Key {
    fn verify(&self, signed: &[u8], signature: &[u8]) -> bool {
        match self.algorithm {
            Algorithm::Rs256 => RsaPublicKeyComponents {
                n: &self.public[..],
                e: &RSA_EXPONENT[..],
            }
            .verify(&signature::RSA_PKCS1_2048_8192_SHA256, signed, signature),
            Algorithm::Es256 => {
                UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, &self.public)
                    .verify(signed, signature)
            }
            Algorithm::EdDsa => {
                UnparsedPublicKey::new(&signature::ED25519, &self.public).verify(signed, signature)
            }
        }
        .is_ok()
    }
}

/// The signing keys of a JSON Web Key Set.
pub struct Keys(Vec<Arc<Key>>);

#[derive(Deserialize)]
struct KeyFile {
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct Jwk {
    kty: String,
    kid: Option<String>,
    #[serde(rename = "use")]
    purpose: Option<String>,
    key_ops: Option<Vec<String>>,
    alg: Option<String>,
    crv: Option<String>,
    n: Option<String>,
    e: Option<String>,
    x: Option<String>,
    y: Option<String>,
    /// Of a private key, and of a shared one.
    d: Option<IgnoredAny>,
    k: Option<IgnoredAny>,
}

impl Keys {
    /// A key for something else, or of an algorithm not supported here, is left out, as the
    /// sets of identity providers have those too. One that is for us and not sound refuses the
    /// file. `{"keys":[]}` is valid, to let no token in.
    pub fn from_json(bytes: &[u8]) -> Result<Self, &'static str> {
        if bytes.len() > MAX_KEY_FILE_BYTES {
            return Err("it is larger than 1 MiB");
        }
        let file: KeyFile =
            serde_json::from_slice(bytes).map_err(|_| "it is not a JSON Web Key Set")?;
        let empty = file.keys.is_empty();
        let mut keys = Vec::<Arc<Key>>::new();
        for jwk in file.keys {
            let Some(key) = jwk.key()? else { continue };
            if keys.iter().any(|other| other.kid == key.kid) {
                return Err("two signing keys have the same kid");
            }
            keys.push(Arc::new(key));
        }
        if keys.is_empty() && !empty {
            return Err("it has no RS256, ES256 or EdDSA signing key");
        }
        Ok(Self(keys))
    }

    pub(crate) fn has(&self, key: &Arc<Key>) -> bool {
        self.0.contains(key)
    }
}

impl Jwk {
    fn key(self) -> Result<Option<Key>, &'static str> {
        if self.d.is_some() || self.k.is_some() {
            return Err("it holds a private or shared key; give the public keys only");
        }
        let algorithm = match (self.kty.as_str(), self.crv.as_deref()) {
            ("RSA", _) => Algorithm::Rs256,
            ("EC", Some("P-256")) => Algorithm::Es256,
            ("OKP", Some("Ed25519")) => Algorithm::EdDsa,
            _ => return Ok(None),
        };
        let signs = self.purpose.is_none_or(|purpose| purpose == "sig")
            && self
                .key_ops
                .is_none_or(|ops| ops.iter().any(|op| op == "verify"))
            && self.alg.is_none_or(|alg| alg == algorithm.name());
        if !signs {
            return Ok(None);
        }
        let kid = self
            .kid
            .filter(|kid| !kid.is_empty())
            .ok_or("a signing key has no kid")?;
        let number = |text: Option<String>| {
            text.and_then(|text| URL_SAFE_NO_PAD.decode(text).ok())
                .ok_or("a signing key is incomplete or not base64url")
        };
        let public = match algorithm {
            Algorithm::Rs256 => {
                let n = number(self.n)?;
                let bits = n.len() * 8 - n.first().map_or(0, |b| b.leading_zeros() as usize);
                if n.first() == Some(&0) || !(2048..=8192).contains(&bits) {
                    return Err("an RSA key is not of 2048 to 8192 bits");
                }
                if number(self.e)? != RSA_EXPONENT {
                    return Err("the exponent of an RSA key is not 65537");
                }
                n
            }
            Algorithm::Es256 => {
                let (x, y) = (number(self.x)?, number(self.y)?);
                if x.len() != 32 || y.len() != 32 {
                    return Err("a P-256 key is not of 32 and 32 bytes");
                }
                [vec![4], x, y].concat()
            }
            Algorithm::EdDsa => {
                let x = number(self.x)?;
                if x.len() != 32 {
                    return Err("an Ed25519 key is not of 32 bytes");
                }
                x
            }
        };
        Ok(Some(Key {
            kid,
            algorithm,
            public,
        }))
    }
}

/// What a token must say besides being signed.
pub struct TokenRules {
    pub issuer: String,
    pub audience: String,
    /// The claim that names the login.
    pub claim: String,
}

/// What a good token says.
pub(crate) struct Token {
    pub(crate) subject: String,
    pub(crate) key: Arc<Key>,
    /// Seconds since 1970.
    pub(crate) expires: u64,
}

/// A part of a token, in which no name may come twice.
#[derive(Deserialize)]
struct Object(#[serde(deserialize_with = "crate::auth::unique")] BTreeMap<String, Value>);

fn object(part: &str) -> Option<BTreeMap<String, Value>> {
    let json = URL_SAFE_NO_PAD.decode(part).ok()?;
    Some(serde_json::from_slice::<Object>(&json).ok()?.0)
}

impl TokenRules {
    /// The error is a class for the audit log; the client is told none of it. What costs little
    /// goes first and the signature after it, but whether the subject is known comes last: only
    /// who has a good token may learn that.
    pub(crate) fn check(&self, keys: &Keys, token: &str, now: u64) -> Result<Token, &'static str> {
        const MALFORMED: &str = "malformed";
        if token.len() > MAX_TOKEN_BYTES {
            return Err(MALFORMED);
        }
        let (signed, signature) = token.rsplit_once('.').ok_or(MALFORMED)?;
        let (header, claims) = signed.split_once('.').ok_or(MALFORMED)?;
        let header = object(header).ok_or(MALFORMED)?;
        let text = |name: &str| header.get(name).and_then(Value::as_str);
        // `typ` tells an access or ID token from others the same provider signs, such as a
        // logout token. A key the token brings along (`jwk`, `jku`, `x5u`) is never looked at.
        let known_type = header.get("typ").is_none_or(|typ| {
            typ.as_str().is_some_and(|typ| {
                let typ = typ.to_ascii_lowercase();
                matches!(
                    typ.strip_prefix("application/").unwrap_or(&typ),
                    "jwt" | "at+jwt"
                )
            })
        });
        if header.contains_key("crit") || !known_type {
            return Err("unsupported token");
        }
        let kid = text("kid").ok_or("unknown key")?;
        let key = keys.0.iter().find(|key| key.kid == kid);
        let key = key.ok_or("unknown key")?;
        if text("alg") != Some(key.algorithm.name()) {
            return Err("wrong algorithm");
        }
        let mut claims = object(claims).ok_or(MALFORMED)?;
        if claims.get("iss").and_then(Value::as_str) != Some(&self.issuer) {
            return Err("wrong issuer");
        }
        let for_us = match claims.get("aud") {
            Some(Value::String(audience)) => *audience == self.audience,
            Some(Value::Array(list)) => list.iter().any(|a| a.as_str() == Some(&self.audience)),
            _ => false,
        };
        if !for_us {
            return Err("wrong audience");
        }
        let expires = claims.get("exp").and_then(Value::as_u64);
        let expires = expires.ok_or(MALFORMED)?;
        if now >= expires {
            return Err("expired");
        }
        for name in ["nbf", "iat"] {
            if let Some(time) = claims.get(name) {
                if time.as_u64().ok_or(MALFORMED)? > now.saturating_add(LEEWAY) {
                    return Err("not yet valid");
                }
            }
        }
        let signature = URL_SAFE_NO_PAD.decode(signature).map_err(|_| MALFORMED)?;
        if !key.verify(signed.as_bytes(), &signature) {
            return Err("bad signature");
        }
        let Some(Value::String(subject)) = claims.remove(&self.claim) else {
            return Err("unknown login");
        };
        Ok(Token {
            subject,
            key: Arc::clone(key),
            expires,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use base64::engine::general_purpose::STANDARD;
    use ring::rand::SystemRandom;
    use ring::signature::{EcdsaKeyPair, Ed25519KeyPair, KeyPair, RsaKeyPair};
    use serde_json::json;

    /// A throwaway key made for these tests, as PKCS#8. It protects nothing.
    const TEST_ONLY_RSA_KEY: &str =
        "MIIEvwIBADANBgkqhkiG9w0BAQEFAASCBKkwggSlAgEAAoIBAQD4lzKE5XWs+uv/81bv7wAF1z6d6GoPx+qm\
         WNKWcwPyOceVwyCz0ZT3mnb2sxUG8/isvZXs6r3NRvm6qOXrjCNOxgHe6teOeG2xArNFrWXHhEqJdeE44yYh\
         f3FZj20Q50lLIAAg6QdQdm+o1fC+U8FU8+33NuM2ruL/gT93M134ZcsxutuT7Dl0K+pSHGYbez/8+unaUTJn\
         gYfTmbeN+hCCMlWtbVF382G5wWMo4j3+jokOrL+n/yIPTf7q0p57ibqy/6pwF1/hEa70kCebKN/UcsXchZ4m\
         Ab9nF24OgDtGNMHFQimVEdex0lsy/LS1rl8d/fwZ1AkkqXbzntpnetznAgMBAAECggEAVy9oF3YGnIFwjdcB\
         casH/gRswKMHt7ssz+StDvkNtEGRfzPtX0OtFF4HRSSvxj2AxMzFLU9y+/DdmxqrcL44j+MgOtdwfFY+WmuR\
         Bmn3HU+HeMhwEiyQbgUtcvS7kscbTI7PnLs9xnmTVcqa4ZWsY6gdmKuWatJRaL0iziKk3X3dHG41QEBw5yOZ\
         TXtGilGVH0+eRjFENIMUwsCglvkQbiY1+EjcwAXoTcYLpg3odp5a19d4svi0XMCE8CJPIXS9GS0g4xpDa48Z\
         q3MDerW67bubVG0mKLbcrEEEWUSjVw+7KAsVBrjsmtvB7cqThSEkL/wYIgE/IV6rw4OpHNUhCQKBgQD/Bcvf\
         dxSvzROwT9pJbktz8NSDT35dkbs6wYDW8EJj++rCNgN9Pg8uIray0yKRXuBE+Fw0bZtMPlnP0JceIfFE6VX2\
         rvgYPXZTDUkuFTOx98jCygzkSWvkDJ6TE/ZbKD51/kf21zbgR6lshidkc8R0XpRF9IQlJF41vsDEyL1KFQKB\
         gQD5ixcpe4bmJ+4Qw9jnsvGLJjcRMjpw40gNXWrHvSm94sVi2yRoR+UzRUPPMke0Uz6mYuTY8Se10AIqTlTy\
         tA6xFfb5jUCTY3hfePY9AnmQ3BzGLpbE3gLBx6tnFnX/wF8IUZgviUCmZsf4Sr/CMwx2bJcB2Psv2mfdsGnM\
         xid2CwKBgQCbGzdobtDSK/Txo1+skbyqg6t9QfgliOFLVy25jN+UWD/sZ1Wv8vLgqJReJzQ7Hm1hBX1vFcsC\
         kFmnn8KJvTM1KoXyR3D1rUwuL0J3GMYcVAxzDNjScCWCynoYEmggAVYcBdBXPYZO2scdDmsfGZo+/NdJxPIq\
         dPgn0CEGjuEyEQKBgQDcJeocLZ8YAxgScEU2O3a+lMs1/4LxPoG9ULG4XtipbZtHmB8pZGv+7FdjPm9l1Z7K\
         uSo9fZrT2hte6VYl+9WOQtts00GqBbIXQCa0Mi+/LYCxEj7ulRIHlLhRLM6S/0qXkyxYm5SOeNRn5sH/eHvB\
         KhGajqsjT2IcgNsFzbbYewKBgQDMt0b8bwFgSi/4+fRl/Z9XDX0s4Ubc6nlItfI+XfMg61D6gO3xuAoyUCGx\
         1j8qBGmssnk+vxp7o4ubM+vd2K2qL99lKBkYNKHctynBc2d0daGiHtgJEPfQ1eK4aPpzmQVA1WKBwbGzCWwZ\
         vvimTj1WbK6QK8Vu16BptfydzWMMRA==";
    const NOW: u64 = 1_800_000_000;

    /// An identity provider with a key of each algorithm.
    pub(crate) struct Provider {
        rsa: RsaKeyPair,
        p256: EcdsaKeyPair,
        ed25519: Ed25519KeyPair,
    }

    fn b64(bytes: impl AsRef<[u8]>) -> String {
        URL_SAFE_NO_PAD.encode(bytes)
    }

    impl Provider {
        pub(crate) fn new() -> Self {
            let random = SystemRandom::new();
            let curve = &signature::ECDSA_P256_SHA256_FIXED_SIGNING;
            let p256 = EcdsaKeyPair::generate_pkcs8(curve, &random).unwrap();
            let ed25519 = Ed25519KeyPair::generate_pkcs8(&random).unwrap();
            Self {
                rsa: RsaKeyPair::from_pkcs8(&STANDARD.decode(TEST_ONLY_RSA_KEY).unwrap()).unwrap(),
                p256: EcdsaKeyPair::from_pkcs8(curve, p256.as_ref(), &random).unwrap(),
                ed25519: Ed25519KeyPair::from_pkcs8(ed25519.as_ref()).unwrap(),
            }
        }

        fn modulus(&self) -> Vec<u8> {
            RsaPublicKeyComponents::<Vec<u8>>::from(self.rsa.public()).n
        }

        /// The public key called `kid`: `RS256`, `ES256` or `EdDSA`.
        pub(crate) fn jwk(&self, kid: &str) -> Value {
            let point = self.p256.public_key().as_ref();
            match kid {
                "RS256" => {
                    let n = self.modulus();
                    json!({"kty":"RSA","kid":kid,"use":"sig","alg":kid,"n":b64(n),"e":"AQAB"})
                }
                "ES256" => json!({"kty":"EC","crv":"P-256","kid":kid,"key_ops":["verify"],
                    "x":b64(&point[1..33]),"y":b64(&point[33..])}),
                _ => json!({"kty":"OKP","crv":"Ed25519","kid":kid,
                    "x":b64(self.ed25519.public_key().as_ref())}),
            }
        }

        pub(crate) fn keys(&self, kids: &[&str]) -> Keys {
            keys(kids.iter().map(|kid| self.jwk(kid)).collect())
                .ok()
                .unwrap()
        }

        /// `header` and `claims` as they are, signed with the key called `kid`.
        fn sign(&self, kid: &str, header: &str, claims: &str) -> String {
            let signed = format!("{}.{}", b64(header), b64(claims));
            let random = SystemRandom::new();
            let signature = match kid {
                "RS256" => {
                    let mut signature = vec![0; self.rsa.public().modulus_len()];
                    let padding = &signature::RSA_PKCS1_SHA256;
                    self.rsa
                        .sign(padding, &random, signed.as_bytes(), &mut signature)
                        .unwrap();
                    signature
                }
                "ES256" => {
                    let signature = self.p256.sign(&random, signed.as_bytes()).unwrap();
                    signature.as_ref().to_vec()
                }
                _ => self.ed25519.sign(signed.as_bytes()).as_ref().to_vec(),
            };
            format!("{signed}.{}", b64(signature))
        }

        pub(crate) fn token(&self, kid: &str, claims: &Value) -> String {
            let header = json!({"alg":kid,"kid":kid,"typ":"JWT"});
            self.sign(kid, &header.to_string(), &claims.to_string())
        }
    }

    pub(crate) fn rules() -> TokenRules {
        TokenRules {
            issuer: "https://idp.example.com/".into(),
            audience: "graph".into(),
            claim: "sub".into(),
        }
    }

    pub(crate) fn claims(subject: &str, expires: u64) -> Value {
        json!({"iss":"https://idp.example.com/","aud":"graph","sub":subject,"exp":expires})
    }

    fn keys(list: Vec<Value>) -> Result<Keys, &'static str> {
        Keys::from_json(json!({ "keys": list }).to_string().as_bytes())
    }

    const ALL: [&str; 3] = ["RS256", "ES256", "EdDSA"];

    #[test]
    fn a_token_of_each_algorithm_says_its_subject_and_expiry() {
        let provider = Provider::new();
        let keys = provider.keys(&ALL);
        for kid in ALL {
            let mut claims = claims("u-1", NOW + 1);
            claims["aud"] = json!(["other", "graph"]);
            claims["nbf"] = json!(NOW + LEEWAY);
            claims["iat"] = json!(NOW + LEEWAY);
            let token = provider.token(kid, &claims);
            let token = rules().check(&keys, &token, NOW).ok().unwrap();
            assert_eq!((token.subject.as_str(), token.expires), ("u-1", NOW + 1));
            assert_eq!(token.key.kid, kid);
        }
        let named = json!({"alg":"EdDSA","kid":"EdDSA","typ":"application/at+JWT"});
        let token = provider.sign(
            "EdDSA",
            &named.to_string(),
            &claims("u", NOW + 9).to_string(),
        );
        assert!(rules().check(&keys, &token, NOW).is_ok());
    }

    #[test]
    fn claims_that_are_not_for_this_server_now_are_refused() {
        let provider = Provider::new();
        let keys = provider.keys(&ALL);
        let huge = "x".repeat(MAX_TOKEN_BYTES);
        let deep = format!("{}{}", "[".repeat(4000), "]".repeat(4000));
        let good = claims("u-1", NOW + 9).to_string();
        for (change, why) in [
            (json!({"exp": NOW}), "expired"),
            (json!({"exp": null}), "malformed"),
            (json!({"exp": (NOW + 9).to_string()}), "malformed"),
            (json!({"exp": -1}), "malformed"),
            (json!({"nbf": NOW + LEEWAY + 1}), "not yet valid"),
            (json!({"iat": NOW + LEEWAY + 1}), "not yet valid"),
            (json!({"nbf": "soon"}), "malformed"),
            (json!({"iss": "https://idp.example.com"}), "wrong issuer"),
            (json!({"iss": ["https://idp.example.com/"]}), "wrong issuer"),
            (json!({"iss": null}), "wrong issuer"),
            (json!({"aud": "graphs"}), "wrong audience"),
            (json!({"aud": ["other"]}), "wrong audience"),
            (json!({"aud": []}), "wrong audience"),
            (json!({"aud": {"graph": 1}}), "wrong audience"),
            (json!({"aud": null}), "wrong audience"),
            (json!({"sub": null}), "unknown login"),
            (json!({"sub": 7}), "unknown login"),
            (json!({"pad": huge}), "malformed"),
        ] {
            let mut claims = claims("u-1", NOW + 9);
            for (name, value) in change.as_object().unwrap() {
                claims[name] = value.clone();
            }
            let token = provider.token("ES256", &claims);
            assert_eq!(
                rules().check(&keys, &token, NOW).err(),
                Some(why),
                "{change}"
            );
        }
        let header = json!({"alg":"ES256","kid":"ES256"}).to_string();
        for claims in [
            good.replacen('{', "{\"sub\":\"admin\",", 1),
            good.replacen('{', "{\"extra\":1,\"extra\":2,", 1),
            good.replacen('{', &format!("{{\"deep\":{deep},"), 1),
            format!("{good}{good}"),
            "[]".into(),
            "".into(),
        ] {
            let token = provider.sign("ES256", &header, &claims);
            assert_eq!(rules().check(&keys, &token, NOW).err(), Some("malformed"));
        }
    }

    #[test]
    fn only_the_key_named_with_its_own_algorithm_signs() {
        let provider = Provider::new();
        let keys = provider.keys(&ALL);
        let good = claims("u-1", NOW + 9).to_string();
        let check = |token: &str| rules().check(&keys, token, NOW).err();
        for (header, why) in [
            (json!({"alg":"ES256","kid":"RS256"}), "wrong algorithm"),
            (json!({"alg":"none","kid":"RS256"}), "wrong algorithm"),
            (json!({"alg":"RS512","kid":"RS256"}), "wrong algorithm"),
            (json!({"alg":"rs256","kid":"RS256"}), "wrong algorithm"),
            (json!({"kid":"RS256"}), "wrong algorithm"),
            (json!({"alg":"RS256","kid":"other"}), "unknown key"),
            (json!({"alg":"RS256"}), "unknown key"),
            (json!({"alg":"RS256","kid":["RS256"]}), "unknown key"),
            // Signed with the RSA key, but it names the other one.
            (json!({"alg":"ES256","kid":"ES256"}), "bad signature"),
            (json!({"alg":"EdDSA","kid":"EdDSA"}), "bad signature"),
            (
                json!({"alg":"RS256","kid":"RS256","crit":["exp"],"exp":1}),
                "unsupported token",
            ),
            (
                json!({"alg":"RS256","kid":"RS256","typ":"logout+jwt"}),
                "unsupported token",
            ),
            (
                json!({"alg":"RS256","kid":"RS256","typ":1}),
                "unsupported token",
            ),
        ] {
            let token = provider.sign("RS256", &header.to_string(), &good);
            assert_eq!(check(&token), Some(why), "{header}");
        }
        let twice = r#"{"alg":"RS256","kid":"RS256","alg":"RS256"}"#;
        assert_eq!(
            check(&provider.sign("RS256", twice, &good)),
            Some("malformed")
        );

        // HS256 with the public key as the shared secret, in each form it is handed out.
        let n = provider.modulus();
        for secret in [
            n.clone(),
            b64(&n).into_bytes(),
            provider.jwk("RS256").to_string().into_bytes(),
        ] {
            for (alg, why) in [("HS256", "wrong algorithm"), ("RS256", "bad signature")] {
                let header = json!({"alg":alg,"kid":"RS256"}).to_string();
                let signed = format!("{}.{}", b64(header), b64(&good));
                let secret = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, &secret);
                let tag = ring::hmac::sign(&secret, signed.as_bytes());
                assert_eq!(check(&format!("{signed}.{}", b64(tag))), Some(why));
            }
        }

        // A key that the token brings along is not looked at.
        let stranger = Provider::new();
        for kid in ["ES256", "stranger"] {
            let header = json!({"alg":"ES256","kid":kid,"jwk":stranger.jwk("ES256"),
                "jku":"https://evil.example.com/jwks.json","x5u":"https://evil.example.com/c"});
            let token = stranger.sign("ES256", &header.to_string(), &good);
            assert!(matches!(
                check(&token),
                Some("bad signature" | "unknown key")
            ));
        }
    }

    #[test]
    fn a_changed_or_loosely_written_token_is_refused() {
        let provider = Provider::new();
        let keys = provider.keys(&ALL);
        let check = |token: &str| rules().check(&keys, token, NOW).err();
        let admin = b64(claims("admin", NOW + 9).to_string());
        for kid in ALL {
            let token = provider.token(kid, &claims("u-1", NOW + 9));
            assert_eq!(check(&token), None);
            let [header, claims, signature] = token.split('.').collect::<Vec<_>>()[..] else {
                panic!("{token}")
            };
            let forged = format!("{header}.{admin}.{signature}");
            assert_eq!(check(&forged), Some("bad signature"));
            assert_eq!(check(&format!("{header}.{claims}.")), Some("bad signature"));
            let mut short = URL_SAFE_NO_PAD.decode(signature).unwrap();
            short.pop();
            let short = b64(short);
            assert_eq!(
                check(&format!("{header}.{claims}.{short}")),
                Some("bad signature")
            );
            for loose in [
                format!("{token}="),
                format!("{token}\n"),
                format!(" {token}"),
                format!("{token}.{signature}"),
                format!("{header}.{claims}"),
                format!("{header}.{claims}.+/{}", &signature[2..]),
                format!("{header}..{signature}"),
                "a".repeat(64),
                "..".into(),
                "".into(),
            ] {
                assert_eq!(check(&loose), Some("malformed"), "{loose}");
            }
        }
    }

    #[test]
    fn a_key_file_has_sound_public_keys_with_their_own_names() {
        let provider = Provider::new();
        let with = |kid: &str, change: Value| {
            let mut jwk = provider.jwk(kid);
            for (name, value) in change.as_object().unwrap() {
                jwk[name] = value.clone();
            }
            jwk
        };
        let n = provider.modulus();
        let mut bits_2047 = n.clone();
        bits_2047[0] = 0x7f;
        for (list, why) in [
            (
                vec![with("RS256", json!({"n": b64(&n[..128])}))],
                "2048 to 8192",
            ),
            (
                vec![with("RS256", json!({"n": b64(bits_2047)}))],
                "2048 to 8192",
            ),
            (
                vec![with("RS256", json!({"n": b64([&[0][..], &n].concat())}))],
                "2048 to 8192",
            ),
            (
                vec![with("RS256", json!({"n": b64(vec![255; 1025])}))],
                "2048 to 8192",
            ),
            (vec![with("RS256", json!({"n": ""}))], "2048 to 8192"),
            (vec![with("RS256", json!({"e": "Aw"}))], "65537"),
            (vec![with("RS256", json!({"e": null}))], "incomplete"),
            (vec![with("RS256", json!({"n": "AQAB="}))], "incomplete"),
            (vec![with("RS256", json!({"kid": null}))], "no kid"),
            (vec![with("RS256", json!({"kid": ""}))], "no kid"),
            (
                vec![with("RS256", json!({"d": "AQAB"}))],
                "private or shared",
            ),
            (
                vec![json!({"kty":"oct","kid":"a","k":"AQAB"})],
                "private or shared",
            ),
            (vec![with("ES256", json!({"x": "AQAB"}))], "P-256"),
            (vec![with("EdDSA", json!({"x": "AQAB"}))], "Ed25519"),
            (
                vec![
                    provider.jwk("RS256"),
                    with("ES256", json!({"kid": "RS256"})),
                ],
                "same kid",
            ),
            // For something else, or not supported: with nothing else in the file it is no use.
            (vec![with("RS256", json!({"use": "enc"}))], "no RS256"),
            (
                vec![with("RS256", json!({"key_ops": ["encrypt"]}))],
                "no RS256",
            ),
            (vec![with("RS256", json!({"alg": "PS256"}))], "no RS256"),
            (vec![with("ES256", json!({"crv": "P-384"}))], "no RS256"),
            (vec![json!({"kty":"new"})], "no RS256"),
        ] {
            let told = format!("{list:?}");
            let error = keys(list).err().unwrap_or("accepted");
            assert!(error.contains(why), "{error}: {told}");
        }
        for text in [
            "",
            "[]",
            "{}",
            r#"{"keys":[{"kty":"RSA","kty":"EC"}]}"#,
            r#"{"keys":[],"keys":[]}"#,
        ] {
            assert!(Keys::from_json(text.as_bytes()).is_err(), "{text}");
        }
        assert!(Keys::from_json(&vec![b' '; MAX_KEY_FILE_BYTES + 1]).is_err());
        // Beside a key that signs, the others are left out, and a set may be empty.
        let encryption = with("RS256", json!({"use":"enc","alg":"RSA-OAEP","kid":"ES256"}));
        assert_eq!(
            keys(vec![encryption, provider.jwk("ES256")])
                .unwrap()
                .0
                .len(),
            1
        );
        assert!(keys(vec![]).unwrap().0.is_empty());
    }
}
