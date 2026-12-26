//! The login policy, the keys of signed tokens and the TLS certificate `serve` starts with, and
//! their files read again while it runs: a login added or removed, or a key or certificate
//! renewed, needs no restart.

use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use brainwire_bolt::audit::Log;
use brainwire_bolt::auth::{AuthMode, AuthPolicy};
use brainwire_bolt::jwt::{Keys, TokenRules};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use sha2::{Digest, Sha256};
use tokio_rustls::TlsAcceptor;

use crate::config::{self, Config, JwtSection};

const RELOAD: Duration = Duration::from_secs(5);

type Contents = Vec<Vec<u8>>;

/// Files that go together, and what to do when what they say changes.
struct Watched {
    what: &'static str,
    /// Its name in the audit log.
    event: &'static str,
    /// Of what was last read, or of why it could not be: each is acted on and logged once.
    seen: [u8; 32],
    read: Box<dyn Fn() -> Result<Contents, String> + Send>,
    apply: Box<dyn Fn(Contents) -> Result<(), String> + Send>,
}

impl Watched {
    /// Put a change in force. What cannot be read or is not valid (a file half written, a
    /// certificate whose key is still the old one) leaves the last good one in force.
    fn poll(&mut self) -> Option<Result<(), String>> {
        let contents = (self.read)();
        let seen = digest(&contents);
        if seen == self.seen {
            return None;
        }
        self.seen = seen;
        Some(contents.and_then(|contents| (self.apply)(contents)))
    }
}

fn digest(contents: &Result<Contents, String>) -> [u8; 32] {
    let mut hash = Sha256::new();
    match contents {
        Ok(files) => {
            for file in files {
                hash.update((file.len() as u64).to_le_bytes());
                hash.update(file);
            }
        }
        Err(why) => hash.update(why),
    }
    hash.finalize().into()
}

pub(crate) struct Credentials {
    pub(crate) auth: AuthMode,
    pub(crate) tls: Option<TlsAcceptor>,
    watched: Vec<Watched>,
}

impl Credentials {
    pub(crate) fn load(config: &Config) -> Result<Self, String> {
        let server = &config.server;
        let mut watched = Vec::new();
        let auth = match server.auth_file.clone() {
            None => {
                eprintln!("warning: development mode, Bolt authentication is disabled; use an isolated network");
                AuthMode::AllowAll
            }
            Some(path) => {
                let read = move || read_file(&path, "authentication policy");
                let contents = read();
                let seen = digest(&contents);
                let policy = parse_policy(contents?)?;
                let policy = match config.jwt.jwks_file.clone() {
                    None => Arc::new(policy),
                    Some(path) => token_login(&config.jwt, path, policy, &mut watched)?,
                };
                let current = Arc::clone(&policy);
                watched.push(Watched {
                    what: "authentication policy",
                    event: "policy",
                    seen,
                    read: Box::new(read),
                    apply: Box::new(move |contents| {
                        current.replace(parse_policy(contents)?);
                        Ok(())
                    }),
                });
                AuthMode::Required(policy)
            }
        };
        let tls = match server.tls_cert_file.clone() {
            None => None,
            Some(certificate) => {
                let key = server
                    .tls_key_file
                    .clone()
                    .ok_or("missing Bolt TLS private key file")?;
                let read = move || {
                    let pem = |path: &Path, what: &str| {
                        config::read_tls_pem(path)
                            .map(std::io::Cursor::into_inner)
                            .map_err(|e| format!("Bolt TLS {what} file: {e}"))
                    };
                    Ok(vec![
                        pem(&certificate, "certificate")?,
                        pem(&key, "private key")?,
                    ])
                };
                let contents = read();
                let seen = digest(&contents);
                let resolver = Arc::new(Certificate(RwLock::new(Arc::new(certified_key(
                    contents?,
                )?))));
                let current = Arc::clone(&resolver);
                watched.push(Watched {
                    what: "Bolt TLS certificate",
                    event: "certificate",
                    seen,
                    read: Box::new(read),
                    apply: Box::new(move |contents| {
                        let next = Arc::new(certified_key(contents)?);
                        *current.0.write().unwrap_or_else(PoisonError::into_inner) = next;
                        Ok(())
                    }),
                });
                let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .map_err(|_| "invalid Bolt TLS protocol configuration")?
                .with_no_client_auth()
                .with_cert_resolver(resolver);
                Some(TlsAcceptor::from(Arc::new(tls)))
            }
        };
        Ok(Self { auth, tls, watched })
    }

    /// Read the files again every few seconds, for as long as the process lives. Their content
    /// is compared, not their time: a mounted secret may change without a newer one.
    pub(crate) fn watch(&mut self, audit: Option<Arc<Log>>) -> Result<(), String> {
        let mut watched = std::mem::take(&mut self.watched);
        if watched.is_empty() {
            return Ok(());
        }
        std::thread::Builder::new()
            .name("credentials".into())
            .spawn(move || loop {
                std::thread::sleep(RELOAD);
                for files in &mut watched {
                    let changed = files.poll();
                    if let (Some(log), Some(result)) = (&audit, &changed) {
                        log.event(
                            files.event,
                            if result.is_ok() {
                                "reloaded"
                            } else {
                                "refused"
                            },
                        );
                    }
                    match changed {
                        None => {}
                        Some(Ok(())) => eprintln!("brainwire: {} reloaded", files.what),
                        Some(Err(why)) => eprintln!(
                            "warning: {} not reloaded, the one before it stays in force: {why}",
                            files.what
                        ),
                    }
                }
            })
            .map(drop)
            .map_err(|e| format!("cannot start the credentials reader: {e}"))
    }
}

/// `policy` with token login on, by the keys in the file at `path`.
fn token_login(
    jwt: &JwtSection,
    path: PathBuf,
    policy: AuthPolicy,
    watched: &mut Vec<Watched>,
) -> Result<Arc<AuthPolicy>, String> {
    let rules = TokenRules {
        issuer: jwt.issuer.clone(),
        audience: jwt.audience.clone(),
        claim: jwt.claim.clone(),
    };
    let read = move || read_file(&path, "token key");
    let contents = read();
    let seen = digest(&contents);
    let policy = Arc::new(policy.accept_tokens(rules, parse_keys(contents?)?));
    let current = Arc::clone(&policy);
    watched.push(Watched {
        what: "token keys",
        event: "keys",
        seen,
        read: Box::new(read),
        apply: Box::new(move |contents| {
            current.replace_keys(parse_keys(contents)?);
            Ok(())
        }),
    });
    Ok(policy)
}

fn parse_keys(contents: Contents) -> Result<Keys, String> {
    Keys::from_json(&contents.concat()).map_err(|why| format!("invalid token key file: {why}"))
}

/// One byte more than the 1 MiB a policy or key file may have, for its reader to refuse.
fn read_file(path: &Path, what: &str) -> Result<Contents, String> {
    let file = std::fs::File::open(path).map_err(|_| format!("cannot open {what} file"))?;
    let mut bytes = Vec::new();
    file.take(1_048_577)
        .read_to_end(&mut bytes)
        .map_err(|_| format!("cannot read {what} file"))?;
    Ok(vec![bytes])
}

fn parse_policy(contents: Contents) -> Result<AuthPolicy, String> {
    AuthPolicy::from_json(&contents.concat())
        .map_err(|_| "invalid authentication policy file".into())
}

/// The certificate new connections are shown.
struct Certificate(RwLock<Arc<CertifiedKey>>);

impl std::fmt::Debug for Certificate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Certificate")
    }
}

impl ResolvesServerCert for Certificate {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(Arc::clone(
            &self.0.read().unwrap_or_else(PoisonError::into_inner),
        ))
    }
}

/// `contents` is the certificate chain and the private key, both PEM.
fn certified_key(contents: Contents) -> Result<CertifiedKey, String> {
    use rustls::pki_types::pem::{self, PemObject};
    use rustls::pki_types::{CertificateDer, PrivateKeyDer};
    let [certificate, key] = &contents[..] else {
        return Err("missing Bolt TLS private key file".into());
    };
    let chain = CertificateDer::pem_slice_iter(certificate)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "invalid Bolt TLS certificate PEM")?;
    if chain.is_empty()
        || chain
            .iter()
            .any(|cert| rustls::server::ParsedCertificate::try_from(cert).is_err())
    {
        return Err("invalid Bolt TLS certificate chain".into());
    }
    let key = PrivateKeyDer::from_pem_slice(key).map_err(|e| match e {
        pem::Error::NoItemsFound => "missing Bolt TLS private key in PEM",
        _ => "invalid Bolt TLS private key PEM",
    })?;
    CertifiedKey::from_der(chain, key, &rustls::crypto::ring::default_provider())
        .map_err(|_| "invalid Bolt TLS certificate chain or mismatched private key".into())
}
