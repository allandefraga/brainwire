//! The definitions of virtual graphs and of what is attached to stored graphs. They are files
//! beside the graphs, not in a log, so the standby asks for all of them when any changed. They
//! hold no credential by rule; one that seems to have one all the same is not sent.

use brainwire_virtual::{catalog, hybrid, mapping};
use sha2::{Digest, Sha256};

use super::*;

#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct Definitions {
    /// Of all the rest; both sides compute it.
    pub digest: String,
    pub virtuals: BTreeMap<String, String>,
    /// By the stored graph that they are attached to.
    pub hybrids: BTreeMap<String, String>,
    pub left_out: BTreeMap<String, String>,
    /// See [`Status::policy`].
    pub policy: Option<String>,
}

/// The names with a definition in `dir`.
pub(super) fn names(dir: &Path) -> Result<Vec<String>, String> {
    let entries = match std::fs::read_dir(dir) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        entries => entries.map_err(|e| format!("cannot list {}: {e}", dir.display()))?,
    };
    let mut names = Vec::new();
    for entry in entries {
        let name = entry.map_err(|e| e.to_string())?.file_name();
        let name = name.to_string_lossy();
        if let Some(name) = name.strip_suffix(".json") {
            if crate::databases::valid_name(name) {
                names.push(name.to_owned());
            }
        }
    }
    Ok(names)
}

pub(super) fn any(data_dir: &Path) -> Result<bool, String> {
    Ok(!names(&catalog::definitions_dir(data_dir))?.is_empty()
        || !names(&hybrid::definitions_dir(data_dir))?.is_empty())
}

const WORDS: [&str; 13] = [
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "signature",
    "credential",
    "accountkey",
    "account_key",
    "accesskey",
    "access_key",
    "apikey",
    "api_key",
];

/// Whether a text of a definition may hold a credential: `password=...` and its like, a signed
/// or user:password@ address, an AWS key. Rather one too many: the operator is told.
pub(super) fn secret(text: &str) -> bool {
    let text = mapping::percent_decode(text);
    let low = text.to_ascii_lowercase();
    let assigned = |at: usize| {
        let rest = low[at..].trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c == '_');
        // `SECRET 'x'` too: the word, then the value.
        rest.trim_start_matches([' ', '\t'])
            .starts_with(['\'', '"'])
            || rest
                .trim_start_matches(['\'', '"', ' ', '\t'])
                .starts_with(['=', ':'])
    };
    let parts: Vec<&str> = low.split("://").collect();
    let user = parts.windows(2).any(|pair| {
        let authority = pair[1].split(['/', '?', '#']).next().unwrap_or("");
        let scheme = pair[0].rsplit(|c: char| !c.is_ascii_alphanumeric()).next();
        // On the web a user alone is a token; abfss://container@account has no more than a name.
        authority
            .rsplit_once('@')
            .is_some_and(|(user, _)| user.contains(':') || matches!(scheme, Some("http" | "https")))
    });
    let key = |prefix| {
        text.match_indices(prefix).any(|(at, _)| {
            let is_key = |c: &u8| c.is_ascii_uppercase() || c.is_ascii_digit();
            text.as_bytes()[at..]
                .iter()
                .take_while(|c| is_key(c))
                .count()
                >= 20
        })
    };
    user || key("AKIA")
        || key("ASIA")
        || ["sig=", "sas="].iter().any(|word| low.contains(word))
        || WORDS
            .iter()
            .any(|word| low.match_indices(word).any(|(at, _)| assigned(at)))
}

/// A key of a definition that names a credential, as `api_key` does: no `=` follows it there.
fn named_secret(key: &str) -> bool {
    let low = key.to_ascii_lowercase();
    WORDS.iter().any(|word| low.contains(word)) || secret(key)
}

fn holds_secret(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::String(text) => secret(text),
        serde_json::Value::Array(all) => all.iter().any(holds_secret),
        serde_json::Value::Object(all) => all
            .iter()
            .any(|(key, value)| named_secret(key) || holds_secret(value)),
        _ => false,
    }
}

impl Definitions {
    /// Those in `data_dir`, and the digest of the access policy in `policy`.
    pub(super) fn read(data_dir: &Path, policy: Option<&Path>) -> Result<Self, String> {
        let mut all = Definitions {
            policy: Some(policy_digest(policy)?),
            ..Definitions::default()
        };
        let mut left_out = BTreeMap::new();
        // The reason is never the parser's: that quotes the definition.
        let mut sort = |name: &str, to: &mut BTreeMap<String, String>, json: Option<_>| match json {
            None => {
                let why = "it does not load on the primary";
                left_out.insert(name.to_owned(), why.to_owned());
            }
            Some(json) if holds_secret(&json) => {
                let why = "it seems to hold a credential; define it again on the promoted server";
                left_out.insert(name.to_owned(), why.to_owned());
            }
            Some(json) => {
                to.insert(name.to_owned(), json.to_string());
            }
        };
        for name in names(&catalog::definitions_dir(data_dir))? {
            let loaded = catalog::load_one(data_dir, &name).ok();
            let json = loaded.and_then(|mapping| serde_json::to_value(mapping).ok());
            sort(&name, &mut all.virtuals, json);
        }
        for name in names(&hybrid::definitions_dir(data_dir))? {
            let loaded = hybrid::load(data_dir, &name).ok().flatten();
            let json = loaded.and_then(|definition| serde_json::to_value(definition.public()).ok());
            sort(&name, &mut all.hybrids, json);
        }
        all.left_out = left_out;
        let text = serde_json::to_vec(&all).map_err(|e| e.to_string())?;
        all.digest = format!("{:x}", Sha256::digest(text));
        Ok(all)
    }

    /// Make the definitions in `data_dir` these. What cannot be written is left out, with why; whether
    /// something was.
    pub(super) fn write(&mut self, data_dir: &Path) -> Result<bool, String> {
        let mut failed = false;
        for name in names(&catalog::definitions_dir(data_dir))? {
            if !self.virtuals.contains_key(&name) {
                catalog::remove(data_dir, &name).map_err(|e| e.to_string())?;
            }
        }
        for name in names(&hybrid::definitions_dir(data_dir))? {
            if !self.hybrids.contains_key(&name) {
                hybrid::remove(data_dir, &name).map_err(|e| e.to_string())?;
            }
        }
        for (name, text) in &self.virtuals {
            if catalog::read_raw(data_dir, name).is_ok_and(|now| same(&now, text)) {
                continue;
            }
            let written = mapping::VirtualMapping::from_json(text)
                .and_then(|mapping| catalog::replace(data_dir, name, &mapping));
            if written.is_err() {
                let why = "it could not be written on the standby";
                self.left_out.insert(name.clone(), why.into());
                failed = true;
            }
        }
        for (name, text) in &self.hybrids {
            let now = hybrid::load(data_dir, name).ok().flatten();
            let new = hybrid::HybridDefinition::from_json(text);
            if new.as_ref().ok() == now.as_ref() && now.is_some() {
                continue;
            }
            if new
                .and_then(|new| hybrid::save(data_dir, name, &new))
                .is_err()
            {
                let why = "it could not be written on the standby";
                self.left_out.insert(name.clone(), why.into());
                failed = true;
            }
        }
        Ok(failed)
    }
}

fn same(a: &str, b: &str) -> bool {
    let value = |text| serde_json::from_str::<serde_json::Value>(text).ok();
    value(a).is_some_and(|a| Some(a) == value(b))
}

/// SHA-256 of the access policy file, which holds no token; empty without one.
pub(super) fn policy_digest(path: Option<&Path>) -> Result<String, String> {
    let Some(path) = path else {
        return Ok(String::new());
    };
    let text = std::fs::read(path).map_err(|e| format!("cannot read the access policy: {e}"))?;
    Ok(format!("{:x}", Sha256::digest(text)))
}
