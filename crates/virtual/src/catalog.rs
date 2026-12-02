//! On-disk definitions of virtual graphs: one `<name>.json` per graph under `<data_dir>/.vgraphs`.
use crate::mapping::{MappingError, VirtualMapping};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

pub fn definitions_dir(data_dir: &Path) -> PathBuf {
    data_dir.join(".vgraphs")
}

/// Same rule as the stored-graph names (`brainwire-server`, `databases.rs` `valid_name`);
/// reimplemented because this crate must not depend on the server.
fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
}

fn io(e: std::io::Error) -> MappingError {
    MappingError(e.to_string())
}

fn path_of(data_dir: &Path, name: &str) -> Result<PathBuf, MappingError> {
    if !valid_name(name) {
        return Err(MappingError(format!(
            "graph name \"{name}\" must be 1-128 characters of [A-Za-z0-9_-]"
        )));
    }
    Ok(definitions_dir(data_dir).join(format!("{name}.json")))
}

/// Whether a virtual graph named `name` is defined (stored graphs must not take the name).
pub fn exists(data_dir: &Path, name: &str) -> bool {
    path_of(data_dir, name).is_ok_and(|p| p.is_file())
}

pub fn save(data_dir: &Path, name: &str, mapping: &VirtualMapping) -> Result<(), MappingError> {
    let target = path_of(data_dir, name)?;
    mapping.validate()?;
    let dir = definitions_dir(data_dir);
    fs::create_dir_all(&dir).map_err(io)?;
    let json = serde_json::to_vec_pretty(mapping).map_err(|e| MappingError(e.to_string()))?;
    let tmp = dir.join(format!(".{name}.tmp"));
    let mut open = fs::OpenOptions::new();
    open.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.mode(0o600);
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).map_err(io)?;
    }
    let mut f = open.open(&tmp).map_err(io)?;
    f.write_all(&json).map_err(io)?;
    f.sync_all().map_err(io)?;
    // A hard link fails if the target exists, so an existing definition is never replaced.
    let linked = fs::hard_link(&tmp, &target);
    let _ = fs::remove_file(&tmp);
    linked.map_err(|e| match e.kind() {
        std::io::ErrorKind::AlreadyExists => {
            MappingError(format!("virtual graph \"{name}\" already exists"))
        }
        _ => io(e),
    })?;
    fs::File::open(&dir).and_then(|d| d.sync_all()).map_err(io)
}

pub fn load_all(data_dir: &Path) -> Result<Vec<(String, VirtualMapping)>, MappingError> {
    let dir = definitions_dir(data_dir);
    let entries = match fs::read_dir(&dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(vec![]),
        Err(e) => return Err(io(e)),
    };
    let mut out = Vec::new();
    for entry in entries {
        let path = entry.map_err(io)?.path();
        let Some(name) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(".json"))
        else {
            continue;
        };
        if !valid_name(name) {
            continue;
        }
        let text = fs::read_to_string(&path).map_err(io)?;
        let mapping = VirtualMapping::from_json(&text)
            .map_err(|e| MappingError(format!("{}: {e}", path.display())))?;
        out.push((name.to_string(), mapping));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

pub fn remove(data_dir: &Path, name: &str) -> Result<(), MappingError> {
    let path = path_of(data_dir, name)?;
    fs::remove_file(&path).map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => {
            MappingError(format!("virtual graph \"{name}\" does not exist"))
        }
        _ => io(e),
    })
}
