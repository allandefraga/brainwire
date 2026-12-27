//! Deterministic per-store apply used by the optional quorum server.
//!
//! Trusted concrete CF mutations include all graph/index/identity/ACL/cursor bytes;
//! this module does not capture ordinary commits, decode graph semantics, run Raft,
//! acknowledge a quorum or atomically update a
//! server's graph registry. Apply-only stores must not perform independent writes.
//! Bounds constrain canonical entry bytes, not aggregate process memory.

use brainwire_core::schema::GraphMapping;
use sha2::{Digest, Sha256};

use crate::db::{Database, StoreError, COMMIT_SEQUENCE_KEY};
use crate::graph::{GraphError, CATALOG_KEY};
use crate::txn::{Cf, Txn, TxnError};

const MAGIC: &[u8] = b"BWAP";
const LEDGER_PREFIX: &[u8] = b"replicated-apply/";
const LEDGER_KEY: &[u8] = b"replicated-apply/v1";
const VERSION: u8 = 1;
/// Version 1 with rows that hold a date, a time or a duration.
const TEMPORAL_VERSION: u8 = 2;
const FAMILIES: [Cf; 11] = [
    Cf::Meta,
    Cf::Node,
    Cf::Pk,
    Cf::Out,
    Cf::In,
    Cf::Lbl,
    Cf::Idx,
    Cf::Ident,
    Cf::Event,
    Cf::Acl,
    Cf::Note,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mutation {
    pub cf: String,
    pub key: Vec<u8>,
    /// None deletes; Some(empty) stores an empty value.
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    pub version: u8,
    pub index: u64,
    pub mutations: Vec<Mutation>,
}

#[derive(Debug, Clone, Copy)]
pub struct ApplyLimits {
    pub max_entries: usize,
    pub max_bytes: usize,
    pub max_key_bytes: usize,
    pub max_value_bytes: usize,
}

impl Default for ApplyLimits {
    fn default() -> Self {
        Self {
            max_entries: 100_000,
            max_bytes: 64 << 20,
            max_key_bytes: 64 << 10,
            max_value_bytes: 16 << 20,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    #[error("unsupported deterministic batch version {0}")]
    UnsupportedVersion(u8),
    #[error("invalid deterministic batch: {0}")]
    Invalid(&'static str),
    #[error("deterministic batch exceeds {0}")]
    Bounds(&'static str),
    #[error("unknown column family {0}")]
    UnknownColumnFamily(String),
    #[error("duplicate column-family/key mutation")]
    DuplicateMutation,
    #[error("mutation targets reserved apply/commit metadata")]
    ReservedMetadata,
    #[error("invalid durable applied ledger")]
    InvalidLedger,
    #[error("log index gap: expected {expected}, received {received}")]
    Gap { expected: u64, received: u64 },
    #[error("older entry rejected: applied {applied}, received {received}")]
    Older { applied: u64, received: u64 },
    #[error("divergent duplicate at index {0}")]
    Divergent(u64),
    /// Of an ontology, by its content: every replica says the same.
    #[error("{0}")]
    Refused(String),
    #[error("{0}")]
    NotRecorded(String),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Transaction(#[from] TxnError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppliedState {
    pub index: u64,
    pub digest: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ApplyReceipt {
    pub state: AppliedState,
    pub already_applied: bool,
    /// Local durable store sequence; independent of the entry index.
    pub commit_sequence: Option<u64>,
}

fn family(name: &str) -> Result<Cf, ApplyError> {
    if name.len() > 5 {
        return Err(ApplyError::Invalid("column family name exceeds 5 bytes"));
    }
    FAMILIES
        .into_iter()
        .find(|cf| cf.name() == name)
        .ok_or_else(|| ApplyError::UnknownColumnFamily(name.into()))
}

type PreparedMutations<'a> = Vec<(&'a Mutation, Cf)>;

impl Batch {
    fn prepare(&self, limits: ApplyLimits) -> Result<(PreparedMutations<'_>, usize), ApplyError> {
        if !(VERSION..=TEMPORAL_VERSION).contains(&self.version) {
            return Err(ApplyError::UnsupportedVersion(self.version));
        }
        if self.index == 0 || self.index == u64::MAX {
            return Err(ApplyError::Invalid("index must be 1..u64::MAX-1"));
        }
        if [
            limits.max_entries,
            limits.max_bytes,
            limits.max_key_bytes,
            limits.max_value_bytes,
        ]
        .contains(&0)
        {
            return Err(ApplyError::Invalid("limits must be positive"));
        }
        if self.mutations.len() > limits.max_entries || self.mutations.len() > u32::MAX as usize {
            return Err(ApplyError::Bounds("max_entries"));
        }
        let mut size = 17usize;
        let mut entries = Vec::with_capacity(self.mutations.len());
        for mutation in &self.mutations {
            let cf = family(&mutation.cf)?;
            if mutation.key.is_empty() {
                return Err(ApplyError::Invalid("empty key"));
            }
            if mutation.key.len() > limits.max_key_bytes || mutation.key.len() > u32::MAX as usize {
                return Err(ApplyError::Bounds("max_key_bytes"));
            }
            if mutation
                .value
                .as_ref()
                .is_some_and(|v| v.len() > limits.max_value_bytes || v.len() > u32::MAX as usize)
            {
                return Err(ApplyError::Bounds("max_value_bytes"));
            }
            if cf == Cf::Meta
                && (mutation.key.starts_with(LEDGER_PREFIX)
                    || mutation.key == COMMIT_SEQUENCE_KEY
                    || mutation.key.starts_with(crate::counts::PREFIX)
                    || crate::fulltext::is_stats_key(cf, &mutation.key))
            {
                return Err(ApplyError::ReservedMetadata);
            }
            // Cluster graphs refuse full-text (`cluster/application.rs`); a
            // batch carrying its keys did not come from a cluster writer.
            if crate::fulltext::is_fulltext_key(cf, &mutation.key)
                || crate::fulltext::is_fulltext_meta(cf, &mutation.key)
            {
                return Err(ApplyError::Invalid(
                    "full-text indexes require standalone storage",
                ));
            }
            if crate::vector::is_vector_meta(cf, &mutation.key) {
                return Err(ApplyError::Invalid(
                    "vector indexes require standalone storage",
                ));
            }
            let overhead =
                1 + mutation.cf.len() + 4 + 1 + mutation.value.as_ref().map_or(0, |v| 4 + v.len());
            size = size
                .checked_add(overhead)
                .and_then(|n| n.checked_add(mutation.key.len()))
                .ok_or(ApplyError::Bounds("max_bytes"))?;
            if size > limits.max_bytes {
                return Err(ApplyError::Bounds("max_bytes"));
            }
            entries.push((mutation, cf));
        }
        if size > limits.max_bytes {
            return Err(ApplyError::Bounds("max_bytes"));
        }
        entries.sort_unstable_by(|a, b| (&a.0.cf, &a.0.key).cmp(&(&b.0.cf, &b.0.key)));
        if entries
            .windows(2)
            .any(|pair| pair[0].0.cf == pair[1].0.cf && pair[0].0.key == pair[1].0.key)
        {
            return Err(ApplyError::DuplicateMutation);
        }
        if let Some(value) = entries.iter().find_map(|(mutation, cf)| {
            if *cf == Cf::Meta && mutation.key == CATALOG_KEY {
                mutation.value.as_deref()
            } else {
                None
            }
        }) {
            let catalog: brainwire_core::schema::Catalog = serde_json::from_slice(value)
                .map_err(|_| ApplyError::Invalid("invalid graph catalog"))?;
            if catalog.has_property_types() {
                return Err(ApplyError::Invalid(
                    "typed properties require standalone storage",
                ));
            }
            if catalog.node_types.iter().any(|ty| !ty.fulltext.is_empty()) {
                return Err(ApplyError::Invalid(
                    "full-text indexes require standalone storage",
                ));
            }
            if catalog.node_types.iter().any(|ty| !ty.vector.is_empty()) {
                return Err(ApplyError::Invalid(
                    "vector indexes require standalone storage",
                ));
            }
        }
        Ok((entries, size))
    }

    fn encode(&self, entries: &[(&Mutation, Cf)], mut write: impl FnMut(&[u8])) {
        write(MAGIC);
        write(&[self.version]);
        write(&self.index.to_be_bytes());
        write(&(entries.len() as u32).to_be_bytes());
        for (mutation, _) in entries {
            write(&[mutation.cf.len() as u8]);
            write(mutation.cf.as_bytes());
            write(&(mutation.key.len() as u32).to_be_bytes());
            write(&mutation.key);
            match &mutation.value {
                None => write(&[0]),
                Some(value) => {
                    write(&[1]);
                    write(&(value.len() as u32).to_be_bytes());
                    write(value);
                }
            }
        }
    }

    pub(crate) fn validate(&self, limits: ApplyLimits) -> Result<(), ApplyError> {
        self.prepare(limits).map(|_| ())
    }

    pub fn canonical_bytes(&self, limits: ApplyLimits) -> Result<Vec<u8>, ApplyError> {
        let (entries, size) = self.prepare(limits)?;
        let mut result = Vec::with_capacity(size);
        self.encode(&entries, |bytes| result.extend_from_slice(bytes));
        Ok(result)
    }

    pub fn digest(&self, limits: ApplyLimits) -> Result<[u8; 32], ApplyError> {
        let (entries, _) = self.prepare(limits)?;
        let mut hash = Sha256::new();
        self.encode(&entries, |bytes| hash.update(bytes));
        Ok(hash.finalize().into())
    }

    /// Decode only the canonical ordering; announcements are checked before copying.
    pub fn from_canonical_bytes(bytes: &[u8], limits: ApplyLimits) -> Result<Self, ApplyError> {
        if [
            limits.max_entries,
            limits.max_bytes,
            limits.max_key_bytes,
            limits.max_value_bytes,
        ]
        .contains(&0)
        {
            return Err(ApplyError::Invalid("limits must be positive"));
        }
        if bytes.len() > limits.max_bytes {
            return Err(ApplyError::Bounds("max_bytes"));
        }
        let mut input = bytes;
        fn take<'a>(input: &mut &'a [u8], count: usize) -> Result<&'a [u8], ApplyError> {
            if input.len() < count {
                return Err(ApplyError::Invalid("truncated encoding"));
            }
            let (head, tail) = input.split_at(count);
            *input = tail;
            Ok(head)
        }
        fn length(input: &mut &[u8]) -> Result<usize, ApplyError> {
            Ok(u32::from_be_bytes(take(input, 4)?.try_into().unwrap()) as usize)
        }
        if take(&mut input, 4)? != MAGIC {
            return Err(ApplyError::Invalid("encoding magic"));
        }
        let version = take(&mut input, 1)?[0];
        if !(VERSION..=TEMPORAL_VERSION).contains(&version) {
            return Err(ApplyError::UnsupportedVersion(version));
        }
        let index = u64::from_be_bytes(take(&mut input, 8)?.try_into().unwrap());
        if index == 0 || index == u64::MAX {
            return Err(ApplyError::Invalid("index must be 1..u64::MAX-1"));
        }
        let count = length(&mut input)?;
        if count > limits.max_entries {
            return Err(ApplyError::Bounds("max_entries"));
        }
        if count > input.len() / 9 {
            return Err(ApplyError::Invalid("truncated entry announcements"));
        }
        let mut mutations: Vec<Mutation> = Vec::with_capacity(count);
        for _ in 0..count {
            let cf_len = take(&mut input, 1)?[0] as usize;
            let cf = std::str::from_utf8(take(&mut input, cf_len)?)
                .map_err(|_| ApplyError::Invalid("column family encoding"))?;
            family(cf)?;
            let key_len = length(&mut input)?;
            if key_len == 0 || key_len > limits.max_key_bytes {
                return Err(ApplyError::Bounds("max_key_bytes"));
            }
            let key = take(&mut input, key_len)?.to_vec();
            let value = match take(&mut input, 1)?[0] {
                0 => None,
                1 => {
                    let n = length(&mut input)?;
                    if n > limits.max_value_bytes {
                        return Err(ApplyError::Bounds("max_value_bytes"));
                    }
                    Some(take(&mut input, n)?.to_vec())
                }
                _ => return Err(ApplyError::Invalid("mutation operation")),
            };
            if mutations.last().is_some_and(|prior| {
                (prior.cf.as_str(), prior.key.as_slice()) >= (cf, key.as_slice())
            }) {
                return Err(ApplyError::Invalid("noncanonical entry order"));
            }
            mutations.push(Mutation {
                cf: cf.into(),
                key,
                value,
            });
        }
        if !input.is_empty() {
            return Err(ApplyError::Invalid("trailing encoding bytes"));
        }
        let batch = Self {
            version,
            index,
            mutations,
        };
        batch.prepare(limits)?;
        Ok(batch)
    }
}

fn ledger(bytes: &[u8]) -> Result<AppliedState, ApplyError> {
    if bytes.len() != 45 || &bytes[..4] != b"BWAL" || bytes[4] != VERSION {
        return Err(ApplyError::InvalidLedger);
    }
    let index = u64::from_be_bytes(bytes[5..13].try_into().unwrap());
    if index == 0 || index == u64::MAX {
        return Err(ApplyError::InvalidLedger);
    }
    Ok(AppliedState {
        index,
        digest: bytes[13..].try_into().unwrap(),
    })
}

fn put_ledger(transaction: &mut Txn<'_>, state: AppliedState) {
    let mut marker = Vec::with_capacity(45);
    marker.extend_from_slice(b"BWAL");
    marker.push(VERSION);
    marker.extend_from_slice(&state.index.to_be_bytes());
    marker.extend_from_slice(&state.digest);
    transaction.put(Cf::Meta, LEDGER_KEY.to_vec(), marker);
}

pub fn applied_state(database: &Database) -> Result<Option<AppliedState>, ApplyError> {
    database
        .begin()
        .get(Cf::Meta, LEDGER_KEY)?
        .as_deref()
        .map(ledger)
        .transpose()
}

/// Snapshot ledger read with a tracked dependency for transaction preparation.
pub fn applied_state_in(transaction: &mut Txn<'_>) -> Result<Option<AppliedState>, ApplyError> {
    transaction
        .get_for_update(Cf::Meta, LEDGER_KEY)?
        .as_deref()
        .map(ledger)
        .transpose()
}

/// Applies trusted materialized bytes and progress in one existing synchronous commit.
/// A conflict is returned to the caller; no hidden retry or quorum acknowledgement.
pub fn apply(
    database: &Database,
    batch: &Batch,
    limits: ApplyLimits,
) -> Result<ApplyReceipt, ApplyError> {
    if database.has_typed_property_format() {
        return Err(ApplyError::Invalid(
            "typed properties require standalone storage",
        ));
    }
    if database.has_relationship_index_format() {
        return Err(ApplyError::Invalid(
            "relationship indexes require standalone storage",
        ));
    }
    if database.has_vector_index_format() {
        return Err(ApplyError::Invalid(
            "vector indexes require standalone storage",
        ));
    }
    let (entries, _) = batch.prepare(limits)?;
    let mut hash = Sha256::new();
    batch.encode(&entries, |bytes| hash.update(bytes));
    let state = AppliedState {
        index: batch.index,
        digest: hash.finalize().into(),
    };
    let mut transaction = database.begin();
    let current = transaction
        .get_for_update(Cf::Meta, LEDGER_KEY)?
        .as_deref()
        .map(ledger)
        .transpose()?;
    if let Some(current) = current {
        if batch.index < current.index {
            return Err(ApplyError::Older {
                applied: current.index,
                received: batch.index,
            });
        }
        if batch.index == current.index {
            if state.digest != current.digest {
                return Err(ApplyError::Divergent(batch.index));
            }
            return Ok(ApplyReceipt {
                state,
                already_applied: true,
                commit_sequence: transaction.snapshot_commit_sequence(),
            });
        }
    }
    let expected = current.map_or(1, |state| state.index + 1);
    if batch.index != expected {
        return Err(ApplyError::Gap {
            expected,
            received: batch.index,
        });
    }
    for (mutation, cf) in entries {
        match &mutation.value {
            Some(value) => transaction.put(cf, mutation.key.clone(), value.clone()),
            None => transaction.delete(cf, mutation.key.clone()),
        }
    }
    put_ledger(&mut transaction, state);
    let sequence = transaction.commit()?;
    database.clear_id_cache_after_apply();
    Ok(ApplyReceipt {
        state,
        already_applied: false,
        commit_sequence: Some(sequence),
    })
}

fn stage_ontology(
    database: &Database,
    transaction: &mut Txn<'_>,
    mapping: &GraphMapping,
) -> Result<(), ApplyError> {
    database
        .stage_ontology(transaction, mapping, false)
        .map(|_| ())
        .map_err(|error| match error {
            GraphError::Store(StoreError::Catalog(why)) => ApplyError::Refused(why),
            GraphError::Store(error) => error.into(),
            GraphError::Txn(error) => error.into(),
            GraphError::IndexBackfillTooLarge => ApplyError::Refused(format!(
                "a new index of more than {} entries is built in the background, which a cluster \
                 graph cannot do yet",
                crate::graph::MAX_ATOMIC_BACKFILL_KEYS
            )),
            error => ApplyError::Refused(error.to_string()),
        })
}

/// Whether [`apply_ontology`] would take `mapping` now. Nothing is written.
pub fn check_ontology(database: &Database, mapping: &GraphMapping) -> Result<(), ApplyError> {
    stage_ontology(database, &mut database.begin(), mapping)
}

/// Changes the ontology as [`Database::apply_replica_ontology`] does, as the next revision and in
/// one commit with it. `digest` names the command: a repeated one is not applied again. `record`
/// is told the bytes of the next catalog before anything is written.
pub fn apply_ontology(
    database: &Database,
    mapping: &GraphMapping,
    digest: [u8; 32],
    record: impl FnOnce(&[u8]) -> Result<(), String>,
) -> Result<AppliedState, ApplyError> {
    let mut transaction = database.begin();
    let current = applied_state_in(&mut transaction)?;
    if let Some(applied) = current.filter(|state| state.digest == digest) {
        return Ok(applied);
    }
    stage_ontology(database, &mut transaction, mapping)?;
    let catalog = transaction.get(Cf::Meta, CATALOG_KEY)?.unwrap_or_default();
    record(&catalog).map_err(ApplyError::NotRecorded)?;
    let state = AppliedState {
        index: current.map_or(1, |state| state.index + 1),
        digest,
    };
    put_ledger(&mut transaction, state);
    transaction.commit()?;
    database.clear_id_cache_after_apply();
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::{Resources, StoreConfig, COLUMN_FAMILIES};

    #[test]
    fn a_batch_cannot_install_a_typed_catalog_in_an_ordinary_store() {
        use brainwire_core::schema::{Catalog, GraphMapping};

        let root = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        let db = Database::open(root.path(), &resources).unwrap();
        let mapping: GraphMapping = serde_json::from_str(
            r#"{"version":"1","nodes":[{"label":"Page","properties":["title"],"property_types":{"title":"string"}}]}"#,
        ).unwrap();
        let typed = serde_json::to_vec(&Catalog::apply(&mapping, None).unwrap()).unwrap();
        let batch = Batch {
            version: VERSION,
            index: 1,
            mutations: vec![Mutation {
                cf: "meta".into(),
                key: CATALOG_KEY.to_vec(),
                value: Some(typed),
            }],
        };
        let limits = ApplyLimits {
            max_bytes: 64,
            ..ApplyLimits::default()
        };
        assert!(matches!(
            apply(&db, &batch, limits),
            Err(ApplyError::Bounds("max_bytes"))
        ));
        assert!(matches!(
            apply(&db, &batch, ApplyLimits::default()),
            Err(ApplyError::Invalid(
                "typed properties require standalone storage"
            ))
        ));
        assert!(db.catalog().unwrap().is_none());
        assert!(applied_state(&db).unwrap().is_none());
    }
    #[test]
    fn an_index_too_large_for_one_commit_is_refused_and_nothing_changes() {
        let root = tempfile::tempdir().unwrap();
        let db = Database::open(root.path(), &Resources::new(StoreConfig::for_tests())).unwrap();
        let mapping = |indexed: &str| -> GraphMapping {
            serde_json::from_str(&format!(
                r#"{{"version":"1","nodes":[{{"label":"Page","properties":["title"],"indexed_fields":[{indexed}]}}]}}"#
            ))
            .unwrap()
        };
        let catalog = db.apply_replica_ontology(&mapping("")).unwrap();
        let mut txn = db.begin();
        for i in 0..=crate::graph::MAX_ATOMIC_BACKFILL_KEYS {
            let title = std::collections::BTreeMap::from([(
                "title".to_owned(),
                brainwire_core::value::Value::Int(i as i64),
            )]);
            crate::graph::merge_node(&mut txn, &catalog, "Page", &i.to_string(), &title).unwrap();
        }
        txn.commit().unwrap();
        let wider = mapping("\"title\"");
        let recorded = |_: &[u8]| panic!("recorded a change that is refused");
        for refused in [
            check_ontology(&db, &wider),
            apply_ontology(&db, &wider, [1; 32], recorded).map(|_| ()),
        ] {
            assert!(
                matches!(&refused, Err(ApplyError::Refused(why)) if why.contains("100000 entries")),
                "{refused:?}"
            );
        }
        assert_eq!(applied_state(&db).unwrap(), None);
        assert_eq!(db.catalog().unwrap(), Some(catalog));
    }
    #[test]
    fn actual_failed_commit_does_not_persist_data_or_ledger() {
        let directory = tempfile::tempdir().unwrap();
        let resources = Resources::new(StoreConfig::for_tests());
        drop(Database::open(directory.path(), &resources).unwrap());
        let families = COLUMN_FAMILIES
            .iter()
            .map(|name| rocksdb::ColumnFamilyDescriptor::new(*name, rocksdb::Options::default()));
        let raw = rocksdb::DB::open_cf_descriptors_read_only(
            &Database::read_only_options(),
            directory.path(),
            families,
            false,
        )
        .unwrap();
        let database = Database::for_test(raw, 1_000_000);
        let batch = Batch {
            version: 1,
            index: 1,
            mutations: vec![Mutation {
                cf: "note".into(),
                key: b"pending".to_vec(),
                value: Some(b"v".to_vec()),
            }],
        };
        assert!(matches!(
            apply(&database, &batch, ApplyLimits::default()),
            Err(ApplyError::Transaction(TxnError::Store(StoreError::Rocks(
                _
            ))))
        ));
        assert_eq!(applied_state(&database).unwrap(), None);
        assert_eq!(database.begin().get(Cf::Note, b"pending").unwrap(), None);
        assert_eq!(database.commit_sequence(), None);
    }
}
