//! Errors of the virtual-graph path and their Bolt status codes.
use brainwire_cypher::ExecError;

#[derive(Debug, thiserror::Error)]
pub enum VirtualError {
    #[error(
        "unsupported on a virtual graph: {construct}; {}",
        crate::translate::hint(construct)
    )]
    Unsupported { construct: String },
    #[error("syntax error: {0}")]
    Syntax(String),
    #[error("semantic error: {0}")]
    Semantic(String),
    /// A value the source cannot convert (DuckDB `Conversion Error`).
    #[error("type error: {0}")]
    TypeMismatch(String),
    /// Overflow or another arithmetic failure in the source (`Out of Range Error`).
    #[error("arithmetic error: {0}")]
    Arithmetic(String),
    #[error("mapping error: {0}")]
    Mapping(String),
    #[error("virtual graphs are read-only")]
    ReadOnly,
    #[error("full-text indexes are not available on virtual graphs")]
    FulltextUnavailable,
    #[error("vector indexes are not available on virtual graphs")]
    VectorUnavailable,
    #[error("source error: {0}")]
    Source(String),
    #[error(transparent)]
    Memory(ExecError),
    /// The source's own memory limit (`server.virtual_duckdb_memory_mib`); DuckDB spills nothing.
    #[error(
        "virtual graph source out of memory (server.virtual_duckdb_memory_mib); \
         narrow the query, run large aggregates as SQL on the source, or raise the limit: {0}"
    )]
    SourceMemory(String),
    /// A catalog inspection refused or failed in the stored executor, with the stored code.
    #[error("{0}")]
    Procedure(ExecError),
    #[error("query execution deadline exceeded")]
    TimedOut,
    #[error("query cancelled")]
    Cancelled,
    #[error("ACL recheck failed")]
    AclRecheck,
    /// A warehouse source refused the read: too many rows, bad credentials, an unreadable type.
    #[error("warehouse: {0}")]
    Warehouse(String),
    /// A warehouse scan over the row cap or the byte limit. A restricted reader gets
    /// [`RESULT_TOO_LARGE`] instead: the detail would tell how many rows it cannot see.
    #[error("warehouse: {0}")]
    TooLarge(String),
}

/// What a restricted reader learns of a scan over the row cap or the byte limit.
pub use brainwire_cypher::RESULT_TOO_LARGE;

/// Lets callers that report errors as text pass their own errors through a streaming callback.
impl From<VirtualError> for String {
    fn from(e: VirtualError) -> Self {
        e.to_string()
    }
}

impl VirtualError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unsupported { .. }
            | Self::ReadOnly
            | Self::FulltextUnavailable
            | Self::VectorUnavailable => "Neo.ClientError.Statement.NotSupported",
            Self::Syntax(_) => "Neo.ClientError.Statement.SyntaxError",
            Self::Semantic(_) => "Neo.ClientError.Statement.SyntaxError",
            Self::TypeMismatch(_) => "Neo.ClientError.Statement.TypeError",
            Self::Arithmetic(_) => "Neo.ClientError.Statement.ArithmeticError",
            // A bad mapping or missing extension fails the same way every time: drivers retry
            // transient codes, so this one must be a client error.
            Self::Mapping(_) | Self::Warehouse(_) | Self::TooLarge(_) => {
                "Neo.ClientError.Statement.ArgumentError"
            }
            Self::Source(_) => "Neo.TransientError.General.DatabaseUnavailable",
            Self::Procedure(e) => match e {
                ExecError::Syntax(_) | ExecError::Unsupported(_) => {
                    "Neo.ClientError.Statement.SyntaxError"
                }
                ExecError::Forbidden(_) => "Neo.ClientError.Security.Forbidden",
                ExecError::Statement { code, .. } | ExecError::External { code, .. } => code,
                ExecError::Semantic(_) => "Neo.ClientError.Statement.SemanticError",
                ExecError::ParameterMissing(_) => "Neo.ClientError.Statement.ParameterMissing",
                _ => "Neo.DatabaseError.General.UnknownError",
            },
            Self::TimedOut => "Neo.ClientError.Statement.ExecutionTimedOut",
            Self::Cancelled => "Neo.TransientError.Transaction.Terminated",
            Self::AclRecheck => "Neo.DatabaseError.General.UnknownError",
            // Same code as `brainwire_bolt::session::MEMORY_REFUSED`.
            Self::Memory(_) | Self::SourceMemory(_) => "Neo.TransientError.General.MemoryPressure",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mapping_error_is_a_client_error_and_a_source_error_stays_transient() {
        assert_eq!(
            VirtualError::Mapping("bad".into()).code(),
            "Neo.ClientError.Statement.ArgumentError"
        );
        assert_eq!(
            VirtualError::Source("down".into()).code(),
            "Neo.TransientError.General.DatabaseUnavailable"
        );
    }
}
