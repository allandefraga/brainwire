//! Errors of the virtual-graph path and their Bolt status codes.
use brainwire_cypher::ExecError;

#[derive(Debug, thiserror::Error)]
pub enum VirtualError {
    #[error("unsupported on a virtual graph: {construct}")]
    Unsupported { construct: String },
    #[error("syntax error: {0}")]
    Syntax(String),
    #[error("semantic error: {0}")]
    Semantic(String),
    #[error("mapping error: {0}")]
    Mapping(String),
    #[error("virtual graphs are read-only")]
    ReadOnly,
    #[error("source error: {0}")]
    Source(String),
    #[error(transparent)]
    Memory(ExecError),
    #[error("query execution deadline exceeded")]
    TimedOut,
    #[error("query cancelled")]
    Cancelled,
    #[error("ACL recheck failed")]
    AclRecheck,
}

impl VirtualError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Unsupported { .. } | Self::ReadOnly => "Neo.ClientError.Statement.NotSupported",
            Self::Syntax(_) => "Neo.ClientError.Statement.SyntaxError",
            Self::Semantic(_) => "Neo.ClientError.Statement.SemanticError",
            Self::Mapping(_) | Self::Source(_) => "Neo.TransientError.General.DatabaseUnavailable",
            Self::TimedOut => "Neo.ClientError.Statement.ExecutionTimedOut",
            Self::Cancelled => "Neo.TransientError.Transaction.Terminated",
            Self::AclRecheck => "Neo.DatabaseError.General.UnknownError",
            // Same code as `brainwire_bolt::session::MEMORY_REFUSED`.
            Self::Memory(_) => "Neo.TransientError.General.MemoryPressure",
        }
    }
}
