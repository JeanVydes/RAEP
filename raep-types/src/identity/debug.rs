//! Redacted diagnostics for generic resource references.
use super::{ResourceKind, ResourceRef, SessionTarget};

impl<R> std::fmt::Debug for ResourceRef<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Server => formatter.write_str("Server"),
            Self::Session(id) => formatter.debug_tuple("Session").field(id).finish(),
            Self::Execution(id) => formatter.debug_tuple("Execution").field(id).finish(),
            Self::Domain(_) => formatter.write_str("Domain(<redacted>)"),
            Self::Extension(extension) => {
                formatter.debug_tuple("Extension").field(extension).finish()
            }
        }
    }
}

impl<K> std::fmt::Debug for ResourceKind<K> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Server => formatter.write_str("Server"),
            Self::Session => formatter.write_str("Session"),
            Self::Execution => formatter.write_str("Execution"),
            Self::Domain(_) => formatter.write_str("Domain(<redacted>)"),
            Self::Extension(name) => formatter.debug_tuple("Extension").field(name).finish(),
        }
    }
}

impl<T> std::fmt::Debug for SessionTarget<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Create(_) => formatter.write_str("Create(<domain target>)"),
            Self::ScopedCreate { .. } => formatter
                .write_str("ScopedCreate { target: <domain target>, evidence: <redacted> }"),
            Self::Existing(id) => formatter.debug_tuple("Existing").field(id).finish(),
        }
    }
}
