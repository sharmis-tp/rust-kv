use std::{fmt, io, path::PathBuf};

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Everything that can go wrong when talking to the engine.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The operating system reported an I/O failure.
    Io(io::Error),
    /// Stored bytes failed a checksum or structural check.
    Corruption {
        /// File in which the damage was found.
        file: String,
        /// What was wrong.
        detail: String,
    },
    /// The caller passed something the engine cannot store.
    InvalidArgument(&'static str),
    /// Another process (or another `Db` in this one) has the directory open.
    Locked(PathBuf),
    /// An earlier write, flush or compaction failed, so writes are refused.
    ///
    /// Reads keep working. Reopen the database to recover. A write that
    /// returns this error may or may not be present after reopening.
    ReadOnly(String),
}

impl Error {
    pub(crate) fn corrupt(file: impl Into<String>, detail: impl Into<String>) -> Self {
        Error::Corruption {
            file: file.into(),
            detail: detail.into(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "i/o error: {e}"),
            Error::Corruption { file, detail } => write!(f, "corruption in {file}: {detail}"),
            Error::InvalidArgument(m) => write!(f, "invalid argument: {m}"),
            Error::Locked(p) => write!(f, "database {} is already open", p.display()),
            Error::ReadOnly(m) => write!(f, "database is read-only after a failure: {m}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}
