//! Payload shared by every [`crate::Error`] variant.

use std::{fmt, panic::Location, sync::Arc};

/// Whether a failed operation is worth retrying.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorStatus {
    /// May resolve on retry (e.g. transient I/O timeout or interruption).
    Temporary,
    /// Cannot be resolved by retrying (e.g. invalid configuration or syntax error).
    Permanent,
}

impl fmt::Display for ErrorStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Temporary => write!(f, "temporary"),
            Self::Permanent => write!(f, "permanent"),
        }
    }
}

/// Message, retryability, source error, and call site that produced an error.
#[derive(Clone, Debug)]
pub struct ErrorStruct {
    /// Human-readable error message.
    pub message: String,
    /// Retryability classification.
    pub status: ErrorStatus,
    /// Underlying cause wrapped in `Arc` so [`crate::Error`] remains `Clone`.
    pub source: Option<Arc<anyhow::Error>>,
    /// Source file, line, and column where the error was constructed.
    pub location: Option<String>,
}

impl fmt::Display for ErrorStruct {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.status)?;
        if let Some(location) = &self.location {
            write!(f, " at {location}")?;
        }
        if let Some(source) = &self.source {
            write!(f, ", caused by: {source}")?;
        }
        Ok(())
    }
}

impl ErrorStruct {
    /// Construct a new error payload, capturing the caller's source location.
    #[must_use]
    #[track_caller]
    pub fn new(message: impl Into<String>, status: ErrorStatus) -> Self {
        let location = Location::caller();
        Self {
            message: message.into(),
            status,
            source: None,
            location: Some(format!(
                "{}:{}:{}",
                location.file(),
                location.line(),
                location.column()
            )),
        }
    }

    /// Attach an underlying cause.
    ///
    /// # Panics
    ///
    /// Panics if a source error has already been set.
    #[must_use]
    pub fn with_source(mut self, source: impl Into<anyhow::Error>) -> Self {
        assert!(self.source.is_none(), "the source error has been set");
        self.source = Some(Arc::new(source.into()));
        self
    }

    /// Return the underlying cause, for downcasting to a concrete error type.
    #[must_use]
    pub fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_ref().map(|source| source.as_ref().as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_includes_status_and_location() {
        let error = ErrorStruct::new("boom", ErrorStatus::Permanent);

        let rendered = error.to_string();
        assert!(rendered.starts_with("boom (permanent) at "));
        assert!(rendered.contains("error_struct.rs"));
    }

    #[test]
    fn display_includes_source() {
        let error = ErrorStruct::new("boom", ErrorStatus::Temporary)
            .with_source(std::io::Error::other("disk on fire"));

        assert!(error.to_string().contains("caused by: disk on fire"));
    }

    #[test]
    fn source_downcasts_to_the_original_error() {
        let error = ErrorStruct::new("boom", ErrorStatus::Permanent)
            .with_source(std::io::Error::new(std::io::ErrorKind::NotFound, "gone"));

        let source = error.source().expect("source should be set");
        let io_error = source
            .downcast_ref::<std::io::Error>()
            .expect("source should be an io error");
        assert_eq!(io_error.kind(), std::io::ErrorKind::NotFound);
    }

    #[test]
    #[should_panic(expected = "the source error has been set")]
    fn setting_the_source_twice_panics() {
        let _ = ErrorStruct::new("boom", ErrorStatus::Permanent)
            .with_source(std::io::Error::other("first"))
            .with_source(std::io::Error::other("second"));
    }
}
