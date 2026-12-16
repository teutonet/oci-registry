use arcerror::ArcError;

use crate::api::stream::DigestMismatchError;

#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
	#[error("I/O error: {0}")]
	Io(ArcError<std::io::Error>),
	#[error("S3 error: {0}")]
	ObjectStore(ArcError<object_store::Error>),
	#[error("Invalid object name: {0}")]
	ObjectName(ArcError<object_store::path::Error>),
	#[error("Object too old: {0}")]
	ObjectTooOld(humantime::Duration),
	#[error("Error reading from upstream: {0}")]
	Upstream(ArcError<crate::registry::Error>),
	#[error("Error reading from upstream: {0}")]
	UpstreamBody(ArcError<reqwest::Error>),
	#[error("{0}")]
	DataCorrupt(#[from] DigestMismatchError)
}

impl From<std::io::Error> for Error {
	#[inline]
	fn from(inner: std::io::Error) -> Self {
		Self::Io(ArcError::from(inner))
	}
}

impl From<object_store::Error> for Error {
	#[inline]
	fn from(inner: object_store::Error) -> Self {
		Self::ObjectStore(ArcError::from(inner))
	}
}

impl From<object_store::path::Error> for Error {
	#[inline]
	fn from(inner: object_store::path::Error) -> Self {
		Self::ObjectName(ArcError::from(inner))
	}
}

impl From<crate::registry::Error> for Error {
	#[inline]
	fn from(inner: crate::registry::Error) -> Self {
		Self::Upstream(ArcError::from(inner))
	}
}

impl From<reqwest::Error> for Error {
	#[inline]
	fn from(inner: reqwest::Error) -> Self {
		Self::UpstreamBody(ArcError::from(inner))
	}
}
