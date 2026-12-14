//! Error types shared across the postline library.
//!
//! Every fallible public operation returns [`Result<T>`], which is an
//! alias for `std::result::Result<T, PostlineError>`. The variants are
//! deliberately coarse: callers usually only need to distinguish a bad
//! request from a missing topic, a storage failure, or a network
//! failure.

use std::fmt;

/// Convenience alias used throughout the library.
pub type Result<T> = std::result::Result<T, PostlineError>;

/// The single error type returned by postline operations.
#[derive(Debug)]
pub enum PostlineError {
    /// The request itself was malformed or failed validation.
    InvalidRequest(String),
    /// A topic with the given name does not exist.
    TopicNotFound(String),
    /// A topic with the given name already exists.
    TopicAlreadyExists(String),
    /// The requested partition index is outside the topic.
    PartitionOutOfRange {
        /// Topic that was addressed.
        topic: String,
        /// Partition index that was requested.
        partition: u32,
        /// Number of partitions the topic actually has.
        partitions: u32,
    },
    /// The requested offset is outside the retained range.
    OffsetOutOfRange {
        /// Topic that was addressed.
        topic: String,
        /// Partition that was addressed.
        partition: u32,
        /// Offset that was requested.
        offset: u64,
        /// Smallest offset still retained.
        earliest: u64,
        /// Offset the next produced record will receive.
        next: u64,
    },
    /// A consumer group with the given id does not exist.
    GroupNotFound(String),
    /// A message exceeded the configured size limit.
    MessageTooLarge {
        /// Size of the rejected message in bytes.
        size: usize,
        /// Configured limit in bytes.
        limit: usize,
    },
    /// Configuration was invalid.
    Config(String),
    /// The wire protocol was violated by the peer.
    Protocol(String),
    /// A storage operation failed.
    Storage(std::io::Error),
    /// A network operation failed.
    Network(std::io::Error),
}

impl PostlineError {
    /// Build an [`PostlineError::InvalidRequest`] from anything printable.
    pub fn invalid(message: impl Into<String>) -> Self {
        PostlineError::InvalidRequest(message.into())
    }

    /// Build an [`PostlineError::Protocol`] error.
    pub fn protocol(message: impl Into<String>) -> Self {
        PostlineError::Protocol(message.into())
    }

    /// Build an [`PostlineError::Config`] error.
    pub fn config(message: impl Into<String>) -> Self {
        PostlineError::Config(message.into())
    }

    /// Short machine-readable category name, used in protocol replies.
    pub fn category(&self) -> &'static str {
        match self {
            PostlineError::InvalidRequest(_) => "invalid_request",
            PostlineError::TopicNotFound(_) => "topic_not_found",
            PostlineError::TopicAlreadyExists(_) => "topic_already_exists",
            PostlineError::PartitionOutOfRange { .. } => "partition_out_of_range",
            PostlineError::OffsetOutOfRange { .. } => "offset_out_of_range",
            PostlineError::GroupNotFound(_) => "group_not_found",
            PostlineError::MessageTooLarge { .. } => "message_too_large",
            PostlineError::Config(_) => "config",
            PostlineError::Protocol(_) => "protocol",
            PostlineError::Storage(_) => "storage",
            PostlineError::Network(_) => "network",
        }
    }

    /// Whether retrying the same operation could plausibly succeed.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            PostlineError::Storage(_) | PostlineError::Network(_)
        )
    }
}

impl fmt::Display for PostlineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PostlineError::InvalidRequest(message) => {
                write!(f, "invalid request: {message}")
            }
            PostlineError::TopicNotFound(name) => {
                write!(f, "topic not found: {name}")
            }
            PostlineError::TopicAlreadyExists(name) => {
                write!(f, "topic already exists: {name}")
            }
            PostlineError::PartitionOutOfRange {
                topic,
                partition,
                partitions,
            } => write!(
                f,
                "partition {partition} out of range for topic {topic} with {partitions} partitions"
            ),
            PostlineError::OffsetOutOfRange {
                topic,
                partition,
                offset,
                earliest,
                next,
            } => write!(
                f,
                "offset {offset} out of range for {topic}[{partition}] (retained {earliest}..{next})"
            ),
            PostlineError::GroupNotFound(id) => {
                write!(f, "consumer group not found: {id}")
            }
            PostlineError::MessageTooLarge { size, limit } => {
                write!(f, "message of {size} bytes exceeds limit of {limit} bytes")
            }
            PostlineError::Config(message) => write!(f, "configuration error: {message}"),
            PostlineError::Protocol(message) => write!(f, "protocol error: {message}"),
            PostlineError::Storage(err) => write!(f, "storage error: {err}"),
            PostlineError::Network(err) => write!(f, "network error: {err}"),
        }
    }
}

impl std::error::Error for PostlineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            PostlineError::Storage(err) | PostlineError::Network(err) => Some(err),
            _ => None,
        }
    }
}

impl From<std::io::Error> for PostlineError {
    fn from(err: std::io::Error) -> Self {
        PostlineError::Storage(err)
    }
}

impl From<crate::codec::CodecError> for PostlineError {
    fn from(err: crate::codec::CodecError) -> Self {
        PostlineError::Protocol(err.to_string())
    }
}

impl From<crate::record::RecordError> for PostlineError {
    fn from(err: crate::record::RecordError) -> Self {
        PostlineError::Protocol(err.to_string())
    }
}

impl From<crate::config::ConfigError> for PostlineError {
    fn from(err: crate::config::ConfigError) -> Self {
        PostlineError::Config(err.to_string())
    }
}

impl From<crate::routing::RoutingError> for PostlineError {
    fn from(err: crate::routing::RoutingError) -> Self {
        PostlineError::InvalidRequest(err.to_string())
    }
}

impl From<crate::routing::TopicNameError> for PostlineError {
    fn from(err: crate::routing::TopicNameError) -> Self {
        PostlineError::InvalidRequest(err.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn categories_are_stable() {
        assert_eq!(PostlineError::invalid("x").category(), "invalid_request");
        assert_eq!(
            PostlineError::TopicNotFound("orders".into()).category(),
            "topic_not_found"
        );
        assert_eq!(
            PostlineError::MessageTooLarge {
                size: 10,
                limit: 5
            }
            .category(),
            "message_too_large"
        );
    }

    #[test]
    fn display_mentions_details() {
        let err = PostlineError::OffsetOutOfRange {
            topic: "orders".into(),
            partition: 2,
            offset: 99,
            earliest: 10,
            next: 50,
        };
        let text = err.to_string();
        assert!(text.contains("orders"));
        assert!(text.contains("99"));
        assert!(text.contains("10..50"));
    }

    #[test]
    fn retryable_only_for_io() {
        assert!(!PostlineError::invalid("nope").is_retryable());
        let io_err = std::io::Error::new(std::io::ErrorKind::Interrupted, "again");
        assert!(PostlineError::Storage(io_err).is_retryable());
    }

    #[test]
    fn io_converts_to_storage() {
        let err: PostlineError =
            std::io::Error::new(std::io::ErrorKind::NotFound, "gone").into();
        assert_eq!(err.category(), "storage");
    }
}
