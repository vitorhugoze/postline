//! postline: an original, dependency-free messaging system.
//!
//! The library is organized in layers:
//!
//! - Storage: [`record`] defines the on-disk message format, [`segment`]
//!   manages one append-only file, [`partition_log`] chains segments into
//!   a partition log with retention and compaction support.
//! - Core: [`broker`] owns topics, partitions, consumer groups and the
//!   delivery tracker, and answers protocol commands.
//! - Wire: [`codec`] frames messages on TCP connections, [`protocol`]
//!   defines the text command language carried inside frames,
//!   [`server`] accepts connections, [`client`] is the client library.
//! - Support: [`config`], [`metrics`], [`routing`], [`retention`],
//!   [`delivery`], [`group`], [`crc`], [`error`], [`timeutil`].
//!
//! Everything is built on the standard library only.

pub mod broker;
pub mod cli;
pub mod client;
pub mod codec;
pub mod config;
pub mod crc;
pub mod delivery;
pub mod error;
pub mod group;
pub mod metrics;
pub mod partition_log;
pub mod protocol;
pub mod record;
pub mod retention;
pub mod routing;
pub mod segment;
pub mod server;
pub mod timeutil;
pub mod topic;

pub use broker::{Broker, BrokerStats, ProduceResult, TopicDescription};
pub use client::{Client, Consumer, Producer};
pub use config::BrokerConfig;
pub use error::{PostlineError, Result};
pub use record::{Header, MessageRecord};

/// Library version string, kept in step with the package version.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Default TCP address used by the server and the command line tools.
pub const DEFAULT_ADDR: &str = "127.0.0.1:7373";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_present() {
        assert!(!VERSION.is_empty());
        assert!(VERSION.chars().next().unwrap().is_ascii_digit());
    }

    #[test]
    fn default_addr_has_port() {
        assert!(DEFAULT_ADDR.contains(':'));
        assert!(DEFAULT_ADDR.ends_with(":7373"));
    }
}
