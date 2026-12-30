//! Single-exchange-at-a-time HTTP/1 over a duplex nitori receiver.
//!
//! Heads and finished messages are flushed. When HTTP persistence ends,
//! the owner must close the transport. [ClientConnection::into_parts] and
//! [ServerConnection::into_parts] abandon HTTP in any phase and return the
//! transport (for example to send TLS `close_notify`) and all buffered unread
//! bytes in [DetachedIo]. Consumed decoder input is not recoverable.
//!
//! [ClientConnection::into_upgraded] and [ServerConnection::into_upgraded]
//! require a completed protocol switch and no interrupted send. They yield
//! an [UpgradedIo] that reads the buffered prefix first. Both forms of
//! handoff consume the connection after outstanding borrows have ended.
//!
//! Reads retain their decoder across cancellation. A cancelled send can
//! be retried only before its first accepted octet. After partial output
//! or an interrupted flush, subsequent operations report [StateError::Interrupted].
//! Pass a pinned pointer as the receiver for a non-Unpin transport.
#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

extern crate alloc;

pub mod body;
pub mod client;
mod io;
mod policy;
pub mod server;

pub use client::ClientConnection;
pub use io::{DetachedIo, UpgradedIo, WriteError};
pub use policy::PolicyError;
pub use server::{ServerConfig, ServerConnection};

use kyouko_wire::head::HeadDecodeError;
use snafu::Snafu;

/// An operation cannot run in the current protocol phase.
#[derive(Debug, Snafu)]
pub enum StateError {
    /// The connection is busy, finished or awaiting a different operation.
    #[snafu(display("operation outside its HTTP phase"))]
    WrongPhase,
    /// A previous send stopped after committing output. Discard the stream.
    #[snafu(display("send interrupted after {accepted} octets"))]
    Interrupted {
        /// Wire bytes accepted during that operation, including framing.
        accepted: usize,
    },
}

/// Reasons for failing to receive one head.
#[derive(Debug, Snafu)]
pub enum ReadHeadError<E> {
    /// Local sequencing failure.
    #[snafu(transparent)]
    State {
        /// Invalid operation.
        source: StateError,
    },
    /// Transport failure.
    #[snafu(display("reading HTTP head failed"))]
    Read {
        /// Receiver failure.
        source: E,
        /// Whether a prefix of this head was decoded.
        started: bool,
    },
    /// The response never started.
    #[snafu(display("EOF before response"))]
    MissingResponse,
    /// EOF inside a head.
    #[snafu(display("truncated HTTP head"))]
    Truncated,
    /// Malformed peer message.
    #[snafu(display("rejected HTTP head"))]
    Wire {
        /// Wire diagnostic.
        source: HeadDecodeError,
    },
    /// Invalid connection options or protocol negotiation.
    #[snafu(transparent)]
    Policy {
        /// Violated rule.
        source: PolicyError,
    },
}
