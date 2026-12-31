//! Single-exchange-at-a-time HTTP/1.1 and HTTP/1.0 client and server
//! connection state machines over a duplex `nitori_io` receiver.
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental API that may change
//! before stability. Requires nightly Rust. Also
//! re-exported as `kyouko::connection` from the
//! [`kyouko`](https://docs.rs/kyouko) umbrella crate.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code.
//!
//! # Key modules and types
//!
//! - [`client`] and [`ClientConnection`]: send requests (`send_request` /
//!   `send_head`), handle `Expect: 100-continue` (`continue_after_timeout`),
//!   read informational and final responses, and stream bodies.
//! - [`server`], [`ServerConnection`], and [`ServerConfig`]: accept requests
//!   (`read_request`), suggest rejection statuses (`rejection_status` /
//!   `reject`), send informational and final responses, and configure
//!   unread-drain policy. HTTP/1.0 requests require [`ServerConfig::allow_http10`].
//! - [`body`]: [`body::BodyEvent`], [`body::ReadBodyError`], and
//!   [`body::WriteBodyError`].
//! - Handoff and errors: [`DetachedIo`], [`UpgradedIo`], [`StateError`],
//!   [`ReadHeadError`], [`PolicyError`], and [`WriteError`].
//!
//! # Lifecycle, handoff, and cancellation
//!
//! Heads and finished messages are flushed. When HTTP persistence ends, the
//! owner must close the underlying transport. [`ClientConnection::into_parts`]
//! and [`ServerConnection::into_parts`] abandon HTTP in any phase and return
//! the transport (for example, to send TLS `close_notify`) together with all
//! buffered unread bytes in [`DetachedIo`]. Consumed decoder input is not
//! recoverable.
//!
//! [`ClientConnection::into_upgraded`] and
//! [`ServerConnection::into_upgraded`] require a completed `CONNECT` or `101`
//! protocol switch and no interrupted send. They yield an [`UpgradedIo`] that
//! delivers the buffered prefix before reading from the transport. Both forms
//! of handoff consume the connection once outstanding borrows have ended.
//!
//! Reads retain their decoder state across cancellation. A cancelled send can
//! be retried only before its first accepted octet; after partial output or
//! an interrupted flush, subsequent operations report
//! [`StateError::Interrupted`]. Pass a pinned pointer as the receiver for a
//! non-`Unpin` transport.
//!
//! # Examples
//!
//! Serving sequential HTTP/1.1 exchanges (see
//! `crates/kyouko_connection/tests/exchanges.rs` and
//! `crates/kyouko_connection/tests/https.rs` for full runnable setups,
//! including HTTPS/1.1 over `kasen_record::TlsStream`):
//!
//! ```rust,ignore
//! use iku_semantics::{head::ResponseHead, status::StatusCode};
//! use kyouko_connection::{ServerConfig, ServerConnection, body::BodyEvent};
//! use kyouko_wire::{
//!     fields::{Fields, parse_field},
//!     framing::Body,
//!     head::Http1,
//! };
//!
//! let mut server = ServerConnection::with_config(io, ServerConfig::default());
//! while let Some(request) = server.read_request().await? {
//!     if request.expect_continue {
//!         server.send_continue().await?;
//!     }
//!     if request.body != Body::None {
//!         while !matches!(server.read_body().await?, BodyEvent::End) {}
//!     }
//!
//!     let mut fields = Fields::new();
//!     fields.append(parse_field(b"content-length: 2")?);
//!     server
//!         .send_response(ResponseHead::<Http1> {
//!             control: StatusCode::new(200)?,
//!             fields,
//!         })
//!         .await?;
//!     server.write_body(b"ok").await?;
//!     server.finish_body(&Fields::new()).await?;
//!     if !server.is_reusable() {
//!         break;
//!     }
//! }
//! ```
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
