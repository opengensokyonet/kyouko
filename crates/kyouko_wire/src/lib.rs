//! Incremental HTTP/1.1 and HTTP/1.0 message syntax, framing, and chunked
//! transfer coding ([RFC 9112]) over `iku_semantics` ([RFC 9110]).
//!
//! **Early preview (`0.1.0-alpha.1`):** Experimental API that may change
//! before stability. Requires nightly Rust (`impl_trait_in_assoc_type`).
//! Also re-exported as `kyouko::wire` from the
//! [`kyouko`](https://docs.rs/kyouko) umbrella crate.
//!
//! This crate builds in `no_std` environments with `alloc` and forbids
//! `unsafe` code.
//!
//! # Modules and key types
//!
//! - [`head`]: incremental [`head::HeadDecoder`], outgoing head encoders, and
//!   conversions to and from `iku_semantics`.
//! - [`mod@line`]: HTTP version, request-line, status-line, and request-target
//!   syntax types.
//! - [`fields`]: field-section parsing and serialization helpers.
//! - [`framing`]: RFC 9112 body-length and framing resolution ([`framing::Body`]).
//! - [`chunk`]: incremental [`chunk::ChunkDecoder`] and [`chunk::ChunkEncoder`].
//! - [`stream`]: asynchronous [`stream::read_head`] over buffered `nitori_io`
//!   sources.
//! - [`Limits`] and [`OutputError`]: configurable inclusive wire bounds and
//!   output buffer capacity errors.
//!
//! A decoded head stops immediately after the empty line, before any body or
//! pipelined bytes. Feed successive fragments whenever a decoder asks for
//! more input, and call its `finish` method at EOF.
//!
//! # Example
//!
//! ```
//! use kyouko_wire::{
//!     Limits,
//!     chunk::{ChunkDecoder, Event},
//!     framing::Body,
//!     head::{HeadDecoder, Incoming},
//! };
//!
//! let limits = Limits::default();
//! let mut head = HeadDecoder::new(Incoming::Request, limits);
//! let mut first = b"POST / HTTP/1.1\r\nHost: example.org\r".as_slice();
//! assert!(head.decode(&mut first)?.is_none());
//! let mut rest = b"\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\nNEXT".as_slice();
//! let received = head.decode(&mut rest)?.unwrap();
//! assert_eq!(received.body, Body::Chunked);
//! let mut body = ChunkDecoder::new(limits);
//! assert_eq!(body.decode(&mut rest)?, Event::Data(b"hi"));
//! assert_eq!(body.decode(&mut rest)?, Event::End);
//! assert_eq!(rest, b"NEXT");
//! body.finish()?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! [RFC 9110]: https://www.rfc-editor.org/rfc/rfc9110.html
//! [RFC 9112]: https://www.rfc-editor.org/rfc/rfc9112.html
#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![feature(impl_trait_in_assoc_type)]

extern crate alloc;

pub mod chunk;
pub mod fields;
pub mod framing;
pub mod head;
pub mod line;
mod output;
pub mod stream;

pub use output::OutputError;

/// Inclusive wire limits. No buffer is reserved based on a declared body size.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum octets before CRLF in any single line.
    pub line: usize,
    /// Maximum bytes including start-line and all CRLFs, applied separately
    /// to the head and to the trailer section.
    pub section: usize,
    /// Maximum number of field lines per section, counting duplicates.
    pub fields: usize,
    /// Aggregate extension bytes across all chunks, including the last.
    pub extensions: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            line: 8192,
            section: 65536,
            fields: 100,
            extensions: 4096,
        }
    }
}
