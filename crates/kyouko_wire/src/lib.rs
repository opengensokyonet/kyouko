//! Incremental HTTP/1 message syntax and framing (RFC 9112).
//!
//! A head stops before any body or pipelined bytes. Feed more fragments
//! when a decoder needs input, and call its finish method at EOF.
//!
//! ```
//! use kyouko_wire::{
//!     Limits, chunk::{ChunkDecoder, Event}, framing::Body,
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
