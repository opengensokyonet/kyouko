//! HTTP/1.1 and HTTP/1.0 wire codecs and connection state machines for Open
//! Gensokyo Network.
//!
//! This crate is a thin `no_std` (with `alloc`) umbrella over `kyouko_wire`
//! and `kyouko_connection`, forbidding `unsafe` code. Depend on `kyouko` for
//! a single entry point with Cargo feature selection, or depend directly on
//! `kyouko_wire` or `kyouko_connection`.
//!
//! **Early preview (`0.1.0-alpha.1`):** APIs are experimental and may change
//! before stability. Nightly Rust is required.
//!
//! # Feature flags
//!
//! - `wire` *(enabled by default)*: re-exports `kyouko_wire` as
//!   `kyouko::wire`, providing incremental RFC 9112 message syntax, framing,
//!   chunked transfer coding, `Limits`, and `iku_semantics` conversions.
//! - `connection` *(enabled by default; implies `wire`)*: re-exports
//!   `kyouko_connection` as `kyouko::connection`, providing single-exchange
//!   HTTP/1 client and server state machines over an asynchronous duplex
//!   `nitori_io` stream, including `CONNECT` and `101 Switching Protocols`
//!   handoff.
//!
//! # Module overview
//!
//! - `wire` (`feature = "wire"`): `head`, `line`, `fields`, `framing`,
//!   `chunk`, `Limits`, and `OutputError`.
//! - `connection` (`feature = "connection"`): `ClientConnection`,
//!   `ServerConnection`, `ServerConfig`, `body`, `client`, `server`,
//!   `DetachedIo`, `UpgradedIo`, `StateError`, `ReadHeadError`,
//!   `PolicyError`, and `WriteError`.
//!
//! # Examples
//!
//! Incremental HTTP/1.1 head and chunked body decoding:
//!
//! ```rust
//! # #[cfg(feature = "wire")]
//! # fn main() -> Result<(), Box<dyn core::error::Error>> {
//! use kyouko::wire::{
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
//!
//! let mut rest = b"\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\nNEXT".as_slice();
//! let received = head.decode(&mut rest)?.unwrap();
//! assert_eq!(received.body, Body::Chunked);
//!
//! let mut body = ChunkDecoder::new(limits);
//! assert_eq!(body.decode(&mut rest)?, Event::Data(b"hi"));
//! assert_eq!(body.decode(&mut rest)?, Event::End);
//! assert_eq!(rest, b"NEXT");
//! body.finish()?;
//! # Ok(())
//! # }
//! # #[cfg(not(feature = "wire"))]
//! # fn main() {}
//! ```
//!
//! Integration excerpt — driving an HTTPS/1.1 client exchange directly over
//! `kasen_record::TlsStream` (requires `kasen_record`, an async context, a
//! duplex `nitori_io` transport `io` with
//! `Read<Metadata = ()> + Write<(), Report = ()> + Flush`, and a `tls_config` offering
//! ALPN `http/1.1` against a concurrently running server; see
//! `crates/kyouko_connection/tests/https.rs` and
//! `crates/kyouko_connection/tests/exchanges.rs` for full runnable suites):
//!
//! ```rust,ignore
//! use kasen_record::{ClientRecordOptions, connect};
//! use kyouko::connection::{ClientConnection, body::BodyEvent};
//! use kyouko::wire::{
//!     fields::{Fields, parse_field},
//!     framing::Body,
//!     line::RequestLine,
//! };
//!
//! let tls = connect(io, tls_config, ClientRecordOptions::default()).await?;
//! if tls.alpn() != Some(&b"http/1.1"[..]) {
//!     return Err("server did not negotiate ALPN http/1.1".into());
//! }
//! let mut client = ClientConnection::new(tls);
//!
//! let line = RequestLine::parse(b"GET / HTTP/1.1")?;
//! let mut headers = Fields::new();
//! headers.append(parse_field(b"host: example.org")?);
//! client.send_head(&line, &headers).await?;
//!
//! let response = loop {
//!     let head = client.read_response().await?;
//!     if !head.is_interim() {
//!         break head;
//!     }
//! };
//! assert_eq!(response.head.line.status.get(), 200);
//! if response.body != Body::None {
//!     loop {
//!         match client.read_body().await? {
//!             BodyEvent::Data(_chunk) => {}
//!             BodyEvent::Trailer(_) => {}
//!             BodyEvent::End => break,
//!         }
//!     }
//! }
//!
//! let mut tls = client.into_parts().io;
//! tls.shutdown().await?;
//! ```

#![no_std]
#![forbid(unsafe_code)]
#![warn(missing_docs)]

#[cfg(feature = "wire")]
pub use kyouko_wire as wire;

#[cfg(feature = "connection")]
pub use kyouko_connection as connection;
