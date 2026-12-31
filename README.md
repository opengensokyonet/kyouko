# kyouko

HTTP/1.1 and HTTP/1.0 clients, servers, and wire codecs for [Open Gensokyo Network](https://github.com/opengensokyonet), administratively supported by Starspun Works.

`kyouko` implements incremental HTTP/1 message syntax, framing, chunked transfer coding (RFC 9112), and single-exchange-at-a-time client and server connection state machines built on the shared HTTP semantics of `iku` (RFC 9110) and the `nitori_io` asynchronous I/O traits. All crates use `no_std` with `alloc` and forbid `unsafe` code.

> **Early preview (`0.1.0-alpha.1`):** All crates in this repository are experimental preview releases. Public APIs and feature sets may change before stability. Nightly Rust is required (see [Development](#development)).

Source: [opengensokyonet/kyouko](https://github.com/opengensokyonet/kyouko).

## Crates

| Crate | Purpose | `no_std` |
| --- | --- | --- |
| [`kyouko`](crates/kyouko/README.md) | Thin umbrella crate re-exporting `kyouko_wire` and `kyouko_connection` behind Cargo features. | yes (`alloc`) |
| [`kyouko_wire`](crates/kyouko_wire/README.md) | Incremental HTTP/1 message syntax, framing, head/chunk codecs, and `iku_semantics` conversions independent of transport. | yes (`alloc`) |
| [`kyouko_connection`](crates/kyouko_connection/README.md) | HTTP/1 client and server connection state machines over a single asynchronous duplex `nitori_io` receiver, including `CONNECT` and `101 Switching Protocols` handoff. | yes (`alloc`) |

### Choosing between `kyouko` and individual crates

- **Use `kyouko`** when you want one dependency providing both the wire codec (`kyouko::wire`) and the client/server connection state machines (`kyouko::connection`).
- **Use `kyouko_wire` directly** (or `kyouko` with `default-features = false, features = ["wire"]`) if you only need transport-independent HTTP/1 parsing and serialization.

## Installation

Default features (`wire`, `connection`):

```toml
[dependencies]
kyouko = "0.1.0-alpha.1"
```

Wire codec only:

```toml
[dependencies]
kyouko = { version = "0.1.0-alpha.1", default-features = false, features = ["wire"] }
```

Or depend on a subcrate directly:

```toml
[dependencies]
kyouko_wire = "0.1.0-alpha.1"
```

## Quick start

### Incremental head and chunked body decoding (`kyouko::wire`)

**Runnable example** (requires only `kyouko = "0.1.0-alpha.1"`): feed fragmented input across head and chunk boundaries while preserving trailing bytes for a subsequent pipelined message, tunnel, or protocol upgrade:

```rust
use kyouko::wire::{
    Limits,
    chunk::{ChunkDecoder, Event},
    framing::Body,
    head::{HeadDecoder, Incoming},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let limits = Limits::default();
    let mut head = HeadDecoder::new(Incoming::Request, limits);

    let mut first = b"POST / HTTP/1.1\r\nHost: example.org\r".as_slice();
    assert!(head.decode(&mut first)?.is_none());

    let mut rest = b"\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\nNEXT".as_slice();
    let received = head.decode(&mut rest)?.unwrap();
    assert_eq!(received.body, Body::Chunked);

    let mut body = ChunkDecoder::new(limits);
    assert_eq!(body.decode(&mut rest)?, Event::Data(b"hi"));
    assert_eq!(body.decode(&mut rest)?, Event::End);
    assert_eq!(rest, b"NEXT");
    body.finish()?;
    Ok(())
}
```

### HTTP/1.1 server exchange (`kyouko::connection`)

**Integration excerpt** — suitable for a fixed-response HTTP/1.1 server loop over any accepted duplex `nitori_io` receiver (drive the client peer concurrently on the other end of the transport). Add these direct dependencies in `Cargo.toml`:

```toml
[dependencies]
kyouko = "0.1.0-alpha.1"
iku_semantics = "0.1.0-alpha.1"
nitori_call = "0.1.0-alpha.2"
nitori_io = "0.1.0-alpha.2"
```

```rust,no_run
use iku_semantics::{head::ResponseHead, status::StatusCode};
use kyouko::connection::{ServerConfig, ServerConnection, body::BodyEvent};
use kyouko::wire::{
    fields::{Fields, parse_field},
    framing::Body,
    head::Http1,
};
use nitori_call::Receiver;
use nitori_io::{Flush, Read, Write};

async fn serve_http1<Io>(io: Io) -> Result<(), Box<dyn std::error::Error>>
where
    Io: Receiver + Unpin,
    Io::Family: Read<Metadata = ()> + Write<()> + Flush,
    <Io::Family as Read>::Error: std::error::Error + 'static,
    <Io::Family as Write<()>>::Error: std::error::Error + 'static,
    <Io::Family as Flush>::Error: std::error::Error + 'static,
{
    let mut server = ServerConnection::with_config(io, ServerConfig::default());

    while let Some(request) = server.read_request().await? {
        if request.expect_continue {
            server.send_continue().await?;
        }
        if request.body != Body::None {
            loop {
                match server.read_body().await? {
                    BodyEvent::Data(_chunk) => {}
                    BodyEvent::Trailer(_field) => {}
                    BodyEvent::End => break,
                }
            }
        }

        let mut fields = Fields::new();
        fields.append(parse_field(b"content-length: 2")?);
        let response = ResponseHead::<Http1> {
            control: StatusCode::new(200)?,
            fields,
        };
        server.send_response(response).await?;
        server.write_body(b"ok").await?;
        server.finish_body(&Fields::new()).await?;

        if !server.is_reusable() {
            break;
        }
    }
    Ok(())
}
```

### HTTPS/1.1 client over `kasen_record` (`kyouko::connection` + `kasen_record`)

**Integration excerpt** — requires `kasen_record = "0.1.0-alpha.1"` alongside `kyouko = "0.1.0-alpha.1"`, an async context, a duplex `nitori_io` transport `io` with `Read<Metadata = ()> + Write<(), Report = ()> + Flush`, and a `kasen_handshake` `tls_config` offering ALPN `http/1.1` against a concurrently running server. Verify the negotiated ALPN protocol before sending HTTP/1.1 bytes, skip any `1xx` informational responses before checking the final status, and recover the `TlsStream` with `into_parts().io` to send TLS `close_notify`:

```rust,ignore
use kasen_record::{ClientRecordOptions, connect};
use kyouko::connection::{ClientConnection, body::BodyEvent};
use kyouko::wire::{
    fields::{Fields, parse_field},
    framing::Body,
    line::RequestLine,
};

// Prerequisites: duplex `nitori_io` transport `io` and `tls_config` offering ALPN `http/1.1`.
let tls = connect(io, tls_config, ClientRecordOptions::default()).await?;
if tls.alpn() != Some(&b"http/1.1"[..]) {
    return Err("server did not negotiate ALPN http/1.1".into());
}
let mut client = ClientConnection::new(tls);

let line = RequestLine::parse(b"GET / HTTP/1.1")?;
let mut headers = Fields::new();
headers.append(parse_field(b"host: example.org")?);
client.send_head(&line, &headers).await?;

// Consume any 1xx informational heads (such as 103 Early Hints) before the final response.
let response = loop {
    let head = client.read_response().await?;
    if !head.is_interim() {
        break head;
    }
};
assert_eq!(response.head.line.status.get(), 200);

let mut body = Vec::new();
if response.body != Body::None {
    loop {
        match client.read_body().await? {
            BodyEvent::Data(chunk) => body.extend_from_slice(&chunk),
            BodyEvent::Trailer(_) => {}
            BodyEvent::End => break,
        }
    }
}

let mut tls = client.into_parts().io;
tls.shutdown().await?;
```

### Runnable test suites and walkthroughs

For complete, runnable client/server exchanges in this repository, see:

- [`crates/kyouko_connection/tests/exchanges.rs`](crates/kyouko_connection/tests/exchanges.rs) — `100-continue` with `103` hints, chunked bodies with trailers, and connection reuse (`duplex_continue_hints_trailers_and_next_exchange`); `100-continue` timeout with partial head retention (`timeout_retains_partial_head_and_late_continue`); early final rejection (`final_instead_of_continue`); pipelining and unread-drain budgets (`pipeline_is_ordered_and_drain_never_reads`); and `CONNECT` / `101 Switching Protocols` handoff preserving prefetched octets (`upgrade_both_directions`).
- [`crates/kyouko_connection/tests/https.rs`](crates/kyouko_connection/tests/https.rs) — full HTTPS/1.1 exchanges over `kasen_record` including `100-continue`, chunked trailers, TLS half-close, PSK resumption, and 0-RTT early data.

## Using a connection

Wrap a `nitori_call::Receiver` whose family implements `nitori_io::Read<Metadata = ()>`, `Write<()>`, and `Flush`. The application owns connection establishment, deadlines, routing, and transport shutdown.

- **Client** — Call `ClientConnection::send_request` with an `iku_semantics` `RequestHead` or `send_head` with a wire request line and fields. For `Expect: 100-continue`, call `read_response` once per response: a `103` leaves the wait in place, a `100` permits upload, and if the application deadline expires, cancel the read and call `continue_after_timeout` (partial input survives; an early final response ends the upload).
- **Server** — Call `ServerConnection::read_request`. An idle close returns `Ok(None)`. For a protocol failure, `rejection_status` suggests a status to send with `reject`. For a valid request, the application can call `send_continue`, send other informational heads, or send a final response with `send_response`. The server rejects HTTP/1.0 by default and suggests `505`. To accept it, pass `ServerConfig { allow_http10: true, ..Default::default() }` to `ServerConnection::with_config`. HTTP/1.0 requires explicit keep-alive for reuse.
- **Bodies** — A bodyless or zero-length send finishes at the head. Otherwise call `write_body` for each piece and `finish_body` with an empty or populated trailer section. Read `BodyEvent` values with `read_body`. Payloads share the read allocation, and only chunked bodies carry trailers. An interrupted send after any accepted byte or during flush ends reuse.
- **Reuse** — Check `is_reusable` after completing an exchange, and close the transport when persistence ends (including after EOF-delimited output). A server exposes buffered pipelined requests only after flushing the preceding response. Responding before the request ends forces close by default; a positive `max_unread_drain_bytes` allows discarding a fixed remainder only when it fits both the budget and the bytes already read. The read window is at most 8 KiB and capped by `Limits::section` (a zero limit permits one probe octet to detect EOF).
- **Switching** — After a successful `CONNECT` or negotiated `101`, `into_upgraded` returns a duplex `UpgradedIo` that delivers every prefetched octet before reading the transport. The application verifies protocol-specific handshakes such as WebSocket acceptance. To abandon HTTP in any phase (for example, to send TLS `close_notify`), use `into_parts` to recover `DetachedIo`.

## Reading and writing wire messages

1. Construct `HeadDecoder` with the expected direction and, for a response, the request method. Pass successive slices to `decode(&mut input)` until it returns a head. The remaining `input` starts just after the empty line. Call `finish` at EOF. EOF before the first byte or after a complete head is clean. EOF within a head reports `FinishError::Incomplete`. For buffered asynchronous reads, use `ServerConnection::read_request` or `ClientConnection::read_response`. Both retain unread bytes for the body or handoff through `into_parts`.
2. Follow the returned `Body` boundary: read the indicated length, drive `ChunkDecoder`, or consume a close-delimited response to EOF. Keep trailer fields separate and preserve unread bytes for the next message, a `CONNECT` tunnel, or a negotiated upgrade.
3. Convert the head to `iku_semantics` when needed, supplying the connection scheme for origin-form and asterisk-form requests (an absolute URI supplies its own authority).
4. Use `encode_request` and `encode_response` for outgoing heads, and `ChunkEncoder` (`chunk_into` / `finish_into`) for chunked bodies. All writers support `BufMut` destinations (`Vec<u8>`, `BytesMut`, fixed slices), and a capacity error leaves both the destination and chunk budget unchanged.

## Specifications and wire policy

`kyouko` implements HTTP/1.1 and HTTP/1.0 message syntax and framing from [RFC 9112](https://www.rfc-editor.org/rfc/rfc9112.html) over the shared [RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html) value types in `iku`. Head decoders accept only HTTP/1.1 by default. Use `HeadDecoder::new(incoming, limits).with_http10(true)` to allow HTTP/1.0. The client accepts HTTP/1.0 responses only for explicitly sent HTTP/1.0 requests. `Transfer-Encoding` requires HTTP/1.1.

| Default limit (`Limits`) | Octets or count |
| --- | ---: |
| One line, excluding CRLF (`line`) | 8,192 |
| Head including start-line and all CRLFs (`section`) | 65,536 |
| Separate trailer section including final CRLF (`section`) | 65,536 |
| Field lines per section (`fields`) | 100 |
| Chunk extensions across the entire body (`extensions`) | 4,096 |

Payload bytes are borrowed so the caller controls body size, timeouts, and backpressure. A decoding error or truncation requires discarding the message and closing the connection; a rejected outgoing head or chunk can be corrected before transmission.

To prevent request smuggling and framing ambiguity:

- CRLF and exact start-line separators are required; folded fields, whitespace before colons, empty framing list members, conflicting `Content-Length` values, and any combination of `Transfer-Encoding` and `Content-Length` are rejected. Equal decimal lengths serialize as one value. Only `chunked` transfer coding is decoded here; compression codings named in RFC 9112 §7.2 are recognized for framing only.
- Leading empty request lines are rejected.
- A successful `CONNECT` hands off the stream immediately after the head without delaying on valid length metadata, while still rejecting malformed or conflicting framing fields before handoff. Outgoing HTTP/1.1 `CONNECT` requires a matching, nonempty `Host`.
- Converting absolute-form `OPTIONS` to `iku_semantics` selects server-wide `*` only when both path and query are absent (RFC 9112 §3.2.4). HTTP and HTTPS default a missing path to `/`; for other schemes, a query with an empty path is rejected in favor of an explicit `/?q`.
- Malformed version tokens suggest `400`; well-formed unsupported versions suggest `505`. Informational responses to HTTP/1.0 requests are rejected by the response writer.

## Development

Install [rustup](https://rustup.rs/), Bash, and Python 3.11 or later. `rust-toolchain.toml` pins `nightly-2026-12-22` with `rustfmt`, `clippy`, and the `x86_64-unknown-none` target.

Build local API documentation:

```sh
cargo doc --workspace --all-features --no-deps --open
```

Run the full repository verification script from the repository root:

```sh
scripts/check.sh
```

`scripts/check.sh` verifies dependency pins against `Cargo.toml` and `Cargo.lock`, then runs formatting, Clippy (default and all features), unit/integration tests and doctests, documentation with `-D warnings`, and `x86_64-unknown-none` bare-metal `no_std` builds and lints.

The loopback `curl` interoperability test in [`crates/kyouko_connection/tests/curl.rs`](crates/kyouko_connection/tests/curl.rs) skips (returning early after printing a notice) when `curl` is not installed (`NotFound`) or when binding a loopback TCP socket is restricted by the environment (`PermissionDenied`). Run it with output visible to confirm it executed rather than skipped:

```sh
cargo test -p kyouko_connection --test curl -- --nocapture
```

## License

Software and code examples are licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY). Contributors retain copyright in their contributions. Project names and logos are not licensed as trademarks by these licenses.
