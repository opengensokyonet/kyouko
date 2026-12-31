# kyouko_connection

Single-exchange-at-a-time HTTP/1.1 and HTTP/1.0 client and server connection state machines over an asynchronous duplex `nitori_io` receiver, including `CONNECT` and `101 Switching Protocols` handoff (`UpgradedIo` / `DetachedIo`). Builds in `no_std` with `alloc` and forbids `unsafe` code.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release. Public APIs may change before stability. Nightly Rust is required.

Also re-exported as `kyouko::connection` from the [`kyouko`](https://docs.rs/kyouko) umbrella crate.

## Installation

```toml
[dependencies]
kyouko_connection = "0.1.0-alpha.1"
```

## Overview

- **`ClientConnection`**: sends `iku_semantics` or raw wire requests, supports `Expect: 100-continue` (`continue_after_timeout`), reads informational and final responses, and streams fixed-length, chunked, or close-delimited bodies. Only an HTTP/1.0 request permits an HTTP/1.0 response.
- **`ServerConnection` & `ServerConfig`**: accepts HTTP/1.1 by default and HTTP/1.0 with `allow_http10: true`, suggests rejection statuses (`rejection_status` / `reject`), handles `100 Continue` and other informational heads, and enforces unread-drain budgets.
- **Handoff**: `into_upgraded` yields a duplex `UpgradedIo` preserving prefetched octets after `CONNECT` or `101`; `into_parts` recovers `DetachedIo` in any phase.

## Quick start

### Server request/response loop

**Integration excerpt** — drive this server loop concurrently with a peer over any accepted duplex `nitori_io` receiver. Additional direct dependencies: `kyouko_wire = "0.1.0-alpha.1"`, `iku_semantics = "0.1.0-alpha.1"`, `nitori_call = "0.1.0-alpha.2"`, and `nitori_io = "0.1.0-alpha.2"`.

```rust,no_run
use iku_semantics::{head::ResponseHead, status::StatusCode};
use kyouko_connection::{ServerConfig, ServerConnection, body::BodyEvent};
use kyouko_wire::{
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
        server
            .send_response(ResponseHead::<Http1> {
                control: StatusCode::new(200)?,
                fields,
            })
            .await?;
        server.write_body(b"ok").await?;
        server.finish_body(&Fields::new()).await?;

        if !server.is_reusable() {
            break;
        }
    }
    Ok(())
}
```

### Stacking directly over `kasen_record::TlsStream` (HTTPS/1.1)

**Integration excerpt** — requires `kyouko_wire = "0.1.0-alpha.1"`, `kasen_record = "0.1.0-alpha.1"`, an async context, a duplex `nitori_io` transport `io` with `Read<Metadata = ()> + Write<(), Report = ()> + Flush`, and a `tls_config` offering ALPN `http/1.1` against a concurrently running server:

```rust,ignore
use kasen_record::{ClientRecordOptions, connect};
use kyouko_connection::{ClientConnection, body::BodyEvent};
use kyouko_wire::{
    fields::{Fields, parse_field},
    framing::Body,
    line::RequestLine,
};

let tls = connect(io, tls_config, ClientRecordOptions::default()).await?;
if tls.alpn() != Some(&b"http/1.1"[..]) {
    return Err("server did not negotiate ALPN http/1.1".into());
}
let mut client = ClientConnection::new(tls);

let line = RequestLine::parse(b"GET / HTTP/1.1")?;
let mut headers = Fields::new();
headers.append(parse_field(b"host: example.org")?);
client.send_head(&line, &headers).await?;

let response = loop {
    let head = client.read_response().await?;
    if !head.is_interim() {
        break head;
    }
};
assert_eq!(response.head.line.status.get(), 200);
if response.body != Body::None {
    while !matches!(client.read_body().await?, BodyEvent::End) {}
}

let mut tls = client.into_parts().io;
tls.shutdown().await?;
```

For complete client/server duplex examples over memory streams and TLS, see the repository's `crates/kyouko_connection/tests/exchanges.rs` and `crates/kyouko_connection/tests/https.rs`.

## Links

- Documentation: [docs.rs/kyouko_connection](https://docs.rs/kyouko_connection)
- Umbrella crate: [docs.rs/kyouko](https://docs.rs/kyouko)
- Repository: [opengensokyonet/kyouko](https://github.com/opengensokyonet/kyouko)

## License

Licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY).
