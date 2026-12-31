# kyouko

HTTP/1.1 and HTTP/1.0 wire codecs and connection state machines for [Open Gensokyo Network](https://github.com/opengensokyonet), administratively supported by Starspun Works.

`kyouko` is a thin `no_std` (with `alloc`) umbrella crate re-exporting `kyouko_wire` and `kyouko_connection` behind Cargo features, with `#![forbid(unsafe_code)]`.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release. Public APIs may change before stability. Nightly Rust is required.

## Feature flags

| Feature | Default | Re-exported module | Underlying crate |
| --- | --- | --- | --- |
| `wire` | yes | `kyouko::wire` | [`kyouko_wire`](https://docs.rs/kyouko_wire) |
| `connection` | yes | `kyouko::connection` | [`kyouko_connection`](https://docs.rs/kyouko_connection) |

Head decoders and servers default to HTTP/1.1. To enable HTTP/1.0, call `.with_http10(true)` on a `HeadDecoder` or set `ServerConfig::allow_http10` to `true`. Clients accept HTTP/1.0 responses only for HTTP/1.0 requests.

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

## Choosing `kyouko` vs subcrates

Use `kyouko` when you want both the wire codec and client/server connection state machines under one dependency. Depend directly on `kyouko_wire` if you only need transport-independent HTTP/1 message parsing and serialization.

## Quick start

### Incremental head and chunked body decoding (`kyouko::wire`)

**Runnable example** (requires only `kyouko = "0.1.0-alpha.1"`): parses a request head split across two fragments, decodes a chunked body, and leaves trailing `NEXT` octets untouched for the next message or upgrade handoff:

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

### Server exchange loop (`kyouko::connection`)

**Integration excerpt** — drive this server loop concurrently with a peer over any accepted duplex `nitori_io` receiver (never run client and server sequentially on the same unbuffered transport). Additional direct dependencies: `iku_semantics = "0.1.0-alpha.1"`, `nitori_call = "0.1.0-alpha.2"`, and `nitori_io = "0.1.0-alpha.2"`.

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
            while !matches!(server.read_body().await?, BodyEvent::End) {}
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

### HTTPS/1.1 client over `kasen_record` (`kyouko::connection`)

**Integration excerpt** — requires `kasen_record = "0.1.0-alpha.1"`, an async context, a duplex `nitori_io` transport `io` with `Read<Metadata = ()> + Write<(), Report = ()> + Flush`, and a `tls_config` offering ALPN `http/1.1` against a concurrently running server:

```rust,ignore
use kasen_record::{ClientRecordOptions, connect};
use kyouko::connection::{ClientConnection, body::BodyEvent};
use kyouko::wire::{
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

For full runnable client/server exchanges, `100-continue`, chunked trailers, `CONNECT`/`101` upgrade handoff, and HTTPS/1.1 over `kasen_record`, see `crates/kyouko_connection/tests/exchanges.rs` and `crates/kyouko_connection/tests/https.rs` in the repository.

## Links

- Documentation: [docs.rs/kyouko](https://docs.rs/kyouko)
- Repository: [opengensokyonet/kyouko](https://github.com/opengensokyonet/kyouko)

## License

Licensed under either [Apache-2.0](https://github.com/opengensokyonet/kyouko/blob/main/LICENSE-APACHE) or [MIT](https://github.com/opengensokyonet/kyouko/blob/main/LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](https://github.com/opengensokyonet/kyouko/blob/main/LICENSE-CC-BY).
