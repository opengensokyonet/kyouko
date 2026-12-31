# kyouko_wire

Incremental HTTP/1.1 and HTTP/1.0 message syntax, framing, and chunked transfer coding ([RFC 9112](https://www.rfc-editor.org/rfc/rfc9112.html)) over `iku_semantics` ([RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html)), transport-independent and `no_std` with `alloc`. Forbids `unsafe` code.

> **Early preview (`0.1.0-alpha.1`):** Experimental preview release. Public APIs may change before stability.

Also re-exported as `kyouko::wire` from the [`kyouko`](https://docs.rs/kyouko) umbrella crate.

## Installation

```toml
[dependencies]
kyouko_wire = "0.1.0-alpha.1"
```

## Example

`HeadDecoder` accepts HTTP/1.1 by default. Call `.with_http10(true)` before decoding to allow HTTP/1.0. Keep the unconsumed part of the final slice for the body or next message.

**Runnable example** (requires only `kyouko_wire = "0.1.0-alpha.1"`):

```rust
use kyouko_wire::{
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

## Links

- Documentation: [docs.rs/kyouko_wire](https://docs.rs/kyouko_wire)
- Umbrella crate: [docs.rs/kyouko](https://docs.rs/kyouko)
- Repository: [opengensokyonet/kyouko](https://github.com/opengensokyonet/kyouko)

## License

Licensed under either [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed under [CC BY 4.0](LICENSE-CC-BY).
