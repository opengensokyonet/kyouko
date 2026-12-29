# kyouko

HTTP/1 clients and servers for the Open Gensokyo Network. Both unpublished
crates use `no_std` with `alloc` and forbid unsafe Rust.

- [`kyouko_connection`](crates/kyouko_connection/src/lib.rs) drives one
  exchange at a time on an asynchronous duplex stream.
- [`kyouko_wire`](crates/kyouko_wire/src/lib.rs) parses and writes HTTP/1
  messages independently of the transport.

## Using a connection

Wrap a `nitori_call::Receiver` whose family implements
`nitori_io::Read<Metadata = ()>`, `Write<()>` and `Flush`. The application
owns connection establishment, deadlines, routing and transport shutdown.

- **Client** — Call `ClientConnection::send_request` with an iku
  `RequestHead<Http1>` or `send_head` with a wire request line and fields.
  For `Expect: 100-continue`, call `read_response` once per response.
  A 103 leaves the wait in place. A 100 permits upload. If the application
  deadline expires, cancel the read and call `continue_after_timeout`.
  Partial input survives. An early final response ends the upload.
- **Server** — Call `ServerConnection::read_request`. An idle close returns
  `Ok(None)`. For a protocol failure, `rejection_status` suggests a status
  to send with `reject`. For a valid request the application can call
  `send_continue`, send other informational heads or send a final response
  with `send_response`. HTTP/1.0 defaults to close and requires explicit
  keep-alive for reuse. Set `ServerConfig::allow_http10` to false to reject it.
- **Bodies** — A bodyless or zero-length send finishes at the head.
  Otherwise call `write_body` for each piece and `finish_body` with an empty
  or populated trailer section. Read `BodyEvent` values with `read_body`.
  Payloads share the read allocation. Only chunked bodies carry trailers.
  An interrupted send after any accepted byte or during flush ends reuse.
- **Reuse** — Check `is_reusable` after completing an exchange. Close the
  transport when persistence ends, including after EOF-delimited output.
  A server exposes buffered pipelined requests only after flushing the
  preceding response. Responding before the request ends forces close by
  default. A positive `max_unread_drain_bytes` allows discarding a fixed
  remainder only when it fits both the budget and the bytes already read.
  The read window is at most 8 KiB and capped by `Limits::section` (a zero
  limit permits one probe octet to detect EOF).
- **Switching** — After a successful CONNECT or negotiated 101,
  `into_upgraded` returns a duplex `UpgradedIo` that delivers every
  prefetched octet before reading the transport. The application verifies
  protocol-specific handshakes such as WebSocket acceptance.

See the [duplex examples](crates/kyouko_connection/tests/exchanges.rs)
for complete exchanges.

## Reading a message

1. Give `HeadDecoder` the expected direction and, for a response, the request
   method. Feed it successive byte slices or use the `nitori_io` read operation
   on a buffered source. It stops immediately after the empty line.
   `read_head` returns `Ok(None)` on clean EOF before the first octet and
   `ReadHeadError::Truncated` on EOF inside a head. For slice input,
   `decode` returning `None` asks for more input. Call `finish` at EOF.
2. Follow the returned `Body` boundary. Read exactly the indicated length,
   drive `ChunkDecoder`, or consume a close-delimited response to EOF.
   Keep trailer fields separate. Preserve unread bytes for the next message,
   a CONNECT tunnel, or a negotiated upgrade.
3. Convert the head to `iku_semantics` when needed. Supply the connection
   scheme for origin-form and asterisk-form requests. An absolute URI supplies
   its own authority. Validate routing and upgrade policy in the connection layer.

For a runnable example, see the [crate documentation](crates/kyouko_wire/src/lib.rs).
Use `encode_request` and `encode_response` for outgoing heads. The lower-level
field writers only serialize syntax. `ChunkEncoder` returns slices for a size
line, borrowed data and CRLF, then emits a final chunk and trailers.
All writers support `BufMut` destinations, including `Vec<u8>`, `BytesMut`
and fixed slices. Use `chunk_into` and `finish_into` to append chunks directly.
A capacity error leaves both the destination and the chunk budget unchanged.

## Wire policy

The codec implements message syntax and delimitation from
[RFC 9112](https://www.rfc-editor.org/rfc/rfc9112.html) with shared
[RFC 9110](https://www.rfc-editor.org/rfc/rfc9110.html) value types.
It accepts HTTP/1.0 and HTTP/1.1 by default. Use `http11_only()` to disable
HTTP/1.0. Transfer-Encoding requires HTTP/1.1.

| Default limit | Octets or count |
| --- | ---: |
| One line, excluding CRLF | 8,192 |
| Head including start-line and all CRLFs | 65,536 |
| Separate trailer section including final CRLF | 65,536 |
| Field lines per section | 100 |
| Chunk extensions across the entire body | 4,096 |

Configure these bounds with `Limits`. Payload bytes are borrowed, so the
caller controls body size, timeouts and backpressure. A decoding error or
truncation requires discarding the message and closing the connection.
A rejected outgoing head or chunk can be corrected before transmission.

To keep framing unambiguous, the codec requires CRLF and exact start-line
separators. It rejects folded fields, whitespace before colons, empty framing
list members, conflicting lengths and any combination of Transfer-Encoding
and Content-Length. Equal decimal lengths serialize as one value.
It recognizes the compression coding names in RFC 9112 §7.2 for framing.
Applications handle compression and trailer semantics. The connection layer
tracks persistence.
Only the chunked coding is decoded here.

### Strict parsing and forwarding

- A leading empty request line is rejected. Skipping it could make adjacent
  HTTP implementations disagree about where a request begins.
- A successful CONNECT hands off the stream immediately after the head.
  Valid length metadata never delays handoff. As a smuggling precaution,
  malformed or conflicting framing fields still cause rejection before
  handoff. An outgoing HTTP/1.1 CONNECT requires a matching, nonempty Host.
- When converting absolute-form OPTIONS to iku semantics, an absent path
  and absent query select server-wide `*` as in RFC 9112 §3.2.4. An explicit
  slash or even an empty query selects a resource. HTTP and HTTPS use `/`
  for a missing path. For other schemes, iku cannot represent a query with
  an empty path. The codec rejects that form and accepts an explicit `/?q`.
- A malformed version token suggests 400. The codec recommends 505 for
  well-formed unsupported versions. This includes unsupported minor versions
  by local policy. RFC 9110 §15.6.6 describes unsupported major versions.
  The response writer rejects informational responses to HTTP/1.0 requests.

## Development

Install [rustup](https://rustup.rs/), Bash and Python 3.11 or later.
Run the following command from the repository root.

```sh
scripts/check.sh
```

The pinned nightly includes rustfmt, Clippy and the `x86_64-unknown-none`
target. The check verifies public Git pins against both Cargo metadata and
the lockfile, then runs formatting, lint, test, documentation and bare-metal
checks. The [curl test](crates/kyouko_connection/tests/curl.rs) uses
loopback only and skips when curl is absent or socket creation is denied.
Run `cargo test -p kyouko_connection --test curl -- --nocapture` to see
any skip reason. Keep the `nitori` and SNAFU revisions aligned with the pinned `iku`
workspace when changing dependencies.

## License

Software and code examples are available under [Apache-2.0](LICENSE-APACHE)
or [MIT](LICENSE-MIT), at your option. Explanatory documentation is licensed
under [CC BY 4.0](LICENSE-CC-BY). Contributors retain copyright in their
contributions. These licenses grant no trademark rights to project names or logos.
