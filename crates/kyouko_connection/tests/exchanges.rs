//! Client and server exchanges, including cancellation, reuse, and protocol upgrades.

mod boundaries;
mod support;
use iku_semantics::{content_length::ContentLengthError, status::StatusCode};
use kyouko_connection::{
    ClientConnection, PolicyError, ReadHeadError, ServerConfig, ServerConnection, StateError,
    WriteError,
    body::{BodyEvent, ReadBodyError, WriteBodyError},
    client::SendRequestError,
    server::SendResponseError,
};
use kyouko_wire::{
    Limits,
    chunk::ChunkDecodeError,
    fields::Fields,
    framing::{Body, FramingError},
    head::{HeadDecodeError, ResponseEncodeError},
    line::RequestLine,
};
use nitori_io::{PollReadExt, PollWriteExt};
use std::{
    cell::RefCell,
    collections::VecDeque,
    error::Error,
    io,
    pin::{Pin, pin},
    rc::Rc,
    task::{Context, Poll, Waker},
};
use support::*;

type Queue = Rc<RefCell<VecDeque<u8>>>;
#[derive(Default)]
struct Memory {
    input: Queue,
    output: Queue,
    wait_read: bool,
    wait_after: Option<usize>,
    wait_flush: bool,
    fault_read: bool,
    fault_write: bool,
    refuse: bool,
}
impl io::Read for Memory {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.input.borrow().is_empty() {
            if self.wait_read {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            if self.fault_read {
                return Err(io::ErrorKind::ConnectionReset.into());
            }
        }
        self.input.borrow_mut().read(out)
    }
}
impl io::Write for Memory {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        if self.wait_after == Some(self.output.borrow().len()) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        if self.fault_write {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if self.refuse {
            return Ok(0);
        }
        self.output.borrow_mut().extend(input);
        Ok(input.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        if self.wait_flush {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(())
    }
}
fn stream(input: &[u8], step: usize) -> Stream<Memory> {
    let memory = Memory::default();
    memory.input.borrow_mut().extend(input);
    Stream::new(memory, step)
}
fn pair(
    step: usize,
) -> (
    ClientConnection<Stream<Memory>>,
    ServerConnection<Stream<Memory>>,
) {
    pair_with_config(step, ServerConfig::default())
}
fn pair_with_config(
    step: usize,
    config: ServerConfig,
) -> (
    ClientConnection<Stream<Memory>>,
    ServerConnection<Stream<Memory>>,
) {
    let a = stream(b"", step);
    let mut b = stream(b"", step);
    b.inner.input = a.inner.output.clone();
    b.inner.output = a.inner.input.clone();
    (
        ClientConnection::new(a),
        ServerConnection::with_config(b, config),
    )
}
fn pending<T>(f: impl Future<Output = T>) {
    assert!(
        pin!(f)
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    )
}
fn line(line: &[u8]) -> RequestLine {
    RequestLine::parse(line).unwrap()
}
fn get(c: &mut ClientConnection<Stream<Memory>>) {
    ready(c.send_head(&line(b"GET / HTTP/1.1"), &fields(&[b"host: example"]))).unwrap();
}
fn data(mut next: impl FnMut() -> BodyEvent, expected: &[u8], trailer: bool) {
    let mut bytes = Vec::new();
    loop {
        match next() {
            BodyEvent::Data(v) => bytes.extend_from_slice(&v),
            BodyEvent::Trailer(field) => {
                assert!(trailer);
                assert_eq!(field.value.as_bytes(), b"yes");
                assert_eq!(next(), BodyEvent::End);
                break;
            }
            BodyEvent::End => {
                assert!(!trailer);
                break;
            }
        }
    }
    assert_eq!(bytes, expected);
}
#[test]
fn duplex_continue_hints_trailers_and_next_exchange() {
    for step in [1, 2, 7, 8192] {
        let (mut c, mut s) = pair(step);
        let h = fields(&[
            b"host: example",
            b"expect: 100-Continue",
            b"transfer-encoding: chunked",
        ]);
        ready(c.send_head(&line(b"POST / HTTP/1.1"), &h)).unwrap();
        assert!(ready(c.write_body(b"no")).is_err());
        let request = ready(s.read_request()).unwrap().unwrap();
        assert!(request.expect_continue);
        assert_eq!(request.body, Body::Chunked);
        ready(s.send_response(response(103, &[b"link: </main>"]))).unwrap();
        let early = ready(c.read_response()).unwrap();
        assert!(early.is_interim());
        assert_eq!(early.head.line.status.get(), 103);
        assert!(ready(c.write_body(b"no")).is_err());
        ready(s.send_continue()).unwrap();
        assert_eq!(
            ready(c.read_response()).unwrap().head.line.status.get(),
            100
        );
        let trailer = fields(&[b"x-check: yes"]);
        ready(c.write_body(b"a")).unwrap();
        ready(c.write_body(b"bc")).unwrap();
        assert!(ready(c.finish_body(&fields(&[b"host: invalid"]))).is_err());
        ready(c.finish_body(&trailer)).unwrap();
        data(|| ready(s.read_body()).unwrap(), b"abc", true);
        ready(s.send_response(response(200, &[b"transfer-encoding: chunked"]))).unwrap();
        ready(s.write_body(b"def")).unwrap();
        ready(s.finish_body(&trailer)).unwrap();
        assert_eq!(ready(c.read_response()).unwrap().body, Body::Chunked);
        assert!(!c.is_reusable());
        data(|| ready(c.read_body()).unwrap(), b"def", true);
        assert!(s.is_reusable() && c.is_reusable());
        get(&mut c);
        ready(s.read_request()).unwrap().unwrap();
        ready(s.send_response(response(200, &[b"content-length: 2"]))).unwrap();
        assert!(matches!(
            ready(s.write_body(b"abc")),
            Err(WriteBodyError::Excess { remaining: 2 })
        ));
        assert!(matches!(
            ready(s.finish_body(&Fields::new())),
            Err(WriteBodyError::Short { remaining: 2 })
        ));
        ready(s.write_body(b"ok")).unwrap();
        ready(s.finish_body(&Fields::new())).unwrap();
        ready(c.read_response()).unwrap();
        data(|| ready(c.read_body()).unwrap(), b"ok", false);
        assert!(c.is_reusable());
    }
}
#[test]
fn timeout_retains_partial_head_and_late_continue() {
    let mut io = stream(b"HTTP/1.1 10", 1);
    io.inner.wait_read = true;
    let q = io.inner.input.clone();
    let mut c = ClientConnection::new(io);
    ready(c.send_head(
        &line(b"PUT / HTTP/1.1"),
        &fields(&[b"host: a", b"expect: 100-continue", b"content-length: 3"]),
    ))
    .unwrap();
    pending(c.read_response());
    c.continue_after_timeout().unwrap();
    ready(c.write_body(b"abc")).unwrap();
    ready(c.finish_body(&Fields::new())).unwrap();
    q.borrow_mut()
        .extend(b"0 Continue\r\n\r\nHTTP/1.1 204 Done\r\n\r\n");
    assert_eq!(
        ready(c.read_response()).unwrap().head.line.status.get(),
        100
    );
    assert_eq!(
        ready(c.read_response()).unwrap().head.line.status.get(),
        204
    );
    assert!(c.is_reusable());
}
#[test]
fn final_instead_of_continue() {
    let (mut c, mut s) = pair(1);
    ready(c.send_head(
        &line(b"POST / HTTP/1.1"),
        &fields(&[b"host: x", b"expect: 100-continue", b"content-length: 5"]),
    ))
    .unwrap();
    ready(s.read_request()).unwrap().unwrap();
    ready(s.send_response(response(417, &[b"content-length: 0"]))).unwrap();
    assert_eq!(
        ready(c.read_response()).unwrap().head.line.status.get(),
        417
    );
    assert!(ready(c.write_body(b"hello")).is_err());
    assert!(!s.is_reusable() && !c.is_reusable());
}
#[test]
fn pipeline_is_ordered_and_drain_never_reads() {
    for (step, budget, read, reuse) in [
        (8192, 0, false, false),
        (8192, 2, false, false),
        (1, 3, false, false),
        (8192, 3, false, true),
        (1, 0, true, true),
        (8192, 0, true, true),
    ] {
        let pipeline = concat!(
            "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nabc",
            "GET /next HTTP/1.1\r\nHost: a\r\n\r\n",
        );
        let io = stream(pipeline.as_bytes(), step);
        let output = io.inner.output.clone();
        let input = io.inner.input.clone();
        let mut s = ServerConnection::with_config(
            io,
            ServerConfig {
                max_unread_drain_bytes: budget,
                ..Default::default()
            },
        );
        ready(s.read_request()).unwrap().unwrap();
        assert!(ready(s.read_request()).is_err());
        if read {
            data(|| ready(s.read_body()).unwrap(), b"abc", false)
        }
        let before = input.borrow().len();
        ready(s.send_response(response(200, &[b"content-length: 1"]))).unwrap();
        ready(s.write_body(b"x")).unwrap();
        assert!(ready(s.read_request()).is_err());
        ready(s.finish_body(&Fields::new())).unwrap();
        assert_eq!(before, input.borrow().len());
        assert_eq!(s.is_reusable(), reuse);
        assert_eq!(
            String::from_utf8_lossy(output.borrow_mut().make_contiguous())
                .contains("connection: close"),
            !reuse
        );
        if reuse {
            assert_eq!(
                ready(s.read_request())
                    .unwrap()
                    .unwrap()
                    .head
                    .line()
                    .raw_target(),
                b"/next"
            );
        } else {
            assert!(ready(s.read_request()).is_err())
        }
    }
}
#[test]
fn versions_persistence_and_no_body() {
    for (version, option, reuse) in [
        ("1.0", None, false),
        ("1.0", Some("keep-alive"), true),
        ("1.1", Some("Keep-Alive, CLOSE"), false),
        ("1.1", None, true),
    ] {
        for (method, code) in [("HEAD", 200), ("GET", 204), ("GET", 304)] {
            let (mut c, mut s) = pair_with_config(
                1,
                ServerConfig {
                    allow_http10: version == "1.0",
                    ..Default::default()
                },
            );
            let line = line(format!("{method} / HTTP/{version}").as_bytes());
            let mut h = fields(&[b"host: test"]);
            if let Some(option) = option {
                h.append(
                    kyouko_wire::fields::parse_field(format!("Connection: {option}").as_bytes())
                        .unwrap(),
                );
            }
            ready(c.send_head(&line, &h)).unwrap();
            ready(s.read_request()).unwrap().unwrap();
            if version == "1.0" {
                assert!(matches!(
                    ready(s.send_continue()),
                    Err(SendResponseError::Encode {
                        source: ResponseEncodeError::Http10Informational
                    })
                ));
                assert!(matches!(
                    ready(s.send_response(response(200, &[b"transfer-encoding: chunked"]))),
                    Err(SendResponseError::Encode {
                        source: ResponseEncodeError::Framing {
                            source: FramingError::Http10Transfer
                        }
                    })
                ));
            }
            let response = if code == 204 {
                response(code, &[])
            } else {
                response(code, &[b"Content-Length: 999"])
            };
            assert_eq!(ready(s.send_response(response)).unwrap(), Body::None);
            assert_eq!(ready(c.read_response()).unwrap().body, Body::None);
            assert_eq!(ready(c.read_body()).unwrap(), BodyEvent::End);
            assert_eq!(c.is_reusable(), reuse);
            assert_eq!(s.is_reusable(), reuse);
        }
    }
}

#[test]
fn default_server_rejects_http10_requests() {
    assert!(!ServerConfig::default().allow_http10);
    let mut server = ServerConnection::new(stream(b"GET / HTTP/1.0\r\n\r\n", 8192));
    let error = ready(server.read_request()).unwrap_err();
    assert_eq!(error.rejection_status().unwrap().get(), 505);
    assert!(matches!(
        error,
        ReadHeadError::Wire {
            source: HeadDecodeError::Http10Disabled
        }
    ));
    assert!(!server.is_reusable());
}

#[test]
fn eof_and_abandonment() {
    let (mut c, mut s) = pair(1);
    get(&mut c);
    ready(s.read_request()).unwrap().unwrap();
    assert_eq!(
        ready(s.send_response(response(200, &[]))).unwrap(),
        Body::UntilClose
    );
    ready(s.write_body(b"eof")).unwrap();
    ready(s.finish_body(&Fields::new())).unwrap();
    assert_eq!(ready(c.read_response()).unwrap().body, Body::UntilClose);
    data(|| ready(c.read_body()).unwrap(), b"eof", false);
    assert!(!s.is_reusable() && !c.is_reusable());
    for raw in [
        b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx".as_slice(),
        b"HTTP/1.1 204 none\r\n\r\nHTTP/1.1 200 unsolicited\r\n\r\n",
    ] {
        let mut c = ClientConnection::new(stream(raw, 8192));
        get(&mut c);
        ready(c.read_response()).unwrap();
        assert!(!c.is_reusable());
        c.abandon();
        assert!(ready(c.read_body()).is_err());
        assert!(!c.is_reusable());
    }
}
#[test]
fn upgrade_both_directions() {
    for step in [1, 8192] {
        for tunnel in [false, true] {
            let (mut a, mut b) = (stream(b"", step), stream(b"", step));
            a.inner.input = b.inner.output.clone();
            b.inner.input = a.inner.output.clone();
            let request = a.inner.output.clone();
            let mut c = ClientConnection::new(a);
            let mut s = ServerConnection::new(b);
            let (line, h) = if tunnel {
                (line(b"CONNECT x:80 HTTP/1.1"), fields(&[b"host: x:80"]))
            } else {
                (
                    line(b"GET / HTTP/1.1"),
                    fields(&[
                        b"host: x",
                        b"Connection: upgrade",
                        b"Upgrade: websocket, h2c",
                    ]),
                )
            };
            ready(c.send_head(&line, &h)).unwrap();
            request.borrow_mut().extend(b"client");
            ready(s.read_request()).unwrap().unwrap();
            if !tunnel {
                let bad = response(101, &[b"Connection: Upgrade", b"Upgrade: other"]);
                assert!(matches!(
                    ready(s.send_response(bad)),
                    Err(SendResponseError::Policy {
                        source: PolicyError::Unoffered
                    })
                ));
            }
            let reply = if tunnel {
                response(200, &[])
            } else {
                response(101, &[b"Connection: Upgrade", b"Upgrade: H2C"])
            };
            ready(s.send_response(reply)).unwrap();
            let mut server = s.into_upgraded().unwrap();
            let mut cx = Context::from_waker(Waker::noop());
            let mut payload = &b"server"[..];
            while !payload.is_empty() {
                assert!(matches!(
                    Pin::new(&mut server).poll_write(&mut cx, &mut payload, &()),
                    Poll::Ready(Ok(Some(_)))
                ));
            }
            assert_eq!(
                ready(c.read_response()).unwrap().body,
                if tunnel { Body::Tunnel } else { Body::Upgrade }
            );
            let client = c.into_upgraded().unwrap();
            for (mut io, expected) in [(client, b"server"), (server, b"client")] {
                assert_eq!(io.unread.len(), if step == 1 { 0 } else { 6 });
                let mut read = Vec::new();
                while read.len() < 6 {
                    assert!(matches!(
                        Pin::new(&mut io).poll_read(&mut cx, &mut read),
                        Poll::Ready(Ok(Some(_)))
                    ));
                }
                assert_eq!(read, expected);
            }
        }
    }
}
#[test]
fn clean_close_bad_heads_and_rejections() {
    let mut s = ServerConnection::new(stream(b"", 1));
    assert!(ready(s.read_request()).unwrap().is_none());
    let cases: &[(&[u8], u16)] = &[
        (b"GET / HTTP/1.1\r", 400),
        (b"GET / HTTP/1.1\n", 400),
        (
            b"GET / HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",
            400,
        ),
        (
            b"GET / HTTP/1.1\r\nHost: a\r\nContent-Length: 1, 2\r\n\r\n",
            400,
        ),
        (
            b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 18446744073709551616\r\n\r\n",
            413,
        ),
        (
            b"GET / HTTP/1.1\r\nHost: a\r\nX: 1\r\nY: 2\r\nZ: 3\r\n\r\n",
            431,
        ),
        (
            b"POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: unknown, chunked\r\n\r\n",
            501,
        ),
        (b"GET / HTTP/2.0\r\n\r\n", 505),
    ];
    for (index, &(raw, code)) in cases.iter().enumerate() {
        let io = stream(raw, 1);
        let out = io.inner.output.clone();
        let mut s = ServerConnection::with_config(
            io,
            ServerConfig {
                limits: Limits {
                    fields: 3,
                    ..Default::default()
                },
                ..Default::default()
            },
        );
        let error = ready(s.read_request()).unwrap_err();
        assert_eq!(error.rejection_status().unwrap().get(), code);
        match index {
            0 => assert!(matches!(error, ReadHeadError::Truncated)),
            2 | 3 => {
                assert_eq!(error.to_string(), "rejected HTTP head");
                let source = error
                    .source()
                    .unwrap()
                    .downcast_ref::<HeadDecodeError>()
                    .unwrap();
                if index == 2 {
                    assert!(matches!(
                        source,
                        HeadDecodeError::Framing {
                            source: FramingError::Ambiguous
                        }
                    ))
                } else {
                    assert!(matches!(
                        source,
                        HeadDecodeError::Framing {
                            source: FramingError::Length {
                                source: ContentLengthError::DifferentValues {
                                    first: 1,
                                    second: 2,
                                    ..
                                }
                            }
                        }
                    ))
                }
            }
            _ => assert!(matches!(error, ReadHeadError::Wire { .. })),
        }
        ready(s.reject(StatusCode::new(code).unwrap())).unwrap();
        assert!(
            String::from_utf8_lossy(out.borrow_mut().make_contiguous()).starts_with(&format!(
                "HTTP/1.1 {code} \r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
            ))
        );
        assert!(ready(s.read_request()).is_err());
    }
}
#[test]
fn body_failures_are_terminal() {
    for (index, raw) in [
        b"HTTP/1.1 200 x\r\nContent-Length: 2\r\n\r\na".as_slice(),
        b"HTTP/1.1 200 x\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n",
        b"HTTP/1.1 200 x\r\nTransfer-Encoding: chunked\r\n\r\nq\r\n",
    ]
    .into_iter()
    .enumerate()
    {
        let mut c = ClientConnection::new(stream(raw, 1));
        get(&mut c);
        ready(c.read_response()).unwrap();
        if index == 0 {
            assert!(matches!(ready(c.read_body()), Ok(BodyEvent::Data(_))))
        }
        let err = ready(c.read_body()).unwrap_err();
        match index {
            0 => assert!(matches!(err, ReadBodyError::Short { remaining: 1 })),
            1 => assert!(matches!(err, ReadBodyError::TruncatedChunk)),
            _ => assert!(matches!(
                err,
                ReadBodyError::Chunk {
                    source: ChunkDecodeError::MissingSize
                }
            )),
        }
        assert!(!c.is_reusable());
        assert!(ready(c.read_body()).is_err());
    }
}
#[test]
fn transport_progress_and_cancellation() {
    for accepted in [0, 3] {
        let mut io = stream(b"", 1);
        io.inner.wait_after = Some(accepted);
        let mut c = ClientConnection::new(io);
        let line = line(b"GET / HTTP/1.1");
        let h = fields(&[b"host: a"]);
        pending(c.send_head(&line, &h));
        assert_eq!(c.is_reusable(), accepted == 0);
        if accepted != 0 {
            assert!(matches!(
                ready(c.send_head(&line, &h)),
                Err(SendRequestError::State {
                    source: StateError::Interrupted { accepted: 3 }
                })
            ));
        }
    }
    let mut io = stream(b"", 1);
    io.inner.wait_flush = true;
    let mut c = ClientConnection::new(io);
    pending(c.send_head(&line(b"GET / HTTP/1.1"), &fields(&[b"host: x"])));
    assert!(!c.is_reusable());
    for refuse in [true, false] {
        let mut io = stream(b"", 1);
        io.inner.fault_write = !refuse;
        io.inner.refuse = refuse;
        let mut c = ClientConnection::new(io);
        let err = ready(c.send_head(&line(b"GET / HTTP/1.1"), &fields(&[b"host: x"]))).unwrap_err();
        if refuse {
            assert!(matches!(
                err,
                SendRequestError::Transport {
                    source: WriteError::NoProgress { accepted: 0 }
                }
            ))
        } else {
            assert_eq!(
                err.source()
                    .unwrap()
                    .downcast_ref::<io::Error>()
                    .unwrap()
                    .kind(),
                io::ErrorKind::BrokenPipe
            )
        }
        assert!(c.is_reusable());
    }
    for input in [b"".as_slice(), b"G"] {
        let mut io = stream(input, 1);
        io.inner.fault_read = true;
        let mut s = ServerConnection::new(io);
        assert!(
            matches!(ready(s.read_request()), Err(ReadHeadError::Read { started, .. }) if started != input.is_empty())
        );
    }
}

#[test]
fn semantic_roundtrip_and_length_policy() {
    for (method, raw) in [
        ("GET", "/path?q"),
        ("OPTIONS", "*"),
        ("CONNECT", "example:443"),
    ] {
        let input = format!("{method} {raw} HTTP/1.1\r\nHost: example:443\r\n\r\n");
        let mut origin = ServerConnection::new(stream(input.as_bytes(), 1));
        let head = ready(origin.read_request())
            .unwrap()
            .unwrap()
            .into_semantics(iku_uri::Scheme::HTTPS, None)
            .unwrap();
        let (mut c, mut s) = pair(1);
        ready(c.send_request(head)).unwrap();
        let received = ready(s.read_request()).unwrap().unwrap();
        assert_eq!(received.head.line().raw_target(), raw.as_bytes());
        assert_eq!(received.body, Body::None);
        ready(s.reject(StatusCode::new(411).unwrap())).unwrap();
        let rejected = ready(c.read_response()).unwrap();
        assert_eq!(
            rejected.body,
            Body::Fixed(iku_semantics::content_length::ContentLength::new(0))
        );
        assert_eq!(rejected.head.into_semantics().status().get(), 411);
        assert_eq!(ready(c.read_body()).unwrap(), BodyEvent::End);
        assert!(!c.is_reusable());
        assert!(!s.is_reusable());
    }
}

#[test]
fn limits_and_request_cancellation() {
    let raw = b"GET / HTTP/1.1\r\nHost: a\r\n\r\n";
    let mut io = stream(&raw[..8], 8192);
    io.inner.wait_read = true;
    let input = io.inner.input.clone();
    let mut server = ServerConnection::with_config(
        io,
        ServerConfig {
            limits: Limits {
                section: raw.len(),
                ..Default::default()
            },
            ..Default::default()
        },
    );
    pending(server.read_request());
    assert!(!server.is_reusable());
    input.borrow_mut().extend(&raw[8..]);
    input.borrow_mut().extend(raw);
    let request = ready(server.read_request()).unwrap().unwrap();
    assert_eq!(request.head.line().raw_target(), b"/");
    assert_eq!(input.borrow().len(), raw.len() - 8);
    ready(server.send_response(response(204, &[]))).unwrap();
    ready(server.read_request()).unwrap().unwrap();

    let mut limited = ServerConnection::with_config(
        stream(raw, 8192),
        ServerConfig {
            limits: Limits {
                section: raw.len() - 1,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    let err = ready(limited.read_request()).unwrap_err();
    assert_eq!(err.rejection_status().unwrap().get(), 431);
    let ReadHeadError::Wire {
        source:
            HeadDecodeError::Fields {
                source:
                    kyouko_wire::fields::FieldError::Syntax {
                        source: kyouko_wire::line::SyntaxError::SectionLimit { limit },
                    },
            },
    } = err
    else {
        panic!("unexpected rejection {err:?}")
    };
    assert_eq!(limit, raw.len() - 1);
}

#[test]
fn incomplete_chunked_request_cannot_drain_or_switch() {
    let request = concat!(
        "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n",
        "Connection: Upgrade\r\nUpgrade: websocket\r\n\r\n0\r\n\r\n",
    );
    let mut server = ServerConnection::with_config(
        stream(request.as_bytes(), 8192),
        ServerConfig {
            max_unread_drain_bytes: 1024,
            ..Default::default()
        },
    );
    ready(server.read_request()).unwrap().unwrap();
    let upgrade = response(101, &[b"Connection: upgrade", b"upgrade: websocket"]);
    assert!(matches!(
        ready(server.send_response(upgrade)),
        Err(SendResponseError::Policy {
            source: PolicyError::UnfinishedRequest
        })
    ));
    ready(server.send_response(response(204, &[]))).unwrap();
    assert!(!server.is_reusable());
}

#[test]
fn peer_cannot_choose_an_unoffered_protocol() {
    for (upgrade, expected) in [
        ("other", PolicyError::Unoffered),
        ("example/v1", PolicyError::Unoffered),
        ("", PolicyError::MissingProtocol),
    ] {
        let raw = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: {upgrade}\r\n\r\nraw"
        );
        let mut client = ClientConnection::new(stream(raw.as_bytes(), 8192));
        ready(client.send_head(
            &line(b"GET / HTTP/1.1"),
            &fields(&[b"host: a", b"connection: upgrade", b"upgrade: example/V1"]),
        ))
        .unwrap();
        let Err(ReadHeadError::Policy { source }) = ready(client.read_response()) else {
            panic!("invalid switch accepted")
        };
        assert_eq!(source, expected);
        assert!(client.into_upgraded().is_err());
    }
}

#[test]
fn cancelled_chunk_prefix_cannot_be_replayed() {
    let mut io = stream(
        b"POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r",
        1,
    );
    io.inner.wait_read = true;
    let input = io.inner.input.clone();
    let mut s = ServerConnection::new(io);
    ready(s.read_request()).unwrap().unwrap();
    pending(s.read_body());
    input.borrow_mut().extend(b"\nabc\r\n0\r\n\r\n");
    data(|| ready(s.read_body()).unwrap(), b"abc", false);
}

#[test]
fn fixed_upload_and_http10_response_policy() {
    let (mut c, mut s) = pair(1);
    ready(c.send_head(
        &line(b"POST / HTTP/1.1"),
        &fields(&[b"host: a", b"content-length: 4"]),
    ))
    .unwrap();
    ready(c.write_body(b"ab")).unwrap();
    ready(c.write_body(b"cd")).unwrap();
    ready(c.finish_body(&Fields::new())).unwrap();
    ready(s.read_request()).unwrap().unwrap();
    data(|| ready(s.read_body()).unwrap(), b"abcd", false);
    ready(s.send_response(response(204, &[b"connection: close"]))).unwrap();
    ready(c.read_response()).unwrap();
    assert!(!c.is_reusable() && !s.is_reusable());
    for (extra, reuse) in [
        ("", false),
        ("Connection: keep-alive\r\n", true),
        ("Connection: keep-alive\r\nConnection: close\r\n", false),
    ] {
        let raw = format!("HTTP/1.0 200 OK\r\nContent-Length: 0\r\n{extra}\r\n");
        let mut client = ClientConnection::new(stream(raw.as_bytes(), 1));
        ready(client.send_head(
            &line(b"GET / HTTP/1.0"),
            &fields(&[b"host: example", b"connection: keep-alive"]),
        ))
        .unwrap();
        ready(client.read_response()).unwrap();
        assert_eq!(client.is_reusable(), reuse);
    }
}
