//! Connection policy tests for persistence, upgrades, and request limits.

mod support;

use iku_semantics::{connection::options, field::FieldName, head::RequestHead, status::StatusCode};
use kyouko_connection::{
    ClientConnection, PolicyError, ReadHeadError, ServerConfig, ServerConnection, body::BodyEvent,
    client::SendRequestError, server::SendResponseError,
};
use kyouko_wire::{
    Limits,
    fields::Fields,
    framing::Body,
    head::{Head, HeadDecoder, Http1, Incoming},
    line::RequestLine,
};
use nitori_call::Receiver;
use nitori_io::{Flush, Read, Write};
use std::io;
use support::{Stream, fields, ready, response};

struct Duplex<'a> {
    input: &'a [u8],
    output: Vec<u8>,
}
impl io::Read for Duplex<'_> {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        self.input.read(dst)
    }
}
impl io::Write for Duplex<'_> {
    fn write(&mut self, src: &[u8]) -> io::Result<usize> {
        self.output.write(src)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn stream(input: &[u8]) -> Stream<Duplex<'_>> {
    Stream::new(
        Duplex {
            input,
            output: Vec::new(),
        },
        8192,
    )
}

fn closing_response(request: &[u8], code: u16, lines: &[&[u8]]) -> Fields {
    let mut io = stream(request);
    let mut server = ServerConnection::with_config(
        &mut io,
        ServerConfig {
            allow_http10: true,
            ..Default::default()
        },
    );
    let request = ready(server.read_request()).unwrap().unwrap();
    let body = ready(server.send_response(response(code, lines))).unwrap();
    if code == 200 {
        assert_eq!(body, Body::UntilClose);
        ready(server.finish_body(&Fields::new())).unwrap();
    } else {
        assert_eq!(body, Body::None);
    }
    assert!(!server.is_reusable());
    assert!(ready(server.read_request()).is_err());

    let mut wire = io.inner.output.as_slice();
    let mut decoder = HeadDecoder::new(
        Incoming::Response(request.head.line().method().clone()),
        Limits::default(),
    )
    .with_http10(true);
    let received = decoder.decode(&mut wire).unwrap().unwrap();
    assert!(wire.is_empty());
    assert_eq!(received.body, body);
    let Head::Response(reply) = received.head else {
        unreachable!()
    };
    assert_eq!(reply.line.status.get(), code);
    reply.fields
}

#[test]
fn close_removes_keep_alive_from_all_lines_and_preserves_other_options() {
    let cases: &[(&[u8], u16)] = &[
        (
            b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nabc",
            204,
        ),
        (b"GET / HTTP/1.1\r\nHost: a\r\n\r\n", 200),
        (
            b"GET / HTTP/1.1\r\nHost: a\r\nConnection: close\r\n\r\n",
            204,
        ),
        (b"GET / HTTP/1.0\r\n\r\n", 204),
    ];
    let variants: &[&[&[u8]]] = &[
        &[b"Connection: keep-alive", b"Keep-Alive: timeout=5"],
        &[b"Connection: keep-alive, x-hop", b"Keep-Alive: timeout=5"],
        &[b"Connection: keep-alive, close", b"Keep-Alive: timeout=5"],
        &[b"Keep-Alive: timeout=5"],
        &[b"Connection: close", b"Keep-Alive: timeout=5"],
        &[b"Connection: keep-alive, close"],
        &[b"Connection: close", b"Connection: CLOSE"],
        &[
            b"Connection: KeEp-AlIvE",
            b"Connection: x-hop, KEEP-ALIVE, CLOSE, close",
            b"Connection: close, y-hop",
            b"Keep-Alive: timeout=5",
            b"Keep-Alive: max=10",
        ],
    ];
    for &(request, code) in cases {
        for &lines in variants {
            let supplied = fields(lines);
            let output = closing_response(request, code, lines);
            assert!(!output.contains(&FieldName::KEEP_ALIVE));
            assert!(
                output
                    .get_all(&FieldName::CONNECTION)
                    .all(|v| !v.is_empty())
            );
            let tokens = |fields: &Fields| {
                options(fields)
                    .map(|item| item.unwrap().as_bytes().to_ascii_lowercase())
                    .collect::<Vec<_>>()
            };
            let mut actual = tokens(&output);
            assert_eq!(actual.iter().filter(|t| *t == b"close").count(), 1);
            actual.retain(|t| t != b"close");
            let mut expected = tokens(&supplied);
            expected.retain(|t| t != b"keep-alive" && t != b"close");
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn existing_close_and_other_options_keep_their_spelling_and_order() {
    let lines: &[&[u8]] = &[
        b"Connection: x-hop,\tCLOSE",
        b"X-Hop: test",
        b"Connection: y-hop",
    ];
    let output = closing_response(b"GET / HTTP/1.1\r\nHost: a\r\n\r\n", 204, lines);
    assert_eq!(output, fields(lines));
}

#[test]
fn unmarked_upgrade_is_advisory_on_ordinary_responses() {
    for (code, reason) in [(426, "Upgrade Required"), (200, "OK")] {
        let input =
            format!("HTTP/1.1 {code} {reason}\r\nUpgrade: h2c\r\nContent-Length: 0\r\n\r\n");
        let mut client = ClientConnection::new(stream(input.as_bytes()));
        let line = RequestLine::parse(b"GET / HTTP/1.1").unwrap();
        ready(client.send_head(&line, &fields(&[b"Host: a"]))).unwrap();
        let reply = ready(client.read_response()).unwrap();
        assert_eq!(reply.head.line.status.get(), code);
        assert!(reply.head.fields.contains(&FieldName::UPGRADE));
        assert!(client.is_reusable());
        assert!(client.into_upgraded().is_err());
    }
}

#[test]
fn unmarked_request_cannot_authorize_switch_and_outgoing_heads_stay_strict() {
    let mut server =
        ServerConnection::new(stream(b"GET / HTTP/1.1\r\nHost: a\r\nUpgrade: h2c\r\n\r\n"));
    let request = ready(server.read_request()).unwrap().unwrap();
    assert!(request.head.fields().contains(&FieldName::UPGRADE));
    let switch = response(101, &[b"Connection: upgrade", b"Upgrade: h2c"]);
    assert!(matches!(
        ready(server.send_response(switch)),
        Err(SendResponseError::Policy {
            source: PolicyError::Unoffered
        })
    ));
    for code in [101, 426] {
        assert!(matches!(
            ready(server.send_response(response(code, &[b"Upgrade: h2c"]))),
            Err(SendResponseError::Policy {
                source: PolicyError::MissingOption
            })
        ));
    }
    ready(server.send_response(response(204, &[]))).unwrap();
    assert!(server.is_reusable());

    let mut client = ClientConnection::new(stream(b"HTTP/1.1 101 Switch\r\nUpgrade: h2c\r\n\r\n"));
    let line = RequestLine::parse(b"GET / HTTP/1.1").unwrap();
    let missing = fields(&[b"Host: a", b"Upgrade: h2c"]);
    assert!(matches!(
        ready(client.send_head(&line, &missing)),
        Err(SendRequestError::Policy {
            source: PolicyError::MissingOption
        })
    ));
    let offer = fields(&[b"Host: a", b"Connection: upgrade", b"Upgrade: h2c"]);
    ready(client.send_head(&line, &offer)).unwrap();
    assert!(matches!(
        ready(client.read_response()),
        Err(ReadHeadError::Policy {
            source: PolicyError::MissingOption
        })
    ));
    assert!(client.into_upgraded().is_err());
}

#[test]
fn expect_requires_continue_before_switch_even_after_completed_upload() {
    let mut server = ServerConnection::new(stream(
        concat!(
            "POST / HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\nContent-Length: 1\r\n",
            "Connection: upgrade\r\nUpgrade: h2c\r\n\r\nx",
        )
        .as_bytes(),
    ));
    assert!(
        ready(server.read_request())
            .unwrap()
            .unwrap()
            .expect_continue
    );
    assert!(matches!(
        ready(server.read_body()).unwrap(),
        BodyEvent::Data(_)
    ));
    assert_eq!(ready(server.read_body()).unwrap(), BodyEvent::End);
    let switch = || response(101, &[b"Connection: upgrade", b"Upgrade: h2c"]);
    assert!(matches!(
        ready(server.send_response(switch())),
        Err(SendResponseError::Policy {
            source: PolicyError::MissingContinue
        })
    ));
    ready(server.send_continue()).unwrap();
    assert_eq!(
        ready(server.send_response(switch())).unwrap(),
        Body::Upgrade
    );
    server.into_upgraded().unwrap();

    let mut client = ClientConnection::new(stream(
        b"HTTP/1.1 101 Switch\r\nConnection: upgrade\r\nUpgrade: h2c\r\n\r\n",
    ));
    let line = RequestLine::parse(b"POST / HTTP/1.1").unwrap();
    let offer = fields(&[
        b"Host: a",
        b"Expect: 100-continue",
        b"Content-Length: 1",
        b"Connection: upgrade",
        b"Upgrade: h2c",
    ]);
    ready(client.send_head(&line, &offer)).unwrap();
    client.continue_after_timeout().unwrap();
    ready(client.write_body(b"x")).unwrap();
    ready(client.finish_body(&Fields::new())).unwrap();
    assert!(matches!(
        ready(client.read_response()),
        Err(ReadHeadError::Policy {
            source: PolicyError::MissingContinue
        })
    ));
}

#[test]
fn public_futures_are_send_for_send_receivers() {
    fn check_send(_: impl Future + Send) {}
    fn check<Io: Receiver + Unpin + Send>(
        client: &mut ClientConnection<Io>,
        server: &mut ServerConnection<Io>,
        request: RequestHead<Http1>,
        line: &RequestLine,
    ) where
        Io::Family: Read<Metadata = ()> + Write<()> + Flush,
    {
        let fields = Fields::new();
        check_send(client.send_request(request));
        check_send(client.send_head(line, &fields));
        check_send(client.write_body(b"x"));
        check_send(client.finish_body(&fields));
        check_send(client.read_response());
        check_send(client.read_body());
        check_send(server.read_request());
        check_send(server.read_body());
        check_send(server.send_continue());
        check_send(server.send_response(response(200, &[])));
        check_send(server.write_body(b"x"));
        check_send(server.finish_body(&fields));
        check_send(server.reject(StatusCode::new(400).unwrap()));
    }
    let _ = check::<Stream<Duplex<'static>>>;
}

#[test]
fn oversized_request_line_maps_to_the_head_limit_status() {
    use kyouko_connection::ServerConfig;
    use kyouko_wire::{head::HeadDecodeError, line::SyntaxError};

    let config = ServerConfig {
        limits: Limits {
            line: 16,
            ..Limits::default()
        },
        ..ServerConfig::default()
    };
    let mut server =
        ServerConnection::with_config(stream(b"GET /too-long HTTP/1.1\r\nHost: a\r\n\r\n"), config);
    let error = ready(server.read_request()).unwrap_err();
    assert_eq!(error.rejection_status().unwrap().get(), 431);
    assert!(matches!(
        error,
        ReadHeadError::Wire {
            source: HeadDecodeError::Syntax {
                source: SyntaxError::LineLimit { limit: 16 }
            }
        }
    ));
}
