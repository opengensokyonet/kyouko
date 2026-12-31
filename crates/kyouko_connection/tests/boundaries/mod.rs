//! Request preparation, initial input and transport handoff.
use super::*;
use bytes::{Bytes, BytesMut};
use kyouko_connection::{
    DetachedIo,
    client::{PrepareHeadError, PreparedHead},
};
use kyouko_wire::{
    fields::FieldError,
    head::{HeadDecoder, Incoming, RequestEncodeError, RequestHostError},
    line::SyntaxError,
};

const GET: &[u8] = b"GET / HTTP/1.1\r\nhost: a\r\n\r\n";
const FIXED: &[u8] = b"POST / HTTP/1.1\r\nhost: a\r\ncontent-length: 3\r\n\r\n";
const CHUNKED: &[u8] = b"POST / HTTP/1.1\r\nhost: a\r\ntransfer-encoding: chunked\r\n\r\n";

fn initial(prefix: &[u8], rest: &[u8]) -> ServerConnection<Stream<Memory>> {
    ServerConnection::with_input(stream(rest, 8192), ServerConfig::default(), prefix.into())
}

#[test]
fn fragmented_head_returns_prefetched_body_before_transport_remainder() {
    for split in 1..FIXED.len() {
        // The last read fits the rest of the head and exactly the body.
        let mut io = stream(&FIXED[..split], FIXED.len() - split + 3);
        io.inner.wait_read = true;
        let input = io.inner.input.clone();
        let mut server = ServerConnection::new(io);
        pending(server.read_request());
        assert!(input.borrow().is_empty());
        *input.borrow_mut() = [&FIXED[split..], b"abc", GET].concat().into();
        let request = ready(server.read_request()).unwrap().unwrap();
        assert!(matches!(request.body, Body::Fixed(n) if n.get() == 3));
        let parts = server.into_parts();
        assert_eq!(parts.unread.as_ref(), b"abc");
        assert_eq!(parts.io.inner.input.borrow_mut().make_contiguous(), GET);
    }
}

#[test]
fn buffered_and_slice_decoding_stop_at_the_same_section_limit() {
    let bytes = [GET, b"next"].concat();
    for section in 0..GET.len() {
        let limits = Limits {
            section,
            ..Limits::default()
        };
        let mut direct = bytes.as_slice();
        let expected = HeadDecoder::new(Incoming::Request, limits)
            .decode(&mut direct)
            .unwrap_err();
        let mut server = ServerConnection::with_config(
            stream(&bytes, 8192),
            ServerConfig {
                limits,
                ..Default::default()
            },
        );
        let error = ready(server.read_request()).unwrap_err();
        assert_eq!(error.rejection_status().unwrap().get(), 431);
        let ReadHeadError::Wire { source } = error else {
            panic!("unexpected rejection {error:?}");
        };
        for cause in [source, expected] {
            let (in_fields, limit) = match cause {
                HeadDecodeError::Syntax {
                    source: SyntaxError::SectionLimit { limit },
                } => (false, limit),
                HeadDecodeError::Fields {
                    source:
                        FieldError::Syntax {
                            source: SyntaxError::SectionLimit { limit },
                        },
                } => (true, limit),
                other => panic!("unexpected rejection {other:?}"),
            };
            assert_eq!(limit, section);
            assert_eq!(in_fields, section >= b"GET / HTTP/1.1\r\n".len());
        }
        let parts = server.into_parts();
        let mut remaining = parts.unread.to_vec();
        remaining.extend(parts.io.inner.input.borrow().iter().copied());
        assert_eq!(direct, &bytes[section + 1..]);
        assert_eq!(remaining, direct);
    }
}

#[test]
fn initial_limits_and_malformed_fields_reject_without_reading_transport() {
    let long = b"GET / HTTP/1.1\r\nhost: a\r\nx-field: abcdefghijklmnopqrstuvwxyz0123456789abcdefghijklmnopqrstuvwxyz\r\n\r\n";
    let malformed = b"GET / HTTP/1.1\r\nhost: a\r\nnot a field\r\n\r\n";
    for (raw, limits, status) in [
        (
            long.as_slice(),
            Limits {
                section: 72,
                ..Limits::default()
            },
            431,
        ),
        (
            long,
            Limits {
                line: 32,
                ..Limits::default()
            },
            431,
        ),
        (
            long,
            Limits {
                fields: 1,
                ..Limits::default()
            },
            431,
        ),
        (malformed, Limits::default(), 400),
    ] {
        let io = stream(b"untouched", 8192);
        let mut server = ServerConnection::with_input(
            io,
            ServerConfig {
                limits,
                ..ServerConfig::default()
            },
            raw.into(),
        );
        let error = ready(server.read_request()).unwrap_err();
        let code = error.rejection_status().unwrap();
        assert_eq!(code.get(), status);
        ready(server.reject(code)).unwrap();
        let remaining = server.initial_input_remaining();
        let parts = server.into_parts();
        assert_eq!(parts.unread.len(), remaining);
        assert!(raw.ends_with(&parts.unread));
        assert_eq!(
            parts.io.inner.input.borrow_mut().make_contiguous(),
            b"untouched"
        );
        assert_eq!(
            parts.io.inner.output.borrow_mut().make_contiguous(),
            format!("HTTP/1.1 {status} \r\nconnection: close\r\ncontent-length: 0\r\n\r\n")
                .as_bytes()
        );
    }
}

#[test]
fn detach_after_decode_failure_preserves_only_the_unconsumed_suffix() {
    let mut server = initial(b"GET / HTTP/1.1\r\nhost: a\r\nbad\nrest", b"later");
    let error = ready(server.read_request()).unwrap_err();
    assert_eq!(error.rejection_status().unwrap().get(), 400);
    assert_eq!(server.initial_input_remaining(), 4);
    assert_eq!(server.into_parts().unread.as_ref(), b"rest");

    let mut server = initial(&[CHUNKED, b"z\r\nrest"].concat(), b"later");
    ready(server.read_request()).unwrap().unwrap();
    assert!(matches!(
        ready(server.read_body()),
        Err(ReadBodyError::Chunk { .. })
    ));
    assert_eq!(server.initial_input_remaining(), 4);
    assert_eq!(server.into_parts().unread.as_ref(), b"rest");

    let mut client = ClientConnection::new(stream(b"HTTP/1.1 200 OK\r\nbad\nrest", 8192));
    get(&mut client);
    assert!(matches!(
        ready(client.read_response()),
        Err(ReadHeadError::Wire { .. })
    ));
    assert!(!client.is_reusable());
    assert_eq!(client.into_parts().unread.as_ref(), b"rest");
}

#[test]
fn empty_prefix_and_clean_eof() {
    let mut server =
        ServerConnection::with_input(stream(b"", 1), ServerConfig::default(), BytesMut::new());
    assert_eq!(server.initial_input_remaining(), 0);
    assert!(ready(server.read_request()).unwrap().is_none());
    assert!(!server.is_reusable());
    assert!(server.into_parts().unread.is_empty());
}

#[test]
fn initial_attribution_survives_cancel_at_every_head_split() {
    for split in 0..GET.len() {
        let mut io = stream(b"", 8192);
        io.inner.wait_read = true;
        let queue = io.inner.input.clone();
        let mut server =
            ServerConnection::with_input(io, ServerConfig::default(), GET[..split].into());
        assert_eq!(server.initial_input_remaining(), split);
        pending(server.read_request());
        assert_eq!(server.initial_input_remaining(), 0);
        pending(server.read_request());
        queue.borrow_mut().extend(&GET[split..]);
        queue.borrow_mut().extend(GET);
        let request = ready(server.read_request()).unwrap().unwrap();
        assert_eq!(request.head.line(), &line(b"GET / HTTP/1.1"));
        assert_eq!(request.from_initial_input(), split != 0);
        ready(server.send_response(response(204, &[]))).unwrap();
        let next = ready(server.read_request()).unwrap().unwrap();
        assert!(!next.from_initial_input());
    }
}

#[test]
fn pipelined_heads_and_body_share_only_the_initial_prefix() {
    let prefix = [GET, GET, FIXED, b"a"].concat();
    let mut server = initial(&prefix, &[b"bc".as_slice(), GET].concat());
    for left in [GET.len() + FIXED.len() + 1, FIXED.len() + 1] {
        assert!(
            ready(server.read_request())
                .unwrap()
                .unwrap()
                .from_initial_input()
        );
        assert_eq!(server.initial_input_remaining(), left);
        ready(server.send_response(response(204, &[]))).unwrap();
    }
    let request = ready(server.read_request()).unwrap().unwrap();
    assert!(request.from_initial_input());
    assert_eq!(server.initial_input_remaining(), 1);
    for expected in [b"a".as_slice(), b"bc"] {
        assert_eq!(
            ready(server.read_body()).unwrap(),
            BodyEvent::Data(Bytes::copy_from_slice(expected))
        );
        assert_eq!(server.initial_input_remaining(), 0);
    }
    assert_eq!(ready(server.read_body()).unwrap(), BodyEvent::End);
    ready(server.send_response(response(204, &[]))).unwrap();
    assert!(
        !ready(server.read_request())
            .unwrap()
            .unwrap()
            .from_initial_input()
    );
}

#[test]
fn initial_remaining_accounts_for_chunks_trailers_and_fixed_drain() {
    let tail = b"\r\n0\r\nx-check: yes\r\n\r\n";
    let prefix = [CHUNKED, b"3\r\nabc", tail, FIXED, b"123"].concat();
    let mut server = ServerConnection::with_input(
        stream(GET, 1),
        ServerConfig {
            max_unread_drain_bytes: 3,
            ..ServerConfig::default()
        },
        prefix.as_slice().into(),
    );
    assert!(
        ready(server.read_request())
            .unwrap()
            .unwrap()
            .from_initial_input()
    );
    assert_eq!(
        ready(server.read_body()).unwrap(),
        BodyEvent::Data(Bytes::from_static(b"abc"))
    );
    assert_eq!(
        server.initial_input_remaining(),
        tail.len() + FIXED.len() + 3
    );
    assert!(matches!(
        ready(server.read_body()).unwrap(),
        BodyEvent::Trailer(_)
    ));
    assert_eq!(server.initial_input_remaining(), 2 + FIXED.len() + 3);
    assert_eq!(ready(server.read_body()).unwrap(), BodyEvent::End);
    assert_eq!(server.initial_input_remaining(), FIXED.len() + 3);
    ready(server.send_response(response(204, &[]))).unwrap();
    assert!(
        ready(server.read_request())
            .unwrap()
            .unwrap()
            .from_initial_input()
    );
    assert_eq!(server.initial_input_remaining(), 3);
    ready(server.send_response(response(204, &[]))).unwrap();
    assert_eq!(server.initial_input_remaining(), 0);
    assert!(
        !ready(server.read_request())
            .unwrap()
            .unwrap()
            .from_initial_input()
    );
}

#[test]
fn prepare_errors_preserve_wire_and_policy_causes() {
    let get = line(b"GET / HTTP/1.1");
    let missing = PreparedHead::new(&get, &Fields::new(), Limits::default()).unwrap_err();
    assert!(matches!(
        missing,
        PrepareHeadError::Encode {
            source: RequestEncodeError::Host {
                source: RequestHostError::MissingHost
            }
        }
    ));
    let limits = Limits {
        section: GET.len() - 1,
        ..Limits::default()
    };
    let host = fields(&[b"host: a"]);
    assert!(matches!(
        PreparedHead::new(&get, &host, limits).unwrap_err(),
        PrepareHeadError::Encode {
            source: RequestEncodeError::Output { .. }
        }
    ));
    for (request, headers, expected) in [
        (
            line(b"GET / HTTP/1.0"),
            fields(&[b"host: a", b"connection: upgrade", b"upgrade: chat"]),
            PolicyError::Http10Upgrade,
        ),
        (
            get,
            fields(&[b"host: a", b"expect: 100-continue"]),
            PolicyError::EmptyExpectation,
        ),
    ] {
        let error = PreparedHead::new(&request, &headers, Limits::default()).unwrap_err();
        assert!(matches!(error,PrepareHeadError::Policy{source} if source==expected));
        let mut client = ClientConnection::new(stream(b"", 8192));
        assert!(
            matches!(ready(client.send_head(&request,&headers)),Err(SendRequestError::Policy{source}) if source==expected)
        );
        assert!(client.into_parts().io.inner.output.borrow().is_empty());
    }
    let mut client = ClientConnection::with_limits(stream(b"", 8192), limits);
    assert!(matches!(
        ready(client.send_head(&line(b"GET / HTTP/1.1"), &host)),
        Err(SendRequestError::Encode {
            source: RequestEncodeError::Output { .. }
        })
    ));
    assert!(client.is_reusable());
}

#[test]
fn prepared_upload_continues_without_resending_the_head() {
    for chunked in [false, true] {
        for expect in [false, true] {
            let framing: &[u8] = if chunked {
                b"transfer-encoding: chunked"
            } else {
                b"content-length: 3"
            };
            let mut headers = vec![b"host: a".as_slice(), framing];
            if expect {
                headers.push(b"expect: 100-continue");
            }
            let request = line(b"POST / HTTP/1.1");
            let head = PreparedHead::new(&request, &fields(&headers), Limits::default()).unwrap();
            let mut io = stream(b"", 1);
            let peer = stream(b"", 8192);
            io.inner.output = peer.inner.input.clone();
            io.inner.input = peer.inner.output.clone();
            let mut server = ServerConnection::with_input(
                peer,
                ServerConfig::default(),
                head.bytes().as_ref().into(),
            );
            let received = ready(server.read_request()).unwrap().unwrap();
            assert_eq!(received.head.line(), &request);
            assert!(received.from_initial_input());
            assert_eq!(server.initial_input_remaining(), 0);
            assert_eq!(received.body, head.body());
            assert_eq!(received.expect_continue, expect);
            let mut client = head.into_connection(io);
            if expect {
                assert!(matches!(
                    ready(client.write_body(b"a")),
                    Err(WriteBodyError::State {
                        source: StateError::WrongPhase
                    })
                ));
                ready(server.send_continue()).unwrap();
                assert_eq!(
                    ready(client.read_response())
                        .unwrap()
                        .head
                        .line
                        .status
                        .get(),
                    100
                );
            }
            ready(client.write_body(b"a")).unwrap();
            ready(client.write_body(b"bc")).unwrap();
            ready(client.finish_body(&Fields::new())).unwrap();
            data(|| ready(server.read_body()).unwrap(), b"abc", false);
            ready(server.send_response(response(204, &[]))).unwrap();
            assert_eq!(
                ready(client.read_response())
                    .unwrap()
                    .head
                    .line
                    .status
                    .get(),
                204
            );
            assert!(client.is_reusable() && server.is_reusable());
        }
    }
}

#[test]
fn http11_rejects_http10_responses_even_after_interim_heads() {
    let reply = b"HTTP/1.0 204 OK\r\n\r\n";
    for interim in [false, true] {
        let head = PreparedHead::new(
            &line(b"GET / HTTP/1.1"),
            &fields(&[b"host: a"]),
            Limits::default(),
        )
        .unwrap();
        let mut input = Vec::new();
        if interim {
            input.extend_from_slice(b"HTTP/1.1 103 Early Hints\r\n\r\n");
        }
        input.extend_from_slice(reply);
        let mut client = head.into_connection(stream(&input, 8192));
        if interim {
            assert!(ready(client.read_response()).unwrap().is_interim());
        }
        assert!(matches!(
            ready(client.read_response()),
            Err(ReadHeadError::Wire {
                source: HeadDecodeError::Http10Disabled
            })
        ));
        assert!(!client.is_reusable());
    }
}

#[test]
fn prepared_requests_honor_both_peers_persistence() {
    let modern = b"HTTP/1.1 204 OK\r\n\r\n".as_slice();
    for (request, headers, reply) in [
        (
            b"GET / HTTP/1.1".as_slice(),
            fields(&[b"host: a", b"connection: close"]),
            modern,
        ),
        (b"GET / HTTP/1.0", fields(&[b"host: a"]), modern),
        (
            b"GET / HTTP/1.1",
            fields(&[b"host: a"]),
            b"HTTP/1.1 204 OK\r\nconnection: close\r\n\r\n",
        ),
        (
            b"GET / HTTP/1.0",
            fields(&[b"host: a", b"connection: keep-alive"]),
            b"HTTP/1.0 204 OK\r\n\r\n",
        ),
    ] {
        let head = PreparedHead::new(&line(request), &headers, Limits::default()).unwrap();
        let mut client = head.into_connection(stream(reply, 8192));
        assert_eq!(
            ready(client.read_response())
                .unwrap()
                .head
                .line
                .status
                .get(),
            204
        );
        assert!(!client.is_reusable());
    }
}

#[test]
fn detach_after_abandon_close_and_switch_preserves_the_entire_suffix() {
    let mut client = ClientConnection::new(stream(
        b"HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\nbodyextra",
        8192,
    ));
    get(&mut client);
    ready(client.read_response()).unwrap();
    client.abandon();
    let DetachedIo { io, unread } = client.into_parts();
    assert_eq!(unread.as_ref(), b"bodyextra");
    assert!(io.inner.input.borrow().is_empty());

    let mut server = initial(&[GET, b"trailing"].concat(), b"later");
    ready(server.read_request()).unwrap().unwrap();
    ready(server.send_response(response(204, &[b"connection: close"]))).unwrap();
    assert!(ready(server.read_request()).is_err());
    let parts = server.into_parts();
    assert_eq!(parts.unread.as_ref(), b"trailing");
    assert_eq!(
        parts.io.inner.input.borrow_mut().make_contiguous(),
        b"later"
    );

    let mut client = ClientConnection::new(stream(b"HTTP/1.1 200 OK\r\n\r\nserver", 8192));
    ready(client.send_head(&line(b"CONNECT a:443 HTTP/1.1"), &fields(&[b"host: a:443"]))).unwrap();
    assert_eq!(ready(client.read_response()).unwrap().body, Body::Tunnel);
    assert_eq!(client.into_parts().unread.as_ref(), b"server");
    let mut server = initial(b"CONNECT a:443 HTTP/1.1\r\nhost: a:443\r\n\r\nclient", b"");
    ready(server.read_request()).unwrap().unwrap();
    assert_eq!(
        ready(server.send_response(response(200, &[]))).unwrap(),
        Body::Tunnel
    );
    assert_eq!(server.into_parts().unread.as_ref(), b"client");
}

#[test]
fn detach_after_interrupted_send_returns_read_ahead_without_flushing() {
    let mut io = stream(b"", 3);
    io.inner.wait_after = Some(3);
    let mut server = ServerConnection::with_input(
        io,
        ServerConfig::default(),
        BytesMut::from([GET, GET].concat().as_slice()),
    );
    ready(server.read_request()).unwrap().unwrap();
    pending(server.send_response(response(204, &[])));
    assert!(matches!(
        ready(server.read_request()),
        Err(ReadHeadError::State {
            source: StateError::Interrupted { accepted: 3 }
        })
    ));
    let parts = server.into_parts();
    assert_eq!(parts.unread.as_ref(), GET);
    assert_eq!(parts.io.inner.output.borrow_mut().make_contiguous(), b"HTT");

    let mut io = stream(b"HTTP/1.1 100 Continue\r\n\r\nremaining", 8192);
    io.inner.wait_flush = true;
    let head = PreparedHead::new(
        &line(b"POST / HTTP/1.1"),
        &fields(&[b"host: a", b"content-length: 1", b"expect: 100-continue"]),
        Limits::default(),
    )
    .unwrap();
    let mut client = head.into_connection(io);
    assert!(ready(client.read_response()).unwrap().is_interim());
    ready(client.write_body(b"a")).unwrap();
    pending(client.finish_body(&Fields::new()));
    assert!(matches!(
        ready(client.read_response()),
        Err(ReadHeadError::State {
            source: StateError::Interrupted { accepted: 0 }
        })
    ));
    let parts = client.into_parts();
    assert_eq!(parts.unread.as_ref(), b"remaining");
    assert_eq!(parts.io.inner.output.borrow_mut().make_contiguous(), b"a");
}
