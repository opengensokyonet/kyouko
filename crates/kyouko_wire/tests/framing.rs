//! Request and response framing tests for body lengths and transfer codings.

use iku_semantics::{
    content_length::{ContentLength, ContentLengthError},
    method::Method,
    status::StatusCode,
};
use kyouko_wire::{
    Limits,
    fields::{FieldError, FieldLineError, Fields, parse_field},
    framing::{Body, FramingError as F, Message, decide},
    head::{
        Head, HeadDecodeError, HeadDecoder, Incoming, RequestEncodeError, ResponseEncodeError,
        encode_request, encode_response,
    },
    line::{HttpVersion::*, RequestLine, StatusLine, SyntaxError},
};

fn fields(lines: &str) -> Fields {
    let mut fields = Fields::new();
    for line in lines.lines() {
        fields.append(parse_field(line.as_bytes()).unwrap());
    }
    fields
}
fn request(lines: &str) -> Result<Body, F> {
    decide(Http11, Message::Request, &fields(lines))
}
fn fixed(n: u64) -> Body {
    Body::Fixed(ContentLength::new(n))
}

#[test]
fn lengths_are_compared_as_numbers_and_forwarded_once() {
    for lines in [
        "Content-Length:42",
        "content-length:42, 042",
        "Content-length:042\nContent-Length: 42,42",
    ] {
        let fields = fields(&format!("Host: h\n{lines}"));
        let mut out = Vec::new();
        let line = RequestLine::parse(b"POST / HTTP/1.1").unwrap();
        assert_eq!(encode_request(&line, &fields, &mut out).unwrap(), fixed(42));
        assert_eq!(
            out,
            b"POST / HTTP/1.1\r\nhost: h\r\ncontent-length: 42\r\n\r\n"
        );
    }
    assert_eq!(request("Content-Length:0").unwrap(), fixed(0));
    assert_eq!(
        request("Content-Length:18446744073709551615").unwrap(),
        fixed(u64::MAX)
    );
    for text in [
        "content-length: 42,0041",
        "content-length:42\ncontent-length:41",
    ] {
        assert!(matches!(
            request(text),
            Err(F::Length {
                source: ContentLengthError::DifferentValues {
                    member: 1,
                    first: 42,
                    second: 41
                }
            })
        ));
    }
}
#[test]
fn bad_decimal_diagnostics() {
    for (text, index, byte) in [
        ("+1", 0, b'+'),
        ("-1", 0, b'-'),
        ("0x10", 1, b'x'),
        ("0 1", 1, b' '),
        ("1\t0", 1, b'\t'),
        ("1.0", 1, b'.'),
    ] {
        assert!(
            matches!(request(&format!("Content-Length:{text}")),Err(F::Length{source:ContentLengthError::NotDecimal{member:0,index:i,byte:b}}) if i==index && b==byte)
        );
    }
    assert!(matches!(
        request("Content-Length: 18446744073709551616"),
        Err(F::Length {
            source: ContentLengthError::OutOfRange { member: 0 }
        })
    ));
    assert!(matches!(
        request("Content-Length:"),
        Err(F::Length {
            source: ContentLengthError::Empty
        })
    ));
    for list in ["1,", ",1", "1,,1", "1, \t ,1", "1\nContent-Length:"] {
        assert!(matches!(
            request(&format!("Content-Length:{list}")),
            Err(F::EmptyLengthMember)
        ));
    }
}
#[test]
fn ordered_transfer_stack_spans_lines() {
    for coding in [
        "chunked",
        "GZip,\tChUNked",
        "x-compress, x-gzip, deflate, chunked",
        "compress\nTransfer-Encoding: chunked",
    ] {
        assert_eq!(
            request(&format!("Transfer-Encoding:{coding}")).unwrap(),
            Body::Chunked
        );
    }
    for coding in ["chunked,chunked", "chunked\ntransfer-encoding: CHUNKED"] {
        assert!(matches!(
            request(&format!("Transfer-Encoding:{coding}")),
            Err(F::DuplicateChunked)
        ));
    }
    assert!(matches!(
        request("transfer-encoding: chunked,gzip"),
        Err(F::NonFinalChunked)
    ));
    assert!(matches!(
        request("transfer-encoding: gzip,unknown,chunked"),
        Err(F::UnknownCoding { index: 1 })
    ));
    assert!(matches!(
        request("transfer-encoding: gzip"),
        Err(F::UnboundedRequest)
    ));
    for coding in ["", "chunked,", ",chunked", "gzip,,chunked"] {
        assert!(matches!(
            request(&format!("transfer-encoding:{coding}")),
            Err(F::EmptyCoding)
        ));
    }
    for coding in ["chunked;foo", "gzip;level=1, chunked"] {
        assert!(matches!(
            request(&format!("transfer-encoding:{coding}")),
            Err(F::CodingParameters)
        ));
    }
    assert!(matches!(
        decide(
            Http10,
            Message::Request,
            &fields("Transfer-Encoding:chunked")
        ),
        Err(F::Http10Transfer)
    ));
}
#[test]
fn ambiguous_fields_rejected_in_both_orders_and_directions() {
    for lines in [
        "Content-Length: 4\nTransfer-Encoding: chunked",
        "TRANSFER-ENCODING: chunked\ncontent-length: 0",
        "Transfer-Encoding: gzip\nContent-Length: bad\nTransfer-Encoding: chunked",
    ] {
        let fields = fields(&format!("Host:x\n{lines}"));
        let line = RequestLine::parse(b"POST / HTTP/1.1").unwrap();
        let mut output = b"prior".to_vec();
        assert!(matches!(
            encode_request(&line, &fields, &mut output),
            Err(RequestEncodeError::Framing {
                source: F::Ambiguous
            })
        ));
        assert_eq!(output, b"prior");
        for message in [
            Message::Request,
            Message::Response {
                method: &Method::HEAD,
                status: StatusCode::new(200).unwrap(),
            },
            Message::Response {
                method: &Method::CONNECT,
                status: StatusCode::new(200).unwrap(),
            },
        ] {
            assert!(matches!(
                decide(Http11, message, &fields),
                Err(F::Ambiguous)
            ));
        }
    }
}

#[test]
fn malformed_head_rejects_at_same_position_for_every_fragment_size() {
    for (i, bad) in [
        "Content-Length:4\r\nTransfer-Encoding:chunked",
        "Transfer-Encoding:chunked\r\nContent-Length:0",
        "Transfer-Encoding:chunked\r\nTransfer-Encoding: chunked",
        "Transfer-Encoding : chunked",
        "Transfer-Encoding: gzip\r\n chunked",
        "Content-Length: 0\nX: y",
        "Content-Length: 5\r\nContent-Length: 0",
    ]
    .iter()
    .enumerate()
    {
        let text = format!("POST / HTTP/1.1\r\nHost:x\r\n{bad}\r\n\r\n");
        let bytes = format!("{text}unchanged");
        for width in 1..=bytes.len() {
            let mut decoder = HeadDecoder::new(Incoming::Request, Limits::default());
            let mut used = 0;
            let mut rejected = false;
            for mut part in bytes.as_bytes().chunks(width) {
                let len = part.len();
                let result = decoder.decode(&mut part);
                used += len - part.len();
                match result {
                    Ok(None) => assert!(part.is_empty()),
                    Ok(Some(_)) => panic!("accepted {bad}"),
                    Err(err) => {
                        match (i, err) {
                            (
                                0 | 1,
                                HeadDecodeError::Framing {
                                    source: F::Ambiguous,
                                },
                            )
                            | (
                                2,
                                HeadDecodeError::Framing {
                                    source: F::DuplicateChunked,
                                },
                            )
                            | (
                                3,
                                HeadDecodeError::Fields {
                                    source:
                                        FieldError::Line {
                                            source: FieldLineError::BeforeColon,
                                        },
                                },
                            )
                            | (
                                4,
                                HeadDecodeError::Fields {
                                    source:
                                        FieldError::Line {
                                            source: FieldLineError::ObsFold,
                                        },
                                },
                            )
                            | (
                                5,
                                HeadDecodeError::Fields {
                                    source:
                                        FieldError::Syntax {
                                            source: SyntaxError::BareLf,
                                        },
                                },
                            )
                            | (
                                6,
                                HeadDecodeError::Framing {
                                    source:
                                        F::Length {
                                            source:
                                                ContentLengthError::DifferentValues {
                                                    first: 5,
                                                    second: 0,
                                                    ..
                                                },
                                        },
                                },
                            ) => {}
                            (_, err) => panic!("{err:?}"),
                        }
                        let expected = match i {
                            3 | 4 => text.len() - 2,
                            5 => text.find("\nX").unwrap() + 1,
                            _ => text.len(),
                        };
                        assert_eq!(used, expected);
                        let before = part;
                        assert!(matches!(
                            decoder.decode(&mut part),
                            Err(HeadDecodeError::Syntax {
                                source: SyntaxError::Failed { .. }
                            })
                        ));
                        assert_eq!(part, before);
                        rejected = true;
                        break;
                    }
                }
            }
            assert!(rejected);
        }
    }
}
#[test]
fn client_server_share_response_boundaries_and_check_sender_prohibitions() {
    for (method, code, field, expected) in [
        ("HEAD", 200, "Content-Length:42", Body::None),
        ("HEAD", 200, "Transfer-Encoding:chunked", Body::None),
        ("GET", 100, "", Body::None),
        ("GET", 101, "", Body::Upgrade),
        ("GET", 103, "Content-Length:2", Body::None),
        ("GET", 204, "Transfer-Encoding:chunked", Body::None),
        ("GET", 304, "Content-Length:42", Body::None),
        ("GET", 304, "Transfer-Encoding:chunked", Body::None),
        ("CONNECT", 200, "Content-Length:7", Body::Tunnel),
        ("CONNECT", 201, "Transfer-Encoding:chunked", Body::Tunnel),
        ("CONNECT", 204, "", Body::Tunnel),
        ("CONNECT", 407, "Content-Length:7", fixed(7)),
        ("GET", 200, "", Body::UntilClose),
        ("GET", 200, "Transfer-Encoding:gzip", Body::UntilClose),
        ("GET", 200, "Transfer-Encoding:chunked", Body::Chunked),
        ("GET", 200, "Content-Length:9", fixed(9)),
    ] {
        let target = if method == "CONNECT" { "h:443" } else { "/" };
        let request = RequestLine::parse(format!("{method} {target} HTTP/1.1").as_bytes()).unwrap();
        let status = StatusLine::new(Http11, StatusCode::new(code).unwrap(), b"").unwrap();
        let mut out = Vec::new();
        let sent = encode_response(&request, &status, &fields(field), &mut out);
        if !field.is_empty() && (code < 200 || code == 204 || expected == Body::Tunnel) {
            assert!(out.is_empty());
            match (field.starts_with("Content"), sent) {
                (true, Err(ResponseEncodeError::ForbiddenLength))
                | (false, Err(ResponseEncodeError::ForbiddenTransfer)) => {}
                (_, other) => panic!("{other:?}"),
            }
            out = format!("HTTP/1.1 {code} \r\n{field}\r\n\r\n").into_bytes();
        } else {
            assert_eq!(sent.unwrap(), expected)
        }
        let mut d = HeadDecoder::new(
            Incoming::Response(request.method().clone()),
            Limits::default(),
        );
        let last = out.pop().unwrap();
        for byte in out {
            assert!(d.decode(&mut [byte].as_slice()).unwrap().is_none())
        }
        let suffix = [last, 1, 2, 3];
        let mut input = suffix.as_slice();
        let received = d.decode(&mut input).unwrap().unwrap();
        assert_eq!(input, &[1, 2, 3]);
        assert_eq!(received.body, expected);
        let Head::Response(response) = received.head else {
            panic!()
        };
        assert_eq!(response.into_semantics().status().get(), code);
    }
}
#[test]
fn http10_disallows_transfer_even_with_http11_status() {
    let request = RequestLine::parse(b"GET / HTTP/1.0").unwrap();
    let response = StatusLine::parse(b"HTTP/1.1 200 OK").unwrap();
    assert!(matches!(
        encode_response(
            &request,
            &response,
            &fields("Transfer-Encoding:chunked"),
            &mut vec![]
        ),
        Err(ResponseEncodeError::Framing {
            source: F::Http10Transfer
        })
    ));
    assert_eq!(
        decide(
            Http10,
            Message::Response {
                method: &Method::GET,
                status: response.status
            },
            &Fields::new()
        )
        .unwrap(),
        Body::UntilClose
    );
}

#[test]
fn malformed_and_unknown_codings_are_distinct() {
    use iku_semantics::token::TokenError;
    assert!(matches!(request("Transfer-Encoding: gzip, chu nked"),
        Err(F::CodingSyntax{index:1,source:TokenError::InvalidCharacter{source}}) if source.index()==3 && source.byte()==b' '));
    assert!(matches!(
        request("Transfer-Encoding: gzip, other"),
        Err(F::UnknownCoding { index: 1 })
    ));
}

#[test]
fn connect_host_must_match_before_any_write() {
    use kyouko_wire::head::RequestHostError;
    let line = RequestLine::parse(b"CONNECT example.org:443 HTTP/1.1").unwrap();
    let mut out = b"prior".to_vec();
    assert!(matches!(
        encode_request(&line, &Fields::new(), &mut out),
        Err(RequestEncodeError::Host {
            source: RequestHostError::MissingHost
        })
    ));
    assert!(matches!(
        encode_request(&line, &fields("Host: \t"), &mut out),
        Err(RequestEncodeError::EmptyConnectHost)
    ));
    for name in ["example.org", "example.org:80", "other.org:443"] {
        assert!(matches!(
            encode_request(&line, &fields(&format!("Host: {name}")), &mut out),
            Err(RequestEncodeError::ConnectHostMismatch)
        ));
    }
    assert_eq!(out, b"prior");
    assert_eq!(
        encode_request(&line, &fields("Host: example.org:443"), &mut out).unwrap(),
        Body::None
    );
    assert_eq!(
        out,
        b"priorCONNECT example.org:443 HTTP/1.1\r\nhost: example.org:443\r\n\r\n"
    );
    let ipv6 = RequestLine::parse(b"CONNECT [::1]:443 HTTP/1.1").unwrap();
    encode_request(&ipv6, &fields("Host: [::1]:443"), &mut out).unwrap();
}

#[test]
fn informational_responses_require_http11_clients() {
    let old = RequestLine::parse(b"GET / HTTP/1.0").unwrap();
    let current = RequestLine::parse(b"GET / HTTP/1.1").unwrap();
    for code in [100, 101, 103, 199] {
        for version in [Http10, Http11] {
            let mut out = b"prior".to_vec();
            let line = StatusLine::new(version, StatusCode::new(code).unwrap(), b"").unwrap();
            assert!(matches!(
                encode_response(&old, &line, &Fields::new(), &mut out),
                Err(ResponseEncodeError::Http10Informational)
            ));
            assert_eq!(out, b"prior");
            if version == Http11 {
                encode_response(&current, &line, &Fields::new(), &mut out).unwrap();
            }
        }
    }
    let success = StatusLine::parse(b"HTTP/1.0 200 OK").unwrap();
    assert_eq!(
        encode_response(&old, &success, &Fields::new(), &mut vec![]).unwrap(),
        Body::UntilClose
    );
}

#[test]
fn connect_tunnel_requires_unambiguous_well_formed_fields() {
    let message = Message::Response {
        method: &Method::CONNECT,
        status: StatusCode::new(200).unwrap(),
    };
    assert!(matches!(
        decide(Http11, message, &fields("Content-Length: +1")),
        Err(F::Length {
            source: ContentLengthError::NotDecimal { index: 0, .. }
        })
    ));
    assert!(matches!(
        decide(
            Http11,
            message,
            &fields("Transfer-Encoding: chunked,chunked")
        ),
        Err(F::DuplicateChunked)
    ));
    assert!(matches!(
        decide(Http11, message, &fields("Content-Length: 1,2")),
        Err(F::Length {
            source: ContentLengthError::DifferentValues {
                first: 1,
                second: 2,
                ..
            }
        })
    ));
}
