#![forbid(unsafe_code)]

use iku_semantics::{
    field::{FieldName, FieldValueError},
    host::HostFieldError,
    method::Method,
    status::ParseStatusCodeError,
    token::TokenError,
};
use iku_uri::{Authority, PathAndQueryError, Scheme};
use kyouko_wire::{
    Limits,
    fields::{
        FieldDecoder, FieldError, FieldEvent, FieldLineError, Fields, encode_fields, parse_field,
    },
    framing::Body,
    head::{Head, HeadDecodeError, HeadDecoder, Incoming, RequestHostError, encode_request},
    line::{
        FinishError,
        HttpVersion::{self, *},
        RequestLine, RequestLineError, RequestTargetError, StatusLine, StatusLineError,
        SyntaxError, Target, VersionError,
    },
    stream::{ReadHeadError, ReadHeadHostExt as _},
};
use std::error::Error;

fn server() -> HeadDecoder {
    HeadDecoder::new(Incoming::Request, Limits::default())
}

#[test]
fn eof_after_rejection_preserves_terminal_failure() {
    let mut head = server();
    head.decode(&mut b"\n".as_slice()).unwrap_err();
    assert!(head.has_started());
    assert!(matches!(head.finish(), Err(FinishError::Failed { .. })));
    let mut fields = FieldDecoder::new(Limits::default());
    fields.next(&mut b"no colon\r\n".as_slice()).unwrap_err();
    assert!(matches!(fields.finish(), Err(FinishError::Failed { .. })));
    let mut chunks = kyouko_wire::chunk::ChunkDecoder::new(Limits::default());
    chunks.decode(&mut b"z\r\n".as_slice()).unwrap_err();
    assert!(matches!(chunks.finish(), Err(FinishError::Failed { .. })));
}

#[test]
fn versions_are_exact() {
    for (v, raw) in [(Http10, b"HTTP/1.0"), (Http11, b"HTTP/1.1")] {
        assert_eq!(HttpVersion::parse(raw).unwrap(), v);
        assert_eq!(v.as_bytes(), raw);
    }
    for raw in [
        " HTTP/1.1",
        "http/1.1",
        "HTTP/1.01",
        "HTTP/1.1 ",
        "HTTP/1.1\r\n",
        "",
    ] {
        assert!(matches!(
            HttpVersion::parse(raw.as_bytes()),
            Err(VersionError::Malformed)
        ));
    }
}

#[test]
fn request_forms_roundtrip_and_reconstruct() {
    for start in [
        "GET /a%20b?q=? HTTP/1.1",
        "GET http://[::1]:8080?x HTTP/1.1",
        "CONNECT example.org:443 HTTP/1.1",
        "OPTIONS * HTTP/1.1",
        "OPTIONS https://example.org HTTP/1.1",
        "PATCH //a HTTP/1.0",
    ] {
        let line = RequestLine::parse(start.as_bytes()).unwrap();
        let mut out = Vec::new();
        line.encode(&mut out).unwrap();
        assert_eq!(out, format!("{start}\r\n").as_bytes());
        match line.target() {
            Target::Origin(path) => assert_eq!(path.as_bytes(), line.raw_target()),
            Target::Absolute { uri, .. } => {
                assert_eq!(
                    uri.path_and_query().as_bytes(),
                    if start.starts_with("GET") {
                        b"/?x".as_slice()
                    } else {
                        b"/"
                    }
                );
            }
            Target::Authority(a) => assert_eq!(a.port(), Some(443)),
            Target::Asterisk => assert_eq!(line.method(), &Method::OPTIONS),
        }
        if line.method() == &Method::CONNECT {
            out.extend_from_slice(b"Host: example.org:443\r\n\r\n");
        } else {
            out.extend_from_slice(b"Host: other.example\r\n\r\n");
        }
        let received = server().decode(&mut out.as_slice()).unwrap().unwrap();
        let Head::Request(request) = received.head else {
            panic!()
        };
        assert_eq!(request.line(), &line);
        let mut written = Vec::new();
        encode_request(&line, request.fields(), &mut written).unwrap();
        if start.starts_with("GET http:") {
            assert!(written.ends_with(b"host: [::1]:8080\r\n\r\n"))
        }
        let head = request.into_semantics(Scheme::HTTPS, None).unwrap();
        assert_eq!(head.method(), line.method());
        assert!(head.fields.contains(&FieldName::HOST));
    }
}
#[test]
fn malformed_targets_and_separators() {
    for s in [
        "GET  / HTTP/1.1",
        " GET / HTTP/1.1",
        "GET /  HTTP/1.1",
        "GE\tT / HTTP/1.1",
        "GET /\t HTTP/1.1",
        "GET /bad%0 HTTP/1.1",
        "GET /x#y HTTP/1.1",
        "GET a:123 HTTP/1.1",
        "GET relative HTTP/1.1",
        "GET * HTTP/1.1",
        "options * HTTP/1.1",
        "CONNECT / HTTP/1.1",
        "CONNECT x HTTP/1.1",
        "CONNECT x: HTTP/1.1",
        "CONNECT x:65536 HTTP/1.1",
        "CONNECT [::1] HTTP/1.1",
        "GET http:///x HTTP/1.1",
        "GET http://user@host/ HTTP/1.1",
        "GET http://host/#x HTTP/1.1",
        "GET http:/x HTTP/1.1",
        "GET / HTTP/1.1 extra",
        "GET /",
    ] {
        assert!(RequestLine::parse(s.as_bytes()).is_err(), "{s}");
    }
    assert!(matches!(
        RequestLine::parse(b"GET /% HTTP/1.1"),
        Err(RequestLineError::Target {
            source: RequestTargetError::Path {
                source: PathAndQueryError::InvalidPercentEncoding { .. }
            }
        })
    ));
    assert!(
        matches!(RequestLine::parse(b"GET /# HTTP/1.1"),Err(RequestLineError::Target{source:RequestTargetError::Path{source:PathAndQueryError::InvalidCharacter{source}}}) if source.index()==1 && source.byte()==b'#')
    );
}
#[test]
fn status_requires_three_digits_and_final_space() {
    for bytes in [
        b"HTTP/1.1 200 ".as_slice(),
        b"HTTP/1.0 599 \xff ok\t",
        b"HTTP/1.1 103 Early Hints",
    ] {
        let line = StatusLine::parse(bytes).unwrap();
        assert_eq!(line.reason(), &bytes[13..]);
        let mut out = vec![];
        line.encode(&mut out).unwrap();
        assert_eq!(out, [bytes, b"\r\n"].concat());
    }
    for bad in [
        "HTTP/1.1 200",
        "HTTP/1.1\t200 OK",
        " HTTP/1.1 200 OK",
        "HTTP/1.1  200 OK",
        "HTTP/1.1 200 \x7f",
        "HTTP/1.1 200 a\rb",
        "HTTP/1.1 200 \0",
    ] {
        assert!(StatusLine::parse(bad.as_bytes()).is_err(), "{bad}");
    }
    assert!(matches!(
        StatusLine::parse(b"HTTP/1.1 20x "),
        Err(StatusLineError::Status {
            source: ParseStatusCodeError::NotThreeDigits
        })
    ));
    assert!(
        matches!(StatusLine::parse(b"HTTP/1.1 600 "),Err(StatusLineError::Status{source:ParseStatusCodeError::OutOfRange{source}}) if source.code()==600)
    );
}
#[test]
fn field_validation_preserves_value_octets() {
    let field = parse_field(b"X-Tag:\t \xff\t :x  \t").unwrap();
    assert_eq!(field.name.as_bytes(), b"x-tag");
    assert_eq!(field.value.as_bytes(), b"\xff\t :x");
    assert!(parse_field(b"empty: \t").unwrap().value.is_empty());
    assert!(matches!(
        parse_field(b"Bad : x"),
        Err(FieldLineError::BeforeColon)
    ));
    assert!(matches!(
        parse_field(b"\tfoo"),
        Err(FieldLineError::ObsFold)
    ));
    assert!(matches!(
        parse_field(b"x"),
        Err(FieldLineError::MissingColon)
    ));
    assert!(
        matches!(parse_field(b":x"),Err(FieldLineError::Name{source}) if source.token_error()==TokenError::Empty)
    );
    for c in (0..=31).chain([127]).filter(|&c| c != b'\t') {
        assert!(
            matches!(parse_field(&[b'x',b':',b'a',c,b'b']),Err(FieldLineError::Value{source:FieldValueError::ControlCharacter{index:1,character}}) if character.byte()==c)
        );
    }
}
#[test]
fn fields_stream_and_collect_at_every_split() {
    let bytes = b"A: a\r\na: b\r\nSet-Cookie:\tq=1 \r\n\r\n";
    for split in 0..=bytes.len() {
        let mut collect = FieldDecoder::new(Limits::default());
        let mut stream = FieldDecoder::new(Limits::default());
        let mut fields = Fields::new();
        let mut streamed = Fields::new();
        for mut part in [&bytes[..split], &bytes[split..]] {
            let mut other = part;
            let done = collect.build(&mut part, &mut fields).unwrap();
            loop {
                match stream.next(&mut other).unwrap() {
                    FieldEvent::Line(f) => streamed.append(f),
                    FieldEvent::NeedInput => {
                        assert!(!done);
                        break;
                    }
                    FieldEvent::End => {
                        assert!(done);
                        break;
                    }
                }
            }
            assert_eq!(fields, streamed);
            assert!(part.is_empty() && other.is_empty());
        }
        collect.finish().unwrap();
        stream.finish().unwrap();
        let mut out = Vec::new();
        encode_fields(&fields, &mut out).unwrap();
        assert_eq!(out, b"a: a\r\na: b\r\nset-cookie: q=1\r\n\r\n");
    }
}
#[test]
fn fragmented_request_keeps_pipeline() {
    let bytes = b"GET / HTTP/1.1\r\nHost: example.org\r\nX: hi\r\n\r\n";
    for split in 0..bytes.len() {
        let mut decoder = server();
        assert!(decoder.decode(&mut &bytes[..split]).unwrap().is_none());
        let tail = [&bytes[split..], b"NEXT"].concat();
        let mut tail = tail.as_slice();
        let head = decoder.decode(&mut tail).unwrap().unwrap();
        assert_eq!(head.body, Body::None);
        assert_eq!(tail, b"NEXT");
        assert!(matches!(
            decoder.decode(&mut tail),
            Err(HeadDecodeError::Complete)
        ));
        assert_eq!(tail, b"NEXT");
        decoder.finish().unwrap();
    }
    for prefix in 1..bytes.len() {
        let mut decoder = server();
        assert!(decoder.decode(&mut &bytes[..prefix]).unwrap().is_none());
        assert!(matches!(decoder.finish(), Err(FinishError::Incomplete)));
    }
}
#[test]
fn stream_operation_handles_one_octet_reads_and_preserves_suffix() {
    let mut input = b"GET / HTTP/1.1\r\nHost: host\r\n\r\nsecond".as_slice();
    let received = input.sync_read_head_unpin(server()).unwrap().unwrap();
    assert_eq!(received.body, Body::None);
    assert_eq!(input, b"second");
    assert!(matches!(
        input.sync_read_head_unpin(server()),
        Err(ReadHeadError::Truncated { .. })
    ));
    assert!(matches!(
        b"GET / HTTP/1.1\n"
            .as_slice()
            .sync_read_head_unpin(server()),
        Err(ReadHeadError::Rejected {
            source: HeadDecodeError::Syntax {
                source: SyntaxError::BareLf
            }
        })
    ));
}
#[test]
fn host_and_version_policy() {
    assert!(matches!(
        server().decode(&mut b"GET / HTTP/1.1\r\n\r\n".as_slice()),
        Err(HeadDecodeError::Host {
            source: RequestHostError::MissingHost
        })
    ));
    assert!(matches!(
        server().decode(&mut b"GET / HTTP/1.1\r\nHost:x\r\nhoST:x\r\n\r\n".as_slice()),
        Err(HeadDecodeError::Host {
            source: RequestHostError::Host {
                source: HostFieldError::Repeated
            }
        })
    ));
    assert!(matches!(
        server().decode(&mut b"GET / HTTP/1.1\r\nHost:x@y\r\n\r\n".as_slice()),
        Err(HeadDecodeError::Host {
            source: RequestHostError::Host {
                source: HostFieldError::InvalidAuthority { .. }
            }
        })
    ));
    let raw = b"GET / HTTP/1.0\r\n\r\n";
    assert!(matches!(
        server().http11_only().decode(&mut raw.as_slice()),
        Err(HeadDecodeError::Http10Disabled)
    ));
    let Head::Request(req) = server().decode(&mut raw.as_slice()).unwrap().unwrap().head else {
        panic!()
    };
    req.into_semantics(Scheme::HTTP, Some(Authority::new(b"host").unwrap()))
        .unwrap();
}
#[test]
fn strict_crlf_and_nested_diagnostics() {
    let err = server()
        .decode(&mut b"GET / HTTP/1.1\n".as_slice())
        .unwrap_err();
    assert_eq!(err.to_string(), "bare LF");
    assert!(err.source().is_none());
    let err = server()
        .decode(&mut b"GET / HTTP/1.1\r\nHost:x\rX".as_slice())
        .unwrap_err();
    assert_eq!(err.to_string(), "invalid header section");
    assert_eq!(err.source().unwrap().to_string(), "bare CR");
    assert!(matches!(
        err,
        HeadDecodeError::Fields {
            source: FieldError::Syntax {
                source: SyntaxError::BareCr
            }
        }
    ));
    let err = server()
        .decode(&mut b"GET / HTTP/1.1\r\nX: a\0b\r\n".as_slice())
        .unwrap_err();
    assert!(
        err.source()
            .unwrap()
            .source()
            .unwrap()
            .is::<FieldValueError>()
    );
}
#[test]
fn bounds_include_every_crlf_and_every_duplicate() {
    let bytes = b"GET / HTTP/1.1\r\nHost:x\r\nx:a\r\nx:b\r\n\r\n";
    let exact = Limits {
        line: 14,
        section: bytes.len(),
        fields: 3,
        ..Limits::default()
    };
    let run = |limits| HeadDecoder::new(Incoming::Request, limits).decode(&mut bytes.as_slice());
    assert!(run(exact).unwrap().is_some());
    assert!(matches!(
        run(Limits { line: 13, ..exact }),
        Err(HeadDecodeError::Syntax {
            source: SyntaxError::LineLimit { limit: 13 }
        })
    ));
    assert!(matches!(
        run(Limits { fields: 2, ..exact }),
        Err(HeadDecodeError::Fields {
            source: FieldError::Count { limit: 2 }
        })
    ));
    assert!(
        matches!(run(Limits{section:bytes.len()-1,..exact}),Err(HeadDecodeError::Fields{source:FieldError::Syntax{source:SyntaxError::SectionLimit{limit}}}) if limit==bytes.len()-1)
    );
}

#[test]
fn terminal_decoder_does_not_take_a_byte_from_the_source() {
    let mut d = server();
    d.decode(&mut b"GET / HTTP/1.0\r\n\r\n".as_slice())
        .unwrap()
        .unwrap();
    let mut input = b"NEXT".as_slice();
    assert!(matches!(
        input.sync_read_head_unpin(d),
        Err(ReadHeadError::Rejected {
            source: HeadDecodeError::Complete
        })
    ));
    assert_eq!(input, b"NEXT");
    let mut d = server();
    d.decode(&mut b"\n".as_slice()).unwrap_err();
    assert!(matches!(
        input.sync_read_head_unpin(d),
        Err(ReadHeadError::Rejected {
            source: HeadDecodeError::Syntax {
                source: SyntaxError::Failed { .. }
            }
        })
    ));
    assert_eq!(input, b"NEXT");
}

#[test]
fn semantic_host_comes_from_absolute_target() {
    let mut bytes =
        b"GET http://real.example:8080/ HTTP/1.1\r\nHost: ignored.example\r\n\r\n".as_slice();
    let Head::Request(request) = server().decode(&mut bytes).unwrap().unwrap().head else {
        panic!()
    };
    let head = request.into_semantics(Scheme::HTTPS, None).unwrap();
    assert_eq!(
        head.fields
            .get_all(&FieldName::HOST)
            .next()
            .unwrap()
            .as_bytes(),
        b"real.example:8080"
    );
}

#[test]
fn stream_and_slice_stop_at_the_same_limit_violation() {
    let bytes = b"GET / HTTP/1.1\r\nHost:x\r\n\r\nnext";
    for section in 0..bytes.len() - 4 {
        let new = || {
            HeadDecoder::new(
                Incoming::Request,
                Limits {
                    section,
                    ..Limits::default()
                },
            )
        };
        let mut direct = bytes.as_slice();
        let mut streamed = direct;
        let direct_error = new().decode(&mut direct).unwrap_err();
        let ReadHeadError::Rejected { source } = streamed.sync_read_head_unpin(new()).unwrap_err()
        else {
            panic!()
        };
        assert_eq!(direct, streamed);
        assert_eq!(direct.len() + section + 1, bytes.len());
        assert_eq!(direct_error.to_string(), source.to_string());
    }
}

#[test]
fn clean_eof_and_truncation_depend_on_the_entire_decoder_history() {
    for incoming in [Incoming::Request, Incoming::Response(Method::GET)] {
        let mut decoder = HeadDecoder::new(incoming.clone(), Limits::default());
        assert!(!decoder.has_started());
        assert!(decoder.decode(&mut &[][..]).unwrap().is_none());
        assert!(!decoder.has_started());
        decoder.finish().unwrap();
        assert!(
            b"".as_slice()
                .sync_read_head_unpin(HeadDecoder::new(incoming, Limits::default()))
                .unwrap()
                .is_none()
        );
    }
    for bytes in [
        b"G".as_slice(),
        b"\r",
        b"GET / HTTP/1.1\r\n",
        b"GET / HTTP/1.1\r\nHost:x\r",
    ] {
        let mut decoder = server();
        assert!(decoder.decode(&mut &bytes[..]).unwrap().is_none());
        assert!(decoder.has_started());
        assert!(matches!(decoder.finish(), Err(FinishError::Incomplete)));
        for split in 0..=bytes.len() {
            let mut decoder = server();
            decoder.decode(&mut &bytes[..split]).unwrap();
            let error = bytes[split..]
                .as_ref()
                .sync_read_head_unpin(decoder)
                .unwrap_err();
            assert!(matches!(error,ReadHeadError::Truncated{source} if source.completed()==0));
        }
    }
}

#[test]
fn absolute_options_distinguishes_absent_path_slash_and_query() {
    use iku_semantics::target::{AsteriskTarget, HttpTargetRef, RequestTarget, TargetUri};
    use iku_uri::PathAndQuery;
    for (method, tail, expected_path) in [
        ("OPTIONS", "", None),
        ("OPTIONS", "/", Some("/")),
        ("OPTIONS", "?", Some("/?")),
        ("OPTIONS", "?q", Some("/?q")),
        ("GET", "", Some("/")),
    ] {
        let text = format!(
            "{method} http://www.example.org:8001{tail} HTTP/1.1\r\nHost: ignored.example\r\n\r\n"
        );
        let Head::Request(request) = server().decode(&mut text.as_bytes()).unwrap().unwrap().head
        else {
            panic!()
        };
        assert!(
            matches!(request.line().target(), Target::Absolute{empty_path_without_query,..} if *empty_path_without_query==tail.is_empty())
        );
        let head = request.into_semantics(Scheme::HTTPS, None).unwrap();
        let authority = Some(Authority::new(b"www.example.org:8001").unwrap());
        let expected = match expected_path {
            Some(path) => RequestTarget::Uri(
                TargetUri::new(
                    Scheme::HTTP,
                    authority,
                    PathAndQuery::from_static(path).unwrap(),
                )
                .unwrap(),
            ),
            None => RequestTarget::Asterisk(AsteriskTarget::new(Scheme::HTTP, authority).unwrap()),
        };
        assert_eq!(head.target(), HttpTargetRef::from(&expected));
        assert_eq!(
            head.fields
                .get_all(&FieldName::HOST)
                .next()
                .unwrap()
                .as_bytes(),
            b"www.example.org:8001"
        );
    }
}

#[test]
fn version_diagnostics_precede_status_spacing() {
    for (raw, major, minor) in [("HTTP/2.0", 2, 0), ("HTTP/1.2", 1, 2), ("HTTP/0.9", 0, 9)] {
        let version = HttpVersion::parse(raw.as_bytes()).unwrap_err();
        assert_eq!(version, VersionError::Unsupported { major, minor });
        assert_eq!(version.response_status().get(), 505);
        let text = format!("GET / {raw}\r\n");
        assert!(
            matches!(server().decode(&mut text.as_bytes()),Err(HeadDecodeError::RequestLine{source:RequestLineError::Version{source}}) if source==version)
        );
        let text = format!("{raw} 200 OK");
        assert!(
            matches!(StatusLine::parse(text.as_bytes()),Err(StatusLineError::Version{source}) if source==version)
        );
    }
    for raw in ["FOO/1.1", "HTTP/2.00", "HTTP/X.1", "HTTP/1.A"] {
        let text = format!("{raw} 200 OK");
        assert!(matches!(
            StatusLine::parse(text.as_bytes()),
            Err(StatusLineError::Version {
                source: VersionError::Malformed
            })
        ));
        let text = format!("GET / {raw}\r\n");
        assert!(matches!(
            server().decode(&mut text.as_bytes()),
            Err(HeadDecodeError::RequestLine {
                source: RequestLineError::Version {
                    source: VersionError::Malformed
                }
            })
        ));
    }
    assert_eq!(VersionError::Malformed.response_status().get(), 400);
    let error = StatusLine::new(
        Http11,
        iku_semantics::status::StatusCode::new(200).unwrap(),
        b"bad\n",
    )
    .unwrap_err();
    assert_eq!(error.index, 3);
}

#[test]
fn strict_leading_crlf_and_non_http_query_policy() {
    let mut bytes = b"\r\nGET / HTTP/1.1\r\nHost:x\r\n\r\n".as_slice();
    assert!(matches!(
        server().decode(&mut bytes),
        Err(HeadDecodeError::RequestLine {
            source: RequestLineError::RequestSpacing
        })
    ));
    assert_eq!(bytes, b"GET / HTTP/1.1\r\nHost:x\r\n\r\n");
    assert!(RequestLine::parse(b"GET other://host HTTP/1.1").is_ok());
    assert!(RequestLine::parse(b"GET other://host/?a HTTP/1.1").is_ok());
    assert!(matches!(
        RequestLine::parse(b"GET other://host?a HTTP/1.1"),
        Err(RequestLineError::Target {
            source: RequestTargetError::Path {
                source: PathAndQueryError::NotAbsolute
            }
        })
    ));
}
