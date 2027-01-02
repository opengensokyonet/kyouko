//! Chunked coding tests for fragmented input, extensions, trailers, and limits.

use kyouko_wire::{
    Limits,
    chunk::{
        ChunkDecodeError as E, ChunkDecoder, ChunkEncodeError, ChunkEncoder, Event, ExtensionError,
        ForbiddenTrailerError,
    },
    fields::{FieldError, FieldLineError, Fields, parse_field},
    line::{FinishError, SyntaxError},
};

fn decoder() -> ChunkDecoder {
    ChunkDecoder::new(Limits::default())
}

#[derive(Default)]
struct ResultBytes {
    data: Vec<u8>,
    trailers: Fields,
    events: usize,
    end: bool,
}
impl ResultBytes {
    fn consume(&mut self, d: &mut ChunkDecoder, mut input: &[u8]) -> Result<(), E> {
        loop {
            let before = input;
            match d.decode(&mut input)? {
                Event::NeedInput => {
                    assert!(input.is_empty());
                    return Ok(());
                }
                Event::End => {
                    self.end = true;
                    assert!(input.is_empty());
                    return Ok(());
                }
                Event::Data(data) => {
                    assert!(!data.is_empty());
                    assert!(before.as_ptr_range().contains(&data.as_ptr()));
                    self.data.extend_from_slice(data);
                    self.events += 1;
                }
                Event::Trailer(field) => self.trailers.append(field),
            }
            assert!(input.len() < before.len());
        }
    }
}
#[test]
fn every_split_and_single_octets_return_borrowed_payload() {
    let bytes =
        b"4 \t; key = \"a;\\\"b\";flag\r\nWiki\r\n5;id=1\r\npedia\r\n00;end\r\nTag: x\r\n\r\n";
    for split in 0..=bytes.len() {
        let mut d = decoder();
        let mut result = ResultBytes::default();
        result.consume(&mut d, &bytes[..split]).unwrap();
        result.consume(&mut d, &bytes[split..]).unwrap();
        assert!(result.end);
        assert_eq!(result.data, b"Wikipedia");
        assert_eq!(
            result.trailers.iter().next().unwrap().value.as_bytes(),
            b"x"
        );
        let mut next = b"NEXT".as_slice();
        assert_eq!(d.decode(&mut next).unwrap(), Event::End);
        assert_eq!(next, b"NEXT");
        d.finish().unwrap();
    }
    let mut result = ResultBytes::default();
    let mut d = decoder();
    for part in bytes.chunks(1) {
        result.consume(&mut d, part).unwrap()
    }
    d.finish().unwrap();
    assert_eq!(result.events, 9);
    assert_eq!(result.data, b"Wikipedia");
}
#[test]
fn all_strict_prefixes_are_incomplete() {
    let bytes = b"3\r\n\0\r\n\r\n0\r\nx:1\r\n\r\n";
    for end in 0..bytes.len() {
        let mut d = decoder();
        ResultBytes::default()
            .consume(&mut d, &bytes[..end])
            .unwrap();
        assert!(matches!(d.finish(), Err(FinishError::Incomplete)));
    }
}
fn reject(bytes: &[u8], limits: Limits) -> E {
    let mut d = ChunkDecoder::new(limits);
    let err = ResultBytes::default().consume(&mut d, bytes).unwrap_err();
    let mut input = b"0\r\n\r\n".as_slice();
    assert!(matches!(
        d.decode(&mut input),
        Err(E::Syntax {
            source: SyntaxError::Failed { .. }
        })
    ));
    assert_eq!(input, b"0\r\n\r\n");
    err
}
#[test]
fn size_is_hexadecimal_and_does_not_reserve_payload() {
    for bad in ["+1", "-1", " 1", "", "\tF", "Z"] {
        assert!(matches!(
            reject(format!("{bad}\r\n").as_bytes(), Limits::default()),
            E::MissingSize
        ));
    }
    for bad in ["0x10", "1G", "0,4", "1 +2"] {
        assert!(matches!(
            reject(format!("{bad}\r\n").as_bytes(), Limits::default()),
            E::Extension {
                source: ExtensionError::Delimiter
            }
        ));
    }
    assert!(matches!(
        reject(b"10000000000000000\r\n", Limits::default()),
        E::Overflow
    ));
    assert_eq!(
        decoder()
            .decode(&mut b"00ffffffffFFFFFFFF\r\nx".as_slice())
            .unwrap(),
        Event::Data(b"x")
    );
    let mut input = b"A\r\n0123456789\r\n0\r\n\r\nNEXT".as_slice();
    let mut d = decoder();
    assert_eq!(d.decode(&mut input).unwrap(), Event::Data(b"0123456789"));
    assert_eq!(d.decode(&mut input).unwrap(), Event::End);
    assert_eq!(input, b"NEXT");
}
#[test]
fn malformed_data_delimiters_are_fatal() {
    assert!(matches!(
        reject(b"1\na", Limits::default()),
        E::Syntax {
            source: SyntaxError::BareLf
        }
    ));
    assert!(matches!(reject(b"1\r\na\n", Limits::default()), E::DataCr));
    assert!(matches!(reject(b"1\r\na\rX", Limits::default()), E::DataLf));
    assert!(matches!(
        reject(b"0\r\n\n", Limits::default()),
        E::Trailer {
            source: FieldError::Syntax {
                source: SyntaxError::BareLf
            }
        }
    ));
}
#[test]
fn extension_grammar_and_aggregate_limit() {
    for (index, ext) in [
        ";",
        ";=1",
        ";x=",
        ";x=\"",
        ";x=\"a\\",
        ";x=\"\x7f\"",
        ";x=\"\\\0\"",
        ";x=\"a\"b",
        ";x=()",
        ";x=1 ",
        " ",
    ]
    .iter()
    .enumerate()
    {
        let err = reject(format!("1{ext}\r\n").as_bytes(), Limits::default());
        let E::Extension { source } = err else {
            panic!("{err:?}")
        };
        match (index, source) {
            (0 | 1, ExtensionError::ExtensionName)
            | (2 | 8, ExtensionError::ExtensionValue)
            | (3 | 4, ExtensionError::Unterminated)
            | (5 | 6, ExtensionError::QuotedControl)
            | (7, ExtensionError::Delimiter)
            | (9 | 10, ExtensionError::TrailingWhitespace) => {}
            (_, e) => panic!("{ext}: {e:?}"),
        }
    }
    let limits = Limits {
        extensions: 4,
        ..Limits::default()
    };
    assert!(matches!(
        reject(b"1;a\r\nx\r\n0;ab\r\n\r\n", limits),
        E::Extension {
            source: ExtensionError::ExtensionLimit { limit: 4 }
        }
    ));
    let mut d = ChunkDecoder::new(limits);
    ResultBytes::default()
        .consume(&mut d, b"1;a\r\nx\r\n0;b\r\n\r\n")
        .unwrap();
    d.finish().unwrap();
}
#[test]
fn trailer_limits_and_routing_fields() {
    for name in [
        "Content-Length",
        "Transfer-Encoding",
        "Host",
        "Connection",
        "Upgrade",
        "Trailer",
        "TE",
    ] {
        assert!(
            matches!(reject(format!("0\r\n{name}: a\r\n\r\n").as_bytes(),Limits::default()),E::ForbiddenTrailer{source:ForbiddenTrailerError{name:n}} if n.as_bytes().eq_ignore_ascii_case(name.as_bytes()))
        );
    }
    assert!(matches!(
        reject(b"0\r\nx:a\r\n y\r\n", Limits::default()),
        E::Trailer {
            source: FieldError::Line {
                source: FieldLineError::ObsFold
            }
        }
    ));
    assert!(matches!(
        reject(
            b"0\r\nx:a\r\ny:b\r\n",
            Limits {
                fields: 1,
                ..Limits::default()
            }
        ),
        E::Trailer {
            source: FieldError::Count { limit: 1 }
        }
    ));
    assert!(matches!(
        reject(
            b"0\r\nx:a\r\n\r\n",
            Limits {
                section: 6,
                ..Limits::default()
            }
        ),
        E::Trailer {
            source: FieldError::Syntax {
                source: SyntaxError::SectionLimit { limit: 6 }
            }
        }
    ));
    assert!(matches!(
        reject(
            b"0\r\nx:a\r\n",
            Limits {
                line: 2,
                ..Limits::default()
            }
        ),
        E::Trailer {
            source: FieldError::Syntax {
                source: SyntaxError::LineLimit { limit: 2 }
            }
        }
    ));
    assert!(matches!(
        reject(
            b"000\r\n",
            Limits {
                line: 2,
                ..Limits::default()
            }
        ),
        E::Syntax {
            source: SyntaxError::LineLimit { limit: 2 }
        }
    ));
}

#[test]
fn scatter_gather_encoder_roundtrip_and_commit_boundaries() {
    let mut encoder = ChunkEncoder::new(Limits {
        extensions: 6,
        ..Limits::default()
    });
    assert!(matches!(
        encoder.chunk(b"", b""),
        Err(ChunkEncodeError::EmptyData)
    ));
    assert!(matches!(
        encoder.chunk(b"x", b";a =1"),
        Err(ChunkEncodeError::SenderWhitespace)
    ));
    assert!(matches!(
        encoder.chunk(b"x", b";a=\r\n"),
        Err(ChunkEncodeError::Extension {
            source: ExtensionError::ExtensionValue
        })
    ));
    let payload = b"\r\n\0abcd\xff12";
    let encoded = encoder.chunk(payload, b";a=1").unwrap();
    let parts = encoded.slices();
    assert_eq!(parts[0], b"a;a=1\r\n");
    assert_eq!(parts[1].as_ptr(), payload.as_ptr());
    let mut wire = parts.concat();
    let mut trailers = Fields::new();
    trailers.append(parse_field(b"Tag: x").unwrap());
    assert!(matches!(
        encoder.finish(b";ab", &trailers),
        Err(ChunkEncodeError::Extension {
            source: ExtensionError::ExtensionLimit { limit: 6 }
        })
    ));
    let last = encoder.finish(b";b", &trailers).unwrap();
    assert_eq!(last, b"0;b\r\ntag: x\r\n\r\n");
    assert!(matches!(
        encoder.chunk(b"x", b""),
        Err(ChunkEncodeError::Finished)
    ));
    assert!(matches!(
        encoder.finish(b"", &Fields::new()),
        Err(ChunkEncodeError::Finished)
    ));
    wire.extend(last);
    let mut result = ResultBytes::default();
    let mut d = decoder();
    result.consume(&mut d, &wire).unwrap();
    d.finish().unwrap();
    assert_eq!(result.data, payload);
    assert_eq!(result.trailers, trailers);
}
#[test]
fn last_chunk_preflight_is_retryable() {
    let mut fields = Fields::new();
    fields.append(parse_field(b"X: y").unwrap());
    for limits in [
        Limits {
            fields: 0,
            ..Limits::default()
        },
        Limits {
            line: 3,
            ..Limits::default()
        },
        Limits {
            section: 7,
            ..Limits::default()
        },
    ] {
        let mut enc = ChunkEncoder::new(limits);
        assert!(enc.finish(b"", &fields).is_err());
        assert_eq!(enc.finish(b"", &Fields::new()).unwrap(), b"0\r\n\r\n");
    }
}
#[test]
fn many_small_chunks_keep_the_cursor_moving() {
    for count in [1, 32, 512] {
        let mut bytes = b"1\r\nx\r\n".repeat(count);
        bytes.extend_from_slice(b"0\r\n\r\n");
        let mut d = decoder();
        let mut result = ResultBytes::default();
        let mut fragments = 0;
        for part in bytes.chunks(2) {
            fragments += 1;
            result.consume(&mut d, part).unwrap()
        }
        assert_eq!(fragments, 3 * count + 3);
        assert_eq!(result.events, count);
        assert_eq!(result.data, vec![b'x'; count]);
        d.finish().unwrap();
    }
}

#[test]
fn trailer_and_last_chunk_limits_have_distinct_diagnostics() {
    use std::error::Error;
    let mut fields = Fields::new();
    fields.append(parse_field(b"x: y").unwrap());
    for limits in [
        Limits {
            line: 3,
            ..Limits::default()
        },
        Limits {
            section: 7,
            ..Limits::default()
        },
    ] {
        let mut encoder = ChunkEncoder::new(limits);
        let err = encoder.finish(b"", &fields).unwrap_err();
        let peer = reject(b"0\r\nx: y\r\n\r\n", limits);
        assert_eq!(err.to_string(), "invalid trailer section");
        assert_eq!(
            err.source().unwrap().to_string(),
            peer.source().unwrap().to_string()
        );
        let ChunkEncodeError::Trailer {
            source: FieldError::Syntax { source },
        } = err
        else {
            panic!()
        };
        if limits.line == 3 {
            assert!(matches!(source, SyntaxError::LineLimit { limit: 3 }));
        } else {
            assert!(matches!(source, SyntaxError::SectionLimit { limit: 7 }));
        }
        assert_eq!(encoder.finish(b"", &Fields::new()).unwrap(), b"0\r\n\r\n");
    }
    let mut encoder = ChunkEncoder::new(Limits {
        line: 2,
        ..Limits::default()
    });
    assert!(matches!(
        encoder.finish(b";x", &Fields::new()),
        Err(ChunkEncodeError::Syntax {
            source: SyntaxError::LineLimit { limit: 2 }
        })
    ));
}

#[test]
fn direct_and_scatter_chunk_encodings_agree() {
    let mut direct = ChunkEncoder::new(Limits::default());
    let mut scatter = ChunkEncoder::new(Limits::default());
    let mut wire = Vec::new();
    let mut expected = Vec::new();
    for len in [1, 15, 16, 255, 256, 4096] {
        let data = vec![0; len];
        let ext = b";key=val";
        direct.chunk_into(&data, ext, &mut wire).unwrap();
        expected.extend(scatter.chunk(&data, ext).unwrap().slices().concat());
        assert_eq!(wire, expected);
    }
    direct
        .finish_into(b";end", &Fields::new(), &mut wire)
        .unwrap();
    expected.extend(scatter.finish(b";end", &Fields::new()).unwrap());
    assert_eq!(wire, expected);
}
