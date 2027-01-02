//! Encoding into growable and fixed buffers, including retries after capacity errors.

use kyouko_wire::{
    Limits,
    chunk::{ChunkEncodeError, ChunkEncoder},
    fields::{Fields, encode_field, encode_fields, parse_field},
    head::{RequestEncodeError, ResponseEncodeError, encode_request, encode_response},
    line::{RequestLine, StatusLine},
};

#[test]
fn bytes_mut_accepts_every_writer() {
    let mut out = bytes::BytesMut::new();
    let request = RequestLine::parse(b"GET / HTTP/1.1").unwrap();
    let status = StatusLine::parse(b"HTTP/1.1 200 OK").unwrap();
    let host = parse_field(b"Host: h").unwrap();
    request.encode(&mut out).unwrap();
    encode_field(&host, &mut out).unwrap();
    encode_fields(&Fields::new(), &mut out).unwrap();
    let mut fields = Fields::new();
    fields.append(host);
    let mut expected = Vec::new();
    encode_request(&request, &fields, &mut expected).unwrap();
    assert_eq!(out.as_ref(), expected);
    out.clear();
    encode_request(&request, &fields, &mut out).unwrap();
    let mut response = Fields::new();
    response.append(parse_field(b"transfer-encoding: chunked").unwrap());
    encode_response(&request, &status, &response, &mut out).unwrap();
    status.encode(&mut expected).unwrap();
    encode_fields(&response, &mut expected).unwrap();
    let mut encoder = ChunkEncoder::new(Limits::default());
    encoder.chunk_into(b"ok", b"", &mut out).unwrap();
    encoder.finish_into(b"", &Fields::new(), &mut out).unwrap();
    expected.extend_from_slice(b"2\r\nok\r\n0\r\n\r\n");
    assert_eq!(out.as_ref(), expected);
    out.clear();
    status.encode(&mut out).unwrap();
    assert_eq!(out.as_ref(), b"HTTP/1.1 200 OK\r\n");
}

#[test]
fn fixed_buffers_reject_atomically_and_allow_retry() {
    let mut storage = [0x55; 64];
    let request = RequestLine::parse(b"GET / HTTP/1.1").unwrap();
    let status = StatusLine::parse(b"HTTP/1.1 200 OK").unwrap();
    let mut fields = Fields::new();
    let field = parse_field(b"host: h").unwrap();
    let err = encode_field(&field, &mut &mut storage[..8]).unwrap_err();
    assert_eq!(err.needed(), 9);
    assert_eq!(err.remaining(), 8);
    fields.append(field);
    assert!(encode_fields(&fields, &mut &mut storage[..10]).is_err());
    assert!(request.encode(&mut &mut storage[..15]).is_err());
    assert!(status.encode(&mut &mut storage[..16]).is_err());
    assert!(matches!(
        encode_request(&request, &fields, &mut &mut storage[..26]),
        Err(RequestEncodeError::Output { source: err })
            if err.needed() == 27 && err.remaining() == 26
    ));
    assert!(matches!(
        encode_response(&request, &status, &Fields::new(), &mut &mut storage[..18]),
        Err(ResponseEncodeError::Output { source: err })
            if err.needed() == 19 && err.remaining() == 18
    ));
    assert_eq!(storage, [0x55; 64]);
    let mut exact = &mut storage[..27];
    encode_request(&request, &fields, &mut exact).unwrap();
    assert!(exact.is_empty());
    assert_eq!(&storage[..27], b"GET / HTTP/1.1\r\nhost: h\r\n\r\n");
    let mut encoder = ChunkEncoder::new(Limits {
        extensions: 2,
        ..Limits::default()
    });
    let mut bytes = [0; 13];
    assert!(matches!(
        encoder.chunk_into(b"x", b";a", &mut &mut bytes[..7]),
        Err(ChunkEncodeError::Output { .. })
    ));
    assert_eq!(bytes, [0; 13]);
    encoder
        .chunk_into(b"x", b";a", &mut &mut bytes[..8])
        .unwrap();
    assert!(matches!(
        encoder.finish_into(b"", &Fields::new(), &mut &mut bytes[8..12]),
        Err(ChunkEncodeError::Output { .. })
    ));
    assert_eq!(&bytes[8..], &[0; 5]);
    encoder
        .finish_into(b"", &Fields::new(), &mut &mut bytes[8..])
        .unwrap();
    assert_eq!(&bytes, b"1;a\r\nx\r\n0\r\n\r\n");
}
