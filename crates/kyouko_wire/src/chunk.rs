//! Chunked transfer coding, with borrowed data and separate trailers (RFC 9112 §7.1).
use crate::{
    Limits, OutputError,
    fields::{Field, FieldDecoder, FieldError, FieldEvent, Fields, write_fields},
    line::{DecoderFailedError, FinishError, Lines, SyntaxError},
    output::{self, BufMut, Writer},
};
use alloc::vec::Vec;
use iku_semantics::field::FieldName;
use snafu::{ResultExt, Snafu};

/// Chunk extension rules shared by readers and writers.
#[derive(Debug, Snafu)]
pub enum ExtensionError {
    /// Expected an extension delimiter.
    #[snafu(display("unexpected byte after chunk size or extension"))]
    Delimiter,
    /// Missing extension name.
    #[snafu(display("missing chunk extension name"))]
    ExtensionName,
    /// An equals sign requires a token or quoted string.
    #[snafu(display("missing chunk extension value"))]
    ExtensionValue,
    /// Unterminated string or escape.
    #[snafu(display("incomplete quoted extension"))]
    Unterminated,
    /// Forbidden byte inside a quoted string.
    #[snafu(display("control byte in quoted extension"))]
    QuotedControl,
    /// Whitespace cannot appear at the end of the line.
    #[snafu(display("trailing whitespace on chunk line"))]
    TrailingWhitespace,
    /// Extension budget exhausted.
    #[snafu(display("chunk extensions exceed {limit} bytes"))]
    ExtensionLimit {
        /// Total extension budget for this message.
        limit: usize,
    },
}

/// A framing, routing or connection field in a trailer.
#[derive(Debug, Snafu)]
#[snafu(display("prohibited trailer field {name:?}"))]
pub struct ForbiddenTrailerError {
    /// Rejected name.
    pub name: FieldName,
}

/// Failed decoding invalidates the connection.
#[derive(Debug, Snafu)]
pub enum ChunkDecodeError {
    /// Invalid size line or prior failure.
    #[snafu(transparent)]
    Syntax {
        /// Wire failure.
        source: SyntaxError,
    },
    /// No leading hexadecimal digit.
    #[snafu(display("missing hexadecimal chunk size"))]
    MissingSize,
    /// A hexadecimal number exceeds 64 bits.
    #[snafu(display("chunk size exceeds u64"))]
    Overflow,
    /// Invalid chunk extension syntax or excessive aggregate size.
    #[snafu(transparent)]
    Extension {
        /// The offending extension rule.
        source: ExtensionError,
    },
    /// Prohibited trailer name.
    #[snafu(transparent)]
    ForbiddenTrailer {
        /// Framing or routing conflict.
        source: ForbiddenTrailerError,
    },
    /// Missing carriage return after the data.
    #[snafu(display("expected CR after chunk data"))]
    DataCr,
    /// CR not followed by LF after the data.
    #[snafu(display("expected LF after chunk data"))]
    DataLf,
    /// Invalid trailer field or section limit.
    #[snafu(display("invalid trailer section"))]
    Trailer {
        /// Field validation failure.
        source: FieldError,
    },
}

/// Rejected local chunk. No bytes or extension budget were committed.
#[derive(Debug, Snafu)]
#[snafu(module(encode), visibility(pub(super)))]
pub enum ChunkEncodeError {
    /// Invalid chunk extension syntax or excessive aggregate size.
    #[snafu(transparent)]
    Extension {
        /// The offending extension rule.
        source: ExtensionError,
    },
    /// Prohibited trailer name.
    #[snafu(transparent)]
    ForbiddenTrailer {
        /// Framing or routing conflict.
        source: ForbiddenTrailerError,
    },

    /// A sender must not generate bad whitespace.
    #[snafu(display("bad whitespace in outgoing extension"))]
    SenderWhitespace,
    /// The size line exceeded its bound.
    #[snafu(transparent)]
    Syntax {
        /// Size-line limit.
        source: SyntaxError,
    },
    /// Trailer section validation failed.
    #[snafu(display("invalid trailer section"))]
    Trailer {
        /// Field or section limit.
        source: FieldError,
    },
    /// Destination too small.
    #[snafu(transparent)]
    Output {
        /// Required space.
        source: OutputError,
    },
    /// Empty data is reserved for the last chunk.
    #[snafu(display("use finish to send the last chunk"))]
    EmptyData,
    /// The encoder has emitted the last chunk.
    #[snafu(display("chunk encoder already finished"))]
    Finished,
}

fn trailer(field: &Field) -> Result<(), ForbiddenTrailerError> {
    match field.name.as_bytes() {
        b"content-length" | b"transfer-encoding" | b"host" | b"connection" | b"upgrade"
        | b"trailer" | b"te" | b"keep-alive" | b"proxy-connection" => Err(ForbiddenTrailerError {
            name: field.name.clone(),
        }),
        _ => Ok(()),
    }
}
fn token(input: &mut &[u8]) -> bool {
    let start = input.len();
    while let Some((&byte, rest)) = input.split_first() {
        if !byte.is_ascii_alphanumeric() && !b"!#$%&'*+-.^_`|~".contains(&byte) {
            break;
        }
        *input = rest;
    }
    input.len() != start
}
fn whitespace(input: &mut &[u8], whitespace_seen: &mut bool) -> Result<(), ExtensionError> {
    while matches!(input.first(), Some(b' ' | b'\t')) {
        *whitespace_seen = true;
        *input = &input[1..];
        if input.is_empty() {
            return Err(ExtensionError::TrailingWhitespace);
        }
    }
    Ok(())
}
fn quoted(input: &mut &[u8]) -> Result<(), ExtensionError> {
    let mut escaped = false;
    while let Some((&byte, rest)) = input.split_first() {
        *input = rest;
        if byte.is_ascii_control() && byte != b'\t' {
            return Err(ExtensionError::QuotedControl);
        }
        if !escaped && byte == b'"' {
            return Ok(());
        }
        escaped = !escaped && byte == b'\\';
    }
    Err(ExtensionError::Unterminated)
}
struct Extensions {
    total: usize,
    whitespace_seen: bool,
}

// Parse the entire suffix, including BWS and the first semicolon. Unknown
// extensions are ignored only after validating token and quoting boundaries.
fn extensions(mut input: &[u8], used: usize, limit: usize) -> Result<Extensions, ExtensionError> {
    let mut whitespace_seen = false;
    let total = used
        .checked_add(input.len())
        .filter(|&n| n <= limit)
        .ok_or(ExtensionError::ExtensionLimit { limit })?;
    while !input.is_empty() {
        whitespace(&mut input, &mut whitespace_seen)?;
        input = input.strip_prefix(b";").ok_or(ExtensionError::Delimiter)?;
        whitespace(&mut input, &mut whitespace_seen)?;
        if !token(&mut input) {
            return Err(ExtensionError::ExtensionName);
        }
        whitespace(&mut input, &mut whitespace_seen)?;
        if let Some(value) = input.strip_prefix(b"=") {
            input = value;
            whitespace(&mut input, &mut whitespace_seen)?;
            if let Some(rest) = input.strip_prefix(b"\"") {
                input = rest;
                quoted(&mut input)?;
            } else if !token(&mut input) {
                return Err(ExtensionError::ExtensionValue);
            }
        }
    }
    Ok(Extensions {
        total,
        whitespace_seen,
    })
}
fn size(line: &[u8], used: &mut usize, limit: usize) -> Result<u64, ChunkDecodeError> {
    let mut n = 0u64;
    let digits = line.iter().take_while(|b| b.is_ascii_hexdigit()).count();
    if digits == 0 {
        return Err(ChunkDecodeError::MissingSize);
    }
    for &digit in &line[..digits] {
        let value = if digit.is_ascii_digit() {
            digit - b'0'
        } else {
            digit.to_ascii_lowercase() - b'a' + 10
        };
        n = n
            .checked_mul(16)
            .and_then(|n| n.checked_add(value.into()))
            .ok_or(ChunkDecodeError::Overflow)?;
    }
    *used = extensions(&line[digits..], *used, limit)?.total;
    Ok(n)
}

/// One event from the chunk stream.
#[derive(Debug, PartialEq, Eq)]
pub enum Event<'a> {
    /// The supplied bytes were consumed. Continue with another fragment.
    NeedInput,
    /// Nonempty contiguous part of one chunk, borrowed directly from input.
    Data(&'a [u8]),
    /// One field following the last chunk. Do not merge it into the head.
    Trailer(Field),
    /// Final empty line consumed.
    End,
}
#[derive(Debug)]
enum State {
    Size(Lines),
    Data(u64),
    Cr,
    Lf,
    Trailers(FieldDecoder),
    Done,
    Failed,
}

/// Decoder for a single chunked body. No payload storage is allocated.
#[derive(Debug)]
pub struct ChunkDecoder {
    limits: Limits,
    used: usize,
    state: State,
}
impl ChunkDecoder {
    /// Begin at the first size line.
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            used: 0,
            state: State::Size(Lines::default()),
        }
    }
    /// Advance the slice and return one event. Bytes after End are untouched.
    /// After any error discard the decoder and close the connection.
    pub fn decode<'a>(&mut self, input: &mut &'a [u8]) -> Result<Event<'a>, ChunkDecodeError> {
        let result = self.step(input);
        if result.is_err() {
            self.state = State::Failed
        }
        result
    }
    fn step<'a>(&mut self, input: &mut &'a [u8]) -> Result<Event<'a>, ChunkDecodeError> {
        loop {
            self.state = match &mut self.state {
                State::Failed => return Err(SyntaxError::from(DecoderFailedError).into()),
                State::Done => return Ok(Event::End),
                State::Size(lines) => {
                    let Some(line) = lines.read(input, self.limits.line, usize::MAX)? else {
                        return Ok(Event::NeedInput);
                    };
                    match size(&line, &mut self.used, self.limits.extensions)? {
                        0 => State::Trailers(FieldDecoder::new(self.limits)),
                        n => State::Data(n),
                    }
                }
                State::Data(remaining) => {
                    if input.is_empty() {
                        return Ok(Event::NeedInput);
                    }
                    let n = usize::try_from(*remaining)
                        .unwrap_or(usize::MAX)
                        .min(input.len());
                    let (data, rest) = input.split_at(n);
                    *input = rest;
                    *remaining -= n as u64;
                    if *remaining == 0 {
                        self.state = State::Cr
                    }
                    return Ok(Event::Data(data));
                }
                State::Cr => {
                    let Some((&byte, rest)) = input.split_first() else {
                        return Ok(Event::NeedInput);
                    };
                    if byte != b'\r' {
                        return Err(ChunkDecodeError::DataCr);
                    }
                    *input = rest;
                    State::Lf
                }
                State::Lf => {
                    let Some((&byte, rest)) = input.split_first() else {
                        return Ok(Event::NeedInput);
                    };
                    if byte != b'\n' {
                        return Err(ChunkDecodeError::DataLf);
                    }
                    *input = rest;
                    State::Size(Lines::default())
                }
                State::Trailers(fields) => match fields.next(input).context(TrailerSnafu)? {
                    FieldEvent::NeedInput => return Ok(Event::NeedInput),
                    FieldEvent::Line(field) => {
                        trailer(&field)?;
                        return Ok(Event::Trailer(field));
                    }
                    FieldEvent::End => State::Done,
                },
            }
        }
    }
    /// Require a last chunk and the terminating empty line at EOF.
    pub fn finish(self) -> Result<(), FinishError> {
        match self.state {
            State::Done => Ok(()),
            State::Failed => Err(DecoderFailedError.into()),
            _ => Err(FinishError::Incomplete),
        }
    }
}

/// Size line and borrowed payload for scatter/gather writes.
#[derive(Debug)]
pub struct EncodedChunk<'a> {
    prefix: Vec<u8>,
    data: &'a [u8],
}
impl EncodedChunk<'_> {
    /// Size line, data and CRLF, in transmission order.
    pub fn slices(&self) -> [&[u8]; 3] {
        [&self.prefix, self.data, b"\r\n"]
    }
}

/// Incremental writer. Each successful call commits one chunk to its budget.
/// Send every returned slice in order before continuing.
#[derive(Debug)]
pub struct ChunkEncoder {
    limits: Limits,
    used: usize,
    finished: bool,
}
impl ChunkEncoder {
    /// Start a new body.
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            used: 0,
            finished: false,
        }
    }
    fn prefix(&self, size: usize, ext: &[u8]) -> Result<Prefix, ChunkEncodeError> {
        if self.finished {
            return Err(ChunkEncodeError::Finished);
        }
        let Extensions {
            total,
            whitespace_seen,
        } = extensions(ext, self.used, self.limits.extensions)?;
        if whitespace_seen {
            return Err(ChunkEncodeError::SenderWhitespace);
        }
        let prefix = Prefix::new(size, total);
        if prefix.digits().len().saturating_add(ext.len()) > self.limits.line {
            return Err(SyntaxError::LineLimit {
                limit: self.limits.line,
            }
            .into());
        }
        Ok(prefix)
    }

    fn data_prefix(&self, data: &[u8], ext: &[u8]) -> Result<Prefix, ChunkEncodeError> {
        if data.is_empty() {
            return Err(ChunkEncodeError::EmptyData);
        }
        self.prefix(data.len(), ext)
    }

    /// Encode nonempty data as borrowed slices. Pass the full extension suffix.
    pub fn chunk<'a>(
        &mut self,
        data: &'a [u8],
        ext: &[u8],
    ) -> Result<EncodedChunk<'a>, ChunkEncodeError> {
        let size = self.data_prefix(data, ext)?;
        let mut prefix = Vec::new();
        output::write(&mut prefix, |writer| size.write(ext, writer))?;
        self.used = size.total;
        Ok(EncodedChunk { prefix, data })
    }

    /// Append one complete chunk directly to a caller-owned buffer.
    pub fn chunk_into(
        &mut self,
        data: &[u8],
        ext: &[u8],
        out: &mut impl BufMut,
    ) -> Result<(), ChunkEncodeError> {
        let size = self.data_prefix(data, ext)?;
        output::write(out, |writer| {
            size.write(ext, writer);
            writer.put(data);
            writer.put(b"\r\n");
        })?;
        self.used = size.total;
        Ok(())
    }

    /// Return the final chunk and trailer section in a new vector.
    pub fn finish(&mut self, ext: &[u8], trailers: &Fields) -> Result<Vec<u8>, ChunkEncodeError> {
        let mut out = Vec::new();
        self.finish_into(ext, trailers, &mut out)?;
        Ok(out)
    }

    /// Emit the zero-size line and a separate, bounded trailer section.
    /// Supply only fields whose definitions explicitly permit trailer use
    /// (RFC 9110 §6.5.1). The codec also rejects framing and routing fields.
    pub fn finish_into(
        &mut self,
        ext: &[u8],
        trailers: &Fields,
        out: &mut impl BufMut,
    ) -> Result<(), ChunkEncodeError> {
        let prefix = self.prefix(0, ext)?;
        if trailers.len() > self.limits.fields {
            return Err(FieldError::Count {
                limit: self.limits.fields,
            })
            .context(encode::TrailerSnafu);
        }
        let mut bytes = 2usize;
        for field in trailers.iter() {
            trailer(field)?;
            let len = field_len(field.name.as_bytes().len(), field.value.len());
            if len > self.limits.line {
                return Err(FieldError::from(SyntaxError::LineLimit {
                    limit: self.limits.line,
                }))
                .context(encode::TrailerSnafu);
            }
            bytes = bytes.saturating_add(len).saturating_add(2);
        }
        if bytes > self.limits.section {
            return Err(FieldError::from(SyntaxError::SectionLimit {
                limit: self.limits.section,
            }))
            .context(encode::TrailerSnafu);
        }
        output::write(out, |writer| {
            prefix.write(ext, writer);
            write_fields(trailers, writer);
        })?;
        self.finished = true;
        Ok(())
    }
}

fn field_len(name: usize, value: usize) -> usize {
    name.saturating_add(2).saturating_add(value)
}

struct Prefix {
    hex: [u8; size_of::<usize>() * 2],
    start: usize,
    total: usize,
}
impl Prefix {
    fn new(mut size: usize, total: usize) -> Self {
        let mut hex = [0; size_of::<usize>() * 2];
        let mut start = hex.len();
        loop {
            start -= 1;
            hex[start] = b"0123456789abcdef"[size & 15];
            size >>= 4;
            if size == 0 {
                break;
            }
        }
        Self { hex, start, total }
    }
    fn digits(&self) -> &[u8] {
        &self.hex[self.start..]
    }
    fn write(&self, ext: &[u8], writer: &mut Writer<'_, impl BufMut>) {
        writer.put(self.digits());
        writer.put(ext);
        writer.put(b"\r\n");
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn trailer_length_saturates_at_each_addition() {
        assert_eq!(super::field_len(usize::MAX, 0), usize::MAX);
        assert_eq!(super::field_len(1, usize::MAX - 1), usize::MAX);
        assert_eq!(super::field_len(1, 1), 4);
    }
}
