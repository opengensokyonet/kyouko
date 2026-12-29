//! Ordered field lines and field sections (RFC 9112 §5).

use crate::{
    Limits, OutputError,
    line::{DecoderFailedError, FinishError, Lines, SyntaxError},
    output::{self, BufMut, Writer},
};
use iku_semantics::field::{
    FieldLineWithoutIndexing, FieldName, FieldNameError, FieldSection, FieldValue, FieldValueError,
};
use snafu::{ResultExt, Snafu};

/// A checked line without compression metadata.
pub type Field = FieldLineWithoutIndexing;
/// An ordered section. Repeated field lines remain distinct.
pub type Fields = FieldSection<Field>;

/// A malformed or oversized field section. Discard the entire peer message and close.
#[derive(Debug, Snafu)]
pub enum FieldError {
    /// Line or aggregate size failure.
    #[snafu(transparent)]
    Syntax {
        /// Violated rule.
        source: SyntaxError,
    },
    /// Malformed field line.
    #[snafu(transparent)]
    Line {
        /// Line validation failure.
        source: FieldLineError,
    },
    /// Too many field lines.
    #[snafu(display("more than {limit} fields"))]
    Count {
        /// Configured field count.
        limit: usize,
    },
}

/// One invalid field line, independent of section limits.
#[derive(Debug, Snafu)]
pub enum FieldLineError {
    /// A line begins with whitespace.
    #[snafu(display("obsolete field folding"))]
    ObsFold,
    /// No colon separates the field name and value.
    #[snafu(display("missing field colon"))]
    MissingColon,
    /// RFC 9112 §5.1 disallows whitespace before the colon.
    #[snafu(display("whitespace before field colon"))]
    BeforeColon,
    /// Malformed name.
    #[snafu(display("invalid field name"))]
    Name {
        /// Token error.
        source: FieldNameError,
    },
    /// Malformed value.
    #[snafu(display("invalid field value"))]
    Value {
        /// The offending control or whitespace.
        source: FieldValueError,
    },
}
pub(crate) fn ows(mut bytes: &[u8]) -> &[u8] {
    while matches!(bytes.first(), Some(b' ' | b'\t')) {
        bytes = &bytes[1..]
    }
    while matches!(bytes.last(), Some(b' ' | b'\t')) {
        bytes = &bytes[..bytes.len() - 1]
    }
    bytes
}
/// Parse one field line without CRLF. Strip only SP and HTAB.
pub fn parse_field(line: &[u8]) -> Result<Field, FieldLineError> {
    if matches!(line.first(), Some(b' ' | b'\t')) {
        return Err(FieldLineError::ObsFold);
    }
    let colon = line
        .iter()
        .position(|&b| b == b':')
        .ok_or(FieldLineError::MissingColon)?;
    if matches!(line[..colon].last(), Some(b' ' | b'\t')) {
        return Err(FieldLineError::BeforeColon);
    }
    Ok(Field {
        name: FieldName::from_buf(&line[..colon]).context(NameSnafu)?,
        value: FieldValue::from_buf(ows(&line[colon + 1..])).context(ValueSnafu)?,
    })
}

/// Append a lowercase field name, colon, one space, value and CRLF.
pub fn encode_field(field: &Field, out: &mut impl BufMut) -> Result<(), OutputError> {
    output::write(out, |writer| write_field(field, writer))
}
pub(crate) fn write_field(field: &Field, out: &mut Writer<'_, impl BufMut>) {
    out.put(field.name.as_bytes());
    out.put(b": ");
    out.put(field.value.as_bytes());
    out.put(b"\r\n");
}
/// Append a raw field section including its final empty line. This syntax
/// primitive does not check message context. Use the head writers to send messages.
pub fn encode_fields(fields: &Fields, out: &mut impl BufMut) -> Result<(), OutputError> {
    output::write(out, |writer| write_fields(fields, writer))
}
pub(crate) fn write_fields(fields: &Fields, out: &mut Writer<'_, impl BufMut>) {
    for field in fields.iter() {
        write_field(field, out)
    }
    out.put(b"\r\n");
}

/// A destination for validated lines. Discard partial results on error.
pub trait BuildHeaders {
    /// Receive one checked line in wire order.
    fn append_field(&mut self, field: Field);
}
impl BuildHeaders for Fields {
    fn append_field(&mut self, field: Field) {
        self.append(field)
    }
}

#[derive(Debug)]
enum State {
    Open(Lines),
    Done,
    Failed,
}
/// Incremental field reader. Keeps at most one unfinished line.
#[derive(Debug)]
pub struct FieldDecoder {
    state: State,
    count: usize,
    limits: Limits,
}
/// Result of reading one field or the section terminator.
#[derive(Debug, PartialEq, Eq)]
pub enum FieldEvent {
    /// Supply another fragment.
    NeedInput,
    /// One line, with whitespace removed.
    Line(Field),
    /// The empty line was consumed.
    End,
}
impl FieldDecoder {
    /// Start an independent field section.
    pub fn new(limits: Limits) -> Self {
        Self::after_start(limits, Lines::default())
    }
    pub(crate) fn after_start(limits: Limits, lines: Lines) -> Self {
        Self {
            state: State::Open(lines),
            count: 0,
            limits,
        }
    }
    /// Advance the slice by precisely the consumed prefix. End is sticky.
    pub fn next(&mut self, input: &mut &[u8]) -> Result<FieldEvent, FieldError> {
        let lines = match &mut self.state {
            State::Open(lines) => lines,
            State::Done => return Ok(FieldEvent::End),
            State::Failed => return Err(SyntaxError::from(DecoderFailedError).into()),
        };
        let result = match lines.read(input, self.limits.line, self.limits.section) {
            Err(e) => Err(e.into()),
            Ok(None) => return Ok(FieldEvent::NeedInput),
            Ok(Some(line)) if line.is_empty() => {
                self.state = State::Done;
                return Ok(FieldEvent::End);
            }
            Ok(Some(_)) if self.count == self.limits.fields => Err(FieldError::Count {
                limit: self.limits.fields,
            }),
            Ok(Some(line)) => parse_field(&line)
                .map(FieldEvent::Line)
                .map_err(FieldError::from),
        };
        if result.is_err() {
            self.state = State::Failed
        } else {
            self.count += 1
        }
        result
    }
    /// Deliver all available lines to the same builder across fragments.
    /// Returns true only once the final empty line has arrived.
    pub fn build(
        &mut self,
        input: &mut &[u8],
        builder: &mut impl BuildHeaders,
    ) -> Result<bool, FieldError> {
        loop {
            match self.next(input)? {
                FieldEvent::NeedInput => return Ok(false),
                FieldEvent::Line(field) => builder.append_field(field),
                FieldEvent::End => return Ok(true),
            }
        }
    }
    /// Check for truncation at EOF.
    pub fn finish(self) -> Result<(), FinishError> {
        match self.state {
            State::Open(_) => Err(FinishError::Incomplete),
            State::Done => Ok(()),
            State::Failed => Err(DecoderFailedError.into()),
        }
    }
}
