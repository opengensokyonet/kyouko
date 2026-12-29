//! Start-lines and octet-oriented CRLF recognition (RFC 9112 §§2–4).

use crate::{
    OutputError,
    output::{self, BufMut, Writer},
};
use alloc::{boxed::Box, vec::Vec};
use iku_semantics::{
    method::{Method, MethodError},
    status::{ParseStatusCodeError, StatusCode},
    target::{TargetUri, TargetUriError},
};
use iku_uri::{Authority, AuthorityError, PathAndQuery, PathAndQueryError, Scheme, SchemeError};
use snafu::{ResultExt, Snafu};

/// Invalid wire version. The strict request policy recommends 400 for
/// malformed tokens and 505 for any unsupported digit pair, including a
/// newer minor version. RFC 9110 §15.6.6 specifically describes major versions.
#[derive(Debug, Snafu, PartialEq, Eq)]
pub enum VersionError {
    /// Not an exact HTTP-name followed by slash, digit, dot and digit.
    #[snafu(display("malformed HTTP version"))]
    Malformed,
    /// Syntactically valid but unsupported by this codec.
    #[snafu(display("unsupported HTTP version {major}.{minor}"))]
    Unsupported {
        /// Major version digit.
        major: u8,
        /// Minor version digit.
        minor: u8,
    },
}
impl VersionError {
    /// Suggested rejection status for a request.
    pub fn response_status(&self) -> StatusCode {
        StatusCode::new(match self {
            Self::Malformed => 400,
            Self::Unsupported { .. } => 505,
        })
        .expect("400 and 505 are valid status codes")
    }
}

/// Supported wire versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HttpVersion {
    /// HTTP/1.0.
    Http10,
    /// HTTP/1.1.
    Http11,
}
impl HttpVersion {
    /// Parse the entire token without whitespace or case normalization.
    pub fn parse(bytes: &[u8]) -> Result<Self, VersionError> {
        match bytes {
            b"HTTP/1.0" => Ok(Self::Http10),
            b"HTTP/1.1" => Ok(Self::Http11),
            [
                b'H',
                b'T',
                b'T',
                b'P',
                b'/',
                major @ b'0'..=b'9',
                b'.',
                minor @ b'0'..=b'9',
            ] => Err(VersionError::Unsupported {
                major: major - b'0',
                minor: minor - b'0',
            }),
            _ => Err(VersionError::Malformed),
        }
    }
    /// Exact wire spelling.
    pub const fn as_bytes(self) -> &'static [u8; 8] {
        match self {
            Self::Http10 => b"HTTP/1.0",
            Self::Http11 => b"HTTP/1.1",
        }
    }
}

/// A line or section cannot be safely resumed after rejection.
#[derive(Debug, Snafu)]
pub enum SyntaxError {
    /// LF without a preceding CR.
    #[snafu(display("bare LF"))]
    BareLf,
    /// A CR followed by a non-LF byte.
    #[snafu(display("bare CR"))]
    BareCr,
    /// The line exceeded the configured limit.
    #[snafu(display("line exceeds {limit} octets"))]
    LineLimit {
        /// Maximum bytes before CRLF.
        limit: usize,
    },
    /// Aggregate wire budget exhausted.
    #[snafu(display("section exceeds {limit} octets"))]
    SectionLimit {
        /// Maximum bytes including CRLFs.
        limit: usize,
    },
    /// A previous error put the decoder into a terminal state.
    #[snafu(transparent)]
    Failed {
        /// The decoder cannot be reused.
        source: DecoderFailedError,
    },
}

/// A prior error made further decoding impossible.
#[derive(Debug, Snafu)]
#[snafu(display("decoder failed previously"))]
pub struct DecoderFailedError;

/// Terminal state at EOF, independent of the particular wire format.
#[derive(Debug, Snafu)]
pub enum FinishError {
    /// Input ended inside a message.
    #[snafu(display("incomplete message"))]
    Incomplete,
    /// An earlier call failed.
    #[snafu(transparent)]
    Failed {
        /// A previous rejection prevents a successful finish.
        source: DecoderFailedError,
    },
}

#[derive(Default, Debug)]
pub(crate) struct Lines {
    bytes: Vec<u8>,
    cr: bool,
    used: usize,
}
impl Lines {
    pub(crate) fn has_started(&self) -> bool {
        self.used != 0
    }

    // Only this cursor consumes line input. Carry CR across fragment boundaries.
    pub(crate) fn read(
        &mut self,
        input: &mut &[u8],
        limit: usize,
        section: usize,
    ) -> Result<Option<Vec<u8>>, SyntaxError> {
        while let Some((&byte, rest)) = input.split_first() {
            // Commit the offending octet on rejection, as a stream read does.
            *input = rest;
            if self.used == section {
                return Err(SyntaxError::SectionLimit { limit: section });
            }
            self.used += 1;
            if self.cr {
                if byte != b'\n' {
                    return Err(SyntaxError::BareCr);
                }
                self.cr = false;
                return Ok(Some(core::mem::take(&mut self.bytes)));
            }
            match byte {
                b'\r' => self.cr = true,
                b'\n' => return Err(SyntaxError::BareLf),
                _ if self.bytes.len() == limit => return Err(SyntaxError::LineLimit { limit }),
                _ => self.bytes.push(byte),
            }
        }
        Ok(None)
    }
}

/// A malformed request-line. Leading empty lines are rejected to keep
/// request boundaries identical across recipients.
#[derive(Debug, Snafu)]
pub enum RequestLineError {
    /// Invalid or unsupported HTTP version.
    #[snafu(transparent)]
    Version {
        /// Version diagnostic.
        source: VersionError,
    },
    /// Request-line separators must be single spaces.
    #[snafu(display("invalid request-line separators"))]
    RequestSpacing,
    /// Invalid method token.
    #[snafu(display("invalid request method"))]
    Method {
        /// Token violation.
        source: MethodError,
    },
    /// The method and wire target cannot be combined.
    #[snafu(transparent)]
    Target {
        /// Specific target violation.
        source: RequestTargetError,
    },
}

/// A malformed status-line.
#[derive(Debug, Snafu)]
pub enum StatusLineError {
    /// Invalid or unsupported HTTP version.
    #[snafu(transparent)]
    Version {
        /// Version diagnostic.
        source: VersionError,
    },
    /// A status requires a space even when its reason is empty.
    #[snafu(display("invalid status-line separators"))]
    StatusSpacing,
    /// Malformed status code.
    #[snafu(display("invalid response status"))]
    Status {
        /// Digit or range failure.
        source: ParseStatusCodeError,
    },
    /// Invalid reason phrase.
    #[snafu(transparent)]
    Reason {
        /// Offending position.
        source: ReasonError,
    },
}

/// A control byte in the reason phrase.
#[derive(Debug, Snafu)]
#[snafu(display("control byte in reason phrase at {index}"))]
pub struct ReasonError {
    /// Offset into the phrase.
    pub index: usize,
}

/// A target rejected for this method.
#[derive(Debug, Snafu)]
pub enum RequestTargetError {
    /// Invalid authority.
    #[snafu(display("invalid target authority"))]
    Authority {
        /// URI validation failure.
        source: AuthorityError,
    },
    /// CONNECT requires an explicit port.
    #[snafu(display("CONNECT requires a port"))]
    MissingPort,
    /// Asterisk-form is specific to OPTIONS.
    #[snafu(display("only OPTIONS can target *"))]
    AsteriskMethod,
    /// No valid form matches.
    #[snafu(display("unrecognized request target"))]
    Target,
    /// Invalid scheme.
    #[snafu(display("invalid target scheme"))]
    Scheme {
        /// URI validation failure.
        source: SchemeError,
    },
    /// Invalid path or query.
    #[snafu(display("invalid target path or query"))]
    Path {
        /// URI validation failure.
        source: PathAndQueryError,
    },
    /// Invalid component combination.
    #[snafu(display("invalid absolute URI"))]
    Uri {
        /// Semantic constraint.
        source: TargetUriError,
    },
}

/// Parsed request-target, before connection-specific reconstruction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// Absolute path with optional query.
    Origin(PathAndQuery),
    /// Target URI independent of Host. Only this form allocates a separate
    /// component record so ordinary origin-form requests stay small.
    /// HTTP(S) normalizes a missing path to slash. Other schemes reject
    /// a query without a path because iku requires a leading slash there.
    Absolute {
        /// Checked URI components.
        uri: Box<TargetUri>,
        /// True only when the original URI had neither path nor query.
        empty_path_without_query: bool,
    },
    /// CONNECT destination.
    Authority(Authority),
    /// Server-wide OPTIONS.
    Asterisk,
}
fn path(bytes: &[u8]) -> Result<PathAndQuery, RequestTargetError> {
    PathAndQuery::new(bytes.to_vec().into()).context(PathSnafu)
}
fn target(method: &Method, raw: &[u8]) -> Result<Target, RequestTargetError> {
    if method == &Method::CONNECT {
        let authority = Authority::new(raw).context(AuthoritySnafu)?;
        if authority.port().is_none() {
            return Err(RequestTargetError::MissingPort);
        }
        return Ok(Target::Authority(authority));
    }
    if raw == b"*" {
        return if method == &Method::OPTIONS {
            Ok(Target::Asterisk)
        } else {
            Err(RequestTargetError::AsteriskMethod)
        };
    }
    if raw.starts_with(b"/") {
        return path(raw).map(Target::Origin);
    }
    let colon = raw
        .iter()
        .position(|&c| c == b':')
        .ok_or(RequestTargetError::Target)?;
    let scheme: Scheme = Scheme::new(raw[..colon].to_vec().into()).context(SchemeSnafu)?;
    let rest = &raw[colon + 1..];
    let (authority, tail) = if let Some(rest) = rest.strip_prefix(b"//") {
        let end = rest
            .iter()
            .position(|c| matches!(c, b'/' | b'?'))
            .unwrap_or(rest.len());
        (
            Some(Authority::new(&rest[..end]).context(AuthoritySnafu)?),
            &rest[end..],
        )
    } else {
        (None, rest)
    };
    // iku represents an omitted HTTP path as "/". Retain the original
    // spelling separately for forwarding, including OPTIONS with no path.
    let path = if scheme.is_http_or_https() && (tail.is_empty() || tail.starts_with(b"?")) {
        path(&[b"/".as_slice(), tail].concat())?
    } else {
        path(tail)?
    };
    TargetUri::new(scheme, authority, path)
        .map(|uri| Target::Absolute {
            uri: Box::new(uri),
            empty_path_without_query: tail.is_empty(),
        })
        .context(UriSnafu)
}

/// Checked request-line preserving the target's wire spelling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RequestLine {
    pub(crate) method: Method,
    pub(crate) target: Target,
    raw: Vec<u8>,
    /// Request version.
    pub version: HttpVersion,
}
impl RequestLine {
    /// Parse one complete line without CRLF. Use the head decoder for bounded input.
    pub fn parse(bytes: &[u8]) -> Result<Self, RequestLineError> {
        let mut parts = bytes.split(|&c| c == b' ');
        let (Some(method), Some(raw), Some(version), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(RequestLineError::RequestSpacing);
        };
        let method = Method::new(method.to_vec().into()).context(MethodSnafu)?;
        Ok(Self::new(method, raw, HttpVersion::parse(version)?)?)
    }
    /// Validate a wire target for this method.
    pub fn new(
        method: Method,
        raw: &[u8],
        version: HttpVersion,
    ) -> Result<Self, RequestTargetError> {
        Ok(Self {
            target: target(&method, raw)?,
            method,
            raw: raw.to_vec(),
            version,
        })
    }
    /// Method token.
    pub fn method(&self) -> &Method {
        &self.method
    }
    /// Parsed target.
    pub fn target(&self) -> &Target {
        &self.target
    }
    /// Original wire target.
    pub fn raw_target(&self) -> &[u8] {
        &self.raw
    }
    /// Append the line including CRLF.
    pub fn encode(&self, out: &mut impl BufMut) -> Result<(), OutputError> {
        output::write(out, |writer| self.write(writer))
    }
    pub(crate) fn write(&self, out: &mut Writer<'_, impl BufMut>) {
        out.put(self.method.as_bytes());
        out.put(b" ");
        out.put(&self.raw);
        out.put(b" ");
        out.put(self.version.as_bytes());
        out.put(b"\r\n");
    }
}

/// Checked response start-line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusLine {
    /// Response version.
    pub version: HttpVersion,
    /// Numeric HTTP status.
    pub status: StatusCode,
    reason: Vec<u8>,
}
impl StatusLine {
    /// Parse one complete line without CRLF.
    pub fn parse(bytes: &[u8]) -> Result<Self, StatusLineError> {
        let version =
            HttpVersion::parse(bytes.split(|&byte| byte == b' ').next().unwrap_or_default())?;
        if bytes.get(8) != Some(&b' ') || bytes.get(12) != Some(&b' ') {
            return Err(StatusLineError::StatusSpacing);
        }
        let status = StatusCode::parse(&bytes[9..12]).context(StatusSnafu)?;
        Ok(Self::new(version, status, &bytes[13..])?)
    }
    /// Build a status-line. The phrase can include obs-text and horizontal tabs.
    pub fn new(
        version: HttpVersion,
        status: StatusCode,
        reason: &[u8],
    ) -> Result<Self, ReasonError> {
        if let Some(index) = reason
            .iter()
            .position(|&c| c.is_ascii_control() && c != b'\t')
        {
            return Err(ReasonError { index });
        }
        Ok(Self {
            version,
            status,
            reason: reason.to_vec(),
        })
    }
    /// Uninterpreted reason phrase.
    pub fn reason(&self) -> &[u8] {
        &self.reason
    }
    /// Append the line including CRLF.
    pub fn encode(&self, out: &mut impl BufMut) -> Result<(), OutputError> {
        output::write(out, |writer| self.write(writer))
    }
    pub(crate) fn write(&self, out: &mut Writer<'_, impl BufMut>) {
        out.put(self.version.as_bytes());
        out.put(b" ");
        out.put(&self.status.to_ascii_digits());
        out.put(b" ");
        out.put(&self.reason);
        out.put(b"\r\n");
    }
}
