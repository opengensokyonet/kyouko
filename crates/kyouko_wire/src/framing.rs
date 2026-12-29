//! Message body length and transfer coding order (RFC 9112 §§6–7).

use crate::{
    fields::{Fields, ows},
    line::HttpVersion,
};
use iku_semantics::{
    content_length::{ContentLength, ContentLengthError},
    field::FieldName,
    method::Method,
    status::StatusCode,
    token::{Token, TokenError},
};
use snafu::{ResultExt, Snafu};

/// The boundary following the empty line of a validated head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Body {
    /// No body, even when representation metadata advertises a length.
    None,
    /// Read exactly this many bytes, including an explicit zero length.
    Fixed(ContentLength),
    /// Remove the final chunked coding. Earlier compression codings remain.
    Chunked,
    /// Response content ends only at EOF. Do not reuse the connection.
    UntilClose,
    /// Successful CONNECT. The next byte belongs to the tunnel.
    Tunnel,
    /// 101. Hand off only after validating upgrade negotiation.
    Upgrade,
}

/// Response framing requires the corresponding request method.
#[derive(Clone, Copy, Debug)]
pub enum Message<'a> {
    /// A request, independent of method.
    Request,
    /// Response and its associated request.
    Response {
        /// Method of the request.
        method: &'a Method,
        /// Status on the response line.
        status: StatusCode,
    },
}

/// A peer framing error is fatal to the connection. A local preflight
/// rejection consumes no output.
#[derive(Debug, Snafu)]
pub enum FramingError {
    /// Both delimiting fields occur, in either order.
    #[snafu(display("transfer-encoding and content-length coexist"))]
    Ambiguous,
    /// Invalid or inconsistent lengths.
    #[snafu(display("invalid content-length"))]
    Length {
        /// Numeric validation failure from iku.
        source: ContentLengthError,
    },
    /// A comma separated length list contains an empty slot.
    #[snafu(display("empty content-length member"))]
    EmptyLengthMember,
    /// Transfer-Encoding requires HTTP/1.1.
    #[snafu(display("transfer-encoding on HTTP/1.0"))]
    Http10Transfer,
    /// An empty transfer coding.
    #[snafu(display("empty transfer coding"))]
    EmptyCoding,
    /// A coding name is not an HTTP token.
    #[snafu(display("invalid transfer coding at position {index}"))]
    CodingSyntax {
        /// Zero-based position across all field lines.
        index: usize,
        /// Token validation failure.
        source: TokenError,
    },
    /// The transfer coding is not recognized.
    #[snafu(display("unknown transfer coding at position {index}"))]
    UnknownCoding {
        /// Zero-based position across all field lines.
        index: usize,
    },
    /// No supported coding takes parameters.
    #[snafu(display("transfer coding has parameters"))]
    CodingParameters,
    /// Multiple chunked codings.
    #[snafu(display("duplicate chunked coding"))]
    DuplicateChunked,
    /// There is a coding after chunked.
    #[snafu(display("chunked is not final"))]
    NonFinalChunked,
    /// A request cannot be close-delimited.
    #[snafu(display("request transfer coding must end in chunked"))]
    UnboundedRequest,
}
fn chunked(fields: &Fields) -> Result<bool, FramingError> {
    let mut seen = false;
    for (index, member) in fields
        .get_all(&FieldName::TRANSFER_ENCODING)
        .flat_map(|v| v.as_bytes().split(|&c| c == b','))
        .enumerate()
    {
        let coding = ows(member);
        if coding.is_empty() {
            return Err(FramingError::EmptyCoding);
        }
        if coding.contains(&b';') {
            return Err(FramingError::CodingParameters);
        }
        Token::new(coding).context(CodingSyntaxSnafu { index })?;
        if coding.eq_ignore_ascii_case(b"chunked") {
            if seen {
                return Err(FramingError::DuplicateChunked);
            }
            seen = true;
        } else if seen {
            return Err(FramingError::NonFinalChunked);
        } else if ![
            b"gzip".as_slice(),
            b"compress",
            b"deflate",
            b"x-gzip",
            b"x-compress",
        ]
        .iter()
        .any(|name| coding.eq_ignore_ascii_case(name))
        {
            return Err(FramingError::UnknownCoding { index });
        }
    }
    Ok(seen)
}

/// A successful CONNECT ignores valid length metadata for delimitation.
/// Reject malformed or conflicting fields even there, so a forwarding
/// boundary never accepts two competing interpretations.
/// Validate framing fields even on bodyless messages
/// to keep one strict rejection policy at forwarding boundaries. A valid
/// length or coding never causes a read after HEAD, 1xx, 204, 304 or CONNECT 2xx.
pub fn decide(
    version: HttpVersion,
    message: Message<'_>,
    fields: &Fields,
) -> Result<Body, FramingError> {
    Ok(resolve(version, message, fields)?.body)
}
pub(crate) struct Decision {
    pub body: Body,
    pub length: Option<ContentLength>,
}

pub(crate) fn resolve(
    version: HttpVersion,
    message: Message<'_>,
    fields: &Fields,
) -> Result<Decision, FramingError> {
    let transfer = fields.contains(&FieldName::TRANSFER_ENCODING);
    if transfer && fields.contains(&FieldName::CONTENT_LENGTH) {
        return Err(FramingError::Ambiguous);
    }
    if transfer && version == HttpVersion::Http10 {
        return Err(FramingError::Http10Transfer);
    }
    let length = ContentLength::from_fields(fields).context(LengthSnafu)?;
    // Do not let a malformed empty line hide behind another valid number.
    if length.is_some()
        && fields.get_all(&FieldName::CONTENT_LENGTH).any(|v| {
            v.as_bytes()
                .split(|&c| c == b',')
                .any(|n| ows(n).is_empty())
        })
    {
        return Err(FramingError::EmptyLengthMember);
    }
    let chunks = chunked(fields)?;
    let decision = |body| Ok(Decision { body, length });
    if let Message::Response { method, status } = message {
        let code = status.get();
        let tunnel = method == &Method::CONNECT && (200..300).contains(&code);
        if code == 101 {
            return decision(Body::Upgrade);
        }
        if tunnel {
            return decision(Body::Tunnel);
        }
        if method == &Method::HEAD || code < 200 || matches!(code, 204 | 304) {
            return decision(Body::None);
        }
    }
    if chunks {
        return decision(Body::Chunked);
    }
    if let Some(length) = length {
        return decision(Body::Fixed(length));
    }
    match message {
        Message::Request if transfer => Err(FramingError::UnboundedRequest),
        Message::Request => decision(Body::None),
        Message::Response { .. } => decision(Body::UntilClose),
    }
}
