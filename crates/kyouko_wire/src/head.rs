//! Message heads, Host validation and conversion to iku control data.

use crate::{
    Limits, OutputError,
    fields::{Field, FieldDecoder, FieldError, Fields, write_field},
    framing::{self, Body, FramingError, Message},
    line::{
        DecoderFailedError, FinishError, HttpVersion, Lines, RequestLine, RequestLineError,
        StatusLine, StatusLineError, SyntaxError, Target,
    },
    output::{self, BufMut, Writer},
};
use iku_semantics::{
    content_length::ContentLength,
    field::{FieldName, SetField},
    head::{
        HeadTypes, HttpRequestControl, HttpRequests, RequestControlError, RequestHead, ResponseHead,
    },
    host::{HostField, HostFieldError, HostKey},
    method::Method,
    status::StatusCode,
    target::{AsteriskTarget, MissingAuthorityError, RequestTarget, TargetUri, TargetUriError},
};
use iku_uri::{Authority, Scheme};
use snafu::{ResultExt, Snafu};

/// Plain HTTP semantics with ordered, non-indexed fields.
#[derive(Debug)]
pub enum Http1 {}
impl HeadTypes for Http1 {
    type RequestControl = HttpRequestControl;
    type ResponseControl = StatusCode;
    type FieldLine = Field;
}
/// Rejected heads must not be followed by another read on this connection.
#[derive(Debug, Snafu)]
pub enum HeadDecodeError {
    /// Invalid start-line framing or prior failure.
    #[snafu(transparent)]
    Syntax {
        /// Wire failure.
        source: SyntaxError,
    },
    /// The request-line was rejected.
    #[snafu(display("invalid request-line"))]
    RequestLine {
        /// Request syntax or version failure.
        source: RequestLineError,
    },
    /// The status-line was rejected.
    #[snafu(display("invalid status-line"))]
    StatusLine {
        /// Response syntax or version failure.
        source: StatusLineError,
    },
    /// Field section rejected.
    #[snafu(display("invalid header section"))]
    Fields {
        /// Field or limit error.
        source: FieldError,
    },
    /// Invalid or missing Host.
    #[snafu(transparent)]
    Host {
        /// Host validation failure.
        source: RequestHostError,
    },
    /// Framing validation failed.
    #[snafu(display("invalid message framing"))]
    Framing {
        /// Body length failure.
        source: FramingError,
    },
    /// HTTP/1.0 support was disabled.
    #[snafu(display("HTTP/1.0 disabled"))]
    Http10Disabled,
    /// The caller already took the head.
    #[snafu(display("head already delivered"))]
    Complete,
}

/// Host validation shared by request readers and writers.
#[derive(Debug, Snafu)]
pub enum RequestHostError {
    /// Host is present but invalid.
    #[snafu(display("invalid host field"))]
    Host {
        /// Repeated field or authority syntax failure.
        source: HostFieldError,
    },
    /// Every HTTP/1.1 request requires Host.
    #[snafu(display("missing host field"))]
    MissingHost,
}

/// Invalid outgoing request. No output was committed.
#[derive(Debug, Snafu)]
#[snafu(module(request_encode), visibility(pub(super)))]
pub enum RequestEncodeError {
    /// Host is missing or malformed.
    #[snafu(transparent)]
    Host {
        /// Specific Host failure.
        source: RequestHostError,
    },
    /// HTTP/1.1 CONNECT requires a nonempty authority in Host.
    #[snafu(display("empty CONNECT host"))]
    EmptyConnectHost,
    /// CONNECT disagrees with Host.
    #[snafu(display("CONNECT authority differs from host"))]
    ConnectHostMismatch,
    /// Invalid message framing.
    #[snafu(display("invalid request framing"))]
    Framing {
        /// Specific framing rule.
        source: FramingError,
    },
    /// Destination too small.
    #[snafu(transparent)]
    Output {
        /// Required space.
        source: OutputError,
    },
}

/// Invalid outgoing response. No output was committed.
#[derive(Debug, Snafu)]
#[snafu(module(response_encode), visibility(pub(super)))]
pub enum ResponseEncodeError {
    /// RFC 9110 §15.2 prohibits 1xx for HTTP/1.0 clients.
    #[snafu(display("informational response to HTTP/1.0 request"))]
    Http10Informational,
    /// A length is forbidden for 1xx, 204 or a successful CONNECT.
    #[snafu(display("content-length prohibited for this response"))]
    ForbiddenLength,
    /// Transfer coding is forbidden for 1xx, 204 or a successful CONNECT.
    #[snafu(display("transfer-encoding prohibited for this response"))]
    ForbiddenTransfer,
    /// Invalid message framing.
    #[snafu(display("invalid response framing"))]
    Framing {
        /// Specific framing rule.
        source: FramingError,
    },
    /// Destination too small.
    #[snafu(transparent)]
    Output {
        /// Required space.
        source: OutputError,
    },
}

/// Failures while reconstructing a target URI with connection context.
#[derive(Debug, Snafu)]
pub enum TargetError {
    /// Origin-form lacks a usable authority for its scheme.
    #[snafu(display("invalid reconstructed target"))]
    Origin {
        /// Missing or invalid component.
        source: TargetUriError,
    },
    /// Asterisk-form lacks a usable authority for its scheme.
    #[snafu(display("invalid server-wide target"))]
    Server {
        /// Authority requirement.
        source: MissingAuthorityError,
    },
    /// The method and URI form disagree.
    #[snafu(display("invalid request control"))]
    Control {
        /// Semantic rule.
        source: RequestControlError,
    },
}

/// A received request, retaining original fields for inspection.
#[derive(Debug)]
pub struct Request {
    line: RequestLine,
    fields: Fields,
    host: Option<Authority>,
}
fn absolute_host(uri: &TargetUri) -> HostField {
    uri.authority()
        .cloned()
        .map_or(HostField::Empty, HostField::Authority)
}
impl Request {
    /// Original request-line.
    pub fn line(&self) -> &RequestLine {
        &self.line
    }
    /// Original ordered fields. Never route an absolute target by the Host field.
    pub fn fields(&self) -> &Fields {
        &self.fields
    }
    /// Reconstruct the semantic target using the connection scheme and
    /// an optional local default authority for an absent or empty Host.
    /// Absolute-form and CONNECT supply their own authority. Replace Host
    /// for absolute-form so that semantic consumers see the same destination.
    /// An absolute OPTIONS URI with no path or query maps to server-wide
    /// OPTIONS as at the final proxy in RFC 9112 §3.2.4.
    pub fn into_semantics(
        self,
        scheme: Scheme,
        default: Option<Authority>,
    ) -> Result<RequestHead<Http1>, TargetError> {
        let mut fields = self.fields;
        let authority = self.host.or(default);
        let target = match self.line.target {
            Target::Origin(path) => {
                RequestTarget::Uri(TargetUri::new(scheme, authority, path).context(OriginSnafu)?)
            }
            Target::Absolute {
                uri,
                empty_path_without_query,
            } => {
                let Ok(()) = fields.set_field(HostKey, absolute_host(&uri));
                if self.line.method == Method::OPTIONS && empty_path_without_query {
                    let (scheme, authority, _) = uri.into_parts();
                    RequestTarget::Asterisk(
                        AsteriskTarget::new(scheme, authority).context(ServerSnafu)?,
                    )
                } else {
                    RequestTarget::Uri(*uri)
                }
            }
            Target::Authority(a) => RequestTarget::Authority(a),
            Target::Asterisk => RequestTarget::Asterisk(
                AsteriskTarget::new(scheme, authority).context(ServerSnafu)?,
            ),
        };
        Ok(RequestHead {
            control: HttpRequestControl::new(self.line.method, target).context(ControlSnafu)?,
            fields,
        })
    }
}
/// A received response with an opaque reason phrase.
#[derive(Debug)]
pub struct Response {
    /// Version, status and reason.
    pub line: StatusLine,
    /// Ordered fields.
    pub fields: Fields,
}
impl Response {
    /// Drop the version-specific reason phrase and version.
    pub fn into_semantics(self) -> ResponseHead<Http1> {
        ResponseHead {
            control: self.line.status,
            fields: self.fields,
        }
    }
}

/// The type of message expected on this side of the connection.
#[derive(Clone, Debug)]
pub enum Incoming {
    /// Server reading a request.
    Request,
    /// Client reading a response to this method.
    Response(Method),
}
/// Validated control data and fields.
#[derive(Debug)]
pub enum Head {
    /// A request.
    Request(Request),
    /// A response.
    Response(Response),
}
/// The head and its associated read boundary.
#[derive(Debug)]
pub struct Received {
    /// Message metadata.
    pub head: Head,
    /// What follows this head.
    pub body: Body,
}

fn host(version: HttpVersion, fields: &Fields) -> Result<Option<Authority>, RequestHostError> {
    match HostField::from_fields(fields).context(HostSnafu)? {
        None if version == HttpVersion::Http11 => Err(RequestHostError::MissingHost),
        Some(HostField::Authority(a)) => Ok(Some(a)),
        _ => Ok(None),
    }
}
#[derive(Debug)]
enum Start {
    Request(RequestLine),
    Response(StatusLine, Method),
}
impl Start {
    fn complete(self, fields: Fields) -> Result<Received, HeadDecodeError> {
        match self {
            Self::Request(line) => {
                let host = host(line.version, &fields)?;
                let body = framing::decide(line.version, Message::Request, &fields)
                    .context(FramingSnafu)?;
                Ok(Received {
                    head: Head::Request(Request { line, fields, host }),
                    body,
                })
            }
            Self::Response(line, method) => {
                let body = framing::decide(
                    line.version,
                    Message::Response {
                        method: &method,
                        status: line.status,
                    },
                    &fields,
                )
                .context(FramingSnafu)?;
                Ok(Received {
                    head: Head::Response(Response { line, fields }),
                    body,
                })
            }
        }
    }
}
#[derive(Debug)]
enum State {
    Start(Incoming, Lines),
    Headers(Start, FieldDecoder, Fields),
    Done,
    Failed,
}
/// Incremental single-head decoder. Storage is bounded by the section
/// budget plus per-field overhead bounded by the field count. The first
/// CRLF always ends a start-line. Rejecting an empty one avoids ambiguity
/// about where the next pipelined message starts.
#[derive(Debug)]
pub struct HeadDecoder {
    limits: Limits,
    allow_http10: bool,
    state: State,
}
impl HeadDecoder {
    /// Decode one HTTP/1.1 head. HTTP/1.0 requires [Self::with_http10].
    pub fn new(incoming: Incoming, limits: Limits) -> Self {
        Self {
            limits,
            allow_http10: false,
            state: State::Start(incoming, Lines::default()),
        }
    }
    /// Allow HTTP/1.0 request and status lines when enabled. Set this
    /// before decoding the start-line. All framing checks still apply.
    #[must_use = "use the returned decoder to apply the version policy"]
    pub fn with_http10(mut self, enabled: bool) -> Self {
        self.allow_http10 = enabled;
        self
    }
    /// Restore the default policy of rejecting HTTP/1.0 start-lines.
    #[must_use = "use the returned decoder to apply the version policy"]
    pub fn http11_only(self) -> Self {
        self.with_http10(false)
    }
    /// Consume only a prefix. None means that more bytes are required.
    /// A complete head or an error terminates this decoder.
    pub fn decode(&mut self, input: &mut &[u8]) -> Result<Option<Received>, HeadDecodeError> {
        // Leave no partial head available on failure.
        let state = core::mem::replace(&mut self.state, State::Failed);
        let (start, mut decoder, mut fields) = match state {
            State::Done => {
                self.state = State::Done;
                return Err(HeadDecodeError::Complete);
            }
            State::Failed => return Err(SyntaxError::from(DecoderFailedError).into()),
            State::Start(incoming, mut lines) => {
                let Some(bytes) = lines.read(input, self.limits.line, self.limits.section)? else {
                    self.state = State::Start(incoming, lines);
                    return Ok(None);
                };
                let start = match incoming {
                    Incoming::Request => {
                        Start::Request(RequestLine::parse(&bytes).context(RequestLineSnafu)?)
                    }
                    Incoming::Response(method) => {
                        Start::Response(StatusLine::parse(&bytes).context(StatusLineSnafu)?, method)
                    }
                };
                let version = match &start {
                    Start::Request(l) => l.version,
                    Start::Response(l, _) => l.version,
                };
                if !self.allow_http10 && version == HttpVersion::Http10 {
                    return Err(HeadDecodeError::Http10Disabled);
                }
                (
                    start,
                    FieldDecoder::after_start(self.limits, lines),
                    Fields::new(),
                )
            }
            State::Headers(start, decoder, fields) => (start, decoder, fields),
        };
        if !decoder.build(input, &mut fields).context(FieldsSnafu)? {
            self.state = State::Headers(start, decoder, fields);
            return Ok(None);
        }
        let result = start.complete(fields)?;
        self.state = State::Done;
        Ok(Some(result))
    }
    /// Whether at least one octet has been consumed, including a lone CR.
    pub fn has_started(&self) -> bool {
        !matches!(&self.state,State::Start(_,lines) if !lines.has_started())
    }
    /// A clean close before the first octet or after a complete head succeeds.
    /// Any partial start-line or header section is truncated at EOF.
    pub fn finish(self) -> Result<(), FinishError> {
        match self.state {
            State::Start(_, lines) if !lines.has_started() => Ok(()),
            State::Done => Ok(()),
            State::Failed => Err(DecoderFailedError.into()),
            _ => Err(FinishError::Incomplete),
        }
    }
}

// Never forward a duplicated or comma-joined Content-Length verbatim.
// Absolute-form supplies the outgoing Host (RFC 9112 §3.2.2).
fn write_head<B: BufMut>(
    fields: &Fields,
    absolute: Option<&TargetUri>,
    length: Option<ContentLength>,
    out: &mut B,
    start: impl Fn(&mut Writer<'_, B>),
) -> Result<(), OutputError> {
    let length = length.map(|value| Field {
        name: FieldName::CONTENT_LENGTH,
        value: value.to_field_value(),
    });
    let host = absolute.map(|uri| Field {
        name: FieldName::HOST,
        value: absolute_host(uri).to_field_value(),
    });
    output::write(out, |writer| {
        start(writer);
        let mut length = length.as_ref();
        for field in fields.iter() {
            if field.name == FieldName::CONTENT_LENGTH {
                if let Some(replacement) = length.take() {
                    write_field(replacement, writer)
                }
            } else if field.name == FieldName::HOST
                && let Some(replacement) = &host
            {
                write_field(replacement, writer)
            } else {
                write_field(field, writer)
            }
        }
        writer.put(b"\r\n");
    })
}

/// Validate then append a request head. HTTP/1.1 CONNECT requires Host
/// to match the target authority, including its explicit port.
pub fn encode_request(
    line: &RequestLine,
    fields: &Fields,
    out: &mut impl BufMut,
) -> Result<Body, RequestEncodeError> {
    let authority = host(line.version, fields)?;
    if line.version == HttpVersion::Http11
        && let Target::Authority(target) = line.target()
    {
        let authority = authority.ok_or(RequestEncodeError::EmptyConnectHost)?;
        if &authority != target {
            return Err(RequestEncodeError::ConnectHostMismatch);
        }
    }
    let decision = framing::resolve(line.version, Message::Request, fields)
        .context(request_encode::FramingSnafu)?;
    let uri = match line.target() {
        Target::Absolute { uri, .. } => Some(uri.as_ref()),
        _ => None,
    };
    write_head(fields, uri, decision.length, out, |writer| {
        line.write(writer)
    })?;
    Ok(decision.body)
}

/// Append a server response. Check sender prohibitions, including responses
/// to HTTP/1.0 requests even when the status-line advertises HTTP/1.1.
pub fn encode_response(
    request: &RequestLine,
    line: &StatusLine,
    fields: &Fields,
    out: &mut impl BufMut,
) -> Result<Body, ResponseEncodeError> {
    let code = line.status.get();
    let version = if request.version == HttpVersion::Http10 {
        HttpVersion::Http10
    } else {
        line.version
    };
    if version == HttpVersion::Http10 && code < 200 {
        return Err(ResponseEncodeError::Http10Informational);
    }
    let decision = framing::resolve(
        version,
        Message::Response {
            method: request.method(),
            status: line.status,
        },
        fields,
    )
    .context(response_encode::FramingSnafu)?;
    if code < 200 || code == 204 || decision.body == Body::Tunnel {
        if fields.contains(&FieldName::TRANSFER_ENCODING) {
            return Err(ResponseEncodeError::ForbiddenTransfer);
        }
        if decision.length.is_some() {
            return Err(ResponseEncodeError::ForbiddenLength);
        }
    }
    write_head(fields, None, decision.length, out, |writer| {
        line.write(writer)
    })?;
    Ok(decision.body)
}
