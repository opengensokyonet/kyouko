//! Sequential server exchanges, including explicit informational responses.
use crate::{
    DetachedIo, PolicyError, ReadHeadError, StateError, UpgradedIo, WriteError,
    body::{BodyEvent, BodyResult, ReadBodyError, Reader, Writer},
    io::{BufferedIo, Fx, Rx, Tx},
    policy::{Exchange, Options, UpgradePolicy, add_option, normalize_close},
};
use alloc::vec::Vec;
use bytes::{BufMut, BytesMut};
use iku_semantics::{
    content_length::{ContentLength, ContentLengthError, ContentLengthKey},
    field::SetField,
    head::{RequestHead as SemanticRequest, ResponseHead},
    status::StatusCode,
};
use iku_uri::{Authority, Scheme};
use kyouko_wire::{
    Limits, OutputError,
    fields::{FieldError, Fields, encode_fields},
    framing::{Body, FramingError},
    head::{
        Head, HeadDecodeError, HeadDecoder, Http1, Incoming, Request, ResponseEncodeError,
        TargetError, encode_response,
    },
    line::{HttpVersion, RequestLine, RequestLineError, StatusLine, SyntaxError},
};
use nitori_call::Receiver;
use nitori_io::{Flush, Read, Write};
use snafu::{ResultExt, Snafu};

/// Server policies applied to each exchange.
#[derive(Clone, Copy, Debug)]
pub struct ServerConfig {
    /// Wire budgets, including the read-ahead ceiling.
    pub limits: Limits,
    /// Accept HTTP/1.0, default true.
    pub allow_http10: bool,
    /// Permit discarding a complete fixed-length remainder already in
    /// memory up to this size. Zero disables discarding.
    pub max_unread_drain_bytes: usize,
}
impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            allow_http10: true,
            max_unread_drain_bytes: 0,
        }
    }
}
impl ServerConfig {
    fn decoder(self) -> HeadDecoder {
        let decoder = HeadDecoder::new(Incoming::Request, self.limits);
        if self.allow_http10 {
            decoder
        } else {
            decoder.http11_only()
        }
    }
}

/// A validated request, before routing.
#[derive(Debug)]
pub struct RequestHead {
    /// Original request line and ordered fields.
    pub head: Request,
    /// The exact framing. Applications requiring an explicit length can
    /// reject [Body::None] with 411, or excessive [Body::Fixed] with 413.
    pub body: Body,
    /// True for an HTTP/1.1 100-continue expectation.
    pub expect_continue: bool,
    from_initial_input: bool,
}
impl RequestHead {
    /// Whether any part of this request came from the prefix supplied to
    /// [ServerConnection::with_input]. This includes requests that continue
    /// on the transport. When the prefix is TLS early data, apply replay
    /// policy to every such request, including pipelined requests.
    pub fn from_initial_input(&self) -> bool {
        self.from_initial_input
    }

    /// Apply the origin's scheme and optional fallback authority.
    pub fn into_semantics(
        self,
        scheme: Scheme,
        default: Option<Authority>,
    ) -> Result<SemanticRequest<Http1>, TargetError> {
        self.head.into_semantics(scheme, default)
    }
}

fn status(code: u16) -> StatusCode {
    StatusCode::new(code).expect("internal HTTP status constant")
}

impl<E> ReadHeadError<E> {
    /// Suggested response to a failed server request read. I/O failures
    /// and sequencing errors do not authorize an error response.
    /// All head size limits map to 431, including the request-line limit.
    /// The decoder cannot attribute an oversized line to the target alone,
    /// so this policy does not infer 414 from the line length.
    pub fn rejection_status(&self) -> Option<StatusCode> {
        use HeadDecodeError as H;
        let source = match self {
            Self::Truncated | Self::Policy { .. } => return Some(status(400)),
            Self::Wire { source } => source,
            _ => return None,
        };
        Some(status(match source {
            H::RequestLine {
                source: RequestLineError::Version { source },
            } => return Some(source.response_status()),
            H::Http10Disabled => 505,
            H::Framing {
                source: FramingError::UnknownCoding { .. },
            } => 501,
            H::Framing {
                source:
                    FramingError::Length {
                        source: ContentLengthError::OutOfRange { .. },
                    },
            } => 413,
            H::Fields {
                source:
                    FieldError::Count { .. }
                    | FieldError::Syntax {
                        source: SyntaxError::LineLimit { .. } | SyntaxError::SectionLimit { .. },
                    },
            }
            | H::Syntax {
                source: SyntaxError::LineLimit { .. } | SyntaxError::SectionLimit { .. },
            } => 431,
            _ => 400,
        }))
    }
}

/// Server response preflight or transport failure.
#[derive(Debug, Snafu)]
pub enum SendResponseError<W, F> {
    /// Local sequencing failure.
    #[snafu(transparent)]
    State {
        /// Invalid operation.
        source: StateError,
    },
    /// Invalid response before any bytes were sent.
    #[snafu(display("cannot encode response"))]
    Encode {
        /// Wire diagnostic.
        source: ResponseEncodeError,
    },
    /// Rejection does not fit the output limit.
    #[snafu(display("cannot encode rejection"))]
    Rejection {
        /// Capacity diagnostic.
        source: OutputError,
    },
    /// A request error can only be answered with 4xx or 5xx.
    #[snafu(display("expected a failure status"))]
    InvalidRejection,
    /// Inconsistent connection options or upgrade.
    #[snafu(transparent)]
    Policy {
        /// Connection rule.
        source: PolicyError,
    },
    /// Failed send.
    #[snafu(transparent)]
    Transport {
        /// Progress and source.
        source: WriteError<W, F>,
    },
}

struct Active {
    line: RequestLine,
    exchange: Exchange,
    reader: Reader,
}
enum Phase {
    Listening {
        decoder: HeadDecoder,
        from_initial_input: bool,
    },
    Request(Active),
    Response {
        writer: Writer,
        persist: bool,
    },
    Rejected,
    Switched,
    Closed,
}

impl Phase {
    fn listening(config: ServerConfig, initial_remaining: usize) -> Self {
        // The prefix precedes every transport byte. If any part of a request
        // uses it, the first octet must too. Keep that fact across cancellation.
        Self::Listening {
            decoder: config.decoder(),
            from_initial_input: initial_remaining != 0,
        }
    }
}

/// HTTP server over one ordered stream. A later request, even when fully
/// buffered, is not delivered until the current response is flushed.
pub struct ServerConnection<Io> {
    io: BufferedIo<Io>,
    config: ServerConfig,
    phase: Phase,
}
impl<Io> ServerConnection<Io> {
    /// Use default wire and persistence policies.
    pub fn new(io: Io) -> Self {
        Self::with_config(io, ServerConfig::default())
    }
    /// Start reading requests on this stream.
    pub fn with_config(io: Io, config: ServerConfig) -> Self {
        Self::with_input(io, config, BytesMut::new())
    }
    /// Start with bytes already received from this transport, for example
    /// accepted early data. Decode them before reading more from `io`.
    /// The caller budgets this initial allocation separately from subsequent
    /// read-ahead and must apply its replay policy before serving early requests.
    pub fn with_input(io: Io, config: ServerConfig, input: BytesMut) -> Self {
        let io = BufferedIo::with_input(io, config.limits, input);
        Self {
            phase: Phase::listening(config, io.initial_remaining()),
            io,
            config,
        }
    }
    /// Unconsumed bytes from [Self::with_input], excluding later transport
    /// reads. This can reach zero during a request or a cancelled read.
    /// Use [RequestHead::from_initial_input] for per-request attribution.
    pub fn initial_input_remaining(&self) -> usize {
        self.io.initial_remaining()
    }
    /// Whether the server is ready for a fresh request.
    pub fn is_reusable(&self) -> bool {
        self.io.check().is_ok()
            && matches!(&self.phase, Phase::Listening { decoder, .. } if !decoder.has_started())
    }
    /// Abandon HTTP in any phase and return the transport and all unread
    /// bytes, even after closure or an interrupted send. This does not
    /// flush or restore bytes already consumed by a decoder. Use
    /// [Self::into_upgraded] to continue after a verified protocol switch.
    pub fn into_parts(self) -> DetachedIo<Io> {
        self.io.into_parts()
    }
    /// Consume the connection after a flushed switch or successful CONNECT.
    pub fn into_upgraded(self) -> Result<UpgradedIo<Io>, StateError> {
        self.io.check()?;
        if !matches!(self.phase, Phase::Switched) {
            return Err(StateError::WrongPhase);
        }
        Ok(self.io.upgrade())
    }
    fn complete(&mut self, persist: bool) {
        self.phase = if persist {
            Phase::listening(self.config, self.io.initial_remaining())
        } else {
            Phase::Closed
        };
    }
}
impl<Io: Receiver + Unpin> ServerConnection<Io>
where
    Io::Family: Read<Metadata = ()>,
{
    /// Read one request. Only EOF before the first octet yields None.
    /// After protocol rejection use [Self::reject] once and close.
    pub async fn read_request(&mut self) -> Result<Option<RequestHead>, ReadHeadError<Rx<Io>>> {
        self.io.check()?;
        let Phase::Listening {
            decoder,
            from_initial_input,
        } = &mut self.phase
        else {
            return Err(StateError::WrongPhase.into());
        };
        let from_initial_input = *from_initial_input;
        let received = match self.io.head(decoder).await {
            Ok(Some(received)) => received,
            Ok(None) => {
                self.phase = Phase::Closed;
                return Ok(None);
            }
            Err(error) => {
                self.phase = if error.rejection_status().is_some() {
                    Phase::Rejected
                } else {
                    Phase::Closed
                };
                return Err(error);
            }
        };
        self.phase = Phase::Rejected;
        let Head::Request(head) = received.head else {
            unreachable!("request decoder")
        };
        let exchange = Exchange::new(
            head.line().version,
            head.fields(),
            UpgradePolicy::IgnoreUnmarked,
        )?;
        let expect_continue = exchange.expect;
        let body = received.body;
        self.phase = Phase::Request(Active {
            line: head.line().clone(),
            exchange,
            reader: Reader::new(body, self.config.limits),
        });
        Ok(Some(RequestHead {
            head,
            body,
            expect_continue,
            from_initial_input,
        }))
    }
    /// Read a body fragment, trailer or end marker. A malformed body
    /// permits a final [Self::reject] before closing.
    pub async fn read_body(&mut self) -> Result<BodyEvent, ReadBodyError<Rx<Io>>> {
        self.io.check()?;
        let Phase::Request(active) = &mut self.phase else {
            return Err(StateError::WrongPhase.into());
        };
        let result = active.reader.next(&mut self.io).await;
        if let Err(error) = &result {
            self.phase = if matches!(error, ReadBodyError::Read { .. }) {
                Phase::Closed
            } else {
                Phase::Rejected
            };
        }
        result
    }
}
fn line(version: HttpVersion, status: StatusCode) -> StatusLine {
    StatusLine::new(version, status, b"").expect("empty reason is valid")
}

impl<Io: Receiver + Unpin> ServerConnection<Io>
where
    Io::Family: Write<()> + Flush,
{
    /// Send and flush a zero-length error with Connection: close,
    /// or refuse an active request by application policy (e.g. 411 or 413).
    pub async fn reject(
        &mut self,
        code: StatusCode,
    ) -> Result<(), SendResponseError<Tx<Io>, Fx<Io>>> {
        self.io.check()?;
        let version = match &self.phase {
            Phase::Rejected => HttpVersion::Http11,
            Phase::Request(active) => active.line.version,
            _ => return Err(StateError::WrongPhase.into()),
        };
        if !(400..600).contains(&code.get()) {
            return Err(SendResponseError::InvalidRejection);
        }
        // A failed request decoder may not have produced a RequestLine.
        // The error representation is empty, including for HEAD.
        let mut fields = Fields::new();
        add_option(&mut fields, "close");
        let Ok(()) = fields.set_field(ContentLengthKey, ContentLength::new(0));
        let mut out = Vec::new();
        let mut dst = (&mut out).limit(self.config.limits.section);
        line(version, code)
            .encode(&mut dst)
            .context(RejectionSnafu)?;
        encode_fields(&fields, &mut dst).context(RejectionSnafu)?;
        self.io.send(&[&out], true).await?;
        self.phase = Phase::Closed;
        Ok(())
    }
    /// Explicitly permit the request upload.
    pub async fn send_continue(&mut self) -> Result<(), SendResponseError<Tx<Io>, Fx<Io>>> {
        self.send_response(ResponseHead {
            control: status(100),
            fields: Fields::new(),
        })
        .await?;
        Ok(())
    }
    /// Send and flush one interim, switching or final response. A bodyless
    /// response completes here. For a nonempty or streaming body follow with
    /// [Self::write_body] and [Self::finish_body]. Close the underlying stream
    /// after finishing a close-delimited response.
    pub async fn send_response(
        &mut self,
        response: ResponseHead<Http1>,
    ) -> Result<Body, SendResponseError<Tx<Io>, Fx<Io>>> {
        self.io.check()?;
        let Phase::Request(active) = &mut self.phase else {
            return Err(StateError::WrongPhase.into());
        };
        let version = active.line.version;
        let line = line(version, response.control);
        let status = response.control.get();
        let mut fields = response.fields;
        let options = Options::parse(version, &fields, UpgradePolicy::RequireOption)?;
        let mut out = Vec::new();
        let encode = |fields: &Fields, out: &mut Vec<u8>| {
            encode_response(
                &active.line,
                &line,
                fields,
                &mut out.limit(self.config.limits.section),
            )
        };
        let body = encode(&fields, &mut out).context(EncodeSnafu)?;
        active
            .exchange
            .check_switch(body, &options, active.reader.done())?;
        if status < 200 && body != Body::Upgrade {
            self.io.send(&[&out], true).await?;
            active.exchange.information(status, &options);
            return Ok(body);
        }
        if matches!(body, Body::Upgrade | Body::Tunnel) {
            self.io.send(&[&out], true).await?;
            self.phase = Phase::Switched;
            return Ok(body);
        }
        let drain = match active.reader {
            Reader::Done => Some(0),
            Reader::Fixed(n) => usize::try_from(n)
                .ok()
                .filter(|&n| n <= self.config.max_unread_drain_bytes && n <= self.io.input().len()),
            _ => None,
        };
        let persist = drain.is_some()
            && active.exchange.request.persist
            && !options.close
            && body != Body::UntilClose;
        let changed = if !persist {
            normalize_close(&mut fields)
        } else if version == HttpVersion::Http10 && !options.keep_alive {
            add_option(&mut fields, "keep-alive");
            true
        } else {
            false
        };
        if changed {
            out.clear();
            encode(&fields, &mut out).context(EncodeSnafu)?;
        }
        self.io.send(&[&out], true).await?;
        if persist {
            self.io.advance(drain.unwrap_or(0))
        }
        if let Some(writer) = Writer::new(body) {
            self.phase = Phase::Response { writer, persist };
        } else {
            self.complete(persist)
        }
        Ok(body)
    }
    /// Write one piece. An empty piece has no effect.
    pub async fn write_body(&mut self, data: &[u8]) -> BodyResult<Io> {
        self.io.check()?;
        let Phase::Response { writer, .. } = &mut self.phase else {
            return Err(StateError::WrongPhase.into());
        };
        writer.write(&mut self.io, data).await
    }
    /// Complete the body, flush, and only then allow another request.
    pub async fn finish_body(&mut self, trailers: &Fields) -> BodyResult<Io> {
        self.io.check()?;
        let Phase::Response { writer, persist } = &self.phase else {
            return Err(StateError::WrongPhase.into());
        };
        writer.finish(&mut self.io, trailers).await?;
        self.complete(*persist);
        Ok(())
    }
}
