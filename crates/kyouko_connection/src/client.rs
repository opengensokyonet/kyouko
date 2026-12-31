//! Client request, informational response and final response phases.
use crate::{
    DetachedIo, PolicyError, ReadHeadError, StateError, UpgradedIo, WriteError,
    body::{BodyEvent, BodyResult, ReadBodyError, Reader, Writer},
    io::{BufferedIo, Fx, Rx, Tx},
    policy::{Exchange, Options, UpgradePolicy},
};
use alloc::vec::Vec;
use bytes::{BufMut, Bytes};
use iku_semantics::{
    field::{FieldName, SetField},
    head::RequestHead,
    host::{HostField, HostKey},
    method::Method,
    target::HttpTargetRef,
};
use kyouko_wire::{
    Limits,
    fields::Fields,
    framing::Body,
    head::{Head, HeadDecoder, Http1, Incoming, RequestEncodeError, Response, encode_request},
    line::{HttpVersion, RequestLine, RequestTargetError},
};
use nitori_call::Receiver;
use nitori_io::{Flush, Read, Write};
use snafu::{ResultExt, Snafu};

/// A wire or policy error found before a request head can be sent.
#[derive(Debug, Snafu)]
#[snafu(module(prepare), visibility(pub(super)))]
pub enum PrepareHeadError {
    /// Invalid request syntax or framing, or insufficient output capacity.
    #[snafu(display("cannot encode request"))]
    Encode {
        /// Wire diagnostic.
        source: RequestEncodeError,
    },
    /// Invalid options or expectation.
    #[snafu(transparent)]
    Policy {
        /// Connection rule.
        source: PolicyError,
    },
}

impl<W, F> From<PrepareHeadError> for SendRequestError<W, F> {
    fn from(error: PrepareHeadError) -> Self {
        match error {
            PrepareHeadError::Encode { source } => Self::Encode { source },
            PrepareHeadError::Policy { source } => Self::Policy { source },
        }
    }
}

/// Failure to start a request.
#[derive(Debug, Snafu)]
pub enum SendRequestError<W, F> {
    /// Connection not idle.
    #[snafu(transparent)]
    State {
        /// Phase error.
        source: StateError,
    },
    /// Invalid origin, authority or asterisk target.
    #[snafu(display("cannot construct request target"))]
    Target {
        /// Wire target rule.
        source: RequestTargetError,
    },
    /// Rejected before sending.
    #[snafu(display("cannot encode request"))]
    Encode {
        /// Wire diagnostic.
        source: RequestEncodeError,
    },
    /// Invalid options or expectation.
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

/// A single response, preserving its status, version, reason and ordered fields.
#[derive(Debug)]
pub struct ResponseHead {
    /// Convert to iku with [Response::into_semantics].
    pub head: Response,
    /// Body framing or stream handoff.
    pub body: Body,
}
impl ResponseHead {
    /// A further HTTP head follows. A 101 switches protocols instead.
    pub fn is_interim(&self) -> bool {
        self.head.line.status.get() < 200 && self.body != Body::Upgrade
    }
}

/// A first request head and its matching response state, for transports
/// that can send application bytes while establishing the stream.
pub struct PreparedHead {
    bytes: Bytes,
    body: Body,
    pending: Pending,
    limits: Limits,
}

impl core::fmt::Debug for PreparedHead {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("PreparedHead")
            .field("encoded_len", &self.bytes.len())
            .field("body", &self.body)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl PreparedHead {
    /// Apply the same encoding and checks as [ClientConnection::send_head].
    /// Only offer requests safe to replay as early data.
    pub fn new(
        line: &RequestLine,
        fields: &Fields,
        limits: Limits,
    ) -> Result<Self, PrepareHeadError> {
        let head = EncodedHead::encode(line, fields, limits)?;
        Ok(Self {
            bytes: head.bytes.into(),
            body: head.body,
            pending: head.pending,
            limits,
        })
    }

    /// The complete head, excluding any body.
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    /// Upload framing, as returned by [ClientConnection::send_head].
    pub fn body(&self) -> Body {
        self.body
    }

    /// Continue on the stream that accepted and flushed the entire head.
    /// Sends nothing. If the transport rejected the head, discard this
    /// value and decide separately whether to send a new request.
    pub fn into_connection<Io>(self, io: Io) -> ClientConnection<Io> {
        ClientConnection {
            io: BufferedIo::new(io, self.limits),
            phase: Phase::Request(self.pending),
        }
    }
}

struct EncodedHead {
    bytes: Vec<u8>,
    body: Body,
    pending: Pending,
}

impl EncodedHead {
    fn encode(
        line: &RequestLine,
        fields: &Fields,
        limits: Limits,
    ) -> Result<Self, PrepareHeadError> {
        let mut out = Vec::new();
        let body = encode_request(line, fields, &mut (&mut out).limit(limits.section))
            .context(prepare::EncodeSnafu)?;
        if line.version == HttpVersion::Http10 && fields.contains(&FieldName::UPGRADE) {
            return Err(PolicyError::Http10Upgrade.into());
        }
        let exchange = Exchange::new(line.version, fields, UpgradePolicy::RequireOption)?;
        let upload = match Writer::new(body) {
            Some(w) if exchange.expect => Upload::Waiting(w),
            Some(w) => Upload::Sending(w),
            None if exchange.expect => return Err(PolicyError::EmptyExpectation.into()),
            None => Upload::Complete,
        };
        let decoder = HeadDecoder::new(Incoming::Response(line.method().clone()), limits)
            .with_http10(line.version == HttpVersion::Http10);
        Ok(Self {
            bytes: out,
            body,
            pending: Pending {
                exchange,
                upload,
                method: line.method().clone(),
                version: line.version,
                decoder,
            },
        })
    }
}

enum Upload {
    Waiting(Writer),
    Sending(Writer),
    Complete,
}
struct Pending {
    exchange: Exchange,
    method: Method,
    version: HttpVersion,
    upload: Upload,
    decoder: HeadDecoder,
}
#[allow(
    clippy::large_enum_variant,
    reason = "keep the bounded response decoder inline without allocating per request"
)]
enum Phase {
    Idle,
    Request(Pending),
    Response { reader: Reader, persist: bool },
    Switched,
    Closed,
}

/// One HTTP client stream with at most one outstanding request.
pub struct ClientConnection<Io> {
    io: BufferedIo<Io>,
    phase: Phase,
}
impl<Io> ClientConnection<Io> {
    /// Start with default wire limits.
    pub fn new(io: Io) -> Self {
        Self::with_limits(io, Limits::default())
    }
    /// Set receive and chunk limits and the outgoing head size budget.
    #[must_use = "use the returned connection to apply the limits"]
    pub fn with_limits(io: Io, limits: Limits) -> Self {
        Self {
            io: BufferedIo::new(io, limits),
            phase: Phase::Idle,
        }
    }
    /// Whether another request can start. Unsolicited buffered bytes
    /// after the final boundary disable reuse (RFC 9112 §9.2).
    pub fn is_reusable(&self) -> bool {
        self.io.check().is_ok()
            && self.io.input().is_empty()
            && match &self.phase {
                Phase::Idle => true,
                Phase::Response { reader, persist } => reader.done() && *persist,
                _ => false,
            }
    }
    /// Abandon response processing permanently, without draining input.
    pub fn abandon(&mut self) {
        self.phase = Phase::Closed
    }
    /// Abandon HTTP in any phase and return the transport and all unread
    /// bytes, even after closure or an interrupted send. This does not
    /// flush or restore bytes already consumed by a decoder. Use
    /// [Self::into_upgraded] to continue after a verified protocol switch.
    pub fn into_parts(self) -> DetachedIo<Io> {
        self.io.into_parts()
    }
    /// Consume the stream after 101 or CONNECT success.
    pub fn into_upgraded(self) -> Result<UpgradedIo<Io>, StateError> {
        self.io.check()?;
        if !matches!(self.phase, Phase::Switched) {
            return Err(StateError::WrongPhase);
        }
        Ok(self.io.upgrade())
    }
    /// End an Expect wait when the caller's deadline expires. Any partial
    /// response remains in the decoder. A late 100 is still delivered.
    pub fn continue_after_timeout(&mut self) -> Result<(), StateError> {
        self.io.check()?;
        let Phase::Request(pending) = &mut self.phase else {
            return Err(StateError::WrongPhase);
        };
        if !matches!(pending.upload, Upload::Waiting(_)) {
            return Err(StateError::WrongPhase);
        }
        pending.release();
        Ok(())
    }
}
impl Pending {
    fn release(&mut self) {
        self.upload = match core::mem::replace(&mut self.upload, Upload::Complete) {
            Upload::Waiting(writer) => Upload::Sending(writer),
            other => other,
        };
    }
}
impl<Io: Receiver + Unpin> ClientConnection<Io>
where
    Io::Family: Write<()> + Flush,
{
    /// Send an HTTP/1.1 semantic request. Derive Host from the target and use
    /// origin-, authority- or asterisk-form. Use [Self::send_head] for proxies.
    pub async fn send_request(
        &mut self,
        mut head: RequestHead<Http1>,
    ) -> Result<Body, SendRequestError<Tx<Io>, Fx<Io>>> {
        let method = head.method().clone();
        let version = HttpVersion::Http11;
        let target = head.target();
        let authority = match target {
            HttpTargetRef::V0(uri) => uri.authority,
            HttpTargetRef::V1(a) => Some(a),
            HttpTargetRef::V2(server) => server.authority,
            HttpTargetRef::Next(empty) => match empty {},
        };
        let line = match target {
            HttpTargetRef::V0(uri) => {
                RequestLine::new(method, uri.path_and_query.as_bytes(), version)
            }
            HttpTargetRef::V1(a) => RequestLine::new(method, &a.to_bytes(), version),
            HttpTargetRef::V2(_) => RequestLine::new(method, b"*", version),
            HttpTargetRef::Next(empty) => match empty {},
        }
        .context(TargetSnafu)?;
        let host = authority
            .cloned()
            .map_or(HostField::Empty, HostField::Authority);
        let Ok(()) = head.fields.set_field(HostKey, host);
        self.send_head(&line, &head.fields).await
    }
    /// Validate, send and flush a wire request head. No body or length
    /// zero finishes the send. Otherwise write pieces then finish the body.
    /// With Expect, read responses until 100 or explicitly end the wait.
    /// An HTTP/1.0 request also permits an HTTP/1.0 response for this exchange.
    pub async fn send_head(
        &mut self,
        line: &RequestLine,
        fields: &Fields,
    ) -> Result<Body, SendRequestError<Tx<Io>, Fx<Io>>> {
        self.io.check()?;
        if !self.is_reusable() {
            return Err(StateError::WrongPhase.into());
        }
        let head = EncodedHead::encode(line, fields, self.io.limits)?;
        self.io.send(&[&head.bytes], true).await?;
        self.phase = Phase::Request(head.pending);
        Ok(head.body)
    }
    /// Send a request piece without copying the payload.
    pub async fn write_body(&mut self, data: &[u8]) -> BodyResult<Io> {
        self.io.check()?;
        let Phase::Request(Pending {
            upload: Upload::Sending(writer),
            ..
        }) = &mut self.phase
        else {
            return Err(StateError::WrongPhase.into());
        };
        writer.write(&mut self.io, data).await
    }
    /// Check length or send the last chunk and trailers, then flush.
    pub async fn finish_body(&mut self, trailers: &Fields) -> BodyResult<Io> {
        self.io.check()?;
        let Phase::Request(pending) = &mut self.phase else {
            return Err(StateError::WrongPhase.into());
        };
        let Upload::Sending(writer) = &pending.upload else {
            return Err(StateError::WrongPhase.into());
        };
        writer.finish(&mut self.io, trailers).await?;
        pending.upload = Upload::Complete;
        Ok(())
    }
}
impl<Io: Receiver + Unpin> ClientConnection<Io>
where
    Io::Family: Read<Metadata = ()>,
{
    /// Read exactly one response, including 100 and 103. May also be used
    /// during upload to detect early final responses. An early final stops
    /// the upload and disables reuse. Cancellation retains head progress.
    /// HTTP/1.1 requests reject HTTP/1.0 responses, even after an interim head.
    pub async fn read_response(&mut self) -> Result<ResponseHead, ReadHeadError<Rx<Io>>> {
        self.io.check()?;
        let Phase::Request(pending) = &mut self.phase else {
            return Err(StateError::WrongPhase.into());
        };
        let received = self.io.head(&mut pending.decoder).await;
        let Phase::Request(mut pending) = core::mem::replace(&mut self.phase, Phase::Closed) else {
            unreachable!()
        };
        let received = received?.ok_or(ReadHeadError::MissingResponse)?;
        let Head::Response(head) = received.head else {
            unreachable!("response decoder")
        };
        let body = received.body;
        let status = head.line.status.get();
        if status < 200 && [head.line.version, pending.version].contains(&HttpVersion::Http10) {
            return Err(PolicyError::Http10Informational.into());
        }
        let policy = if body == Body::Upgrade {
            UpgradePolicy::RequireOption
        } else {
            UpgradePolicy::IgnoreUnmarked
        };
        let options = Options::parse(head.line.version, &head.fields, policy)?;
        let complete = matches!(pending.upload, Upload::Complete);
        pending.exchange.check_switch(body, &options, complete)?;
        let response = ResponseHead { head, body };
        self.phase = if response.is_interim() {
            pending.exchange.information(status, &options);
            if status == 100 {
                pending.release()
            }
            pending.decoder =
                HeadDecoder::new(Incoming::Response(pending.method.clone()), self.io.limits);
            Phase::Request(pending)
        } else if matches!(body, Body::Upgrade | Body::Tunnel) {
            Phase::Switched
        } else {
            Phase::Response {
                reader: Reader::new(body, self.io.limits),
                persist: complete
                    && pending.exchange.request.persist
                    && options.persist
                    && body != Body::UntilClose,
            }
        };
        Ok(response)
    }
    /// Receive one payload fragment, trailer or end marker.
    pub async fn read_body(&mut self) -> Result<BodyEvent, ReadBodyError<Rx<Io>>> {
        self.io.check()?;
        let Phase::Response { reader, .. } = &mut self.phase else {
            return Err(StateError::WrongPhase.into());
        };
        let result = reader.next(&mut self.io).await;
        if result.is_err() {
            self.phase = Phase::Closed
        }
        result
    }
}
