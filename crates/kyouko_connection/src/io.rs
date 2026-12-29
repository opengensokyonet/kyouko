use crate::{ReadHeadError, ReadSnafu, StateError, WireSnafu};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use core::{
    future::poll_fn,
    num::NonZeroUsize,
    pin::{Pin, pin},
    task::{Context, Poll},
};
use kyouko_wire::{
    Limits,
    head::{HeadDecoder, Received},
};
use nitori_call::Receiver;
use nitori_io::{
    Flush, PollReadExt, PollWriteExt, Read, ReadResult, ReadSegment, Write, WriteResult,
};
use snafu::{ResultExt, Snafu};

/// The switched stream. Reads deliver the buffered prefix before polling
/// the transport. When dismantling this adapter, consume that prefix first.
#[derive(Debug)]
pub struct UpgradedIo<Io> {
    /// All bytes received after the HTTP boundary.
    pub unread: Bytes,
    /// The underlying duplex receiver.
    pub io: Io,
}
nitori_call::family_receiver!(impl [Io] for UpgradedIo<Io>);
impl<Io: Receiver + Unpin> Read for UpgradedIo<Io>
where
    Io::Family: Read<Metadata = ()>,
{
    type Error = <Io::Family as Read>::Error;
    type Metadata = ();
    fn poll_read<'a, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'a>>,
        cx: &mut Context<'_>,
        out: &mut B,
    ) -> Poll<ReadResult<Self>>
    where
        Self: 'a,
    {
        let this = host.get_pin_mut().get_mut();
        if this.unread.is_empty() {
            return Pin::new(&mut this.io).poll_read(cx, out);
        }
        let n = this.unread.len().min(out.remaining_mut());
        out.put_slice(&this.unread[..n]);
        this.unread.advance(n);
        Poll::Ready(Ok(NonZeroUsize::new(n).map(|count| ReadSegment {
            count,
            metadata: (),
        })))
    }
}
impl<Io: Receiver + Unpin, O> Write<O> for UpgradedIo<Io>
where
    Io::Family: Write<O>,
{
    type Error = <Io::Family as Write<O>>::Error;
    type Report = <Io::Family as Write<O>>::Report;
    fn poll_write<'a, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'a>>,
        cx: &mut Context<'_>,
        input: &mut B,
        options: &O,
    ) -> Poll<WriteResult<Self, O>>
    where
        Self: 'a,
    {
        Pin::new(&mut host.get_pin_mut().get_mut().io).poll_write(cx, input, options)
    }
}
impl<Io: Receiver + Unpin> Flush for UpgradedIo<Io>
where
    Io::Family: Flush,
{
    type Error = <Io::Family as Flush>::Error;
    fn poll_flush<'a>(
        host: Pin<&mut Self::ReceiverView<'a>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>>
    where
        Self: 'a,
    {
        Io::Family::poll_flush(
            pin!(Pin::new(&mut host.get_pin_mut().get_mut().io).view()),
            cx,
        )
    }
}

/// Transport failure during a single send. Only an uncommitted write
/// (zero accepted octets) can be retried. A failed flush is terminal.
#[derive(Debug, Snafu)]
pub enum WriteError<W, F> {
    /// Nonempty input was refused.
    #[snafu(display("write stopped after {accepted} octets"))]
    NoProgress {
        /// Prefix accepted in this operation.
        accepted: usize,
    },
    /// Sink failure.
    #[snafu(display("write failed after {accepted} octets"))]
    Write {
        /// Sink diagnosis.
        source: W,
        /// Prefix accepted in this operation.
        accepted: usize,
    },
    /// Accepted output might already have reached the peer.
    #[snafu(display("flush failed after {accepted} octets"))]
    Flush {
        /// Flush diagnosis.
        source: F,
        /// Octets accepted by this operation before flushing.
        accepted: usize,
    },
}
pub(crate) type Rx<Io> = <<Io as Receiver>::Family as Read>::Error;
pub(crate) type Tx<Io> = <<Io as Receiver>::Family as Write<()>>::Error;
pub(crate) type Fx<Io> = <<Io as Receiver>::Family as Flush>::Error;

pub(crate) struct BufferedIo<Io> {
    io: Io,
    pub input: BytesMut,
    pub limits: Limits,
    // Set at the first irreversible operation, cleared only on success.
    committed: Option<usize>,
}
impl<Io> BufferedIo<Io> {
    pub fn new(io: Io, limits: Limits) -> Self {
        Self {
            io,
            input: BytesMut::new(),
            limits,
            committed: None,
        }
    }
    pub fn upgrade(self) -> UpgradedIo<Io> {
        UpgradedIo {
            io: self.io,
            unread: self.input.freeze(),
        }
    }
    pub fn check(&self) -> Result<(), StateError> {
        match self.committed {
            Some(accepted) => Err(StateError::Interrupted { accepted }),
            None => Ok(()),
        }
    }
}
impl<Io: Receiver + Unpin> BufferedIo<Io>
where
    Io::Family: Read<Metadata = ()>,
{
    pub async fn fill(&mut self) -> Result<bool, Rx<Io>> {
        if !self.input.is_empty() {
            return Ok(true);
        }
        // One probe octet lets the codec distinguish clean EOF from a
        // section-limit violation even for a zero budget.
        let cap = self.limits.section.clamp(1, 8192);
        // Never grow a previously shared allocation to accommodate a
        // suffix. Reclaim an empty window, or replace it if still lent.
        if !self.input.try_reclaim(cap) {
            self.input = BytesMut::with_capacity(cap);
        }
        let mut out = (&mut self.input).limit(cap);
        poll_fn(|cx| Pin::new(&mut self.io).poll_read(cx, &mut out))
            .await
            .map(|r| r.is_some())
    }
    pub async fn head(
        &mut self,
        decoder: &mut HeadDecoder,
    ) -> Result<Option<Received>, ReadHeadError<Rx<Io>>> {
        loop {
            let started = decoder.has_started();
            if !self.fill().await.context(ReadSnafu { started })? {
                return if started {
                    Err(ReadHeadError::Truncated)
                } else {
                    Ok(None)
                };
            }
            let mut bytes = &self.input[..];
            let result = decoder.decode(&mut bytes).context(WireSnafu)?;
            self.input.advance(self.input.len() - bytes.len());
            if result.is_some() {
                return Ok(result);
            }
        }
    }
}
impl<Io: Receiver + Unpin> BufferedIo<Io>
where
    Io::Family: Write<()> + Flush,
{
    pub async fn send(
        &mut self,
        parts: &[&[u8]],
        flush: bool,
    ) -> Result<(), WriteError<Tx<Io>, Fx<Io>>> {
        debug_assert!(self.committed.is_none());
        let mut accepted = 0;
        for &bytes in parts {
            let mut part = bytes;
            while !part.is_empty() {
                let segment = poll_fn(|cx| Pin::new(&mut self.io).poll_write(cx, &mut part, &()))
                    .await
                    .context(WriteSnafu { accepted })?
                    .ok_or(WriteError::NoProgress { accepted })?;
                accepted += segment.count.get();
                self.committed = Some(accepted);
            }
        }
        if flush {
            self.committed = Some(accepted);
            poll_fn(|cx| Io::Family::poll_flush(pin!(Pin::new(&mut self.io).view()), cx))
                .await
                .context(FlushSnafu { accepted })?;
        }
        self.committed = None;
        Ok(())
    }
}
