//! HTTP message builders and a stream adapter for testing partial reads and writes.

use bytes::{Buf, BufMut};
use iku_semantics::{head::ResponseHead, status::StatusCode};
use kyouko_wire::{
    fields::{Fields, parse_field},
    head::Http1,
};
use nitori_io::{Flush, Read, ReadResult, ReadSegment, Write, WriteResult, WriteSegment};
use std::{
    io,
    num::NonZeroUsize,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
};

/// Polls a future once and panics if it needs to wait.
pub fn ready<T>(f: impl Future<Output = T>) -> T {
    match pin!(f).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("unexpected wait on synchronous test transport"),
    }
}

/// Parses field lines in the supplied order, preserving duplicates.
pub fn fields(lines: &[&[u8]]) -> Fields {
    let mut fields = Fields::new();
    for line in lines {
        fields.append(parse_field(line).unwrap())
    }
    fields
}

/// Builds an HTTP/1 response head from a status code and field lines.
pub fn response(code: u16, lines: &[&[u8]]) -> ResponseHead<Http1> {
    ResponseHead {
        control: StatusCode::new(code).unwrap(),
        fields: fields(lines),
    }
}

/// Adapts synchronous I/O to exercise partial transfers in connection tests.
pub struct Stream<T> {
    /// Underlying reader or writer.
    pub inner: T,
    /// Maximum number of bytes transferred per read or write.
    pub step: usize,
}
impl<T> Stream<T> {
    /// Limits each read or write on `inner` to at most `step` bytes.
    pub fn new(inner: T, step: usize) -> Self {
        Self { inner, step }
    }
}
nitori_call::family_receiver!(impl [T] for Stream<T>);
impl<T: io::Read + Unpin> Read for Stream<T> {
    type Metadata = ();
    type Error = io::Error;
    fn poll_read<'a, B: BufMut + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'a>>,
        cx: &mut Context<'_>,
        out: &mut B,
    ) -> Poll<ReadResult<Self>>
    where
        Self: 'a,
    {
        let stream = host.get_pin_mut().get_mut();
        let mut block = [0u8; 8192];
        let n = stream.step.min(block.len()).min(out.remaining_mut());
        let n = match stream.inner.read(&mut block[..n]) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            r => r?,
        };
        out.put_slice(&block[..n]);
        Poll::Ready(Ok(NonZeroUsize::new(n).map(|count| ReadSegment {
            count,
            metadata: (),
        })))
    }
}
impl<T: io::Write + Unpin> Write<()> for Stream<T> {
    type Report = ();
    type Error = io::Error;
    fn poll_write<'a, B: Buf + ?Sized>(
        host: Pin<&mut Self::ReceiverView<'a>>,
        cx: &mut Context<'_>,
        input: &mut B,
        _: &(),
    ) -> Poll<WriteResult<Self, ()>>
    where
        Self: 'a,
    {
        let stream = host.get_pin_mut().get_mut();
        let chunk = input.chunk();
        let n = match stream.inner.write(&chunk[..chunk.len().min(stream.step)]) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            r => r?,
        };
        input.advance(n);
        Poll::Ready(Ok(
            NonZeroUsize::new(n).map(|count| WriteSegment { count, report: () })
        ))
    }
}
impl<T: io::Write + Unpin> Flush for Stream<T> {
    type Error = io::Error;
    fn poll_flush<'a>(
        host: Pin<&mut Self::ReceiverView<'a>>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Self::Error>>
    where
        Self: 'a,
    {
        match host.get_pin_mut().get_mut().inner.flush() {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            r => Poll::Ready(r),
        }
    }
}
