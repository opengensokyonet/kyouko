//! Streaming body events and errors for both directions.
use crate::{
    StateError, WriteError,
    io::{BufferedIo, Fx, Rx, Tx},
};
use bytes::Bytes;
use kyouko_wire::{
    Limits,
    chunk::{ChunkDecodeError, ChunkDecoder, ChunkEncodeError, ChunkEncoder, Event},
    fields::{Field, Fields},
    framing::Body,
};
use nitori_call::Receiver;
use nitori_io::{Flush, Read, Write};
use snafu::{ResultExt, Snafu};

/// A step in a received body.
#[derive(Debug, PartialEq, Eq)]
pub enum BodyEvent {
    /// Nonempty payload sharing the read allocation.
    Data(Bytes),
    /// A field following the last chunk, separate from the header section.
    Trailer(Field),
    /// Message complete, including any trailers.
    End,
}

/// Body reception failure.
#[derive(Debug, Snafu)]
pub enum ReadBodyError<E> {
    /// Local sequencing failure.
    #[snafu(transparent)]
    State {
        /// Invalid operation.
        source: StateError,
    },
    /// Transport failure.
    #[snafu(display("reading body failed"))]
    Read {
        /// Underlying error.
        source: E,
    },
    /// Premature EOF in a known length body.
    #[snafu(display("EOF with {remaining} octets outstanding"))]
    Short {
        /// Missing payload octets.
        remaining: u64,
    },
    /// Missing chunk data, delimiter or trailer terminator.
    #[snafu(display("EOF inside chunked body"))]
    TruncatedChunk,
    /// Invalid chunk or trailer.
    #[snafu(display("rejected chunked body"))]
    Chunk {
        /// Wire diagnostic.
        source: ChunkDecodeError,
    },
}

pub(crate) enum Reader {
    Fixed(u64),
    Chunked(ChunkDecoder),
    UntilClose,
    Done,
}
impl Reader {
    pub fn new(body: Body, limits: Limits) -> Self {
        match body {
            Body::Fixed(n) if n.get() > 0 => Self::Fixed(n.get()),
            Body::Chunked => Self::Chunked(ChunkDecoder::new(limits)),
            Body::UntilClose => Self::UntilClose,
            _ => Self::Done,
        }
    }
    pub fn done(&self) -> bool {
        matches!(self, Self::Done)
    }
    pub async fn next<Io: Receiver + Unpin>(
        &mut self,
        io: &mut BufferedIo<Io>,
    ) -> Result<BodyEvent, ReadBodyError<Rx<Io>>>
    where
        Io::Family: Read<Metadata = ()>,
    {
        loop {
            if self.done() {
                return Ok(BodyEvent::End);
            }
            if !io.fill().await.context(ReadSnafu)? {
                match *self {
                    Self::Fixed(remaining) => return Err(ReadBodyError::Short { remaining }),
                    Self::Chunked(_) => return Err(ReadBodyError::TruncatedChunk),
                    _ => {
                        *self = Self::Done;
                        return Ok(BodyEvent::End);
                    }
                }
            }
            let input = io.input();
            match self {
                Self::UntilClose => return Ok(BodyEvent::Data(io.take(input.len()))),
                Self::Fixed(left) => {
                    let n = input
                        .len()
                        .min(usize::try_from(*left).unwrap_or(usize::MAX));
                    *left -= n as u64;
                    if *left == 0 {
                        *self = Self::Done;
                    }
                    return Ok(BodyEvent::Data(io.take(n)));
                }
                Self::Chunked(decoder) => {
                    let mut rest = input;
                    let event = decoder.decode(&mut rest);
                    let used = input.len() - rest.len();
                    let result = match event {
                        Ok(Event::Data(data)) => {
                            let len = data.len();
                            io.advance(used - len);
                            return Ok(BodyEvent::Data(io.take(len)));
                        }
                        Ok(Event::Trailer(field)) => Ok(Some(BodyEvent::Trailer(field))),
                        Ok(Event::End) => {
                            *self = Self::Done;
                            Ok(Some(BodyEvent::End))
                        }
                        Ok(Event::NeedInput) => Ok(None),
                        Err(error) => Err(error),
                    };
                    io.advance(used);
                    if let Some(event) = result.context(ChunkSnafu)? {
                        return Ok(event);
                    }
                }
                Self::Done => return Ok(BodyEvent::End),
            }
        }
    }
}

/// A local body error commits no output. For transport errors inspect
/// [WriteError] before retrying.
#[derive(Debug, Snafu)]
#[snafu(module(send), visibility(pub(super)))]
pub enum WriteBodyError<W, F> {
    /// Local sequencing failure.
    #[snafu(transparent)]
    State {
        /// Invalid operation.
        source: StateError,
    },
    /// Too much data for Content-Length.
    #[snafu(display("body exceeds remaining {remaining} octets"))]
    Excess {
        /// Remaining budget.
        remaining: u64,
    },
    /// The sender tried to finish too soon.
    #[snafu(display("body still requires {remaining} octets"))]
    Short {
        /// Remaining budget.
        remaining: u64,
    },
    /// Trailers require chunked coding.
    #[snafu(display("trailers on a non-chunked body"))]
    Trailers,
    /// Invalid local chunk or trailer.
    #[snafu(display("cannot encode chunk"))]
    Chunk {
        /// Wire diagnostic.
        source: ChunkEncodeError,
    },
    /// Failed send.
    #[snafu(transparent)]
    Transport {
        /// Progress and source.
        source: WriteError<W, F>,
    },
}
/// Result of writing or finishing a body on this receiver.
pub type BodyResult<Io> = Result<(), WriteBodyError<Tx<Io>, Fx<Io>>>;
pub(crate) enum Writer {
    Fixed(u64),
    Chunked,
    UntilClose,
}
impl Writer {
    pub fn new(body: Body) -> Option<Self> {
        match body {
            Body::Fixed(n) if n.get() > 0 => Some(Self::Fixed(n.get())),
            Body::Chunked => Some(Self::Chunked),
            Body::UntilClose => Some(Self::UntilClose),
            _ => None,
        }
    }
    pub async fn write<Io: Receiver + Unpin>(
        &mut self,
        io: &mut BufferedIo<Io>,
        data: &[u8],
    ) -> BodyResult<Io>
    where
        Io::Family: Write<()> + Flush,
    {
        if data.is_empty() {
            return Ok(());
        }
        match self {
            Self::Fixed(left) => {
                let remaining = left
                    .checked_sub(data.len() as u64)
                    .ok_or(WriteBodyError::Excess { remaining: *left })?;
                io.send(&[data], false).await?;
                *left = remaining;
            }
            Self::UntilClose => io.send(&[data], false).await?,
            Self::Chunked => {
                // No extensions are sent, so the aggregate extension budget
                // stays untouched. A failed first write can retry this chunk.
                let chunk = ChunkEncoder::new(io.limits)
                    .chunk(data, b"")
                    .context(send::ChunkSnafu)?;
                io.send(&chunk.slices(), false).await?;
            }
        }
        Ok(())
    }
    pub async fn finish<Io: Receiver + Unpin>(
        &self,
        io: &mut BufferedIo<Io>,
        trailers: &Fields,
    ) -> BodyResult<Io>
    where
        Io::Family: Write<()> + Flush,
    {
        match self {
            Self::Chunked => {
                let tail = ChunkEncoder::new(io.limits)
                    .finish(b"", trailers)
                    .context(send::ChunkSnafu)?;
                io.send(&[&tail], true).await?;
            }
            _ if !trailers.is_empty() => return Err(WriteBodyError::Trailers),
            Self::Fixed(remaining) if *remaining != 0 => {
                return Err(WriteBodyError::Short {
                    remaining: *remaining,
                });
            }
            _ => io.send(&[], true).await?,
        }
        Ok(())
    }
}
