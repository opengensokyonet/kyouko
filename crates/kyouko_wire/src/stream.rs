//! Read a head from a nitori source without consuming body or upgrade bytes.
//! The call generates ReadHead, ReadHeadExt and ReadHeadHostExt.
// The call macro generates undocumented extension traits and constructors.
#![allow(missing_docs)]
use crate::head::{HeadDecodeError, HeadDecoder, Received};
use nitori_call::{ReceiverAccess, call};
use nitori_io::{
    Read,
    calls::{ReadArrayError, ReadArrayExt as _},
};
use snafu::{ResultExt, Snafu};

/// Stream failure. Discard the connection on error or cancellation because
/// the input may already have advanced.
#[derive(Debug, Snafu)]
pub enum ReadHeadError<E> {
    /// Underlying source failed.
    #[snafu(display("reading head octet failed"))]
    Read {
        /// Underlying read error.
        source: E,
    },
    /// EOF after the head started.
    #[snafu(display("truncated message head"))]
    Truncated {
        /// Short read at the next octet.
        source: nitori_io::error::IncompleteError,
    },
    /// Protocol failure.
    #[snafu(display("rejected message head"))]
    Rejected {
        /// Violated rule.
        source: HeadDecodeError,
    },
}

/// Read to the first empty line. Return None on EOF before the first octet.
/// Use a buffered source for network I/O.
/// The operation waits only on the input. Cancellation leaves the consumed
/// prefix committed.
///
/// # Panics
/// The generated synchronous call requires an always-ready host and all
/// nested reads to be always ready. Pending panics and discards partial state.
#[call(sync)]
pub async fn read_head<F: Read<Metadata = ()>, A: ReceiverAccess<Family = F>>(
    io: &mut A,
    decoder: HeadDecoder,
) -> Result<Option<Received>, ReadHeadError<F::Error>> {
    let mut decoder = decoder;
    // Reject an already completed or failed decoder before touching the source.
    decoder.decode(&mut &[][..]).context(RejectedSnafu)?;
    loop {
        let byte = match io.read_array::<1>().await {
            Ok(read) => read.value,
            Err(ReadArrayError::Incomplete { source }) => {
                if !decoder.has_started() {
                    return Ok(None);
                }
                return Err(ReadHeadError::Truncated { source });
            }
            Err(ReadArrayError::Receiver { source, .. }) => {
                return Err(ReadHeadError::Read { source });
            }
        };
        if let Some(head) = decoder
            .decode(&mut byte.as_slice())
            .context(RejectedSnafu)?
        {
            return Ok(Some(head));
        }
    }
}
