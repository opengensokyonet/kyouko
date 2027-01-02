//! Measure an encoding before writing it to a buffer with limited capacity.

pub(crate) use bytes::BufMut;
use snafu::Snafu;

/// The destination cannot hold the entire encoding. Nothing was written.
///
/// [`Self::needed()`] exceeds [`Self::remaining()`] unless the encoded length
/// overflowed and both counts are `usize::MAX`.
/// Callers can inspect each count but cannot change it.
///
/// ```compile_fail,E0616
/// fn change_size(err: &mut kyouko_wire::OutputError) {
///     err.needed = 0;
/// }
/// ```
///
/// ```compile_fail,E0616
/// fn change_capacity(err: &mut kyouko_wire::OutputError) {
///     err.remaining = usize::MAX;
/// }
/// ```
#[derive(Debug, Snafu)]
#[snafu(display("output requires {needed} bytes, only {remaining} available"))]
pub struct OutputError {
    needed: usize,
    remaining: usize,
}

impl OutputError {
    /// Returns the encoded length in bytes, saturated at `usize::MAX` on overflow.
    #[must_use]
    pub const fn needed(&self) -> usize {
        self.needed
    }

    /// Returns the number of bytes available in the destination before the write.
    #[must_use]
    pub const fn remaining(&self) -> usize {
        self.remaining
    }
}

pub(crate) enum Writer<'a, B> {
    Measure(&'a mut Option<usize>),
    Write(&'a mut B),
}

impl<B: BufMut> Writer<'_, B> {
    pub(crate) fn put(&mut self, bytes: &[u8]) {
        match self {
            Self::Measure(count) => {
                **count = count.and_then(|total| total.checked_add(bytes.len()));
            }
            Self::Write(out) => out.put_slice(bytes),
        }
    }
}

pub(crate) fn write<B: BufMut>(
    out: &mut B,
    emit: impl Fn(&mut Writer<'_, B>),
) -> Result<(), OutputError> {
    let mut needed = Some(0usize);
    emit(&mut Writer::Measure(&mut needed));
    let remaining = out.remaining_mut();
    let Some(needed) = needed else {
        return Err(OutputError {
            needed: usize::MAX,
            remaining,
        });
    };
    if needed > remaining {
        return Err(OutputError { needed, remaining });
    }
    emit(&mut Writer::Write(out));
    Ok(())
}
