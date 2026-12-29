pub(crate) use bytes::BufMut;
use snafu::Snafu;

/// The destination cannot hold the entire encoding. Nothing was written.
#[derive(Debug, Snafu)]
#[snafu(display("output requires {needed} bytes, only {remaining} available"))]
pub struct OutputError {
    /// Required space in bytes, saturated at `usize::MAX` if the encoding overflows `usize`.
    pub needed: usize,
    /// Capacity reported by the destination.
    pub remaining: usize,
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
