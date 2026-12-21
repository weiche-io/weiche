//! bounded, ordered output shared by the codec and the transport.
use bytes::{Buf, Bytes};
use std::{
    io::{self, IoSlice},
    mem,
};
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// one batch being written and one staging area for control traffic.
/// only a flushed transport accepts new requests and payloads.
pub struct Output {
    pending: Vec<Bytes>,
    bytes: usize,
    limit: usize,
    writing: bool,
}

impl Output {
    pub fn new(limit: usize) -> Self {
        Self {
            pending: Vec::new(),
            bytes: 0,
            limit,
            writing: false,
        }
    }

    /// charge everything emitted by the codec, including frame headers
    /// and any control bytes drained implicitly by encode_data.
    pub fn encode<T>(&mut self, encode: impl FnOnce(&mut Vec<Bytes>) -> T) -> T {
        let start = self.pending.len();
        let result = encode(&mut self.pending);
        self.bytes += self.pending[start..].iter().map(Bytes::len).sum::<usize>();
        result
    }

    /// a whole header block or a mandatory control frame can cross the
    /// watermark. stop reading more work until the driver takes this batch.
    pub fn full(&self) -> bool {
        self.bytes >= self.limit
    }

    pub fn room(&self) -> usize {
        if self.writing { 0 } else { self.limit.saturating_sub(self.bytes) }
    }

    pub fn begin(&mut self, batch: &mut Batch) {
        if !self.writing && !self.pending.is_empty() {
            mem::swap(&mut self.pending, &mut batch.parts);
            self.bytes = 0;
            self.writing = true;
        }
    }

    pub fn flushed(&mut self) {
        self.writing = false;
    }
}

/// keep the cursor across cancelled write futures. never shift the unwritten
/// portion of a large batch after a short vectored write.
#[derive(Default)]
pub struct Batch {
    parts: Vec<Bytes>,
    first: usize,
}

impl Batch {
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    pub async fn write(
        &mut self,
        writer: &mut (impl AsyncWrite + Unpin),
    ) -> io::Result<()> {
        while self.first < self.parts.len() {
            let mut slices = [IoSlice::new(&[]); 64];
            let parts = &mut self.parts[self.first..];
            let count = slices.len().min(parts.len());
            let mut n = {
                for (slice, bytes) in slices.iter_mut().zip(parts.iter()) {
                    *slice = IoSlice::new(bytes);
                }
                writer.write_vectored(&slices[..count]).await?
            };
            // zero on a nonempty write means the transport cannot make progress.
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            for bytes in parts {
                if n < bytes.len() {
                    bytes.advance(n);
                    break;
                }
                n -= bytes.len();
                self.first += 1;
            }
        }
        writer.flush().await?;
        self.parts.clear();
        self.first = 0;
        Ok(())
    }
}
