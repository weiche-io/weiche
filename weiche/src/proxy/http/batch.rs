//! vectored writes shared by both HTTP codecs.
use bytes::{Buf, Bytes};
use std::io::{self, IoSlice};
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// keep the cursor across cancelled write futures. never shift the unwritten
/// portion of a large batch after a short vectored write.
#[derive(Default)]
pub struct Batch {
    pub parts: Vec<Bytes>,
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
