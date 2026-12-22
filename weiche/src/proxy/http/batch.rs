//! retain one codec batch across TCP completions and TLS backpressure.
use super::super::{super::traffic::Event, io::Io};
use bytes::{Buf, Bytes};
use std::{
    io::{self, IoSlice},
    mem,
    pin::Pin,
    task::{Context, Poll, ready},
};
use stellio::net::SendBatch;

/// a cancelled driver wait leaves the operation and its exact cursor intact.
#[derive(Default)]
pub struct Batch {
    /// ordered slices emitted by the HTTP codec.
    pub parts: Vec<Bytes>,
    /// next plaintext slice for rustls.
    first: usize,
    /// owned gather operation and its downstream byte count.
    sending: Option<(SendBatch, usize)>,
}

impl Batch {
    /// an in-flight gather owns the vector until it completes.
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty() && self.sending.is_none()
    }

    /// complete the batch before releasing flow control to the codec.
    pub fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
        io: &mut Io,
    ) -> Poll<io::Result<()>> {
        let tls = match io {
            Io::Plain(socket, flow, _) => {
                let (request, n) = self.sending.get_or_insert_with(|| {
                    let n = self.parts.iter().map(Bytes::len).sum();
                    (socket.send_vectored(mem::take(&mut self.parts)), n)
                });
                self.parts = ready!(Pin::new(request).poll(cx))?;
                if *n != 0 {
                    flow.record(Event::Down, *n);
                }
                self.sending = None;
                return Poll::Ready(Ok(()));
            }
            Io::Tls(tls) => tls,
        };
        while self.first < self.parts.len() {
            let parts = &mut self.parts[self.first..];
            let mut slices = [IoSlice::new(&[]); 64];
            let count = slices.len().min(parts.len());
            for (slice, bytes) in slices.iter_mut().zip(parts.iter()) {
                *slice = IoSlice::new(bytes);
            }
            let mut n = if slices[..count].iter().all(|part| part.is_empty()) {
                self.first += count;
                continue;
            } else {
                ready!(tls.write_plaintext(cx, &slices[..count]))?
            };
            // a nonempty batch must make progress before the next iteration.
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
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
        ready!(tls.poll_output(cx, false))?;
        self.parts.clear();
        self.first = 0;
        Poll::Ready(Ok(()))
    }
}
