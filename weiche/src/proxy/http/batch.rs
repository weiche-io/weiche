//! retain one codec batch across TCP completions and TLS backpressure.
use super::super::{super::traffic::Event, io::Writer};
use bytes::Bytes;
use std::{
    io, mem,
    pin::Pin,
    task::{Context, Poll, ready},
};
use stellio::net::{BufResult, SendBatch, SendQueue};

/// a cancelled driver wait leaves the operation and its exact cursor intact.
#[derive(Default)]
pub struct Batch {
    /// ordered slices emitted by the HTTP codec.
    queue: SendQueue,
    /// keep ciphertext charged until rustls finishes flushing.
    flushing: bool,
    /// owned gather operation and its downstream byte count.
    sending: Option<(SendBatch, usize)>,
}

impl Batch {
    /// append a batch while the transport is idle.
    pub fn parts(&mut self) -> &mut Vec<Bytes> {
        self.queue.parts()
    }

    /// an in-flight gather owns the vector until it completes.
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty() && self.sending.is_none() && !self.flushing
    }

    /// complete the batch before releasing flow control to the codec.
    pub fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
        writer: &Writer,
    ) -> Poll<io::Result<()>> {
        let mut tls = match writer {
            Writer::Plain(socket, flow) => {
                let (request, reported) = self.sending.get_or_insert_with(|| {
                    (socket.send_vectored(mem::take(&mut self.queue)), 0)
                });
                let result = Pin::new(&mut *request).poll(cx);
                let sent = request.sent();
                if sent != *reported {
                    flow.record(Event::Down, sent - *reported);
                    *reported = sent;
                }
                let BufResult(result, queue) = ready!(result);
                self.queue = queue;
                self.sending = None;
                return Poll::Ready(result.map(drop));
            }
            Writer::Tls(tls) => tls.borrow_mut(),
        };
        if !self.flushing {
            self.queue.prepare();
            self.flushing = true;
        }
        while !self.queue.is_empty() {
            let n = ready!(self.queue.with_slices(|s| tls.write_plaintext(cx, s)))?;
            self.queue.advance(n)?;
        }
        ready!(tls.poll_output(cx, false))?;
        self.flushing = false;
        Poll::Ready(Ok(()))
    }
}
