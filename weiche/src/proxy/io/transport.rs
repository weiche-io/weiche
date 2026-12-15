//! buffer rustls records across worker-local readiness polls.
use super::super::super::traffic::{Event, Flow};
use futures::task::{ArcWake, AtomicWaker, waker_ref};
use socket2::SockRef;
use std::{
    io::{self, Cursor, Write},
    net,
    sync::Arc,
    task::{Context, Poll, ready},
};
use stellio::net::{PollSocket, TcpStream};

/// either half can drive the same send while the other is waiting on it.
#[derive(Default)]
struct SendWake {
    /// task polling the read half.
    reader: AtomicWaker,
    /// task polling the write half.
    writer: AtomicWaker,
}

impl ArcWake for SendWake {
    /// wake both halves so either can advance the shared ciphertext send.
    fn wake_by_ref(this: &Arc<Self>) {
        this.reader.wake();
        this.writer.wake();
    }
}

/// preserve read-ahead and partial writes while rustls processes other records.
pub struct Transport {
    /// downstream ciphertext only, including the handshake.
    pub trace: Flow,
    /// socket with separate readiness state for each direction.
    pub socket: PollSocket<net::TcpStream>,
    /// received records and the next unread byte.
    pub input: Cursor<Vec<u8>>,
    /// ciphertext retained until the full batch is written.
    output: Vec<u8>,
    /// prefix already sent from the current batch.
    sent: usize,
    /// first terminal write error.
    send_error: Option<Arc<io::Error>>,
    /// wake both halves when a shared send can progress.
    wake: Arc<SendWake>,
}

impl Transport {
    /// reserve the reusable record buffer once per connection.
    pub fn new(socket: TcpStream) -> Self {
        Self {
            trace: Flow::default(),
            socket: socket.into_poll(),
            input: Cursor::new(Vec::with_capacity(64 * 1024)),
            output: Vec::new(),
            sent: 0,
            send_error: None,
            wake: Arc::default(),
        }
    }

    /// keep any bytes that followed the ClientHello in the same read.
    pub fn poll_input(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.input.position() < self.input.get_ref().len() as u64 {
            return Poll::Ready(Ok(()));
        }
        let buf = self.input.get_mut();
        buf.clear();
        let n = ready!(self.socket.poll_read(cx, |socket| {
            SockRef::from(socket).recv(buf.spare_capacity_mut())
        }))?;
        // safety: recv initialized the first n bytes of the empty buffer.
        unsafe { buf.set_len(n) };
        self.trace.read(n);
        self.input.set_position(0);
        Poll::Ready(Ok(()))
    }

    /// report a previous send failure even if another task consumed its completion.
    pub fn check_send(&self) -> io::Result<()> {
        match &self.send_error {
            Some(error) => Err(io::Error::new(error.kind(), error.clone())),
            None => Ok(()),
        }
    }

    /// retain a terminal send error for the other half of the connection.
    fn fail_send(&mut self, error: io::Error) -> io::Error {
        let error = Arc::new(error);
        self.send_error = Some(error.clone());
        io::Error::new(error.kind(), error)
    }

    /// flush a partial batch before taking any additional records from rustls.
    pub fn poll_send(
        &mut self,
        cx: &mut Context<'_>,
        from_read: bool,
        mut fill: impl FnMut(&mut Vec<u8>) -> io::Result<()>,
    ) -> Poll<io::Result<()>> {
        self.check_send()?;
        loop {
            if self.sent == self.output.len() {
                self.sent = 0;
                self.output.clear();
                fill(&mut self.output)?;
                if self.output.is_empty() {
                    return Poll::Ready(Ok(()));
                }
            }
            let slot = if from_read { &self.wake.reader } else { &self.wake.writer };
            slot.register(cx.waker());
            let waker = waker_ref(&self.wake);
            let result = ready!(
                self.socket
                    .poll_write(&mut Context::from_waker(&waker), |mut socket| {
                        socket.write(&self.output[self.sent..])
                    })
            );
            slot.take();
            match result {
                // a zero write with records pending would spin without progress.
                Ok(0) => {
                    return Poll::Ready(Err(
                        self.fail_send(io::ErrorKind::WriteZero.into())
                    ));
                }
                Ok(n) => {
                    self.trace.record(Event::Down, n);
                    self.sent += n;
                }
                Err(error) => return Poll::Ready(Err(self.fail_send(error))),
            }
        }
    }
}
