//! hold rustls record buffers until the worker receives their completions.
use super::super::super::traffic::{Event, Flow};
use super::Receiver;
use bytes::{Buf, BytesMut};
use futures::task::{ArcWake, AtomicWaker, waker_ref};
use std::{
    io::{self, Cursor},
    mem,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};
use stellio::net::{BufResult, Reader, SendBytes, TcpStream, Writer};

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

/// only the reader owns encrypted input and its pending receive.
pub struct Input {
    /// downstream ciphertext accounting, including the handshake.
    trace: Flow,
    /// receive direction of the underlying TCP connection.
    reader: Reader,
    /// preserve trailing records when the handshake finishes.
    pub records: Cursor<BytesMut>,
    /// receive retained across multiple protocol polls.
    rx: Receiver,
    /// report a record error after any remaining plaintext.
    pub error: Option<Arc<io::Error>>,
}

/// either rustls direction can generate records for this ordered output.
pub struct Output {
    /// account for each completed prefix only once.
    trace: Flow,
    /// send records and the final FIN on the same direction.
    pub writer: Writer,
    /// ciphertext retained until the full batch is written.
    output: Vec<u8>,
    /// the kernel owns the ciphertext until this operation completes.
    send: Option<SendBytes>,
    /// first terminal write error.
    send_error: Option<Arc<io::Error>>,
    /// wake both halves when a shared send can progress.
    wake: Arc<SendWake>,
}

/// use the same TCP halves for the handshake and application records.
pub fn split(socket: TcpStream, trace: Flow) -> (Input, Output) {
    let (reader, writer) = socket.into_split();
    let input = Input {
        trace: trace.clone(),
        reader,
        records: Cursor::default(),
        rx: Receiver::default(),
        error: None,
    };
    let output = Output {
        trace,
        writer,
        output: Vec::new(),
        send: None,
        send_error: None,
        wake: Arc::default(),
    };
    (input, output)
}

impl Input {
    /// keep any bytes that followed the ClientHello in the same read.
    pub fn poll_input(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.records.position() < self.records.get_ref().len() as u64 {
            return Poll::Ready(Ok(()));
        }
        let buf = self.records.get_mut();
        buf.clear();
        let n = ready!(self.rx.receive(cx, &self.reader, buf, 64 * 1024))?;
        self.trace.read(n);
        self.records.set_position(0);
        Poll::Ready(Ok(()))
    }
}

impl Output {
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
            if self.send.is_none() {
                self.output.clear();
                fill(&mut self.output)?;
                if self.output.is_empty() {
                    return Poll::Ready(Ok(()));
                }
                self.send = Some(self.writer.send(mem::take(&mut self.output).into()));
            }
            let slot = if from_read { &self.wake.reader } else { &self.wake.writer };
            slot.register(cx.waker());
            let waker = waker_ref(&self.wake);
            let pending = self.send.as_mut().unwrap();
            let BufResult(result, mut bytes) =
                ready!(Pin::new(pending).poll(&mut Context::from_waker(&waker)));
            slot.take();
            self.send = None;
            match result {
                // a zero send with records pending cannot make progress.
                Ok(0) => {
                    return Poll::Ready(Err(
                        self.fail_send(io::ErrorKind::WriteZero.into())
                    ));
                }
                Ok(n) => {
                    self.trace.record(Event::Down, n);
                    if n == bytes.len() {
                        self.output = bytes.into();
                    } else {
                        bytes.advance(n);
                        self.send = Some(self.writer.send(bytes));
                    }
                }
                Err(error) => {
                    self.output = bytes.into();
                    return Poll::Ready(Err(self.fail_send(error)));
                }
            }
        }
    }
}
