//! run Hyper and Quinn on the same Stellio issuer as their socket.
use super::net::datagram::{Bound, Input};
use futures::future::LocalBoxFuture;
use hyper::rt::{Executor, Sleep, Timer};
use quinn::{
    AsyncTimer, AsyncUdpSocket, UdpPoller,
    udp::{EcnCodepoint, RecvMeta, Transmit, UdpSocketState},
};
use send_wrapper::SendWrapper;
use std::{
    cell::RefCell,
    fmt, io,
    net::{SocketAddr, UdpSocket},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};
use stellio::{net::PollSocket, spawn, time::sleep_until};

/// protocol executors are created and driven exclusively on the owning worker.
#[derive(Clone, Copy, Debug)]
pub struct Driver;

impl<F: Future<Output = ()> + 'static> Executor<F> for Driver {
    /// schedule a local HTTP/2 connection or stream.
    fn execute(&self, future: F) {
        spawn(future).detach();
    }
}

/// the protocol traits require Send. enforce worker affinity on access and drop.
pub struct Alarm(SendWrapper<LocalBoxFuture<'static, ()>>);

impl Alarm {
    /// register the absolute deadline when first polled.
    pub fn at(deadline: Instant) -> Self {
        Self(SendWrapper::new(Box::pin(sleep_until(deadline))))
    }
}

impl fmt::Debug for Alarm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Alarm")
    }
}

impl Future for Alarm {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.0.as_mut().poll(cx)
    }
}

impl Sleep for Alarm {}

impl Timer for Driver {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Sleep>> {
        self.sleep_until(Instant::now() + duration)
    }

    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn Sleep>> {
        Box::pin(Alarm::at(deadline))
    }
}

impl AsyncTimer for Alarm {
    fn reset(mut self: Pin<&mut Self>, deadline: Instant) {
        *self = Self::at(deadline);
    }

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        Future::poll(self, cx)
    }
}

impl quinn::Runtime for Driver {
    fn new_timer(&self, deadline: Instant) -> Pin<Box<dyn AsyncTimer>> {
        Box::pin(Alarm::at(deadline))
    }

    fn spawn(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
        spawn(future).detach();
    }

    fn wrap_udp_socket(&self, socket: UdpSocket) -> io::Result<Arc<dyn AsyncUdpSocket>> {
        datagrams(socket, ())
    }
}

/// receive on the worker ring and keep Quinn's GSO and source-address policy.
struct Datagram<G> {
    /// writable pollers share the bound socket with the receive registration.
    io: SendWrapper<RefCell<PollSocket<Bound<G>>>>,
    /// the endpoint driver is the only reader.
    input: SendWrapper<RefCell<Input>>,
    /// configures GRO, packet info and ECN before the first receive.
    state: UdpSocketState,
}

/// reserve the descriptor through endpoint shutdown, including pending polls.
pub fn datagrams<G: 'static>(
    socket: UdpSocket,
    guard: G,
) -> io::Result<Arc<dyn AsyncUdpSocket>> {
    socket.set_nonblocking(true)?;
    let state = UdpSocketState::new((&socket).into())?;
    let io = PollSocket::new(Bound { socket, _guard: guard });
    let input = Input::new(&io);
    Ok(Arc::new(Datagram {
        io: SendWrapper::new(RefCell::new(io)),
        input: SendWrapper::new(RefCell::new(input)),
        state,
    }))
}

/// one writable registration per connection so blocked sends cannot steal wakes.
struct Writable<G>(SendWrapper<PollSocket<Bound<G>>>);

impl<G> fmt::Debug for Writable<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Writable")
    }
}

impl<G: 'static> UdpPoller for Writable<G> {
    fn poll_writable(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        self.0.poll_writable(cx)
    }
}

impl<G> fmt::Debug for Datagram<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Datagram")
            .field(&self.io.borrow().get_ref().socket)
            .finish()
    }
}

impl<G: 'static> AsyncUdpSocket for Datagram<G> {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(Writable(SendWrapper::new(self.io.borrow().clone())))
    }

    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        self.state.send((&self.io.borrow().get_ref().socket).into(), transmit)
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [io::IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        let mut input = self.input.borrow_mut();
        loop {
            ready!(input.poll(cx))?;
            if input.frames.is_empty() {
                return self.io.borrow_mut().poll_read(cx, |bound| {
                    self.state.recv((&bound.socket).into(), bufs, meta)
                });
            }
            let count = bufs.len().min(meta.len()).min(input.frames.len());
            let mut used = 0;
            for frame in input.frames.drain(..count) {
                let bytes = frame.payload();
                // Quinn splits a GRO frame at each stride. never inject a
                // truncated segment or copy past its caller-supplied slice.
                if frame.truncated || bytes.len() > bufs[used].len() {
                    continue;
                }
                bufs[used][..bytes.len()].copy_from_slice(bytes);
                meta[used] = RecvMeta {
                    addr: frame.peer,
                    len: bytes.len(),
                    stride: frame.stride,
                    ecn: frame.ecn.and_then(EcnCodepoint::from_bits),
                    dst_ip: frame.destination,
                };
                used += 1;
            }
            // if all frames were unusable, register a wake for the next batch.
            if used != 0 || count == 0 {
                return Poll::Ready(Ok(used));
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.borrow().get_ref().socket.local_addr()
    }

    fn may_fragment(&self) -> bool {
        self.state.may_fragment()
    }

    fn max_transmit_segments(&self) -> usize {
        self.state.max_gso_segments()
    }

    fn max_receive_segments(&self) -> usize {
        self.state.gro_segments()
    }
}
