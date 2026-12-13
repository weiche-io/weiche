//! run Hyper and Quinn on the same Stellio issuer as their socket.
use futures::future::LocalBoxFuture;
use hyper::rt::{Executor, Sleep, Timer};
use quinn::{
    AsyncTimer, AsyncUdpSocket, UdpPoller,
    udp::{RecvMeta, Transmit, UdpSocketState},
};
use send_wrapper::SendWrapper;
use std::{
    cell::RefCell,
    fmt, io,
    net::{SocketAddr, UdpSocket},
    os::fd::{AsRawFd, RawFd},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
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

/// retain the reuseport slot through the last cancelled readiness poll.
struct Bound<G> {
    socket: UdpSocket,
    _guard: G,
}

impl<G> AsRawFd for Bound<G> {
    fn as_raw_fd(&self) -> RawFd {
        self.socket.as_raw_fd()
    }
}

/// Quinn owns packet metadata and offload policy. Stellio drives readiness.
struct Datagram<G> {
    io: SendWrapper<RefCell<PollSocket<Bound<G>>>>,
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
    Ok(Arc::new(Datagram { io: SendWrapper::new(RefCell::new(io)), state }))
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
        self.io
            .borrow_mut()
            .poll_read(cx, |bound| self.state.recv((&bound.socket).into(), bufs, meta))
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
