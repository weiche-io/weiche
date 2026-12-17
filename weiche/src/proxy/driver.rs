//! run Hyper and Quinn on the same Stellio worker as their socket.
use super::net::{BoundUdp, datagram::Input};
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
        datagrams(BoundUdp::standalone(socket))
    }
}

/// receive on the worker ring and keep Quinn's GSO and source-address policy.
struct Datagram {
    /// the endpoint driver is the only reader.
    input: SendWrapper<RefCell<Input>>,
    /// configures GRO, packet info and ECN before the first receive.
    state: UdpSocketState,
}

/// reserve the descriptor through endpoint shutdown, including pending polls.
pub fn datagrams(bound: BoundUdp) -> io::Result<Arc<dyn AsyncUdpSocket>> {
    let state = UdpSocketState::new((&bound.socket).into())?;
    let input = SendWrapper::new(RefCell::new(Input::new(bound)?));
    Ok(Arc::new(Datagram { input, state }))
}

/// one writable registration per connection so blocked sends cannot steal wakes.
struct Writable(SendWrapper<PollSocket<BoundUdp>>);

impl fmt::Debug for Writable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Writable")
    }
}

impl UdpPoller for Writable {
    fn poll_writable(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        self.0.poll_writable(cx)
    }
}

impl fmt::Debug for Datagram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Datagram").field(self.input.borrow().socket()).finish()
    }
}

impl AsyncUdpSocket for Datagram {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(Writable(SendWrapper::new(self.input.borrow().writer())))
    }

    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        self.state.send(self.input.borrow().socket().into(), transmit)
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [io::IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        let mut input = self.input.borrow_mut();
        loop {
            if let Some(count) =
                ready!(input.poll_recv(cx, |socket| {
                    self.state.recv(socket.into(), bufs, meta)
                }))?
            {
                return Poll::Ready(Ok(count));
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
                    stride: frame.segment_size,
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
        self.input.borrow().socket().local_addr()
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
