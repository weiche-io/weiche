//! keep the reuseport reservation with the kernel requests on each listener.
use super::super::super::log;
use std::{
    io,
    net::UdpSocket,
    os::fd::{AsRawFd, RawFd},
    pin::pin,
    task::{Context, Poll, ready},
};
use stellio::net::{Datagram, PollSocket, UdpReceiver};

/// one recv_batch or send_batch call can process up to sixteen messages.
pub const BATCH: usize = 16;

/// reserve enough payload for a full UDP datagram or a QUIC GRO frame.
pub const PAYLOAD: usize = 64 * 1024;

/// one worker's socket, retained through both recvmsg and writable poll cancellation.
pub struct Bound<G> {
    /// preconfigured by listener setup and, for HTTP/3, quinn-udp.
    pub socket: UdpSocket,
    /// release the reader reservation after closing the socket.
    pub _guard: G,
}

impl<G> AsRawFd for Bound<G> {
    /// submit operations against the original worker socket.
    fn as_raw_fd(&self) -> RawFd {
        self.socket.as_raw_fd()
    }
}

/// one batch of full UDP or GRO frames per listener, independent of peer count.
pub struct Input {
    /// registration owns the socket until the terminal receive completion.
    receiver: Option<UdpReceiver>,
    /// preserve any frames that did not fit the last protocol read.
    pub frames: Vec<Datagram>,
}

impl Input {
    /// keep the original readiness path when the kernel cannot pin the ring.
    pub fn new<S: AsRawFd + 'static>(io: &PollSocket<S>) -> Self {
        let receiver = match io.udp_receiver(BATCH as u16, PAYLOAD) {
            Ok(receiver) => Some(receiver),
            Err(error) => {
                log!(
                    warn,
                    "udp buffer registration failed, using readiness",
                    error = error.to_string()
                );
                None
            }
        };
        Self { receiver, frames: Vec::with_capacity(BATCH) }
    }

    /// wait only for the first frame. an empty ready batch selects readiness
    /// on this socket. a zero-length UDP payload still occupies one frame.
    pub fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.frames.is_empty()
            && let Some(receiver) = &mut self.receiver
        {
            // recv_batch stores the registration and any deferred error on the
            // receiver, so dropping a pending future cannot lose a datagram.
            let result = ready!(pin!(receiver.recv_batch(&mut self.frames)).poll(cx));
            match result {
                Ok(_) => {}
                // some kernels accept PBUF registration but reject the multishot SQE.
                Err(e)
                    if matches!(
                        e.raw_os_error(),
                        Some(libc::EINVAL | libc::EOPNOTSUPP)
                    ) =>
                {
                    log!(
                        warn,
                        "udp multishot unavailable, using readiness",
                        error = e.to_string()
                    );
                    self.receiver = None;
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
        Poll::Ready(Ok(()))
    }
}
