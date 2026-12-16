//! share a single receive path between raw UDP and Quinn.
use super::{super::super::log, BoundUdp};
use std::{
    io,
    net::UdpSocket,
    pin::pin,
    task::{Context, Poll, ready},
};
use stellio::net::{Datagram, PollSocket, UdpReceiver};

/// one recv_batch or send_batch call can process up to sixteen messages.
pub const BATCH: usize = 16;

/// reserve enough payload for a full UDP datagram or a QUIC GRO frame.
pub const PAYLOAD: usize = 64 * 1024;

/// one batch of full UDP or GRO frames per listener, independent of peer count.
pub struct Input {
    /// clone for independent writable polls without releasing the listener.
    io: PollSocket<BoundUdp>,
    /// registration owns the socket until the terminal receive completion.
    receiver: Option<UdpReceiver>,
    /// preserve any frames that did not fit the last protocol read.
    pub frames: Vec<Datagram>,
}

impl Input {
    /// keep the original readiness path when the kernel cannot pin the ring.
    pub fn new(bound: BoundUdp) -> io::Result<Self> {
        bound.socket.set_nonblocking(true)?;
        let io = PollSocket::new(bound);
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
        Ok(Self { io, receiver, frames: Vec::with_capacity(BATCH) })
    }

    /// share the original socket with the protocol's send and metadata operations.
    pub fn socket(&self) -> &UdpSocket {
        &self.io.get_ref().socket
    }

    /// each writer needs its own wake registration on the shared socket.
    pub fn writer(&self) -> PollSocket<BoundUdp> {
        self.io.clone()
    }

    /// return the protocol's fallback result on readiness, or leave a batch in
    /// frames. a zero-length datagram is still a frame on either path.
    pub fn poll_recv<T>(
        &mut self,
        cx: &mut Context<'_>,
        mut fallback: impl FnMut(&UdpSocket) -> io::Result<T>,
    ) -> Poll<io::Result<Option<T>>> {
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
        if self.receiver.is_some() {
            return Poll::Ready(Ok(None));
        }
        self.io.poll_read(cx, |bound| fallback(&bound.socket)).map_ok(Some)
    }
}
