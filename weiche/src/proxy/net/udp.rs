//! proxy UDP datagrams with a connected upstream socket per downstream peer.
use super::super::super::traffic::{Event, Flow as Trace, Protocol};
use super::{
    super::{
        super::ir::StreamRoute,
        admission::{Admission, Permit},
    },
    BoundUdp,
    datagram::{BATCH, Input, PAYLOAD},
};
use futures::{
    StreamExt,
    future::{AbortHandle, abortable},
    stream::FuturesUnordered,
};
use std::{
    cell::Cell,
    collections::{HashMap, HashSet},
    future::poll_fn,
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};
use stellio::{
    net::{PollSocket, Transmit, UdpSocket},
    time::timeout,
    yield_now,
};
use tokio::sync::watch;

/// cap consecutive immediate operations so a hot socket cannot starve the issuer.
async fn cooperate(budget: &mut usize) {
    *budget += 1;
    if *budget >= 32 {
        *budget = 0;
        yield_now().await;
    }
}

/// wait for one batch, or read one packet into reusable fallback storage.
async fn receive(
    socket: &mut PollSocket<BoundUdp>,
    input: &mut Input,
    fallback: &mut Vec<u8>,
) -> io::Result<Option<(usize, SocketAddr)>> {
    poll_fn(|cx| input.poll(cx)).await?;
    // a selected frame owns its payload until the upstream send completes.
    if !input.frames.is_empty() {
        return Ok(None);
    }
    fallback.resize(PAYLOAD, 0);
    poll_fn(|cx| socket.poll_read(cx, |bound| bound.socket.recv_from(fallback)))
        .await
        .map(Some)
}

/// upstream socket and idle accounting for one downstream peer.
struct Flow {
    /// sampled once for this peer's lifetime, independent of its address.
    trace: Trace,
    /// selected backend for this flow.
    target: SocketAddr,
    /// connected socket for sending and receiving backend datagrams.
    upstream: UdpSocket,
    /// time of the last successful send in either direction.
    active: Cell<Instant>,
    /// connection slot held for the lifetime of the flow.
    _permit: Permit,
}

impl Flow {
    /// bind in the backend address family and connect the flow.
    fn connect(target: SocketAddr, permit: Permit) -> io::Result<Self> {
        let ip = if target.is_ipv4() {
            Ipv4Addr::UNSPECIFIED.into()
        } else {
            Ipv6Addr::UNSPECIFIED.into()
        };
        let upstream = UdpSocket::bind(SocketAddr::new(ip, 0))?;
        upstream.connect(target)?;
        let active = Cell::new(Instant::now());
        Ok(Self {
            trace: Trace::open(Protocol::Udp),
            target,
            upstream,
            active,
            _permit: permit,
        })
    }

    /// send consecutive packets on the same connected upstream socket.
    async fn send(
        &self,
        batch: &[Transmit<'_>],
        routes: &watch::Receiver<Arc<StreamRoute>>,
    ) {
        let mut pending = batch;
        while !pending.is_empty() {
            // the watch thread can revoke a target during admission or a partial send.
            match routes.has_changed() {
                Err(_) => return,
                Ok(true) if !routes.borrow().targets().any(|t| t == self.target) => {
                    return;
                }
                _ => {}
            }
            // record each client datagram before any wait, once across partial sends.
            if pending.len() == batch.len() {
                for packet in batch {
                    self.trace.record(Event::Up, packet.payload.len());
                }
            }
            let result = if let [one] = pending {
                // an empty payload is one datagram, even when send returns zero.
                self.upstream.send(one.payload).await.map(|_| 1)
            } else {
                self.upstream.send_batch(pending).await
            };
            // sendmmsg commits a prefix. on error drop only the failed packet,
            // allowing the remaining datagrams to proceed on the same flow.
            let advance = match result {
                Ok(sent) => {
                    self.active.set(Instant::now());
                    sent
                }
                Err(_) => 1,
            };
            pending = &pending[advance..];
        }
    }

    /// receive independently of the client's next packet, including multi-datagram replies.
    async fn replies(
        self: Rc<Self>,
        mut socket: PollSocket<BoundUdp>,
        peer: SocketAddr,
        idle: Duration,
    ) -> SocketAddr {
        let mut packet = vec![0; PAYLOAD];
        let mut budget = 0;
        loop {
            cooperate(&mut budget).await;
            let remaining = idle.saturating_sub(self.active.get().elapsed());
            if remaining.is_zero() {
                break;
            }
            let len = match timeout(remaining, self.upstream.recv(&mut packet)).await {
                Ok(Ok(len)) => len,
                Ok(Err(_)) => break,
                // downstream traffic may have extended the idle deadline.
                Err(_) => continue,
            };
            // a zero-length datagram is a valid reply.
            let Ok(bytes) = poll_fn(|cx| {
                socket.poll_write(cx, |bound| bound.socket.send_to(&packet[..len], peer))
            })
            .await
            else {
                break;
            };
            self.trace.record(Event::Down, bytes);
            self.active.set(Instant::now());
        }
        peer
    }
}

/// serve UDP flows for one bound datagram socket until routes close.
pub async fn serve(
    listener: BoundUdp,
    mut routes: watch::Receiver<Arc<StreamRoute>>,
    admission: Arc<Admission>,
    idle: Duration,
) -> io::Result<()> {
    // raw UDP leaves GRO disabled so one selected frame is one routing decision.
    listener.socket.set_nonblocking(true)?;
    let mut socket = PollSocket::new(listener);
    let mut input = Input::new(&socket);
    let mut fallback = Vec::new();
    let mut flows = HashMap::<SocketAddr, (Rc<Flow>, AbortHandle)>::new();
    let mut replies = FuturesUnordered::new();
    let mut budget = 0;
    loop {
        cooperate(&mut budget).await;
        let single = tokio::select! {
            biased;
            changed = routes.changed() => {
                if changed.is_err() { return Ok(()) }
                // a new route may revoke a backend or its ReferenceGrant.
                let targets: HashSet<_> = routes.borrow_and_update().targets().collect();
                flows.retain(|_, (flow, abort)| {
                    let keep = targets.contains(&flow.target);
                    if !keep { abort.abort(); }
                    keep
                });
                continue;
            }
            Some(result) = replies.next(), if !replies.is_empty() => {
                if let Ok(peer) = result {
                    flows.remove(&peer);
                }
                continue;
            }
            packet = receive(&mut socket, &mut input, &mut fallback) => packet?,
        };
        // charge the entire batch against the cooperative scheduling budget.
        budget += input.frames.len().saturating_sub(1);
        let single = single.map(|(len, peer)| (peer, &fallback[..len]));
        let frames = input
            .frames
            .iter()
            // a partial payload cannot be forwarded as a complete datagram.
            .filter(|frame| !frame.truncated)
            .map(|frame| (frame.peer, frame.payload()));
        let mut packets = single.into_iter().chain(frames).peekable();
        let mut batch =
            [Transmit { peer: None, payload: &[], segment_size: None }; BATCH];
        while let Some((peer, payload)) = packets.next() {
            // invalid backends drop their weighted share even on established flows.
            let Some(target) = routes.borrow().select() else { continue };
            if let std::collections::hash_map::Entry::Vacant(entry) = flows.entry(peer)
                && let Some(permit) = admission.acquire()
                && let Ok(flow) = Flow::connect(target, permit)
            {
                let flow = Rc::new(flow);
                let (reply, abort) =
                    abortable(flow.clone().replies(socket.clone(), peer, idle));
                replies.push(reply);
                entry.insert((flow, abort));
            }
            let Some((flow, _)) = flows.get(&peer) else { continue };
            // keep the peer's existing upstream and preserve arrival order.
            batch[0].payload = payload;
            let mut count = 1;
            while count < BATCH
                && let Some((_, next)) = packets.next_if(|(addr, _)| *addr == peer)
            {
                if routes.borrow().select().is_some() {
                    batch[count].payload = next;
                    count += 1;
                }
            }
            flow.send(&batch[..count], &routes).await;
        }
        input.frames.clear();
    }
}
