//! proxy UDP datagrams with a connected upstream socket per downstream peer.
use super::super::super::traffic::{Event, Flow as Trace, Protocol};
use super::{
    super::{
        super::ir::StreamRoute,
        admission::{Admission, Permit},
    },
    BoundUdp,
};
use futures::{
    StreamExt,
    future::{AbortHandle, abortable},
    stream::FuturesUnordered,
};
use std::{
    cell::Cell,
    collections::{HashMap, HashSet},
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};
use stellio::{net::UdpSocket, time::timeout, yield_now};
use tokio::sync::watch;
/// receive buffer capacity for a full datagram.
const MAX_PACKET: usize = 65535;

/// cap consecutive immediate operations so a hot socket cannot starve the issuer.
async fn cooperate(budget: &mut usize) {
    *budget += 1;
    if *budget == 32 {
        *budget = 0;
        yield_now().await;
    }
}

/// drive the peer flows until the listener can close.
pub async fn serve(
    listener: BoundUdp,
    routes: watch::Receiver<Arc<StreamRoute>>,
    admission: Arc<Admission>,
    idle: Duration,
) -> io::Result<()> {
    let socket = UdpSocket::from_std(listener.socket)?;
    let result = forward(&socket, routes, admission, idle).await;
    // a replacement QUIC group must not overlap a cancelled receive.
    socket.close().await;
    drop(listener.reader);
    result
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
    /// receive independently of the client's next packet, including multi-datagram replies.
    async fn replies(
        self: Rc<Self>,
        socket: &UdpSocket,
        peer: SocketAddr,
        idle: Duration,
    ) -> SocketAddr {
        let mut packet = vec![0; MAX_PACKET];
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
            let Ok(bytes) = socket.send_to(&packet[..len], peer).await else {
                break;
            };
            self.trace.record(Event::Down, bytes);
            self.active.set(Instant::now());
        }
        peer
    }
}

/// serve UDP flows for one bound datagram socket until routes close.
async fn forward(
    socket: &UdpSocket,
    mut routes: watch::Receiver<Arc<StreamRoute>>,
    admission: Arc<Admission>,
    idle: Duration,
) -> io::Result<()> {
    let mut flows = HashMap::<SocketAddr, (Rc<Flow>, AbortHandle)>::new();
    let mut replies = FuturesUnordered::new();
    let mut packet = vec![0; MAX_PACKET];
    let mut budget = 0;
    loop {
        cooperate(&mut budget).await;
        let (len, peer) = tokio::select! {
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
            packet = socket.recv_from(&mut packet) => packet?,
        };
        // invalid backends drop their weighted share of every peer's packets.
        // packets admitted to an established flow keep its upstream socket.
        let target = routes.borrow().select();
        if let Some(target) = target {
            if let std::collections::hash_map::Entry::Vacant(entry) = flows.entry(peer)
                && let Some(permit) = admission.acquire()
                && let Ok(flow) = Flow::connect(target, permit)
            {
                let flow = Rc::new(flow);
                let (reply, abort) = abortable(flow.clone().replies(socket, peer, idle));
                replies.push(reply);
                entry.insert((flow, abort));
            }
            if let Some((flow, _)) = flows.get(&peer)
                && match routes.has_changed() {
                    Ok(false) => true,
                    // the watch thread can revoke a target during admission.
                    Ok(true) => {
                        routes.borrow().targets().any(|target| target == flow.target)
                    }
                    Err(_) => false,
                }
            {
                // zero-length UDP packets remain data events, never EOF.
                flow.trace.record(Event::Up, len);
                if flow.upstream.send(&packet[..len]).await.is_ok() {
                    flow.active.set(Instant::now());
                }
            }
        }
    }
}
