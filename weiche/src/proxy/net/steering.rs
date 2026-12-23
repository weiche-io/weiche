//! reserve before opening an upstream. local and remote work carry the same relay permit.
use super::super::{
    super::traffic::{Activity, Flow, Steering},
    admission::Permit,
    config::TcpConfig,
};
use asyncband::shutdown::ShutdownWatch;
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    io,
    net::{self, SocketAddr},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};
use stellio::{Handle, Relay, RelayPermit, RelayStats, net::TcpStream, time::timeout};
use tokio::sync::{mpsc, oneshot};

/// shared gateway state, independent of trace sampling.
pub struct Directory {
    /// one bounded inbox for each reuseport worker.
    lanes: Vec<Lane>,
}

/// one worker owns each receiving end for its entire lifetime.
struct Lane {
    /// absent until this worker has created its ring.
    handle: OnceLock<Handle>,
    /// only remote connections pass through this queue.
    tx: mpsc::Sender<Job>,
    /// acquired once by the target worker.
    rx: Mutex<Option<mpsc::Receiver<Job>>>,
}

/// state retained across PROXY and SNI parsing.
pub struct Ingress {
    /// gateway-local worker inboxes.
    pub directory: Arc<Directory>,
    /// accepting worker.
    pub id: usize,
    /// global permit travels to the final owner.
    pub permit: Permit,
    /// monotonic time of acceptance.
    pub accepted: Instant,
}

/// upstream configuration and any bytes consumed during SNI routing.
struct Transfer {
    /// the reservation travels with the socket through setup and kernel drain.
    relay_permit: RelayPermit,
    /// selected backend for this connection.
    target: SocketAddr,
    /// immutable socket options captured at accept.
    tcp: TcpConfig,
    /// downstream handshake prefix, replayed exactly once.
    prefix: Bytes,
    /// account for a dropped handoff even before it is polled.
    activity: Activity,
}

/// a single transfer, with cancellation tied to the source future.
struct Job {
    /// owned socket unregistered from the previous worker.
    socket: net::TcpStream,
    /// parameters for the worker that adopts the socket.
    transfer: Transfer,
    /// closed by the source on timeout, cancellation or worker shutdown.
    done: oneshot::Sender<io::Result<()>>,
}

impl Transfer {
    /// retain the stage on cancellation or setup failure.
    async fn run(mut self, client: io::Result<TcpStream>) -> io::Result<()> {
        let result = async {
            let client = client?;
            self.activity.adopted();
            client.set_nodelay(self.tcp.nodelay)?;
            let session = self.relay_permit.bind(client)?;
            let deadline = Instant::now() + self.tcp.connect_timeout;
            let session =
                stellio::time::timeout_at(deadline, session.connect(self.target))
                    .await??;
            session.upstream().set_nodelay(self.tcp.nodelay)?;
            self.activity.prefix();
            let session =
                stellio::time::timeout_at(deadline, session.write_prefix(self.prefix))
                    .await??;
            self.activity.relaying();
            Self::forward(session.relay()?, &mut self.activity).await
        }
        .await;
        match result {
            Ok(report) => {
                self.activity.completed(report);
                Ok(())
            }
            Err(error) => Self::failed(&mut self.activity, error),
        }
    }

    /// the socket owner drives the same relay through every sample and cancellation.
    /// an unsampled transfer awaits the kernel directly without scheduling timers.
    async fn forward(
        mut relay: Relay,
        activity: &mut Activity,
    ) -> io::Result<RelayStats> {
        activity.admitted(relay.admission());
        while let Some(period) = activity.sample_interval() {
            if let Ok(result) = timeout(period, &mut relay).await {
                return result;
            }
            activity.sample(relay.progress());
        }
        relay.await
    }

    /// a peer closing either socket is a normal end to forwarding.
    fn failed(activity: &mut Activity, error: io::Error) -> io::Result<()> {
        let closed = stellio::is_peer_closed(&error);
        activity.failed(error.raw_os_error(), closed);
        if closed { Ok(()) } else { Err(error) }
    }
}

impl Job {
    /// abort pending socket operations if the source drops its wait.
    async fn serve(self) {
        let Self { socket, transfer, mut done } = self;
        tokio::select! {
            biased;
            _ = done.closed() => {}
            result = transfer.run(TcpStream::from_std(socket)) => {
                let _ = done.send(result);
            }
        }
    }
}

/// a local transfer needs no inbox permit.
struct Reservation<'a> {
    /// selected worker.
    owner: usize,
    /// guaranteed quota before any upstream action.
    relay_permit: RelayPermit,
    /// reserved remote queue slot.
    inbox: Option<mpsc::Permit<'a, Job>>,
}

impl Directory {
    /// allocate bounded handoff queues before the workers start.
    pub fn new(count: usize) -> Self {
        let lanes = (0..count)
            .map(|_| {
                let (tx, rx) = mpsc::channel(32);
                Lane {
                    handle: OnceLock::new(),
                    tx,
                    rx: Mutex::new(Some(rx)),
                }
            })
            .collect();
        Self { lanes }
    }

    /// inspect live worker ledgers without opening any new upstream socket.
    pub fn handles(&self) -> impl Iterator<Item = (usize, &Handle)> {
        self.lanes
            .iter()
            .enumerate()
            .filter_map(|(i, l)| Some((i, l.handle.get()?)))
    }

    /// keep servicing remote work while the local listeners drain.
    pub fn start(&self, id: usize, stop: ShutdownWatch) -> stellio::Task<()> {
        let lane = &self.lanes[id];
        let mut rx = lane.rx.lock().unwrap().take().expect("one receiver per worker");
        lane.handle.get_or_init(Handle::current);
        stellio::spawn(async move {
            let mut running = FuturesUnordered::new();
            let stop = stop.shutdown_requested();
            tokio::pin!(stop);
            let mut closing = false;
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop, if !closing => {
                        closing = true;
                        rx.close();
                    }
                    Some(()) = running.next(), if !running.is_empty() => {}
                    job = rx.recv() => match job {
                        Some(job) => running.push(job.serve()),
                        None => break,
                    }
                }
            }
            while running.next().await.is_some() {}
        })
    }

    /// stay local unless the worker is delayed or has no free relay slot.
    fn reserve(&self, id: usize) -> Option<Reservation<'_>> {
        let local = self.lanes[id].handle.get()?;
        let home = || {
            local.try_reserve().map(|relay_permit| Reservation {
                owner: id,
                relay_permit,
                inbox: None,
            })
        };
        const DELAY: Duration = Duration::from_millis(1);
        let delayed = local.delayed(DELAY);
        if !delayed && let Some(reservation) = home() {
            return Some(reservation);
        }
        let remote = |owner: usize| {
            let lane = &self.lanes[owner];
            let handle = lane.handle.get()?;
            let inbox = lane.tx.try_reserve().ok()?;
            let relay_permit = handle.try_reserve()?;
            Some(Reservation { owner, relay_permit, inbox: Some(inbox) })
        };
        let peers = self.lanes.len() - 1;
        if peers == 0 {
            return home();
        }
        // sample two distinct peers. leave some headroom on a destination
        // before paying for a voluntary cross-worker transfer.
        let start = fastrand::usize(..peers);
        let peer = |offset| (id + 1 + (start + offset) % peers) % self.lanes.len();
        let best = (0..peers.min(2))
            .map(peer)
            .filter_map(|i| {
                let handle = self.lanes[i].handle.get()?;
                let slots = handle.capacity();
                let free = slots.available();
                (free > slots.limit / 8 && !handle.delayed(DELAY)).then_some((free, i))
            })
            .max_by_key(|&(free, _)| free);
        if let Some((_, i)) = best
            && let Some(slot) = remote(i)
        {
            return Some(slot);
        }
        // only exhaust the other lanes when local capacity is actually gone.
        home().or_else(|| (0..peers).map(peer).find_map(remote)).or_else(home)
    }
}

impl Ingress {
    /// choose an owner only after route selection and before upstream setup.
    pub async fn relay(
        self,
        client: TcpStream,
        target: SocketAddr,
        tcp: TcpConfig,
        prefix: Bytes,
        trace: Flow,
    ) -> io::Result<()> {
        // a cancelled PROXY probe must retire before a relay can own the fd.
        client.settle().await?;
        let dir = &self.directory;
        let Some(reservation) = dir.reserve(self.id) else {
            Steering::rejected();
            return Ok(());
        };
        let start = Instant::now();
        let steering = Steering {
            ingress: self.id,
            owner: reservation.owner,
            accept_ns: start.duration_since(self.accepted).as_nanos() as u64,
            dispatch_ns: None,
        };
        let (activity, release) = Activity::new(trace, steering, start);
        let relay_permit = reservation.relay_permit.holding((release, self.permit));
        let mut transfer = Transfer { relay_permit, target, tcp, prefix, activity };
        if let Some(inbox) = reservation.inbox {
            let socket = match client.into_std() {
                Ok(socket) => socket,
                Err(e) => return Transfer::failed(&mut transfer.activity, e),
            };
            let (done, result) = oneshot::channel();
            inbox.send(Job { socket, transfer, done });
            result.await.map_err(|_| io::Error::other("relay worker stopped"))?
        } else {
            transfer.run(Ok(client)).await
        }
    }
}
