//! reserve before opening an upstream. local and remote work carry the same ticket.
use super::super::{
    super::traffic::{Activity, Flow, Steering},
    admission::Permit,
    config::TcpConfig,
    stopped,
};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    io,
    net::{self, SocketAddr},
    sync::{Arc, Mutex, OnceLock},
    time::Instant,
};
use stellio::{Issuer, Ticket, net::TcpStream};
use tokio::sync::{mpsc, oneshot, watch};

/// shared gateway state, independent of trace sampling.
pub struct Directory {
    /// one bounded inbox for each reuseport worker.
    lanes: Vec<Lane>,
}

/// one worker owns each receiving end for its entire lifetime.
struct Lane {
    /// absent until this worker has created its ring.
    issuer: OnceLock<Issuer>,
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
    ticket: Ticket,
    /// selected backend for this connection.
    target: SocketAddr,
    /// immutable socket options captured at accept.
    tcp: TcpConfig,
    /// downstream handshake prefix, replayed exactly once.
    prefix: Vec<u8>,
    /// account for a dropped handoff even before it is polled.
    activity: Activity,
}

/// a single transfer, with cancellation tied to the source future.
struct Job {
    /// owned socket unregistered from the previous issuer.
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
            let (upstream, ticket) = stellio::time::timeout(
                self.tcp.connect_timeout,
                self.ticket.connect(self.target),
            )
            .await??;
            upstream.set_nodelay(self.tcp.nodelay)?;
            self.activity.stage = "prefix";
            let ticket = ticket.write_all(&upstream, &self.prefix).await?;
            self.activity.relay(ticket, client, upstream).await
        }
        .await;
        self.activity.outcome(result)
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
    ticket: Ticket,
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
                    issuer: OnceLock::new(),
                    tx,
                    rx: Mutex::new(Some(rx)),
                }
            })
            .collect();
        Self { lanes }
    }

    /// inspect live worker ledgers without opening any new upstream socket.
    pub fn issuers(&self) -> impl Iterator<Item = (usize, &Issuer)> {
        self.lanes
            .iter()
            .enumerate()
            .filter_map(|(i, l)| Some((i, l.issuer.get()?)))
    }

    /// keep servicing remote work while the local listeners drain.
    pub fn start(&self, id: usize, stop: watch::Receiver<bool>) -> stellio::Task<()> {
        let lane = &self.lanes[id];
        let mut rx = lane.rx.lock().unwrap().take().expect("one receiver per worker");
        lane.issuer.get_or_init(stellio::issuer);
        stellio::spawn(async move {
            let mut running = FuturesUnordered::new();
            let stop = stopped(stop);
            tokio::pin!(stop);
            let mut closing = false;
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop, if !closing => {
                        closing = true;
                        rx.close();
                    }
                    Some(_) = running.next(), if !running.is_empty() => {}
                    job = rx.recv() => match job {
                        Some(job) => running.push(stellio::spawn(job.serve())),
                        None => break,
                    }
                }
            }
            while running.next().await.is_some() {}
        })
    }

    /// only a failed local reservation can cause a cross-worker handoff.
    fn reserve(&self, id: usize) -> Option<Reservation<'_>> {
        let local = self.lanes[id].issuer.get()?;
        let home = || {
            local.try_reserve().map(|ticket| Reservation {
                owner: id,
                ticket,
                inbox: None,
            })
        };
        if let Some(reservation) = home() {
            return Some(reservation);
        }
        let remote = |owner: usize| {
            let lane = &self.lanes[owner];
            let issuer = lane.issuer.get()?;
            let inbox = lane.tx.try_reserve().ok()?;
            let ticket = issuer.try_reserve()?;
            Some(Reservation { owner, ticket, inbox: Some(inbox) })
        };
        match self.lanes.len() {
            1 => return None,
            2 => remote(id ^ 1),
            count => {
                let mut peers: Vec<_> = (0..count).filter(|&i| i != id).collect();
                fastrand::shuffle(&mut peers);
                peers.into_iter().find_map(remote)
            }
        }
        .or_else(home)
    }
}

impl Ingress {
    /// choose an owner only after route selection and before upstream setup.
    pub async fn relay(
        self,
        client: TcpStream,
        target: SocketAddr,
        tcp: TcpConfig,
        prefix: Vec<u8>,
        trace: Flow,
    ) -> io::Result<()> {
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
        let ticket = reservation.ticket.holding((release, self.permit));
        let mut transfer = Transfer { ticket, target, tcp, prefix, activity };
        if let Some(inbox) = reservation.inbox {
            let socket = match client.into_std() {
                Ok(socket) => socket,
                Err(e) => return transfer.activity.outcome(Err(e)),
            };
            let (done, result) = oneshot::channel();
            inbox.send(Job { socket, transfer, done });
            result.await.map_err(|_| io::Error::other("relay worker stopped"))?
        } else {
            transfer.run(Ok(client)).await
        }
    }
}
