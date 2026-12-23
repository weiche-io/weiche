//! reconcile all listeners on the worker's Stellio runtime.
use super::super::{log, traffic};
use super::{
    super::metrics::WorkerMetrics,
    admission::Admission,
    config::{GatewaySnapshot, PublishedSnapshot, Reader, Revision, RuntimeConfig},
    http::{
        ProxyService,
        server::{Binding, Listener, Server},
    },
    net::{
        ListenerGroup,
        datagram::Input,
        quic,
        route::{StreamListener, StreamRoute, TlsSocket, Transport},
        tcp, udp,
    },
    tls::ServerTls,
};
use asyncband::shutdown::ShutdownWatch;
use futures::{FutureExt, StreamExt, future::LocalBoxFuture, stream::FuturesUnordered};
use std::{
    cell::Cell,
    collections::{BTreeMap, btree_map::Entry},
    io,
    net::SocketAddr,
    rc::Rc,
    sync::Arc,
};
use stellio::time::sleep;
use tokio::sync::{oneshot, watch};

/// established connections can outlive the socket that accepted them.
pub type Drain = LocalBoxFuture<'static, ()>;
/// report the bind result before waiting for any remaining connections.
pub type Task = LocalBoxFuture<'static, (io::Result<()>, Option<Drain>)>;

/// identity and reloadable certificate table of a bound HTTP socket.
pub struct HttpListener {
    /// immutable identity shared with accepted connections and the QUIC endpoint.
    pub binding: Rc<Binding>,
    /// latest certificate table for new handshakes on this socket.
    pub certs: watch::Sender<Rc<[Arc<ServerTls>]>>,
}

impl HttpListener {
    /// reload certificates in place if the existing binding can serve this listener.
    fn reload(&self, listener: &Listener) -> bool {
        if listener.binding != *self.binding {
            return false;
        }
        let certs = listener.tls.as_slice();
        if self.certs.borrow().as_ref() != certs {
            self.certs.send_replace(Rc::from(certs));
        }
        true
    }
}

/// the reconciliation loop owns the worker and lends resources at bind time.
pub struct Worker {
    /// index in the reuseport group and worker status table.
    pub id: usize,
    /// immutable timeouts, worker count and HTTP/3 policy.
    pub runtime: Arc<RuntimeConfig>,
    /// current Gateway policy captured at TCP connection admission.
    pub proxy_protocol: Rc<Cell<bool>>,
    /// connection and flow budget shared with the other workers.
    pub admission: Arc<Admission>,
    /// datagram reservations and status reports for the group.
    pub group: Arc<ListenerGroup>,
    /// worker-local HTTP service shared by TCP and QUIC listeners.
    pub server: Rc<Server>,
}

/// an address can host several protocols and be rebound before its old task exits.
#[derive(Clone, Copy)]
enum Key {
    Http(SocketAddr),
    Quic(SocketAddr),
    Tls(SocketAddr),
    Stream((Transport, SocketAddr)),
}

impl Key {
    /// a datagram slot may still belong to a draining reader.
    fn warn(self, error: io::Error) {
        if matches!(self, Self::Quic(_) | Self::Stream(_))
            && error.kind() == io::ErrorKind::WouldBlock
        {
            return;
        }
        match self {
            Self::Http(address) => log!(
                warn,
                "listener failed",
                address = address.to_string(),
                error = error.to_string()
            ),
            Self::Quic(address) => log!(
                warn,
                "http/3 listener failed",
                address = address.to_string(),
                error = error.to_string()
            ),
            Self::Tls(address) => log!(
                warn,
                "tls listener failed",
                address = address.to_string(),
                error = error.to_string()
            ),
            Self::Stream((transport, address)) => log!(
                warn,
                "transport listener failed",
                address = address.to_string(),
                transport = format!("{transport:?}"),
                error = error.to_string()
            ),
        }
    }
}

/// each bind owns its completion, so a late exit cannot retire a replacement.
struct Active<L> {
    handle: L,
    exited: oneshot::Receiver<io::Result<()>>,
}

/// control handles indexed by socket, separate from tasks that may still drain.
type Bindings<K, L> = BTreeMap<K, Active<L>>;

/// a completion matters only if its original binding is still active.
type Serving = FuturesUnordered<LocalBoxFuture<'static, (bool, Option<Drain>)>>;

/// active bindings and their serving tasks on one worker.
#[derive(Default)]
struct Listeners {
    /// last revision reconciled, including snapshots still waiting for a socket.
    revision: Option<Revision>,
    /// active QUIC handles that own the HTTP/3 advertisements.
    quic: Bindings<SocketAddr, quic::Listener>,
    /// bound HTTP sockets retained across route and certificate updates.
    http: Bindings<SocketAddr, HttpListener>,
    /// gateway identity and current forwarding table of each raw socket.
    streams: Bindings<
        (Transport, SocketAddr),
        StreamListener<watch::Sender<Arc<StreamRoute>>>,
    >,
    /// live SNI routing tables of TLS passthrough sockets.
    tls: Bindings<SocketAddr, watch::Sender<Arc<TlsSocket>>>,
    /// accept loops and draining connections for current and retired bindings.
    serving: Serving,
}

impl Listeners {
    /// apply routes and report actual bindings after retiring obsolete socket owners.
    fn reconcile(&mut self, worker: &Worker, snapshot: Arc<PublishedSnapshot>) -> bool {
        worker.server.service.apply(&snapshot);
        let gateway = &snapshot.gateway;
        worker.proxy_protocol.set(gateway.proxy_protocol);
        retain(&mut self.http, &gateway.sockets, |http, socket| http.reload(socket));
        let retry_http = bind_listeners(
            &self.serving,
            &mut self.http,
            &gateway.sockets,
            |_, _| {},
            |address, socket| worker.bind_http(address, socket),
            Key::Http,
        );

        let changed = self.revision.replace(snapshot.revision) != Some(snapshot.revision);
        let retry_quic =
            worker.runtime.quic.enabled && self.reconcile_http3(worker, gateway, changed);
        // release obsolete stream routes before binding replacement passthrough sockets.
        retain(&mut self.streams, &gateway.streams, |active, next| {
            active.gateway_uid == next.gateway_uid
        });
        retain(&mut self.tls, &gateway.tls, |tx, next| {
            tx.borrow().gateway_uid == next.gateway_uid
        });
        let retry_tls = bind_listeners(
            &self.serving,
            &mut self.tls,
            &gateway.tls,
            update,
            |address, socket| {
                let (tx, rx) = watch::channel(socket.clone());
                let probe = tcp::PROXY_HEADER_TIMEOUT;
                Ok((tx, tcp::serve(worker, address, rx, probe, tcp::passthrough)?))
            },
            Key::Tls,
        );
        let retry_streams = bind_listeners(
            &self.serving,
            &mut self.streams,
            &gateway.streams,
            |active, next| update(&active.route, &next.route),
            |(transport, address), next| {
                let (route, rx) = watch::channel(next.route.clone());
                let task = match transport {
                    Transport::Tcp => {
                        let probe = tcp::SERVER_FIRST_PROBE;
                        tcp::serve(worker, address, rx, probe, tcp::forward)?
                    }
                    Transport::Udp => {
                        let listener =
                            worker.group.bind_udp(address, worker.id, &worker.runtime)?;
                        let admission = worker.admission.clone();
                        let idle = worker.runtime.udp.idle_timeout;
                        udp::serve(Input::new(listener)?, rx, admission, idle)
                            .map(|result| (result, None))
                            .boxed_local()
                    }
                };
                Ok((
                    StreamListener { gateway_uid: next.gateway_uid.clone(), route },
                    task,
                ))
            },
            Key::Stream,
        );
        // only the binding paths know which listeners are required, including
        // explicit udp routes that take precedence over http/3.
        let retry = retry_http || retry_quic || retry_tls || retry_streams;
        let ready = !retry && !gateway.is_empty();
        worker.group.report(worker.id, ready.then_some(snapshot.revision));
        retry
    }

    /// follow terminating HTTP bindings unless an explicit UDP route owns the address.
    fn reconcile_http3(
        &mut self,
        worker: &Worker,
        gateway: &GatewaySnapshot,
        changed: bool,
    ) -> bool {
        self.quic.retain(|addr, listener| {
            self.http
                .get(addr)
                .is_some_and(|http| http.handle.binding == listener.handle.binding)
                && !gateway.streams.contains_key(&(Transport::Udp, *addr))
        });
        let desired = self.http.iter().filter(|&(&address, http)| {
            if !http.handle.binding.tls {
                return false;
            }
            let explicit = gateway.streams.contains_key(&(Transport::Udp, address));
            if explicit && changed && worker.id == 0 {
                log!(
                    warn,
                    "explicit udp listener takes precedence over http/3",
                    address = address.to_string()
                );
            }
            !explicit
        });
        bind_listeners(
            &self.serving,
            &mut self.quic,
            desired,
            |_, _| {},
            |address, http| quic::Listener::bind(worker, address, &http.handle),
            Key::Quic,
        )
    }

    /// a failed accept must trigger rebind while old connections still drain.
    async fn next(&mut self) -> Option<bool> {
        let (active, drain) = self.serving.next().await?;
        if let Some(drain) = drain {
            self.serving.push(drain.map(|()| (false, None)).boxed_local());
        }
        Some(active)
    }

    /// withdraw readiness before draining connections and closing upstreams.
    async fn drain(mut self, worker: &Worker) {
        worker.group.report(worker.id, None);
        self.quic.clear();
        self.http.clear();
        self.streams.clear();
        self.tls.clear();
        while self.next().await.is_some() {}
    }
}

/// release missing or incompatible owners before opening any replacement sockets.
fn retain<K: Ord, L, D>(
    live: &mut Bindings<K, L>,
    desired: &BTreeMap<K, D>,
    keep: impl Fn(&L, &D) -> bool,
) {
    live.retain(|key, listener| {
        desired.get(key).is_some_and(|next| keep(&listener.handle, next))
    });
}

/// update retained sockets in key order, register successful binds and flag failures for retry.
fn bind_listeners<'a, K: Ord + Copy + 'a, L, D: 'a>(
    serving: &Serving,
    live: &mut Bindings<K, L>,
    desired: impl IntoIterator<Item = (&'a K, &'a D)>,
    update: impl Fn(&L, &D),
    bind: impl Fn(K, &D) -> io::Result<(L, Task)>,
    identify: fn(K) -> Key,
) -> bool {
    let mut retry = false;
    for (&key, next) in desired {
        match live.entry(key) {
            Entry::Occupied(mut entry) => {
                // an active listener has no reason to exit. withdraw it for
                // this retry interval instead of looping on a persistent error.
                if let Ok(result) = entry.get_mut().exited.try_recv() {
                    let error = result
                        .err()
                        .unwrap_or_else(|| io::Error::other("listener stopped"));
                    entry.remove();
                    retry = true;
                    identify(key).warn(error);
                } else {
                    update(&entry.get().handle, next);
                }
            }
            Entry::Vacant(entry) => match bind(key, next) {
                Ok((handle, task)) => {
                    let (done, exited) = oneshot::channel();
                    // retiring a binding drops its receiver before the task drains.
                    serving.push(
                        task.map(move |(result, drain)| {
                            (done.send(result).is_ok(), drain)
                        })
                        .boxed_local(),
                    );
                    entry.insert(Active { handle, exited });
                }
                Err(error) => {
                    retry = true;
                    identify(key).warn(error);
                }
            },
        }
    }
    retry
}

/// notify an existing socket only when its forwarding table changes.
fn update<T: PartialEq>(tx: &watch::Sender<Arc<T>>, desired: &Arc<T>) {
    if *tx.borrow() != *desired {
        tx.send_replace(desired.clone());
    }
}

/// drive reconciliation, serving tasks and retry timers until this worker is stopped.
pub async fn run(
    id: usize,
    mut config: Reader,
    runtime: Arc<RuntimeConfig>,
    admission: Arc<Admission>,
    group: Arc<ListenerGroup>,
    metrics: Arc<WorkerMetrics>,
    stop: ShutdownWatch,
) -> anyhow::Result<()> {
    // record the resident ring after setup so fallback is visible on every worker.
    let handle = stellio::Handle::current();
    log!(
        info,
        "starting proxy worker",
        runtime = "stellio",
        worker = id,
        relay = traffic::driver_label(handle.driver()),
        fallback = handle.setup_error().is_some(),
        capacity = handle.capacity().capacity
    );
    let retry_interval = runtime.listener_retry_interval;
    let drain = runtime.worker_drain_timeout;
    let incoming = group.steering.start(id, stop.clone());
    let snapshot = config.borrow_and_update().clone();
    let service = ProxyService::new(snapshot, &runtime, metrics);
    let server = Rc::new(Server::new(service, &runtime));
    let worker = Worker {
        id,
        runtime,
        proxy_protocol: Rc::default(),
        admission,
        group,
        server,
    };
    let mut listeners = Listeners::default();
    let stopping = stop.shutdown_requested();
    tokio::pin!(stopping);
    'worker: loop {
        let snapshot = config.borrow_and_update().clone();
        let retry = listeners.reconcile(&worker, snapshot);
        let mut timer = std::pin::pin!(sleep(retry_interval));
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => break 'worker,
                change = config.changed() => {
                    if change.is_err() { break 'worker }
                    break;
                }
                _ = &mut timer, if retry => break,
                // an active failure withdraws readiness without bypassing an existing retry.
                Some(active) = listeners.next(), if !listeners.serving.is_empty() => {
                    if active && !retry { break }
                }
            }
        }
    }
    let end = std::time::Instant::now() + drain;
    let _ = stellio::time::timeout_at(end, listeners.drain(&worker)).await;
    worker.server.service.close();
    // remote admissions have their own source worker enforcing cancellation.
    let _ = stellio::time::timeout_at(end, incoming).await;
    Ok(())
}
