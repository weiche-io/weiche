//! reconcile all listeners on the worker's Stellio runtime.
use super::super::{log, traffic};
use super::{
    super::metrics::ProxyMetrics,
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
use tokio::sync::watch;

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

/// the worker takes the remaining connections even when this bind has been retired.
struct Exit {
    key: Key,
    id: u64,
    result: io::Result<()>,
    drain: Option<Drain>,
}

/// a successful bind gets a new identity even when retrying the same revision.
struct Active<L> {
    handle: L,
    id: u64,
}

type Bindings<K, L> = BTreeMap<K, Active<L>>;

/// accept loops report directly to the worker, including after replacement.
#[derive(Default)]
struct Acceptors {
    next_id: u64,
    exits: FuturesUnordered<LocalBoxFuture<'static, Exit>>,
}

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
    acceptors: Acceptors,
}

impl Listeners {
    /// apply routes and report actual bindings after retiring obsolete socket owners.
    fn reconcile(&mut self, worker: &Worker, snapshot: Arc<PublishedSnapshot>) -> bool {
        worker.server.service.apply(&snapshot);
        let gateway = &snapshot.gateway;
        worker.proxy_protocol.set(gateway.proxy_protocol);
        retain(&mut self.http, &gateway.sockets, |http, socket| http.reload(socket));
        let retry_http = self.acceptors.bind(
            Key::Http,
            &mut self.http,
            &gateway.sockets,
            |_, _| {},
            |address, socket| worker.bind_http(address, socket),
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
        let retry_tls = self.acceptors.bind(
            Key::Tls,
            &mut self.tls,
            &gateway.tls,
            update,
            |address, socket| {
                let (tx, rx) = watch::channel(socket.clone());
                let probe = tcp::PROXY_HEADER_TIMEOUT;
                Ok((tx, tcp::serve(worker, address, rx, probe, tcp::passthrough)?))
            },
        );
        let retry_streams = self.acceptors.bind(
            Key::Stream,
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
        self.acceptors.bind(
            Key::Quic,
            &mut self.quic,
            desired,
            |_, _| {},
            |address, http| quic::Listener::bind(worker, address, &http.handle),
        )
    }

    /// only the current binding can withdraw readiness and schedule a retry.
    fn remove(&mut self, key: Key, id: u64) -> bool {
        fn remove<K: Ord, L>(live: &mut Bindings<K, L>, key: K, id: u64) -> bool {
            if let Entry::Occupied(entry) = live.entry(key)
                && entry.get().id == id
            {
                entry.remove();
                return true;
            }
            false
        }

        match key {
            Key::Http(address) => {
                if !remove(&mut self.http, address, id) {
                    return false;
                }
                // the QUIC acceptor subscribes to this HTTP binding's certificate table.
                self.quic.remove(&address);
                true
            }
            Key::Quic(address) => remove(&mut self.quic, address, id),
            Key::Tls(address) => remove(&mut self.tls, address, id),
            Key::Stream(socket) => remove(&mut self.streams, socket, id),
        }
    }

    /// dropping every control handle asks the outstanding acceptors to stop.
    fn stop(self) -> Acceptors {
        self.acceptors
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

impl Acceptors {
    /// update retained sockets in key order and register each new accept loop once.
    fn bind<'a, K: Ord + Copy + 'a, L, D: 'a>(
        &mut self,
        identify: fn(K) -> Key,
        live: &mut Bindings<K, L>,
        desired: impl IntoIterator<Item = (&'a K, &'a D)>,
        update: impl Fn(&L, &D),
        bind: impl Fn(K, &D) -> io::Result<(L, Task)>,
    ) -> bool {
        let mut retry = false;
        for (&key, next) in desired {
            match live.entry(key) {
                Entry::Occupied(entry) => update(&entry.get().handle, next),
                Entry::Vacant(entry) => match bind(key, next) {
                    Ok((handle, task)) => {
                        let key = identify(key);
                        let id = self.next_id;
                        self.next_id += 1;
                        self.exits.push(
                            task.map(move |(result, drain)| Exit {
                                key,
                                id,
                                result,
                                drain,
                            })
                            .boxed_local(),
                        );
                        entry.insert(Active { handle, id });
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

    /// poll existing drains while retiring listeners hand off their last connections.
    async fn drain(mut self, mut draining: FuturesUnordered<Drain>) {
        loop {
            tokio::select! {
                Some(exit) = self.exits.next() => {
                    if let Some(drain) = exit.drain {
                        draining.push(drain);
                    }
                }
                Some(()) = draining.next() => {}
                else => break,
            }
        }
    }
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
    metrics: Arc<ProxyMetrics>,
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
    let service = ProxyService::new(snapshot, &runtime, metrics.worker(id));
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
    let mut draining = FuturesUnordered::new();
    let stopping = stop.shutdown_requested();
    tokio::pin!(stopping);
    'worker: loop {
        let snapshot = config.borrow_and_update().clone();
        let mut retry = listeners.reconcile(&worker, snapshot);
        if retry {
            metrics.bind_retry();
        }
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
                Some(exit) = listeners.acceptors.exits.next() => {
                    if let Some(drain) = exit.drain {
                        draining.push(drain);
                    }
                    if listeners.remove(exit.key, exit.id) {
                        worker.group.report(worker.id, None);
                        let error = exit.result.err().unwrap_or_else(|| io::Error::other("listener stopped"));
                        exit.key.warn(error);
                        // keep the original retry deadline when several listeners fail.
                        retry = true;
                    }
                }
                Some(()) = draining.next() => {}
            }
        }
    }
    let end = std::time::Instant::now() + drain;
    worker.group.report(worker.id, None);
    let _ = stellio::time::timeout_at(end, listeners.stop().drain(draining)).await;
    worker.server.service.close();
    // remote admissions have their own source worker enforcing cancellation.
    let _ = stellio::time::timeout_at(end, incoming).await;
    Ok(())
}
