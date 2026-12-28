//! worker-local service composition; keep-alive requests borrow the current view.
pub mod access;
mod connector;
pub mod cors;
pub mod filter;
mod hops;
mod retry;
pub mod router;
pub mod server;
pub mod wire;

use super::{
    super::metrics::WorkerMetrics,
    admission::{Cluster, EndpointKey},
    config::{PublishedSnapshot, RuntimeConfig},
};
use access::RequestGuard;
use http::{HeaderValue, Method, Request, StatusCode, Version, header, uri::Authority};
use router::Selection;
use server::Binding;
use std::{
    cell::RefCell,
    collections::{BTreeMap, HashMap, HashSet},
    io,
    net::SocketAddr,
    rc::Rc,
    sync::Arc,
    time::Instant,
};
use weiche_http::{Client, Exchange, PoolConfig, RequestBody, Upgrade};
use wire::{
    ProxyError, is_grpc, join_cookies, normalize_authority, prepare_request,
    strip_hop_headers,
};

/// each worker owns its rotation cursors, indexed by the shared Gateway's backend IDs.
struct WorkerView {
    snapshot: Arc<PublishedSnapshot>,
    clusters: Vec<Rc<Cluster>>,
}

impl WorkerView {
    /// preserve round-robin positions when the controller changes index assignments.
    #[expect(
        clippy::mutable_key_type,
        reason = "TLS configuration identity hashes only immutable certificate and protocol data"
    )]
    fn prepare(
        snapshot: Arc<PublishedSnapshot>,
        previous: Option<&WorkerView>,
    ) -> (Self, HashSet<EndpointKey>) {
        let reusable: HashMap<_, _> = previous
            .into_iter()
            .flat_map(|view| &view.clusters)
            .map(|cluster| (&cluster.spec, cluster))
            .collect();
        let mut endpoints = HashSet::new();
        let clusters = snapshot
            .gateway
            .clusters
            .iter()
            .map(|spec| {
                let cluster = reusable
                    .get(spec)
                    .map(|&cluster| cluster.clone())
                    .unwrap_or_else(|| Rc::new(Cluster::new(spec.clone())));
                endpoints
                    .extend(spec.endpoints.iter().map(|&addr| cluster.endpoint(addr)));
                cluster
            })
            .collect();
        (Self { snapshot, clusters }, endpoints)
    }
}

/// worker-local HTTP routing and upstream forwarding service.
pub struct ProxyService {
    /// index of the worker that owns the access queue.
    worker: usize,
    /// current route snapshot for new requests.
    view: RefCell<WorkerView>,
    /// pool reconciled when the active snapshot changes.
    pool: Client<EndpointKey>,
    tcp: super::config::TcpConfig,
    /// worker-local cache-line-aligned metric shard.
    metrics: Option<Arc<WorkerMetrics>>,
    /// alternative services for the HTTPS sockets with a bound QUIC endpoint.
    advertised: RefCell<BTreeMap<SocketAddr, (Rc<Binding>, HeaderValue)>>,
}

impl ProxyService {
    /// initialize a service and its active endpoint generations.
    pub fn new(
        worker: usize,
        snapshot: Arc<PublishedSnapshot>,
        runtime: &RuntimeConfig,
        metrics: Option<Arc<WorkerMetrics>>,
    ) -> Self {
        let (view, endpoints) = WorkerView::prepare(snapshot, None);
        let tcp = runtime.tcp;
        let pool = Client::new(PoolConfig {
            max_connections: runtime.upstream_connections_per_worker,
            max_streams: runtime.http2_max_concurrent_streams,
            max_headers: runtime.http_max_headers,
            max_buffer: runtime.http_max_buffer,
            connect_timeout: tcp.connect_timeout,
            idle_timeout: runtime.upstream_idle_timeout,
            upload_drain: runtime.connection_drain_timeout,
        });
        pool.reconcile(&endpoints, |key| connector::origin(key, tcp));
        Self {
            worker,
            view: RefCell::new(view),
            advertised: RefCell::default(),
            pool,
            tcp,
            metrics,
        }
    }

    /// publish the snapshot and retire endpoints removed by the controller.
    pub fn apply(&self, snapshot: &Arc<PublishedSnapshot>) {
        if self.view.borrow().snapshot.revision == snapshot.revision {
            return;
        }
        let (next, endpoints) =
            WorkerView::prepare(snapshot.clone(), Some(&self.view.borrow()));
        // no await separates retiring old endpoints from publishing the new index.
        self.pool
            .reconcile(&endpoints, |key| connector::origin(key, self.tcp));
        *self.view.borrow_mut() = next;
    }

    /// publish or withdraw the default alternative for one bound QUIC endpoint.
    pub fn set_http3(&self, binding: &Rc<Binding>, port: Option<u16>) {
        let mut active = self.advertised.borrow_mut();
        if let Some(port) = port {
            let value =
                format!("h3=\":{port}\"; ma=86400").parse().expect("numeric port");
            active.insert(binding.address, (binding.clone(), value));
        } else {
            active.remove(&binding.address);
        }
    }

    /// close the worker pool during shutdown.
    pub fn close(&self) {
        self.pool.close();
    }

    /// select the route, backend and CORS policy against the original request.
    fn select(
        &self,
        listener: &Binding,
        tls_listener: Option<&str>,
        authority: &Authority,
        request: &Request<RequestBody>,
        start: Instant,
        guard: &mut RequestGuard,
    ) -> Result<Selection, ProxyError> {
        let view = self.view.borrow();
        let hostname = authority.host().to_ascii_lowercase();
        let socket = view
            .snapshot
            .gateway
            .sockets
            .get(&listener.address)
            .ok_or(ProxyError::NoRoute)?;
        if &socket.binding != listener {
            return Err(ProxyError::NoRoute);
        }
        let (pattern, router) = socket.routes.matching(&hostname).next().ok_or(
            if tls_listener.is_some() {
                ProxyError::NoHttpsListener
            } else {
                ProxyError::NoRoute
            },
        )?;
        // compare listener patterns so different hosts on the same wildcard can share TLS.
        if tls_listener.is_some_and(|selected| selected != pattern) {
            return Err(ProxyError::Misdirected);
        }
        if let Some(access) = &mut guard.access {
            access.listener = Some(router.listener.clone());
        }
        let selection = router
            .find(&hostname, request, is_grpc(request), start, &view.clusters)
            .ok_or(ProxyError::NoRoute)?;
        if let Some(metrics) = &mut guard.metrics {
            *metrics = metrics.matched(&view.snapshot.routes[selection.route]);
        }
        if let Some(access) = &mut guard.access {
            access.route = Some(view.snapshot.gateway.routes[selection.route].clone());
            access.rule_index = Some(selection.rule_index);
        }
        Ok(selection)
    }

    /// route the original request and apply response filters to the selected response.
    pub async fn call(
        &self,
        listener: &Binding,
        tls_listener: Option<&str>,
        peer: SocketAddr,
        mut request: Request<RequestBody>,
        guard: &mut RequestGuard,
    ) -> io::Result<Exchange> {
        let start = Instant::now();
        let version = request.version();
        let finish = |mut exchange: Exchange, selection: Option<Selection>| {
            if listener.tls
                && version != Version::HTTP_3
                && let Some((active, value)) =
                    self.advertised.borrow().get(&listener.address)
                && **active == *listener
            {
                exchange
                    .headers_mut()
                    .entry(header::ALT_SVC)
                    .or_insert_with(|| value.clone());
            }
            if let Some(selection) = selection {
                filter::response(&mut exchange, selection);
            }
            Ok(exchange)
        };
        if request.method() == Method::CONNECT
            || (version == Version::HTTP_3
                && request.headers().contains_key(header::UPGRADE))
        {
            return finish(guard.error(ProxyError::UnsupportedUpgrade, false)?, None);
        }
        if !wire::decoded(request.headers()) {
            return finish(guard.error(ProxyError::UnsupportedCoding, false)?, None);
        }
        let authority = match normalize_authority(&mut request) {
            Ok(authority) => authority,
            Err(error) => return finish(guard.error(error, false)?, None),
        };
        join_cookies(request.headers_mut());
        let selection =
            match self.select(listener, tls_listener, &authority, &request, start, guard)
            {
                Ok(selection) => selection,
                Err(error) => {
                    return finish(guard.error(error, is_grpc(&request))?, None);
                }
            };
        let exchange = if selection.cors.as_ref().is_some_and(|c| c.preflight) {
            if let Some(access) = &mut guard.access {
                access.outcome = "preflight";
            }
            Exchange::local(StatusCode::NO_CONTENT, "")
        } else {
            self.forward(listener, peer, request, &authority, &selection, guard)
                .await
                .or_else(|error| guard.error(error, selection.grpc))?
        };
        finish(exchange, Some(selection))
    }

    /// apply the selected filters and forward on the chosen endpoint generation.
    async fn forward(
        &self,
        listener: &Binding,
        peer: SocketAddr,
        request: Request<RequestBody>,
        original: &Authority,
        selection: &Selection,
        guard: &mut RequestGuard,
    ) -> Result<Exchange, ProxyError> {
        let limit = hops::max_forwards(&request)?;
        if limit == Some(0) {
            return Ok(hops::respond(&request));
        }
        let rule = &selection.rule;
        let backend = selection.backend.as_ref();
        if let Some(r) =
            rule.redirect.as_ref().or_else(|| backend?.filters.redirect.as_ref())
        {
            if let Some(access) = &mut guard.access {
                access.outcome = "redirect";
            }
            let location = filter::location(r, listener, original, request.uri())?;
            let mut exchange = Exchange::local(r.status, "");
            exchange.headers_mut().insert(header::LOCATION, location);
            return Ok(exchange);
        }
        if let Some(access) = &mut guard.access {
            access.service_name = selection.service_name.clone();
        }
        let backend = backend.ok_or(ProxyError::InvalidBackend)?;
        let filters = &backend.filters;
        let cluster = &backend.cluster;
        let upgrade = Upgrade::request(&request, cluster.spec.protocol)
            .map_err(|_| ProxyError::UnsupportedUpgrade)?;
        let (mut head, body) = request.into_parts();
        let (authority, trailers) = filter::request_headers(
            &mut head,
            peer,
            original,
            listener.tls,
            rule,
            filters,
        )?;
        hops::forward(&mut head, limit);
        let path = filters
            .path
            .as_ref()
            .or(rule.path.as_ref())
            .map(|p| filter::apply(p, &head.uri))
            .transpose()?;
        prepare_request(
            &mut head,
            authority,
            &cluster.spec,
            listener.tls,
            selection.grpc,
            trailers,
            path,
        )?;
        if let Some(upgrade) = &upgrade {
            upgrade.restore(&mut head.headers);
        }
        let request = Request::from_parts(head, body);
        let mut exchange =
            self.dispatch(cluster, request, upgrade, selection, guard).await?;
        if let Some(access) = &mut guard.access {
            access.outcome = "backend";
        }
        strip_hop_headers(exchange.headers_mut());
        Ok(exchange)
    }
}
