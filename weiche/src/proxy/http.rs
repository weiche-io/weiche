//! worker-local service composition; keep-alive requests borrow the current view.
pub mod access;
mod batch;
mod body;
pub mod cors;
pub mod filter;
pub mod h1;
pub mod h2;
mod hops;
mod replay;
mod retry;
pub mod router;
pub mod server;
mod upload;
pub mod wire;

use super::{
    super::metrics::{RequestGuard, WorkerMetrics},
    admission::{Cluster, EndpointKey},
    config::{PublishedSnapshot, RuntimeConfig},
    up::{ConnectionPool, Exchange, Upgrade},
};
use access::Access;
pub use body::{RequestBody, ResponseBody};
use http::{
    HeaderValue, Method, Request, Response, StatusCode, Version, header, uri::Authority,
};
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
use wire::{
    ProxyError, is_grpc, join_cookies, normalize_authority, prepare_request,
    strip_hop_headers,
};

impl Exchange {
    /// log the selected status immediately but count success only after the codec flushes.
    pub async fn deliver<T>(
        self,
        access: Option<Access>,
        metric: RequestGuard,
        send: impl AsyncFnOnce(Response<ResponseBody>) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let status = self.response.status();
        if let Some(access) = access {
            access.responded(status);
        }
        // one timer owns the full write. a blocked transport must drop the
        // response and its upstream lease even if it never polls a body frame.
        let write = send(self.response);
        let result = match self.deadline {
            Some(end) => stellio::time::timeout_at(end, write).await?,
            None => write.await,
        }?;
        metric.finish(status);
        // keep the writer owned across delivery, including an empty response.
        // on any earlier error dropping the exchange cancels the upload.
        if let Some(upload) = self.upload {
            upload.finish(self.deadline).await;
        }
        Ok(result)
    }
}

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
    /// current route snapshot for new requests.
    view: RefCell<WorkerView>,
    /// pool reconciled when the active snapshot changes.
    pool: Rc<ConnectionPool>,
    /// worker-local cache-line-aligned metric shard.
    metrics: Arc<WorkerMetrics>,
    /// alternative services for the HTTPS sockets with a bound QUIC endpoint.
    advertised: RefCell<BTreeMap<SocketAddr, (Rc<Binding>, HeaderValue)>>,
}

impl ProxyService {
    /// initialize a service and its active endpoint generations.
    pub fn new(
        snapshot: Arc<PublishedSnapshot>,
        runtime: &RuntimeConfig,
        metrics: Arc<WorkerMetrics>,
    ) -> Self {
        let (view, endpoints) = WorkerView::prepare(snapshot, None);
        let pool = ConnectionPool::new(runtime);
        pool.reconcile(&endpoints);
        Self {
            view: RefCell::new(view),
            advertised: RefCell::default(),
            pool,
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
        self.pool.reconcile(&endpoints);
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

    /// start measuring a request whose response is owned by a downstream codec.
    pub fn measure(&self, version: Version) -> RequestGuard {
        self.metrics.start_request(version)
    }

    /// select the route, backend and CORS policy against the original request.
    fn select(
        &self,
        listener: &Binding,
        tls_listener: Option<&str>,
        authority: &Authority,
        request: &Request<RequestBody>,
        start: Instant,
        grpc: bool,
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
        router
            .find(&hostname, request, grpc, start, &view.clusters)
            .ok_or(ProxyError::NoRoute)
    }

    /// route the original request and apply response filters to the selected response.
    pub async fn call(
        &self,
        listener: &Binding,
        tls_listener: Option<&str>,
        peer: SocketAddr,
        mut request: Request<RequestBody>,
        access: Option<&mut Access>,
    ) -> io::Result<Exchange> {
        let start = Instant::now();
        let version = request.version();
        let head = request.method() == Method::HEAD;
        let finish = |mut exchange: Exchange, selection: Option<Selection>| {
            if listener.tls
                && version != Version::HTTP_3
                && let Some((active, value)) =
                    self.advertised.borrow().get(&listener.address)
                && **active == *listener
            {
                exchange
                    .response
                    .headers_mut()
                    .entry(header::ALT_SVC)
                    .or_insert_with(|| value.clone());
            }
            if let Some(selection) = selection {
                filter::response(&mut exchange, selection);
            }
            wire::prepare_response(&mut exchange.response, version, head);
            Ok(exchange)
        };
        if request.method() == Method::CONNECT
            || (version == Version::HTTP_3
                && request.headers().contains_key(header::UPGRADE))
        {
            return finish(ProxyError::UnsupportedUpgrade.response(false)?, None);
        }
        if !wire::decoded(request.headers()) {
            return finish(ProxyError::UnsupportedCoding.response(false)?, None);
        }
        let authority = match normalize_authority(&mut request) {
            Ok(authority) => authority,
            Err(error) => return finish(error.response(false)?, None),
        };
        join_cookies(request.headers_mut());
        let grpc = is_grpc(&request);
        let selection = match self.select(
            listener,
            tls_listener,
            &authority,
            &request,
            start,
            grpc,
        ) {
            Ok(selection) => selection,
            Err(error) => return finish(error.response(grpc)?, None),
        };
        let exchange = if selection.cors.as_ref().is_some_and(|c| c.preflight) {
            Exchange::local(StatusCode::NO_CONTENT, "")
        } else {
            self.forward(listener, peer, request, &authority, &selection, access)
                .await
                .or_else(|error| error.response(selection.grpc))?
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
        mut access: Option<&mut Access>,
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
            let location = filter::location(r, listener, original, request.uri())?;
            let mut exchange = Exchange::local(r.status, "");
            exchange.response.headers_mut().insert(header::LOCATION, location);
            return Ok(exchange);
        }
        let backend = backend.ok_or(ProxyError::InvalidBackend)?;
        if let Some(access) = access.as_deref_mut() {
            access.service_name = backend.service_name.clone();
        }
        let filters = &backend.filters;
        let cluster = &backend.cluster;
        let upgrade = Upgrade::request(&request, cluster.spec.protocol)?;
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
            self.dispatch(cluster, request, upgrade, selection, access).await?;
        strip_hop_headers(exchange.response.headers_mut());
        Ok(exchange)
    }
}
