//! configure the workers and publish immutable gateway snapshots.
use super::{
    super::{
        control::ProxySettings,
        metrics::{ProxyMetrics, Shards},
    },
    admission::ClusterSpec,
    http::{router::Route, server::Listener},
    net::route::{StreamListener, TlsSocket, Transport},
};
use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    env::{self, VarError},
    net::{Ipv6Addr, SocketAddr},
    num::{NonZeroU16, NonZeroUsize},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

/// requested payload capacity in bytes for each direction of a listener socket.
#[derive(Clone, Copy, Debug, Default)]
pub struct SocketBuffers {
    pub recv: Option<usize>,
    pub send: Option<usize>,
}

/// listener queue and stream settings for TCP.
#[derive(Clone, Copy, Debug)]
pub struct TcpConfig {
    pub backlog: i32,
    pub nodelay: bool,
    pub buffers: SocketBuffers,
    pub connect_timeout: Duration,
}

/// downstream UDP socket sizing and per-peer flow lifetime.
#[derive(Clone, Debug)]
pub struct UdpConfig {
    pub buffers: SocketBuffers,
    pub idle_timeout: Duration,
}

/// downstream HTTP/3 advertisement and QUIC transport settings.
#[derive(Clone, Debug)]
pub struct QuicConfig {
    /// serve downstream HTTP/3 alongside terminating HTTPS listeners.
    pub enabled: bool,
    /// externally reachable UDP port when different from the listener port.
    pub advertised_port: Option<NonZeroU16>,
    pub buffers: SocketBuffers,
    pub max_concurrent_bidi_streams: u32,
    pub idle_timeout: Duration,
}

/// process-wide limits and downstream listener policy.
#[derive(Clone, Debug)]
pub struct RuntimeConfig {
    pub tcp: TcpConfig,
    pub udp: UdpConfig,
    pub quic: QuicConfig,
    /// number of worker runtimes sharing the listener sockets.
    pub workers: NonZeroUsize,
    /// maximum downstream connections and flows across workers.
    pub downstream_connections_global: NonZeroUsize,
    /// maximum backend connections on each worker.
    pub upstream_connections_per_worker: NonZeroUsize,
    /// absolute budget for protocol detection and the first downstream request.
    pub http_header_timeout: Duration,
    /// maximum wait for another request on a quiescent downstream connection.
    pub downstream_idle_timeout: Duration,
    /// idle timeout for pooled HTTP backends.
    pub upstream_idle_timeout: Duration,
    /// maximum time a downstream socket may occupy a permit before TLS completes.
    pub tls_handshake_timeout: Duration,
    /// grace period for requests on a closing connection.
    pub connection_drain_timeout: Duration,
    /// maximum time a worker waits for a listener to drain.
    pub worker_drain_timeout: Duration,
    /// delay before retrying an unavailable socket.
    pub listener_retry_interval: Duration,
    /// maximum HTTP/1 header count.
    pub http_max_headers: usize,
    /// maximum HTTP/1 buffer and multiplexed HTTP field section size.
    pub http_max_buffer: usize,
    /// maximum concurrent HTTP/2 streams.
    pub http2_max_concurrent_streams: u32,
    /// optional dual-stack bind address for Prometheus /metrics scrapes.
    pub metrics_addr: Option<SocketAddr>,
}

impl RuntimeConfig {
    /// use the default connection limits and disable downstream HTTP/3.
    pub fn new(workers: NonZeroUsize) -> Self {
        Self {
            tcp: TcpConfig {
                backlog: 1024,
                nodelay: true,
                // leave both buffers unlocked for linux TCP auto-tuning.
                buffers: SocketBuffers::default(),
                connect_timeout: Duration::from_secs(10),
            },
            udp: UdpConfig {
                buffers: SocketBuffers {
                    recv: Some(2 * 1024 * 1024),
                    send: Some(2 * 1024 * 1024),
                },
                idle_timeout: Duration::from_secs(30),
            },
            quic: QuicConfig {
                enabled: false,
                advertised_port: None,
                buffers: SocketBuffers {
                    recv: Some(4 * 1024 * 1024),
                    send: Some(4 * 1024 * 1024),
                },
                max_concurrent_bidi_streams: 128,
                idle_timeout: Duration::from_secs(30),
            },
            workers,
            downstream_connections_global: NonZeroUsize::new(1024).unwrap(),
            upstream_connections_per_worker: NonZeroUsize::new(1024).unwrap(),
            http_header_timeout: Duration::from_secs(10),
            downstream_idle_timeout: Duration::from_secs(60),
            upstream_idle_timeout: Duration::from_secs(30),
            tls_handshake_timeout: Duration::from_secs(10),
            connection_drain_timeout: Duration::from_secs(5),
            worker_drain_timeout: Duration::from_secs(6),
            listener_retry_interval: Duration::from_millis(250),
            http_max_headers: 100,
            http_max_buffer: 32 * 1024,
            http2_max_concurrent_streams: 128,
            metrics_addr: None,
        }
    }

    /// apply the startup configuration and the optional worker count override.
    pub fn for_proxy(settings: &ProxySettings) -> anyhow::Result<Self> {
        // leave a CPU's worth of parallelism for logging and metrics, even when quota
        // limits available parallelism more than the affinity mask does.
        let workers = match env::var("WEICHE_WORKERS") {
            Ok(value) => {
                value.parse().context("WEICHE_WORKERS must be a positive integer")?
            }
            Err(VarError::NotPresent) => {
                NonZeroUsize::new(std::thread::available_parallelism()?.get() - 1)
                    .unwrap_or(NonZeroUsize::MIN)
            }
            Err(error) => return Err(error.into()),
        };
        let mut config = Self::new(workers);
        config.quic.enabled = settings.http3;
        config.quic.advertised_port = settings.http3_port;
        config.metrics_addr = settings
            .metrics_port
            .map(|port| SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), port.get()));
        Ok(config)
    }
}

/// immutable routing tables shared by every worker serving one Gateway.
#[derive(Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GatewaySnapshot {
    pub proxy_protocol: bool,
    pub sockets: BTreeMap<SocketAddr, Listener>,
    /// each upstream membership and TLS configuration travels once.
    pub clusters: Vec<Arc<ClusterSpec>>,
    /// resource names shared by rule indices across HTTP listeners.
    pub routes: Vec<Arc<Route>>,
    pub streams: BTreeMap<(Transport, SocketAddr), StreamListener>,
    pub tls: BTreeMap<SocketAddr, Arc<TlsSocket>>,
}

impl GatewaySnapshot {
    /// check whether this gateway has any sockets to bind.
    pub fn is_empty(&self) -> bool {
        self.sockets.is_empty() && self.streams.is_empty() && self.tls.is_empty()
    }
}

/// sequence number of a published configuration.
pub type Revision = usize;

/// gateway configuration and revision distributed to workers.
#[derive(Debug)]
pub struct PublishedSnapshot {
    /// revision acknowledged by each worker after switching configurations.
    pub revision: Revision,
    /// configuration installed at this revision.
    pub gateway: GatewaySnapshot,
    /// resource slots shared with the metrics registry for this revision.
    pub routes: Vec<Shards>,
}

/// single-writer handle owned by the proxy watch thread.
pub struct Writer {
    metrics: Arc<ProxyMetrics>,
    /// publishes the current snapshot to all workers.
    tx: watch::Sender<Arc<PublishedSnapshot>>,
}

/// worker-side handle observing the latest published snapshot.
pub type Reader = watch::Receiver<Arc<PublishedSnapshot>>;

/// create a snapshot publication channel starting at revision one.
pub fn channel(metrics: Arc<ProxyMetrics>) -> (Writer, Reader) {
    // zero identifies workers that have not reported a snapshot or have stopped.
    let initial = Arc::new(PublishedSnapshot {
        revision: 1,
        gateway: GatewaySnapshot::default(),
        routes: vec![],
    });
    let (tx, rx) = watch::channel(initial);
    (Writer { tx, metrics }, rx)
}

impl Writer {
    /// publish a new revision unless the snapshot is identical to the current one.
    pub fn publish(&mut self, gateway: GatewaySnapshot) -> Revision {
        let current = self.tx.borrow();
        if current.gateway == gateway {
            return current.revision;
        }
        let next = current
            .revision
            .checked_add(1)
            .expect("configuration revision exhausted");
        drop(current);
        let routes = self.metrics.bind_routes(&gateway.routes);
        self.tx.send_replace(Arc::new(PublishedSnapshot {
            revision: next,
            gateway,
            routes,
        }));
        next
    }
}
