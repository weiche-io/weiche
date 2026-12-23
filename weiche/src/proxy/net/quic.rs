//! maintain one QUIC endpoint per terminating HTTPS socket on each worker.
//! Stellio drives Quinn packet I/O, connection tasks and timers.
use super::super::super::log;
use super::super::driver::{Driver, datagrams};
use super::super::{
    super::traffic::{Flow, Protocol},
    http::server::Handler,
};
use super::super::{
    admission::{Admission, Permit},
    http::ProxyService,
    http::server::Binding,
    tls::ServerTls,
    worker::{HttpListener, Task, Worker},
};
use super::cid;
use asyncband::event::ManualResetEvent;
use futures::{FutureExt, StreamExt, channel::mpsc, stream::FuturesUnordered};
use quinn::{
    Connecting, Endpoint, EndpointConfig, ServerConfig, TransportConfig,
    crypto::rustls::{HandshakeData, QuicServerConfig},
};
use rustls::{
    crypto::aws_lc_rs,
    server::{ClientHello, ResolvesServerCert},
    sign::CertifiedKey,
};
use std::{
    io,
    net::SocketAddr,
    rc::Rc,
    sync::Arc,
    time::{Duration, Instant},
};
use stellio::time::{timeout, timeout_at};
use tokio::sync::watch;
use weiche_http::h3;

/// immutable listener table used to resolve both the certificate and the HTTP/3 listener.
#[derive(Debug)]
struct Certificates(Vec<Arc<ServerTls>>);

impl Certificates {
    /// pair the HTTP/3 server configuration with the certificate table used for its handshakes.
    fn configure(
        certs: &[Arc<ServerTls>],
    ) -> io::Result<(Arc<Self>, Arc<QuicServerConfig>)> {
        let keys = Arc::new(Self(certs.to_vec()));
        let mut tls = rustls::ServerConfig::builder_with_provider(
            aws_lc_rs::default_provider().into(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_no_client_auth()
        .with_cert_resolver(keys.clone());
        tls.alpn_protocols = vec![b"h3".to_vec()];
        Ok((keys, Arc::new(QuicServerConfig::try_from(tls).map_err(io::Error::other)?)))
    }
}

impl ResolvesServerCert for Certificates {
    /// select the first matching key, including the fallback for clients without SNI.
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(ServerTls::for_sni(&self.0, hello.server_name())?.certified_key())
    }
}

/// control handle for a bound listener. dropping it starts graceful shutdown.
pub struct Listener {
    /// current gateway identity and advertised listener port.
    pub binding: Rc<Binding>,
    /// router shared with TCP and the owner of this listener's advertisement.
    service: Rc<ProxyService>,
    /// signal the accept loop and every session when the binding is removed.
    stop: Rc<ManualResetEvent>,
}

impl Drop for Listener {
    /// withdraw the HTTP/3 advertisement when this endpoint is retired.
    fn drop(&mut self) {
        self.service.set_http3(&self.binding, None);
        self.stop.set();
    }
}

impl Listener {
    /// configure the TLS identity, QUIC version and transport limits before accepting.
    pub fn bind(
        worker: &Worker,
        address: SocketAddr,
        http: &HttpListener,
    ) -> io::Result<(Self, Task)> {
        let quic = &worker.runtime.quic;
        let socket = worker.group.bind_quic(address, worker.id, quic.buffers)?;
        let mut updates = http.certs.subscribe();
        let (keys, crypto) = Certificates::configure(&updates.borrow_and_update())?;
        let binding = http.binding.clone();
        let mut config = ServerConfig::with_crypto(crypto);
        let mut transport = TransportConfig::default();
        transport
            .max_concurrent_bidi_streams(quic.max_concurrent_bidi_streams.into())
            .max_idle_timeout(Some(
                quic.idle_timeout.try_into().map_err(io::Error::other)?,
            ))
            .datagram_receive_buffer_size(None);
        config.transport_config(Arc::new(transport));
        let mut endpoint = EndpointConfig::default();
        endpoint.supported_versions(vec![1]);
        if let Ok(worker) = u16::try_from(worker.id) {
            endpoint.cid_generator(move || Box::new(cid::Generator(worker)));
        }
        // the reuseport group owns the bound socket and routes its CIDs to this worker.
        let (tx, drivers) = mpsc::unbounded();
        let endpoint = Endpoint::new_with_abstract_socket(
            endpoint,
            Some(config.clone()),
            datagrams(socket)?,
            Arc::new(Driver(tx)),
        )?;
        let stop = Rc::new(ManualResetEvent::new());
        let service = worker.server.service.clone();
        service.set_http3(
            &binding,
            Some(quic.advertised_port.map_or(binding.port, |port| port.get())),
        );
        let incoming = Acceptor { endpoint, config, keys, updates };
        let sessions = Sessions {
            service: service.clone(),
            binding: binding.clone(),
            stop: stop.clone(),
            handshake: worker.runtime.tls_handshake_timeout,
            buffer: worker.runtime.http_max_buffer,
            drain: worker.runtime.connection_drain_timeout,
        };
        let serve = serve(
            incoming,
            sessions,
            worker.admission.clone(),
            worker.runtime.worker_drain_timeout,
        );
        // keep polling Quinn through wait_idle. dropping this listener also drops
        // every driver, including submissions still waiting in the channel.
        let task = async move {
            let result = tokio::select! {
                biased;
                result = serve => result,
                () = drivers.for_each_concurrent(None, |driver| driver) =>
                    Err(io::Error::other("QUIC driver queue closed")),
            };
            (result, None)
        };
        Ok((Self { binding, service, stop }, task.boxed_local()))
    }
}

/// accept new connections with a consistent TLS configuration across certificate reloads.
struct Acceptor {
    /// receives incoming QUIC connections.
    endpoint: Endpoint,
    /// transport and TLS settings for the next handshake.
    config: ServerConfig,
    /// certificate resolver installed in that TLS configuration.
    keys: Arc<Certificates>,
    /// follows the same certificate rotations as HTTP over TCP.
    updates: watch::Receiver<Rc<[Arc<ServerTls>]>>,
}

/// established sessions need neither the listener registry nor its admission budget.
struct Sessions {
    /// route requests on the listener that accepted this connection.
    service: Rc<ProxyService>,
    /// immutable listener identity.
    binding: Rc<Binding>,
    /// broadcast removal to all connections in this generation.
    stop: Rc<ManualResetEvent>,
    /// deadline for establishing QUIC and HTTP/3.
    handshake: Duration,
    /// decoded header limit.
    buffer: usize,
    /// time to finish a session on listener removal.
    drain: Duration,
}

/// drive admissions concurrently, then bound the lifetime of all remaining work.
async fn serve(
    acceptor: Acceptor,
    sessions: Sessions,
    admission: Arc<Admission>,
    drain: Duration,
) -> io::Result<()> {
    let Acceptor { endpoint, mut config, mut keys, mut updates } = acceptor;
    let stopping = sessions.stop.wait();
    tokio::pin!(stopping);
    let mut connections = FuturesUnordered::new();
    loop {
        tokio::select! {
            biased;
            _ = &mut stopping => break,
            changed = updates.changed() => {
                if changed.is_err() { break; }
                let (next, crypto) = Certificates::configure(&updates.borrow_and_update())?;
                keys = next;
                config.crypto = crypto;
                endpoint.set_server_config(Some(config.clone()));
            }
            Some(()) = connections.next(), if !connections.is_empty() => {},
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else { break };
                if let Some(permit) = admission.acquire() {
                    // the first packet may predate a reload. pin the resolver used by this handshake.
                    match incoming.accept_with(Arc::new(config.clone())) {
                        Ok(connecting) => connections.push(sessions.connection(connecting, keys.clone(), permit)),
                        Err(error) => log!(debug, "quic accept failed", error = error.to_string()),
                    }
                } else {
                    incoming.refuse();
                }
            }
        }
    }
    endpoint.set_server_config(None);
    let deadline = Instant::now() + drain;
    let _ =
        timeout_at(deadline, async { while connections.next().await.is_some() {} }).await;
    drop(connections);
    endpoint.close(0x100u32.into(), b"listener removed");
    // the socket keeps the slot until Quinn, recvmsg and writable polls retire.
    let _ = timeout_at(deadline, endpoint.wait_idle()).await;
    Ok(())
}

impl Sessions {
    /// hold admission through QUIC negotiation, HTTP/3 setup and the session's drain.
    async fn connection(
        &self,
        connecting: Connecting,
        keys: Arc<Certificates>,
        _permit: Permit,
    ) {
        let mut stopping = std::pin::pin!(self.stop.wait());
        let handshake = async {
            let transport = connecting.await?;
            // only a completed rustls handshake can select a listener for this session.
            let hello = transport
                .handshake_data()
                .and_then(|data| data.downcast::<HandshakeData>().ok())
                .ok_or_else(|| io::Error::other("missing QUIC TLS handshake"))?;
            // a resumed connection must still select a listener from its handshake configuration.
            let selected = ServerTls::for_sni(&keys.0, hello.server_name.as_deref())
                .ok_or_else(|| {
                    io::Error::other("SNI does not match a listener hostname")
                })?
                .hostname
                .clone();
            drop(keys);
            Ok::<_, anyhow::Error>((
                h3::Session::new(transport, self.buffer).await?,
                selected,
            ))
        };
        let (session, selected) = tokio::select! {
            biased;
            _ = &mut stopping => return,
            result = timeout(self.handshake, handshake) => match result {
                Ok(Ok(session)) => session,
                Ok(Err(error)) => { log!(debug, "quic handshake failed", error = error.to_string()); return; }
                Err(_) => { log!(debug, "quic handshake timed out"); return; }
            }
        };
        session
            .serve(
                &Handler {
                    service: &self.service,
                    listener: &self.binding,
                    tls_listener: Some(&selected),
                },
                Flow::http(Protocol::H3),
                stopping,
                self.drain,
            )
            .await;
    }
}
