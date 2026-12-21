//! own the current snapshot and live proxy acknowledgements for each gateway.
use super::{
    super::{
        distribution::{self, ALPN, HEARTBEAT, Identity, REVOKED, TIMEOUT},
        ir::digest,
        log,
    },
    authority::Authority,
};
use anyhow::{Context, ensure};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    cell::RefCell,
    collections::{BTreeMap, btree_map::Entry},
    mem::DropGuard,
    net::SocketAddr,
    rc::Rc,
    sync::Arc,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, watch},
    time::{sleep, timeout},
};
use tokio_rustls::TlsAcceptor;

/// only the newest connection for a pod may acknowledge a publication.
type Reports = Rc<RefCell<BTreeMap<String, Rc<RefCell<Vec<u8>>>>>>;

/// state observed by workload reconciliation, independent of open connection tasks.
#[derive(Clone)]
pub struct Publication {
    pub identity: Vec<u8>,
    version: String,
    reports: Reports,
}

impl Publication {
    /// a disconnected pod cannot vouch for the configuration of its replacement.
    pub fn current(&self, uid: &str) -> bool {
        self.reports
            .borrow()
            .get(uid)
            .is_some_and(|v| v.borrow().as_slice() == self.version.as_bytes())
    }
}

/// dropping the sender revokes all subscribers, including slow readers.
struct Gateway {
    certificate: Vec<u8>,
    updates: watch::Sender<Arc<[u8]>>,
    publication: Publication,
}

/// all connections and credentials are dropped together on lease loss.
pub struct Hub {
    authority: Authority,
    acceptor: TlsAcceptor,
    address: SocketAddr,
    gateways: RefCell<BTreeMap<String, Gateway>>,
    pub changed: Notify,
}

impl Hub {
    pub fn new(address: SocketAddr) -> anyhow::Result<Self> {
        let (authority, acceptor) = Authority::new()?;
        Ok(Self {
            authority,
            acceptor,
            address,
            gateways: RefCell::default(),
            changed: Notify::new(),
        })
    }

    /// encode once per gateway and coalesce updates independently for slow readers.
    pub fn publish(&self, uid: &str, bytes: Vec<u8>) -> anyhow::Result<Publication> {
        let mut table = self.gateways.borrow_mut();
        let gateway = match table.entry(uid.to_owned()) {
            Entry::Occupied(entry) => {
                let existing = entry.into_mut();
                if existing.updates.borrow().as_ref() != bytes.as_slice() {
                    existing.publication.version = digest::version(&bytes);
                    existing.updates.send_replace(bytes.into());
                }
                existing
            }
            Entry::Vacant(entry) => {
                let identity: Identity = self.authority.issue(self.address, uid)?;
                let publication = Publication {
                    identity: rmp_serde::to_vec(&identity)?,
                    version: digest::version(&bytes),
                    reports: Reports::default(),
                };
                entry.insert(Gateway {
                    certificate: identity.certificate,
                    updates: watch::channel(bytes.into()).0,
                    publication,
                })
            }
        };
        Ok(gateway.publication.clone())
    }

    /// stop serving credentials as soon as their gateway is no longer eligible.
    pub fn retain(&self, keep: impl Fn(&str) -> bool) {
        self.gateways.borrow_mut().retain(|uid, _| keep(uid));
    }

    /// poll every peer under the lease future so no sender can outlive leadership.
    pub async fn serve(&self, listener: &TcpListener) -> anyhow::Result<()> {
        let mut sessions = FuturesUnordered::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let (socket, _) = accepted?;
                    sessions.push(self.session(socket));
                }
                Some(result) = sessions.next(), if !sessions.is_empty() => {
                    if let Err(error) = result {
                        log!(debug, "proxy session closed", error = error.to_string());
                    }
                }
            }
        }
    }

    /// the verified client certificate selects the gateway. the peer only names its pod.
    async fn session(&self, socket: TcpStream) -> anyhow::Result<()> {
        let mut stream = timeout(TIMEOUT, self.acceptor.accept(socket)).await??;
        let (_, tls) = stream.get_ref();
        // never send a snapshot to a different protocol or a retired client identity.
        ensure!(tls.alpn_protocol() == Some(ALPN), "control protocol mismatch");
        let leaf = tls
            .peer_certificates()
            .and_then(|c| c.first())
            .context("missing client certificate")?;
        let (mut updates, reports) = {
            let table = self.gateways.borrow();
            let gateway = table
                .values()
                .find(|g| g.certificate == leaf.as_ref())
                .context("unknown gateway identity")?;
            (gateway.updates.subscribe(), gateway.publication.reports.clone())
        };
        let pod = String::from_utf8(distribution::read(&mut stream, 253).await?)?;
        let version = Rc::new(RefCell::new(Vec::new()));
        reports.borrow_mut().insert(pod.clone(), version.clone());
        self.changed.notify_one();
        let _disconnect = DropGuard::new((), |_| {
            // a previous connection may finish after the same pod has reconnected.
            if reports.borrow().get(&pod).is_some_and(|v| Rc::ptr_eq(v, &version)) {
                reports.borrow_mut().remove(&pod);
                self.changed.notify_one();
            }
        });
        let (mut reader, mut writer) = tokio::io::split(stream);
        let send = async {
            updates.mark_changed();
            loop {
                tokio::select! {
                    changed = updates.changed() => {
                        if changed.is_err() {
                            return distribution::write(&mut writer, REVOKED).await;
                        }
                        let payload = updates.borrow_and_update().clone();
                        distribution::write(&mut writer, &payload).await?;
                    }
                    _ = sleep(HEARTBEAT) => distribution::write(&mut writer, &[]).await?,
                }
            }
        };
        let receive = async {
            loop {
                let next = distribution::read(&mut reader, 64).await?;
                if *version.borrow() != next {
                    version.replace(next);
                    self.changed.notify_one();
                }
            }
        };
        tokio::select! { result = send => result, result = receive => result }
    }
}
