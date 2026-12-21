//! own the current snapshot and live proxy acknowledgements for each gateway.
use super::{
    super::{
        distribution::{self, ALPN, HEARTBEAT, REVOKED},
        ir::digest,
        log,
    },
    authority::Authority,
};
use anyhow::{Context, ensure};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    mem::DropGuard,
    net::SocketAddr,
    rc::Rc,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, Semaphore, SemaphorePermit, watch},
    time::{sleep, timeout},
};

/// only the newest connection for a pod may acknowledge a publication.
type Confirmation = Rc<RefCell<Vec<u8>>>;
/// pod uid to the active connection's last installed version.
type Reports = Rc<RefCell<BTreeMap<String, Confirmation>>>;

/// state observed by workload reconciliation, independent of open connection tasks.
#[derive(Clone)]
pub struct Publication {
    /// projected credentials, stable across snapshot changes.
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

/// connections and publications belong to a single term of leadership.
pub struct Hub<'a> {
    authority: &'a Authority,
    initialized: Notify,
    address: SocketAddr,
    gateways: RefCell<BTreeMap<String, Gateway>>,
    /// wake reconciliation on a changed or lost acknowledgement.
    pub changed: Notify,
}

impl<'a> Hub<'a> {
    /// start a fresh subscriber table under the pod's trust root.
    pub fn new(address: SocketAddr, authority: &'a Authority) -> Self {
        Self {
            authority,
            initialized: Notify::new(),
            address,
            gateways: RefCell::default(),
            changed: Notify::new(),
        }
    }

    /// encode once per gateway and coalesce updates independently for slow readers.
    pub fn publish(
        &self,
        uid: &str,
        snapshot: &distribution::Snapshot,
    ) -> anyhow::Result<Publication> {
        // never continue publishing obsolete routes if their replacement cannot be sent.
        let bytes = snapshot.encode().inspect_err(|_| {
            self.gateways.borrow_mut().remove(uid);
        })?;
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
                let identity = self.authority.identity(self.address, uid)?;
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
    pub fn retain(&self, active: &BTreeSet<String>) -> anyhow::Result<()> {
        self.gateways.borrow_mut().retain(|uid, _| active.contains(uid));
        self.authority.retain(active)?;
        self.initialized.notify_one();
        Ok(())
    }

    /// poll every peer under the lease future so no sender can outlive leadership.
    pub async fn serve(&self, listener: &TcpListener) -> anyhow::Result<()> {
        // a reconnect during the initial list must not look like a revoked gateway.
        self.initialized.notified().await;
        // bound pre-authentication work without limiting established proxy streams.
        let handshakes = Semaphore::new(64);
        let mut sessions = FuturesUnordered::new();
        let accept = async || loop {
            match listener.accept().await {
                Ok((socket, _)) => return socket,
                Err(error) => {
                    log!(warn, "control accept failed", error = error.to_string());
                    sleep(Duration::from_millis(250)).await;
                }
            }
        };
        loop {
            tokio::select! {
                socket = accept() => {
                    if let Ok(permit) = handshakes.try_acquire() {
                        sessions.push(self.session(socket, permit));
                    }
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
    async fn session(
        &self,
        socket: TcpStream,
        permit: SemaphorePermit<'_>,
    ) -> anyhow::Result<()> {
        let mut stream =
            timeout(Duration::from_secs(5), self.authority.acceptor.accept(socket))
                .await??;
        drop(permit);
        let pod = String::from_utf8(distribution::read(&mut stream, 253).await?)?;
        let (_, tls) = stream.get_ref();
        // never send a snapshot to a different protocol or a retired client identity.
        ensure!(tls.alpn_protocol() == Some(ALPN), "control protocol mismatch");
        let leaf = tls
            .peer_certificates()
            .and_then(|c| c.first())
            .context("missing client certificate")?;
        let subscription = self
            .gateways
            .borrow()
            .values()
            .find(|g| g.certificate == leaf.as_ref())
            .map(|g| (g.updates.subscribe(), g.publication.reports.clone()));
        // a client may have missed withdrawal while disconnected from this leader.
        let Some((mut updates, reports)) = subscription else {
            return distribution::write(&mut stream, REVOKED).await;
        };
        let version = Rc::new(RefCell::new(Vec::new()));
        if reports.borrow_mut().insert(pod.clone(), version.clone()).is_some() {
            self.changed.notify_one();
        }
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
                        if changed.is_err() || updates.has_changed().is_err() {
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
