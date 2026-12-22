//! own the current snapshot and live proxy acknowledgements for each gateway.
use super::{
    super::{
        distribution::{self, ALPN, HEARTBEAT, REVOKED},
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

/// an immutable revision cannot keep a retired gateway or its reports alive.
#[derive(Clone)]
pub struct Publication(Rc<str>);

/// only the newest subscription for each pod may update its report.
struct Report {
    /// changes on reconnect, even when the pod uid stays the same.
    owner: Rc<()>,
    /// last revision acknowledged on this connection.
    version: Vec<u8>,
}

/// dropping the sender revokes all subscribers, including slow readers.
struct Gateway {
    identity: Vec<u8>,
    certificate: Vec<u8>,
    updates: watch::Sender<Arc<[u8]>>,
    publication: Publication,
    /// current pod connections for this gateway generation.
    reports: BTreeMap<String, Report>,
}

impl Gateway {
    /// late acknowledgements and disconnects must leave a replacement untouched.
    fn report(&mut self, pod: &str, owner: &Rc<()>, version: Option<Vec<u8>>) -> bool {
        let Some(report) = self.reports.get_mut(pod) else { return false };
        if !Rc::ptr_eq(&report.owner, owner) {
            return false;
        }
        match version {
            Some(version) if version == report.version => return false,
            Some(version) => report.version = version,
            None => {
                self.reports.remove(pod);
            }
        }
        true
    }

    /// only a live publication and its current pod sessions can establish readiness.
    fn current(&self, publication: &Publication, pods: &[String]) -> bool {
        Rc::ptr_eq(&self.publication.0, &publication.0)
            && pods.iter().all(|pod| {
                self.reports
                    .get(pod)
                    .is_some_and(|report| report.version == publication.0.as_bytes())
            })
    }
}

/// connections and publications belong to a single term of leadership.
pub struct Hub<'a> {
    authority: &'a Authority,
    initialized: Notify,
    address: SocketAddr,
    gateways: RefCell<BTreeMap<String, Gateway>>,
    pending: RefCell<BTreeSet<String>>,
    changed: Notify,
}

impl<'a> Hub<'a> {
    /// start a fresh subscriber table under the pod's trust root.
    pub fn new(address: SocketAddr, authority: &'a Authority) -> Self {
        Self {
            authority,
            initialized: Notify::new(),
            address,
            gateways: RefCell::default(),
            pending: RefCell::default(),
            changed: Notify::new(),
        }
    }

    /// one wakeup can cover any number of pods and gateways.
    fn mark(&self, uid: &str) {
        if self.pending.borrow_mut().insert(uid.to_owned()) {
            self.changed.notify_one();
        }
    }

    /// leave reports arriving during status writes for the next batch.
    pub async fn changed(&self) -> BTreeSet<String> {
        self.changed.notified().await;
        self.pending.take()
    }

    /// read reports from the gateway that still owns this publication.
    pub fn current(&self, uid: &str, publication: &Publication, pods: &[String]) -> bool {
        self.gateways
            .borrow()
            .get(uid)
            .is_some_and(|g| g.current(publication, pods))
    }

    /// encode once per gateway and coalesce updates independently for slow readers.
    pub fn publish(
        &self,
        uid: &str,
        snapshot: &distribution::Snapshot,
    ) -> anyhow::Result<(Vec<u8>, Publication)> {
        // never continue publishing obsolete routes if their replacement cannot be sent.
        let bytes = snapshot.encode().inspect_err(|_| {
            self.gateways.borrow_mut().remove(uid);
        })?;
        let mut table = self.gateways.borrow_mut();
        let gateway = match table.entry(uid.to_owned()) {
            Entry::Occupied(entry) => {
                let existing = entry.into_mut();
                if existing.updates.borrow().as_ref() != bytes.as_slice() {
                    existing.publication =
                        Publication(distribution::version(&bytes).into());
                    existing.updates.send_replace(bytes.into());
                }
                existing
            }
            Entry::Vacant(entry) => {
                let identity = self.authority.identity(self.address, uid)?;
                let publication = Publication(distribution::version(&bytes).into());
                entry.insert(Gateway {
                    identity: rmp_serde::to_vec(&identity)?,
                    certificate: identity.certificate,
                    updates: watch::channel(bytes.into()).0,
                    publication,
                    reports: BTreeMap::new(),
                })
            }
        };
        Ok((gateway.identity.clone(), gateway.publication.clone()))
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
        let owner = Rc::new(());
        let subscription = self
            .gateways
            .borrow_mut()
            .iter_mut()
            .find(|(_, g)| g.certificate == leaf.as_ref())
            .map(|(uid, g)| {
                let report = Report { owner: owner.clone(), version: Vec::new() };
                g.reports.insert(pod.clone(), report);
                (uid.clone(), g.updates.subscribe())
            });
        // a client may have missed withdrawal while disconnected from this leader.
        let Some((uid, mut updates)) = subscription else {
            return distribution::write(&mut stream, REVOKED).await;
        };
        self.mark(&uid);
        let report = |version| {
            let changed = self
                .gateways
                .borrow_mut()
                .get_mut(&uid)
                .is_some_and(|g| g.report(&pod, &owner, version));
            if changed {
                self.mark(&uid);
            }
        };
        let _disconnect = DropGuard::new((), |_| report(None));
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
                report(Some(next));
            }
        };
        tokio::select! { result = send => result, result = receive => result }
    }
}
