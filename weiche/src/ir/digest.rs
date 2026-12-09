//! content identifiers for applied manifests and listener acknowledgements.
use super::GatewaySnapshot;
use ring::digest::{SHA256, digest};

impl GatewaySnapshot {
    /// hash only gateway-owned listener bindings, certificates and reserved hostnames.
    pub fn listener_version(&self) -> anyhow::Result<String> {
        let sockets: Vec<_> = self
            .sockets
            .iter()
            .map(|(addr, s)| (addr, &s.listener, s.hostnames.as_slice()))
            .collect();
        let streams: Vec<_> = self
            .streams
            .iter()
            .map(|(key, s)| (key, s.gateway_uid.as_str()))
            .collect();
        let tls: Vec<_> = self
            .tls
            .iter()
            .map(|(addr, t)| {
                let hosts: Vec<_> = t.hosts.keys().map(String::as_str).collect();
                (addr, t.gateway_uid.as_str(), hosts)
            })
            .collect();
        let bytes = rmp_serde::to_vec(&(&sockets, &streams, &tls, &self.forwarding))?;
        Ok(version(&bytes))
    }
}

/// a content digest survives controller restarts and is comparable across pods.
pub fn version(payload: &[u8]) -> String {
    digest(&SHA256, payload)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
