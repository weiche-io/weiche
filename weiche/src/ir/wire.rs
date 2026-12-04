//! versioned per-gateway payload carried in a Kubernetes Secret.
use super::GatewaySnapshot;
use anyhow::{Context, ensure};
use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use ring::digest::{SHA256, digest};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    io::{Read, Write},
};

/// key used for an inline snapshot payload in the gateway Secret.
pub const SNAPSHOT_KEY: &str = "routes.v1";
/// key used for a chunked snapshot index in the gateway Secret.
pub const MANIFEST_KEY: &str = "manifest.v1";
/// key used for each slice in a content-addressed chunk Secret.
pub const CHUNK_KEY: &str = "chunk.v1";
/// raw byte limit per Secret so base64 encoding stays safely under etcd's 1.5 MiB cap.
pub const MAX_CHUNK_BYTES: usize = 512 * 1024;
/// maximum uncompressed snapshot size accepted by the workers.
const MAX_DECODED: usize = 64 * 1024 * 1024;
/// upper bound on chunk count for a single snapshot manifest.
const MAX_CHUNKS: usize = MAX_DECODED / MAX_CHUNK_BYTES;

/// index published in the gateway Secret when the compressed snapshot spans multiple Secrets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotManifest {
    /// sha-256 digest of the complete compressed snapshot payload.
    pub version: String,
    /// ordered chunk Secret names holding consecutive slices of the compressed payload.
    pub chunks: Vec<String>,
}

impl SnapshotManifest {
    /// serialize the manifest for storage in the gateway Secret.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        serde_json::to_vec(self).context("encode snapshot manifest")
    }

    /// parse and bound a snapshot manifest read from the gateway Secret.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let manifest: Self =
            serde_json::from_slice(bytes).context("decode snapshot manifest")?;
        // bound chunk fetches against a corrupted manifest before issuing API requests.
        ensure!(
            !manifest.chunks.is_empty() && manifest.chunks.len() <= MAX_CHUNKS,
            "invalid snapshot chunk count"
        );
        Ok(manifest)
    }
}

impl GatewaySnapshot {
    /// encode deterministically so independent controller replicas agree on the version.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        let data = rmp_serde::to_vec_named(self)?;
        // fail before publication so the controller withdraws routes workers cannot decode.
        ensure!(data.len() <= MAX_DECODED, "snapshot exceeds decoded size limit");
        let mut writer = ZlibEncoder::new(Vec::new(), Compression::fast());
        writer.write_all(&data)?;
        Ok(writer.finish()?)
    }

    /// validate the wire representation and reconstruct the worker-local TLS settings.
    pub fn decode(payload: &[u8]) -> anyhow::Result<Self> {
        let mut data = Vec::new();
        // read one extra byte to distinguish an exact fit from an oversized expansion.
        ZlibDecoder::new(payload)
            .take(MAX_DECODED as u64 + 1)
            .read_to_end(&mut data)?;
        ensure!(data.len() <= MAX_DECODED, "snapshot exceeds decoded size limit");
        let mut snapshot: Self =
            rmp_serde::from_slice(&data).context("decode gateway snapshot")?;
        // older controllers could order an exact name after an equally long wildcard.
        snapshot.order_certificates();
        Ok(snapshot)
    }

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

/// split oversized payloads into content-addressed chunks, returning None when inline fits.
pub fn split_chunks(
    prefix: &str,
    payload: &[u8],
) -> Option<(SnapshotManifest, Vec<(String, Vec<u8>)>)> {
    if payload.len() <= MAX_CHUNK_BYTES {
        return None;
    }
    let mut names = Vec::new();
    let mut chunks = Vec::new();
    let mut seen = BTreeSet::new();
    for slice in payload.chunks(MAX_CHUNK_BYTES) {
        let name = format!("{prefix}-c-{}", &version(slice)[..12]);
        names.push(name.clone());
        if seen.insert(name.clone()) {
            chunks.push((name, slice.to_vec()));
        }
    }
    Some((SnapshotManifest { version: version(payload), chunks: names }, chunks))
}
