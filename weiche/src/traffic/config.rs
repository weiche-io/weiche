//! capture policy from the metadata of the proxy's own Gateway.
use anyhow::{Context, ensure};
use std::collections::BTreeMap;

/// one immutable selection and retention policy for a capture interval.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Config {
    /// sample a flow with probability one over this value.
    pub every: u32,
    /// maximum number of retained segments, including the active one.
    pub count: usize,
    /// maximum file length in bytes, including the header.
    pub bytes: usize,
}

impl Config {
    /// accept only explicit opt-in and fail closed on invalid sampling or storage limits.
    pub fn parse(annotations: &BTreeMap<String, String>) -> anyhow::Result<Option<Self>> {
        // metadata is tenant controlled. unrelated annotations must never enable capture.
        if annotations.get("weiche.io/traffic-trace").map(String::as_str) != Some("true")
        {
            return Ok(None);
        }
        let limit = |key: &str, default: u32, max: u32| -> anyhow::Result<u32> {
            let Some(raw) = annotations.get(key) else { return Ok(default) };
            let value = raw
                .parse::<u32>()
                .with_context(|| format!("invalid integer for {key}"))?;
            // a zero divisor would panic and unbounded segments could fill the volume.
            ensure!((1..=max).contains(&value), "{key} must be in 1..={max}");
            Ok(value)
        };
        Ok(Some(Self {
            every: limit("weiche.io/traffic-trace-sample-every", 100, u32::MAX)?,
            count: limit("weiche.io/traffic-trace-segments", 8, 256)? as usize,
            bytes: limit("weiche.io/traffic-trace-segment-mib", 16, 1024)? as usize
                * (1 << 20),
        }))
    }
}
