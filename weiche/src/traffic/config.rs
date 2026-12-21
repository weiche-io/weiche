//! capture policy from the metadata of the proxy's own Gateway.
use anyhow::Context;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, num::NonZeroU32};

/// one immutable selection policy for a capture interval.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Config {
    /// sample a flow with probability one over this value.
    pub every: NonZeroU32,
}

impl Config {
    /// accept only explicit opt-in and fail closed on invalid sampling rates.
    pub fn parse(annotations: &BTreeMap<String, String>) -> anyhow::Result<Option<Self>> {
        // metadata is tenant controlled. unrelated annotations must never enable capture.
        if annotations.get("weiche.io/traffic-trace").map(String::as_str) != Some("true")
        {
            return Ok(None);
        }
        // a zero denominator would panic on the next sampled connection.
        let every = annotations
            .get("weiche.io/traffic-trace-sample-every")
            .map_or("100", String::as_str)
            .parse()
            .context("invalid weiche.io/traffic-trace-sample-every")?;
        Ok(Some(Self { every }))
    }
}
