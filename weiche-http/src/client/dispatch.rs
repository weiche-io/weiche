//! retain a request across admission and report exactly what may be replayed.
use super::{
    super::{RequestBody, h2, replay::Replay, wire::prepare_upload},
    Client, Deadlines, Exchange, Upgrade,
};
use http::Request;
use std::{hash::Hash, io, rc::Rc};

/// an upload the route still owns, before handing it to a sender.
enum Next {
    /// start the original stream or frame a complete replay.
    New(Request<RequestBody>, Option<usize>),
    /// a prepared upload whose recorder is still intact.
    Returned(Request<RequestBody>),
}

impl Next {
    /// only the original stream carries a capture budget.
    fn prepare(
        self,
        replay: &mut Option<Rc<Replay>>,
    ) -> io::Result<Request<RequestBody>> {
        match self {
            Self::Returned(request) => Ok(request),
            Self::New(request, limit) => {
                let request = prepare_upload(request)?;
                let Some(limit) = limit else { return Ok(request) };
                let (request, recording) = Replay::track(request, limit);
                *replay = recording;
                Ok(request)
            }
        }
    }
}

/// an attempt owns either the original upload or a complete replay.
pub struct Dispatch {
    next: Next,
    replay: Option<Rc<Replay>>,
    upgrade: Option<Upgrade>,
}

/// a caller may choose to replay only after inspecting the attempt outcome.
pub struct Retry {
    unsent: Option<Next>,
    replay: Option<Rc<Replay>>,
    upgrade: Option<Upgrade>,
}

impl Retry {
    /// never reconstruct a request from a partial capture.
    pub fn request(self) -> Option<Dispatch> {
        let next = self
            .unsent
            .or_else(|| self.replay.as_ref()?.request().map(|r| Next::New(r, None)))?;
        Some(Dispatch { next, replay: self.replay, upgrade: self.upgrade })
    }
}

/// a transport failure after dispatch is ambiguous unless the peer explicitly refused it.
#[derive(Debug)]
pub enum Failure {
    /// the selected key has no active generation.
    Unavailable,
    /// reading the downstream body failed during framing.
    Upload(io::Error),
    /// the original request never entered the upstream transport.
    Unsent(anyhow::Error),
    /// the peer explicitly refused this stream without processing it.
    Rejected(anyhow::Error),
    /// the backend may have processed the request.
    Dispatched(anyhow::Error),
}

impl<K: Eq + Hash + Clone> Client<K> {
    /// choose a bounded capture only for callers that may replay an ordinary request.
    pub fn dispatch(
        &self,
        request: Request<RequestBody>,
        upgrade: Option<Upgrade>,
        record: bool,
    ) -> Dispatch {
        let capture =
            (record && upgrade.is_none()).then_some(self.pool.config.max_buffer);
        Dispatch {
            next: Next::New(request, capture),
            replay: None,
            upgrade,
        }
    }

    /// admit before touching the body. one absolute deadline covers both stages.
    /// `replace_stale` permits one fresh dial after an idle HTTP/1 socket
    /// rejects the first write without accepting any bytes.
    pub async fn send(
        &self,
        key: &K,
        dispatch: Dispatch,
        budget: Deadlines,
        replace_stale: bool,
    ) -> (Result<Exchange, Failure>, Retry) {
        let Dispatch { next, mut replay, mut upgrade } = dispatch;
        let end = budget.attempt();
        let Some(endpoint) = self.endpoint(key) else {
            return (
                Err(Failure::Unavailable),
                Retry { unsent: Some(next), replay, upgrade },
            );
        };
        let admission = self.pool.admit(&endpoint, upgrade.is_none());
        let (result, unsent) = match budget.dispatch(end, admission).await {
            Err(error) => (Err(Failure::Unsent(error)), Some(next)),
            Ok(sender) => {
                let request = match next.prepare(&mut replay) {
                    Ok(request) => request,
                    Err(error) => {
                        return (
                            Err(Failure::Upload(error)),
                            Retry { unsent: None, replay: None, upgrade: None },
                        );
                    }
                };
                let mut pending = Some(request);
                let send = sender.send(&mut pending, &mut upgrade, end, replace_stale);
                let result = budget.dispatch(end, send).await.map_err(|error| {
                    if pending.is_some() {
                        Failure::Unsent(error)
                    } else if h2::rejected(&error) {
                        Failure::Rejected(error)
                    } else {
                        Failure::Dispatched(error)
                    }
                });
                (result, pending.map(Next::Returned))
            }
        };
        (result, Retry { unsent, replay, upgrade })
    }
}
