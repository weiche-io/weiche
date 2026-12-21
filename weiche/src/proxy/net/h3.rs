//! adapt HTTP/3 request streams to the worker's shared HTTP service.
mod fields;
mod upload;

use super::super::super::{
    log,
    traffic::{Event, Flow, Protocol},
};
use super::super::{
    super::ir::Binding,
    http::{
        ProxyService, RequestBody, ResponseBody,
        access::Access,
        wire::{continue_response, strip_hop_headers},
    },
};
use bytes::Bytes;
use futures::{FutureExt, StreamExt, TryFutureExt, stream::FuturesUnordered};
use h3::{
    error::{Code, ConnectionError},
    server::{RequestResolver, RequestStream},
};
use http::Response;
use http_body_util::BodyExt;
use quinn::Connection;
use std::{io, net::SocketAddr, time::Duration};
use stellio::time::{timeout, timeout_at};
pub use upload::Upload;

/// established HTTP/3 control streams and their underlying QUIC connection.
pub struct Session {
    /// accepts request streams and sends GOAWAY during drain.
    http: h3::server::Connection<h3_quinn::Connection, Bytes>,
    /// supplies the current peer address and waits for outstanding sends at shutdown.
    transport: Connection,
}

impl Session {
    /// open HTTP/3 control streams on a negotiated QUIC connection.
    pub async fn new(
        transport: Connection,
        max_field_section_size: usize,
    ) -> Result<Self, ConnectionError> {
        let http = h3::server::builder()
            .max_field_section_size(max_field_section_size as u64)
            .build(h3_quinn::Connection::new(transport.clone()))
            .await?;
        Ok(Self { http, transport })
    }

    /// serve independent requests until shutdown, then drain them under one deadline.
    pub async fn serve(
        mut self,
        service: &ProxyService,
        binding: &Binding,
        tls_listener: &str,
        mut stopping: impl Future<Output = ()> + Unpin,
        drain_timeout: Duration,
    ) {
        let trace = Flow::open(Protocol::H3);
        let mut requests = FuturesUnordered::new();
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => break,
                Some(()) = requests.next(), if !requests.is_empty() => {},
                result = self.http.accept() => match result {
                    Ok(Some(resolver)) => {
                        let peer = self.transport.remote_address();
                        requests.push(request(resolver, service, binding, tls_listener, peer, &trace).unwrap_or_else(move |error| {
                            log!(debug, "http/3 stream ended", peer = peer.to_string(), error = error.to_string());
                        }));
                    }
                    Ok(None) => return,
                    Err(error) => { log!(debug, "http/3 connection ended", error = error.to_string()); return; }
                }
            }
        }
        let _ = timeout(drain_timeout, async {
            self.http.shutdown(0).await?;
            while requests.next().await.is_some() {}
            // a finished send stream can still have unacknowledged data on the wire.
            self.transport.closed().await;
            Ok::<_, ConnectionError>(())
        })
        .await;
    }
}

/// resolve one request and forward its upload and response independently.
async fn request(
    resolver: RequestResolver<h3_quinn::Connection, Bytes>,
    service: &ProxyService,
    binding: &Binding,
    tls_listener: &str,
    peer: SocketAddr,
    trace: &Flow,
) -> anyhow::Result<()> {
    let (req, stream) = resolver.resolve_request().await?;
    trace.record(Event::Request, 0);
    let mut access = Access::start(peer, &req);
    let (mut send, recv) = stream.split();
    let (upload, malformed) = match Upload::new(recv, req.headers(), trace.clone()) {
        Ok(upload) => upload,
        Err(code) => {
            send.stop_stream(code);
            return Ok(());
        }
    };
    let metric = service.measure(req.version());
    let req = req.map(|()| RequestBody::http3(upload));
    let exchange = async {
        let interim = continue_response(&req);
        let reply = {
            let mut route = std::pin::pin!(service.call(
                binding,
                Some(tls_listener),
                peer,
                req,
                access.as_mut()
            ));
            // skip 100 for an immediate final response. once a write starts
            // it must finish before the final headers, even if routing wins.
            if let Some(reply) = route.as_mut().now_or_never() {
                reply
            } else if let Some(response) = interim {
                let mut write = std::pin::pin!(send.send_response(response));
                tokio::select! {
                    biased;
                    sent = &mut write => {
                        sent?;
                        route.await
                    }
                    reply = &mut route => {
                        // a blocked QUIC write must not suspend admission or its timer.
                        let reply = reply?;
                        match reply.deadline {
                            Some(end) => timeout_at(end, write).await?,
                            None => write.await,
                        }?;
                        Ok(reply)
                    }
                }
            } else {
                route.await
            }
        };
        let reply = match reply {
            Ok(reply) => reply,
            Err(error) => {
                send.stop_stream(match error.kind() {
                    io::ErrorKind::InvalidData => Code::H3_MESSAGE_ERROR,
                    _ => Code::H3_INTERNAL_ERROR,
                });
                return Ok(());
            }
        };
        let status = reply.response.status();
        if let Some(access) = access {
            access.responded(status);
        }
        let write = respond(&mut send, reply.response, trace);
        match reply.deadline {
            Some(end) => timeout_at(end, write).await?,
            None => write.await,
        }?;
        metric.finish(status);
        Ok(())
    };
    let result = tokio::select! {
        biased;
        Ok(()) = malformed => {
            send.stop_stream(Code::H3_MESSAGE_ERROR);
            return Ok(());
        }
        result = exchange => result,
    };
    if result.is_err() {
        send.stop_stream(Code::H3_INTERNAL_ERROR);
    }
    result
}

/// flush the headers, data and optional trailers while respecting peer flow control.
async fn respond<S: h3::quic::SendStream<Bytes>>(
    send: &mut RequestStream<S, Bytes>,
    response: Response<ResponseBody>,
    trace: &Flow,
) -> anyhow::Result<()> {
    let (mut parts, mut body) = response.into_parts();
    strip_hop_headers(&mut parts.headers);
    send.send_response(Response::from_parts(parts, ())).await?;
    trace.record(Event::Response, 0);
    while let Some(frame) = body.frame().await {
        match frame?.into_data() {
            Ok(data) if !data.is_empty() => {
                let n = data.len();
                send.send_data(data).await?;
                trace.record(Event::Down, n);
            }
            Err(frame) => {
                let Ok(mut trailers) = frame.into_trailers() else { continue };
                strip_hop_headers(&mut trailers);
                send.send_trailers(trailers).await?;
                break;
            }
            _ => {}
        }
    }
    send.finish().await?;
    Ok(())
}
