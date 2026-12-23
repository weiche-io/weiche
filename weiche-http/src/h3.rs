//! HTTP/3 message validation and stream cancellation.
mod fields;
mod transport;
mod upload;
use super::{
    Event, RequestBody, ResponseBody, Service, Trace,
    wire::{continue_response, strip_hop_headers},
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
use stellio::time::timeout;
use transport::Transport;
pub(crate) use upload::Upload;

/// established HTTP/3 control streams and their underlying QUIC connection.
pub struct Session {
    /// accepts request streams and sends GOAWAY during drain.
    http: h3::server::Connection<Transport, Bytes>,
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
            .build(Transport::new(transport.clone()))
            .await?;
        Ok(Self { http, transport })
    }

    /// serve independent requests until shutdown, then drain them under one deadline.
    pub async fn serve(
        mut self,
        service: &impl Service,
        trace: Trace,
        mut stopping: impl Future<Output = ()> + Unpin,
        drain_timeout: Duration,
    ) {
        let mut requests = FuturesUnordered::new();
        loop {
            tokio::select! {
                biased;
                _ = &mut stopping => break,
                Some(()) = requests.next(), if !requests.is_empty() => {},
                result = transport::accept(&mut self.http) => match result {
                    Ok(Some((resolver, cancelled))) => {
                        let peer = self.transport.remote_address();
                        requests.push(request(resolver, service, peer, &trace, cancelled).unwrap_or_else(move |error| {
                            tracing::debug!(%peer, %error, "http/3 stream ended");
                        }));
                    }
                    Ok(None) => return,
                    Err(error) => {
                        tracing::debug!(%error, "http/3 connection ended");
                        return;
                    }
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
    resolver: RequestResolver<Transport, Bytes>,
    service: &impl Service,
    peer: SocketAddr,
    trace: &Trace,
    cancelled: impl Future<Output = ()>,
) -> anyhow::Result<()> {
    // the request owns cancellation through header decoding, routing and delivery.
    tokio::select! {
        biased;
        _ = cancelled => Ok(()),
        result = exchange(resolver, service, peer, trace) => result,
    }
}

/// finish informational headers before sending the final response.
async fn exchange(
    resolver: RequestResolver<Transport, Bytes>,
    service: &impl Service,
    peer: SocketAddr,
    trace: &Trace,
) -> anyhow::Result<()> {
    let (req, stream) = resolver.resolve_request().await?;
    trace.record(Event::Request, 0);

    let (mut send, recv) = stream.split();
    let (upload, malformed) = match Upload::new(recv, req.headers(), trace.clone()) {
        Ok(upload) => upload,
        Err(code) => {
            service.invalid_request(peer, &req);
            send.stop_stream(code);
            return Ok(());
        }
    };

    let req = req.map(|()| RequestBody::http3(upload));
    let exchange = async {
        let interim = continue_response(&req);
        let reply = 'routing: {
            let mut route = std::pin::pin!(super::server::route(service, peer, req));
            // skip 100 for an immediate final response. once a write starts
            // it must finish before the final headers, even if routing wins.
            let Some(response) = interim else { break 'routing route.await };
            if let Some(reply) = route.as_mut().now_or_never() {
                break 'routing reply;
            }
            let mut write = std::pin::pin!(send.send_response(response));
            tokio::select! {
                biased;
                sent = &mut write => {
                    sent?;
                    route.await
                }
                mut reply = &mut route => {
                    // a blocked QUIC write must not suspend admission or its timer.
                    if let Ok((exchange, _)) = &mut reply {
                        exchange.interim(write).await??;
                    }
                    reply
                }
            }
        };
        let (reply, complete) = match reply {
            Ok(reply) => reply,
            Err(error) => {
                send.stop_stream(match error.kind() {
                    io::ErrorKind::InvalidData => Code::H3_MESSAGE_ERROR,
                    _ => Code::H3_INTERNAL_ERROR,
                });
                return Ok(());
            }
        };
        reply
            .deliver(complete, async |response| respond(&mut send, response, trace).await)
            .await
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
    trace: &Trace,
) -> anyhow::Result<()> {
    let (parts, mut body) = response.into_parts();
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
