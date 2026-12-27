//! drive an HTTP/1 request and response concurrently on one connection.
use super::{
    super::wire::decoded, Incoming, Input, Socket, WriteFailure, Writer, normalize_length,
};
use bytes::{Buf, Bytes, BytesMut};
use futures::{FutureExt, future::LocalBoxFuture};
use http::{Method, Request, Response, Version};
use http_body::Body;
use http_kit_h1::proto::{self, RequestTarget};
use std::{
    cell::RefCell,
    future::poll_fn,
    io::{self, IoSlice},
    pin::pin,
    rc::Rc,
};
use stellio::net::BufResult;

/// the response lease owns the writer. delivery borrows it for one poll at a time.
pub type Upload = RefCell<LocalBoxFuture<'static, ()>>;

/// an early response can still depend on the rest of the request body.
pub struct Reply {
    pub response: Response<Incoming>,
    pub keep_alive: bool,
    pub upload: Option<Rc<Upload>>,
}

impl Socket {
    /// retry a stale connection only after a failed first send.
    pub(crate) async fn send<B>(
        &mut self,
        pending: &mut Option<Request<B>>,
    ) -> anyhow::Result<Reply>
    where
        B: Body<Data = Bytes> + Unpin + 'static,
        B::Error: Into<anyhow::Error>,
    {
        let (head, body) = pending.take().expect("pending upload").into_parts();
        let mut buf = BytesMut::new();
        let plan = proto::encode_request_head(
            &head,
            RequestTarget::Origin,
            body.size_hint().exact(),
            &mut buf,
        )?;
        let method = head.method.clone();
        // only the first send can prove that a stale connection accepted no bytes.
        let bytes = buf.freeze();
        let BufResult(result, mut bytes) = match &self.writer.io {
            Writer::Plain(writer, _) => writer.send(bytes).await,
            Writer::Tls(tls) => {
                let result = poll_fn(|cx| {
                    tls.borrow_mut().write_plaintext(cx, &[IoSlice::new(&bytes)])
                })
                .await;
                BufResult(result, bytes)
            }
        };
        let n = match result {
            Ok(n) if n > 0 => n,
            unsent => {
                *pending = Some(Request::from_parts(head, body));
                return Err(unsent
                    .err()
                    .unwrap_or_else(|| io::ErrorKind::WriteZero.into())
                    .into());
            }
        };
        bytes.advance(n);
        if !bytes.is_empty() || matches!(&self.writer.io, Writer::Tls(_)) {
            // rustls may have accepted the entire head into its record queue.
            self.writer.write_bytes(bytes).await?;
        }

        if body.is_end_stream() {
            // even an empty chunked message needs its terminating chunk.
            self.writer.write_body(plan.encoder, body).await?;
            return self.response(&method, plan.keep_alive).await;
        }
        let mut receive = pin!(self.response(&method, plan.keep_alive));
        let writer = self.writer.clone();
        let mut send =
            Box::pin(async move { writer.write_body(plan.encoder, body).await });
        let (mut reply, mut pending) = tokio::select! {
            biased;
            reply = &mut receive => (reply?, Some(send)),
            result = &mut send => match result {
                Ok(()) => return receive.await,
                // a backend declining a large upload may close while the
                // response is still waiting in the socket receive queue.
                Err(error) if error.is::<WriteFailure>() => (receive.await?, None),
                Err(error) => return Err(error),
            }
        };

        // a switch cannot overtake the request body (RFC 9110 §7.8).
        let status = reply.response.status();
        anyhow::ensure!(!status.is_informational(), "upgrade during upload");
        // both completions can arrive in one turn. only a successful final
        // write permits reuse, and an early reply must never wait for it.
        if reply.keep_alive
            && self.writer.finishing.get()
            && let Some(result) = pending.as_mut().and_then(FutureExt::now_or_never)
        {
            reply.keep_alive = result.is_ok();
            return Ok(reply);
        }
        // a closing error response asks us to stop sending (RFC 9112 §9.5).
        let rejected =
            !reply.keep_alive && (status.is_client_error() || status.is_server_error());
        reply.keep_alive = false;
        if !rejected
            && !reply.response.body().is_end_stream()
            && let Some(send) = pending
        {
            let writer = self.writer.clone();
            let upload: LocalBoxFuture<'static, ()> = Box::pin(async move {
                if send.await.is_err() {
                    let _ = writer.io.shutdown().await;
                }
            });
            reply.upload = Some(Rc::new(RefCell::new(upload)));
        }
        Ok(reply)
    }

    /// parse through informational responses, preserving 101 for tunnel negotiation.
    async fn response(&self, method: &Method, persist: bool) -> anyhow::Result<Reply> {
        loop {
            let parsed = {
                let Input { buf, limits, .. } = &mut *self.input.borrow_mut();
                proto::parse_response_head(buf, limits, method)?
            };
            let Some(mut head) = parsed else {
                if self.more().await? == 0 {
                    return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
                }
                continue;
            };
            if head.is_interim() {
                continue;
            }
            anyhow::ensure!(
                decoded(&head.parts.headers),
                "unsupported backend transfer coding"
            );
            normalize_length(&mut head.parts.headers);
            // HTTP/1.0 cannot accept a later chunked upload.
            let keep_alive =
                persist && head.keep_alive && head.parts.version == Version::HTTP_11;
            let response = Response::from_parts(head.parts, self.incoming(head.body));
            return Ok(Reply { response, keep_alive, upload: None });
        }
    }
}
