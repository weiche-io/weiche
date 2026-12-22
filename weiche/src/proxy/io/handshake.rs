//! keep the ClientHello and any trailing records on the socket used for the handshake.
use super::super::super::traffic::{Flow, Protocol};
use super::{
    tls::{TlsIo, tls_error},
    transport::{self, Input, Output},
};
use rustls::{
    ClientConfig, ClientConnection, Error, ServerConfig,
    pki_types::ServerName,
    server::{Accepted, AcceptedAlert, Acceptor, ClientHello},
};
use std::{future::poll_fn, io, sync::Arc};
use stellio::net::TcpStream;

/// send a rustls alert before reporting the original handshake failure.
async fn reject(
    output: &mut Output,
    (error, mut alert): (Error, AcceptedAlert),
) -> io::Error {
    let _ = poll_fn(|cx| output.poll_send(cx, false, |buf| alert.write_all(buf))).await;
    tls_error(error)
}

/// parsed ClientHello retained until SNI selects a listener certificate.
pub struct AcceptedTls {
    /// parsed client hello awaiting its server configuration.
    accepted: Accepted,
    /// unread records from the first flight.
    input: Input,
    /// send the handshake or a rejection alert.
    output: Output,
}

impl AcceptedTls {
    /// read a ClientHello over io_uring before choosing a server configuration.
    pub async fn accept(stream: TcpStream) -> io::Result<Self> {
        let (mut input, mut output) =
            transport::split(stream, Flow::open(Protocol::Https));
        let mut acceptor = Acceptor::default();
        loop {
            poll_fn(|cx| input.poll_input(cx)).await?;
            if acceptor.read_tls(&mut input.records)? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            match acceptor.accept() {
                Ok(Some(accepted)) => return Ok(Self { accepted, input, output }),
                Ok(None) => {}
                Err(error) => return Err(reject(&mut output, error).await),
            }
        }
    }

    /// inspect offered SNI and ALPN parameters from the ClientHello.
    pub fn client_hello(&self) -> ClientHello<'_> {
        self.accepted.client_hello()
    }

    /// complete the TLS handshake with the selected listener configuration.
    pub async fn into_stream(mut self, config: Arc<ServerConfig>) -> io::Result<TlsIo> {
        let conn = match self.accepted.into_connection(config) {
            Ok(conn) => conn,
            Err(error) => return Err(reject(&mut self.output, error).await),
        };
        TlsIo::handshake(self.input, self.output, conn.into()).await
    }
}

impl TlsIo {
    /// complete a client TLS handshake for one upstream backend connection.
    pub async fn connect(
        stream: TcpStream,
        name: ServerName<'static>,
        config: Arc<ClientConfig>,
    ) -> io::Result<Self> {
        let (input, output) = transport::split(stream, Flow::default());
        let conn = ClientConnection::new(config, name).map_err(tls_error)?;
        Self::handshake(input, output, conn.into()).await
    }
}
