use std::io;

use bytes::Bytes;
#[cfg(feature = "webtransport-server")]
use bytes::BytesMut;
use quinn::{SendDatagramError, SendStream, VarInt};
#[cfg(feature = "webtransport-server")]
use quinn_proto::coding::Codec;

/// Stream types announced at the start of each WebTransport stream
#[cfg(feature = "webtransport-server")]
const WEBTRANSPORT_UNI_STREAM: VarInt = VarInt::from_u32(0x54);
#[cfg(all(feature = "webtransport-server", feature = "shared-client-id"))]
const WEBTRANSPORT_BI_STREAM: VarInt = VarInt::from_u32(0x41);

#[cfg(not(feature = "webtransport-server"))]
pub(crate) type UniRecvStream = quinn::RecvStream;
#[cfg(feature = "webtransport-server")]
pub(crate) type UniRecvStream =
    tokio_util::either::Either<quinn::RecvStream, wtransport::RecvStream>;

/// The connection used by the channels: raw QUIC, or a WebTransport session with a browser.
///
/// A WebTransport session has its QUIC connection for itself, and adds a header to each stream and datagram.
#[derive(Debug, Clone)]
pub(crate) struct NativeConnection {
    quic: quinn::Connection,
    /// Reads the incoming HTTP/3 traffic. The session ends when it is dropped.
    #[cfg(feature = "webtransport-server")]
    webtransport: Option<wtransport::Connection>,
}

impl From<quinn::Connection> for NativeConnection {
    fn from(quic: quinn::Connection) -> Self {
        Self {
            quic,
            #[cfg(feature = "webtransport-server")]
            webtransport: None,
        }
    }
}

#[cfg(feature = "webtransport-server")]
impl From<wtransport::Connection> for NativeConnection {
    fn from(webtransport: wtransport::Connection) -> Self {
        Self {
            quic: webtransport.quic_connection().clone(),
            webtransport: Some(webtransport),
        }
    }
}

impl NativeConnection {
    #[cfg(feature = "server")]
    pub(crate) fn quic(&self) -> &quinn::Connection {
        &self.quic
    }

    pub(crate) fn remote_address(&self) -> std::net::SocketAddr {
        self.quic.remote_address()
    }

    pub(crate) fn close(&self, error_code: VarInt, reason: &[u8]) {
        self.quic.close(error_code, reason);
    }

    pub(crate) async fn open_uni(&self) -> io::Result<SendStream> {
        let stream = self.quic.open_uni().await?;
        #[cfg(feature = "webtransport-server")]
        let stream = self
            .with_stream_header(stream, WEBTRANSPORT_UNI_STREAM)
            .await?;
        Ok(stream)
    }

    #[cfg(all(feature = "server", feature = "shared-client-id"))]
    pub(crate) async fn open_bi(&self) -> io::Result<(SendStream, quinn::RecvStream)> {
        let (send, recv) = self.quic.open_bi().await?;
        #[cfg(feature = "webtransport-server")]
        let send = self
            .with_stream_header(send, WEBTRANSPORT_BI_STREAM)
            .await?;
        Ok((send, recv))
    }

    pub(crate) async fn accept_uni(&self) -> io::Result<UniRecvStream> {
        #[cfg(feature = "webtransport-server")]
        {
            use tokio_util::either::Either;
            match &self.webtransport {
                Some(session) => session
                    .accept_uni()
                    .await
                    .map(Either::Right)
                    .map_err(io::Error::other),
                None => Ok(Either::Left(self.quic.accept_uni().await?)),
            }
        }
        #[cfg(not(feature = "webtransport-server"))]
        Ok(self.quic.accept_uni().await?)
    }

    pub(crate) async fn read_datagram(&self) -> io::Result<Bytes> {
        #[cfg(feature = "webtransport-server")]
        if let Some(session) = &self.webtransport {
            return session
                .receive_datagram()
                .await
                .map(|datagram| datagram.payload())
                .map_err(io::Error::other);
        }
        Ok(self.quic.read_datagram().await?)
    }

    pub(crate) fn send_datagram(&self, datagram: Bytes) -> Result<(), SendDatagramError> {
        #[cfg(feature = "webtransport-server")]
        if let Some(header) = self.datagram_header() {
            let mut framed = BytesMut::with_capacity(header.len() + datagram.len());
            framed.extend_from_slice(&header);
            framed.extend_from_slice(&datagram);
            return self.quic.send_datagram(framed.freeze());
        }
        self.quic.send_datagram(datagram)
    }

    /// See [`quinn::Connection::max_datagram_size`], without the WebTransport header.
    #[cfg(feature = "server")]
    pub(crate) fn max_datagram_size(&self) -> Option<usize> {
        let size = self.quic.max_datagram_size()?;
        #[cfg(feature = "webtransport-server")]
        if let Some(header) = self.datagram_header() {
            return Some(size.saturating_sub(header.len()));
        }
        Some(size)
    }

    /// Announces a stream of the WebTransport session. Does nothing on raw QUIC.
    #[cfg(feature = "webtransport-server")]
    async fn with_stream_header(
        &self,
        mut stream: SendStream,
        stream_type: VarInt,
    ) -> io::Result<SendStream> {
        let Some(session) = &self.webtransport else {
            return Ok(stream);
        };
        let mut header = BytesMut::new();
        stream_type.encode(&mut header);
        encode_varint(session.session_id().into_u64(), &mut header);
        stream.write_all(&header).await?;
        Ok(stream)
    }

    /// HTTP/3 datagrams start with a quarter of the id of the stream which opened the session.
    #[cfg(feature = "webtransport-server")]
    fn datagram_header(&self) -> Option<BytesMut> {
        self.webtransport.as_ref().map(|session| {
            let mut header = BytesMut::new();
            encode_varint(session.session_id().into_u64() / 4, &mut header);
            header
        })
    }
}

#[cfg(feature = "webtransport-server")]
fn encode_varint(value: u64, buffer: &mut BytesMut) {
    VarInt::from_u64(value)
        .expect("a QUIC stream id fits in a varint")
        .encode(buffer);
}
