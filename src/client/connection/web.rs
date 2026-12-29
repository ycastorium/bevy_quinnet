//! The browser owns QUIC and TLS. Keep JS handles in a local future, never in Bevy resources.
use bytes::{Buf, BufMut, BytesMut};
use futures::{stream::FuturesUnordered, StreamExt};
use tokio_util::codec::{Decoder, Encoder};
pub use url::Url as ClientAddrConfiguration;
use web_transport_wasm::{ClientBuilder, RecvStream, SendStream, Session};

use super::{
    signal_connection_failure, AsyncConnectionConfig, CertificateVerificationMode,
    ChannelAsyncMsgSend, ChannelSyncMessage, ChannelSyncMsgRecv, ClientAsyncMessage,
    ClientAsyncMsgSend, CloseRecv, PayloadSend, QuinnetConnectionError,
};
use crate::shared::channels::{
    reliable::codec::{QuinnetProtocolCodecDecoder, QuinnetProtocolCodecEncoder},
    ChannelAsyncMessage, ChannelConfig, CloseReason, MAX_CHANNEL_COUNT,
};

pub(crate) async fn async_connection_task(
    config: AsyncConnectionConfig,
    events: ClientAsyncMsgSend,
    incoming: PayloadSend,
    channels: ChannelSyncMsgRecv,
    channel_events: ChannelAsyncMsgSend,
    mut close: CloseRecv,
) {
    let session = tokio::select! {
        _ = close.recv() => return,
        result = connect(&config) => match result {
            Ok(session) => session,
            Err(err) => return signal_connection_failure(config.local_id, &events, err).await,
        }
    };
    #[cfg(feature = "shared-client-id")]
    let id = tokio::select! {
        _ = close.recv() => return session.close(0, "Disconnected"),
        result = receive_client_id(&session) => match result {
            Ok(id) => Some(id),
            Err(err) => {
                session.close(1, "Client ID handshake failed");
                return signal_connection_failure(config.local_id, &events, err).await;
            }
        }
    };
    #[cfg(not(feature = "shared-client-id"))]
    let id = None;
    let connected = ClientAsyncMessage::Connected(session.max_datagram_size(), id);
    if events.send(connected).await.is_err() {
        return session.close(0, "Disconnected");
    }
    tokio::select! {
        _ = session.closed() => (),
        result = transfer(&session, channels, incoming, config.recv_max_frame_size, close) => {
            if let Err(err) = result {
                bevy::log::error!("WebTransport: {err}");
                session.close(1, "Channel error");
                let _ = channel_events.send(ChannelAsyncMessage::LostConnection).await;
                return;
            } else {
                session.close(0, "Disconnected");
            }
        }
    }
    let _ = events.send(ClientAsyncMessage::ConnectionClosed).await;
}

async fn connect(config: &AsyncConnectionConfig) -> Result<Session, QuinnetConnectionError> {
    let builder = ClientBuilder::new().with_unreliable(true);
    let client = match &config.cert_mode {
        CertificateVerificationMode::SignedByCertificateAuthority => builder.with_system_roots(),
        CertificateVerificationMode::ServerCertificateHashes(hashes) => {
            if hashes.is_empty() {
                return Err(QuinnetConnectionError::InvalidConfiguration(
                    "Missing certificate hash".into(),
                ));
            }
            builder
                .with_server_certificate_hashes(hashes.iter().map(|hash| hash.to_vec()).collect())
        }
    };
    client
        .connect(config.endpoint_config.clone())
        .await
        .map_err(|err| QuinnetConnectionError::WebTransport(err.to_string()))
}

#[cfg(feature = "shared-client-id")]
async fn receive_client_id(session: &Session) -> Result<u64, QuinnetConnectionError> {
    use QuinnetConnectionError::{ClientIdNotReceived, InvalidClientId};
    let (_send, mut recv) = session.accept_bi().await.map_err(|_| ClientIdNotReceived)?;
    let mut frame = [0; 4 + crate::shared::CLIENT_ID_LEN];
    let mut remaining = frame.as_mut_slice();
    while !remaining.is_empty() {
        let chunk = recv
            .read(remaining.len())
            .await
            .map_err(|_| ClientIdNotReceived)?
            .ok_or(InvalidClientId)?;
        remaining.put_slice(&chunk);
    }
    let mut frame = frame.as_slice();
    if frame.get_u32() as usize != crate::shared::CLIENT_ID_LEN {
        return Err(InvalidClientId);
    }
    Ok(frame.get_u64())
}

type ChannelResult = Result<(), Box<dyn std::error::Error>>;

/// Runs the channels until the app disconnects, then waits for them to send what is left in their queues.
async fn transfer(
    session: &Session,
    mut channels: ChannelSyncMsgRecv,
    incoming: PayloadSend,
    max: usize,
    mut close: CloseRecv,
) -> ChannelResult {
    let mut writes = FuturesUnordered::new();
    let mut reads = FuturesUnordered::new();
    loop {
        tokio::select! {
            _ = close.recv() => break,
            request = channels.recv() => match request {
                Some(request) => {
                    writes.push(send_channel(session.clone(), request, close.resubscribe()))
                }
                None => break,
            },
            Some(result) = writes.next() => result?,
            stream = session.accept_uni(), if reads.len() < MAX_CHANNEL_COUNT => {
                reads.push(read_stream(stream?, &incoming, max));
            }
            Some(result) = reads.next() => result?,
            datagram = session.recv_datagram() => {
                let mut data = datagram?;
                if !data.is_empty() {
                    // Datagrams are lossy. Never stall the reliable streams on a full queue.
                    let _ = incoming.try_send((data.get_u8(), data));
                }
            }
        }
    }
    while let Some(result) = writes.next().await {
        result?;
    }
    Ok(())
}

async fn read_stream(mut stream: RecvStream, incoming: &PayloadSend, max: usize) -> ChannelResult {
    let mut decoder = QuinnetProtocolCodecDecoder::new(max);
    let mut buffer = BytesMut::new();
    while let Some(chunk) = stream.read(64 * 1024).await? {
        buffer.extend_from_slice(&chunk);
        while let Some(mut frame) = decoder.decode(&mut buffer)? {
            incoming.send((frame.get_u8(), frame.freeze())).await?;
        }
    }
    if !buffer.is_empty() {
        return Err("Truncated reliable frame".into());
    }
    Ok(())
}

/// Sends the payloads of a channel until it is closed, then the ones left in its queue.
async fn send_channel(
    session: Session,
    request: ChannelSyncMessage,
    mut close: CloseRecv,
) -> ChannelResult {
    let ChannelSyncMessage::CreateChannel {
        id,
        config,
        mut bytes_to_channel_recv,
        mut channel_close_recv,
        known_datagram_limit,
    } = request;
    // Carries every payload of an ordered channel, and the payloads of an unordered channel that can't get a stream of their own.
    let mut shared = match config {
        ChannelConfig::Unreliable => None,
        _ => Some(session.open_uni().await?),
    };
    let mut in_flight = FuturesUnordered::new();
    let mut frame = BytesMut::new();
    let mut closing = false;
    loop {
        let payload = if closing {
            match bytes_to_channel_recv.try_recv() {
                Ok(payload) => payload,
                Err(_) => break,
            }
        } else {
            tokio::select! {
                reason = close.recv() => {
                    // Nobody is left to read what the queue holds
                    if matches!(reason, Ok(CloseReason::PeerClosed)) {
                        return Ok(());
                    }
                    closing = true;
                    continue;
                }
                _ = channel_close_recv.recv() => {
                    closing = true;
                    continue;
                }
                Some(()) = in_flight.next() => continue,
                payload = bytes_to_channel_recv.recv() => match payload {
                    Some(payload) => payload,
                    None => break,
                }
            }
        };
        frame.clear();
        match config {
            ChannelConfig::Unreliable => {
                let limit = session.max_datagram_size();
                known_datagram_limit.store(
                    limit.saturating_sub(1),
                    std::sync::atomic::Ordering::Relaxed,
                );
                if payload.len() >= limit {
                    continue;
                }
                frame.put_u8(id);
                frame.extend_from_slice(&payload);
                session.send_datagram(frame.split().freeze()).await?;
            }
            ChannelConfig::OrderedReliable { max_frame_size }
            | ChannelConfig::UnorderedReliable { max_frame_size } => {
                QuinnetProtocolCodecEncoder::new(id, max_frame_size).encode(payload, &mut frame)?;
                // An unordered payload gets its own stream, so that a lost packet only delays this payload.
                // Browsers refuse a stream over the server's limit instead of waiting for it. These payloads use the shared stream.
                let mut own = match config {
                    ChannelConfig::UnorderedReliable { .. } => session.open_uni().await.ok(),
                    _ => None,
                };
                let stream = own
                    .as_mut()
                    .or(shared.as_mut())
                    .ok_or("Reliable channel without a stream")?;
                stream.write(&frame).await?;
                in_flight.extend(own.map(delivered));
            }
        }
    }
    in_flight.extend(shared.map(delivered));
    while in_flight.next().await.is_some() {}
    Ok(())
}

/// Ends a stream and waits until the browser reports it closed. Closing the session before that can cut what was written.
async fn delivered(mut stream: SendStream) {
    let _ = stream.finish();
    let _ = stream.closed().await;
}
