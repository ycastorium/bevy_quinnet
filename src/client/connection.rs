#[cfg_attr(not(target_arch = "wasm32"), path = "connection/native.rs")]
#[cfg_attr(target_arch = "wasm32", path = "connection/web.rs")]
mod platform;

pub(crate) use platform::async_connection_task;
pub use platform::ClientAddrConfiguration;

use bevy::log::error;
use bytes::Bytes;
use tokio::sync::{
    broadcast,
    mpsc::{self, error::TryRecvError},
};
#[cfg(not(target_arch = "wasm32"))]
use {quinn::TransportConfig, quinn_proto::ConnectionStats, std::sync::Arc, tokio::runtime};

#[cfg(all(feature = "shared-client-id", not(target_arch = "wasm32")))]
mod client_id;

#[cfg(feature = "bincode-messages")]
/// Module for the client's bincode serde helpers feature
pub mod messages;

use crate::shared::{
    channels::{
        ChannelAsyncMessage, ChannelConfig, ChannelId, ChannelSyncMessage, CloseReason, CloseRecv,
        CloseSend, SendChannelsConfiguration,
    },
    error::{AsyncChannelError, ChannelCloseError, ChannelCreationError},
    peer_connection::{
        ChannelAsyncMsgRecv, ChannelAsyncMsgSend, ChannelSyncMsgRecv, ChannelSyncMsgSend,
        ChannelsIdsPool, DatagramLimit, PayloadRecv, PayloadSend, PeerConnection,
    },
    ClientId, InternalConnectionRef, DEFAULT_INTERNAL_MESSAGES_CHANNEL_SIZE,
    DEFAULT_KILL_MESSAGE_QUEUE_SIZE, DEFAULT_MESSAGE_QUEUE_SIZE,
    DEFAULT_QCHANNEL_MESSAGES_CHANNEL_SIZE,
};

use super::{
    certificate::CertificateVerificationMode,
    error::{ClientPayloadSendError, ClientSendError},
    ClientAsyncMessage, ClientConnectionCloseError, QuinnetConnectionError,
};

/// Alias type for a local id of a connection
pub type ConnectionLocalId = u64;

/// Connection event raised when the client just connected to the server. Raised in the CoreStage::PreUpdate stage.
#[derive(bevy::ecs::message::Message, Debug, Copy, Clone)]
pub struct ConnectionEvent {
    /// Local id of the connection
    pub id: ConnectionLocalId,
    /// If present, id of the client on the server.
    ///
    /// Only available when the `shared-client-id` feature is enabled.
    pub client_id: Option<ClientId>,
}

/// Connection event raised when the client failed to connect to the server. Raised in the CoreStage::PreUpdate stage.
#[derive(bevy::ecs::message::Message, Debug, Clone)]
pub struct ConnectionFailedEvent {
    /// Local id of the connection which failed to connect
    pub id: ConnectionLocalId,
    /// Error raised during the connection
    pub err: QuinnetConnectionError,
}

/// ConnectionLost event raised when the client is considered disconnected from the server. Raised in the CoreStage::PreUpdate stage.
#[derive(bevy::ecs::message::Message, Debug, Copy, Clone)]
pub struct ConnectionLostEvent {
    /// Local id of the connection
    pub id: ConnectionLocalId,
}

/// Current state of a client connection
#[derive(Debug, PartialEq, Eq, Copy, Clone)]
pub enum ConnectionState {
    /// The connection is currently attempting to connect to the specified server
    Connecting,
    /// The connection is currently connected to the specified server
    Connected,
    /// The connection is currently disconnected from the specified server.
    ///
    /// It may have never been connected if the connection failed.
    Disconnected,
}
impl From<&InternalConnectionState> for ConnectionState {
    fn from(internal_conn: &InternalConnectionState) -> Self {
        match internal_conn {
            InternalConnectionState::Connecting => ConnectionState::Connecting,
            InternalConnectionState::Connected(_, _) => ConnectionState::Connected,
            InternalConnectionState::Disconnected => ConnectionState::Disconnected,
        }
    }
}

/// Current state of a client connection
#[derive(Debug)]
pub(crate) enum InternalConnectionState {
    Connecting,
    Connected(InternalConnectionRef, Option<ClientId>),
    Disconnected,
}

pub(crate) type ClientAsyncMsgSend = mpsc::Sender<ClientAsyncMessage>;
pub(crate) type ClientAsyncMsgRecv = mpsc::Receiver<ClientAsyncMessage>;

pub(crate) struct AsyncConnectionConfig {
    pub local_id: ConnectionLocalId,
    pub endpoint_config: ClientAddrConfiguration,
    pub cert_mode: CertificateVerificationMode,
    pub recv_max_frame_size: usize,
    #[cfg(not(target_arch = "wasm32"))]
    pub transport_cfg: Arc<TransportConfig>,
}

pub(crate) fn create_client_connection_async_channels() -> (
    PayloadSend,
    PayloadRecv,
    ClientAsyncMsgSend,
    ClientAsyncMsgRecv,
    ChannelAsyncMsgSend,
    ChannelAsyncMsgRecv,
    ChannelSyncMsgSend,
    ChannelSyncMsgRecv,
    CloseSend,
    CloseRecv,
) {
    let (bytes_from_server_send, bytes_from_server_recv) =
        mpsc::channel::<(ChannelId, Bytes)>(DEFAULT_MESSAGE_QUEUE_SIZE);
    let (to_sync_client_send, to_sync_client_recv) =
        mpsc::channel::<ClientAsyncMessage>(DEFAULT_INTERNAL_MESSAGES_CHANNEL_SIZE);
    let (from_channels_send, from_channels_recv) =
        mpsc::channel::<ChannelAsyncMessage>(DEFAULT_INTERNAL_MESSAGES_CHANNEL_SIZE);
    let (to_channels_send, to_channels_recv) =
        mpsc::channel::<ChannelSyncMessage>(DEFAULT_QCHANNEL_MESSAGES_CHANNEL_SIZE);
    let (close_send, close_recv) = broadcast::channel(DEFAULT_KILL_MESSAGE_QUEUE_SIZE);
    (
        bytes_from_server_send,
        bytes_from_server_recv,
        to_sync_client_send,
        to_sync_client_recv,
        from_channels_send,
        from_channels_recv,
        to_channels_send,
        to_channels_recv,
        close_send,
        close_recv,
    )
}

/// A connection to a server from the client's perspective.
pub type ClientSideConnection = PeerConnection<ClientConnection>;

/// Specific data for a client-side connection
pub struct ClientConnection {
    /// Non-networked identifier
    local_id: ConnectionLocalId,
    /// Handle to the async runtime
    #[cfg(not(target_arch = "wasm32"))]
    runtime: runtime::Handle,
    // Configuration
    addr_config: ClientAddrConfiguration,
    cert_mode: CertificateVerificationMode,
    channels_config: SendChannelsConfiguration,
    #[cfg(not(target_arch = "wasm32"))]
    transport_cfg: Arc<TransportConfig>,

    state: InternalConnectionState,
    send_channel_ids: ChannelsIdsPool,
    from_async_client_recv: mpsc::Receiver<ClientAsyncMessage>,
}
impl ClientConnection {
    pub(crate) fn new(
        local_id: ConnectionLocalId,
        #[cfg(not(target_arch = "wasm32"))] runtime: runtime::Handle,
        client_config: ClientAddrConfiguration,
        cert_mode: CertificateVerificationMode,
        channels_config: SendChannelsConfiguration,
        #[cfg(not(target_arch = "wasm32"))] transport_cfg: Arc<TransportConfig>,
        from_async_client_recv: mpsc::Receiver<ClientAsyncMessage>,
    ) -> Self {
        Self {
            local_id,
            #[cfg(not(target_arch = "wasm32"))]
            runtime,
            addr_config: client_config,
            cert_mode,
            channels_config,
            #[cfg(not(target_arch = "wasm32"))]
            transport_cfg,
            state: InternalConnectionState::Connecting,
            send_channel_ids: ChannelsIdsPool::new(),
            from_async_client_recv,
        }
    }
}
impl DatagramLimit for ClientConnection {
    fn quinn_max_datagram_size(&self) -> Option<usize> {
        match &self.state {
            #[cfg(not(target_arch = "wasm32"))]
            InternalConnectionState::Connected(connection, _) => connection.max_datagram_size(),
            #[cfg(target_arch = "wasm32")]
            InternalConnectionState::Connected(limit, _) => Some(*limit),
            _ => None,
        }
    }
}

impl ClientSideConnection {
    /// Sends the payload to the server on the specified channel
    ///
    /// Will return an [`Err`] if:
    /// - the channel does not exist/is closed
    /// - or if the client is disconnected
    /// - (or if the message queue is full)
    pub fn send_payload_on<T: Into<Bytes>, C: Into<ChannelId>>(
        &mut self,
        channel_id: C,
        payload: T,
    ) -> Result<(), ClientSendError> {
        let channel_id = channel_id.into();
        match &self.specific.state {
            InternalConnectionState::Disconnected => Err(ClientSendError::ConnectionClosed),
            _ => Ok(self.internal_send_payload(channel_id, payload.into())?),
        }
    }

    /// Same as [Self::send_payload] but will log the error instead of returning it
    pub fn try_send_payload<T: Into<Bytes>>(&mut self, payload: T) {
        if let Err(err) = self.send_payload(payload) {
            error!("try_send_payload: {}", err);
        }
    }

    /// Same as [Self::send_payload_on] but will log the error instead of returning it
    pub fn try_send_payload_on<T: Into<Bytes>, C: Into<ChannelId>>(
        &mut self,
        channel_id: C,
        payload: T,
    ) {
        if let Err(err) = self.send_payload_on(channel_id, payload) {
            error!("try_send_payload_on: {}", err);
        }
    }

    /// Same as [Self::send_payload_on] but on the default channel
    pub fn send_payload<T: Into<Bytes>>(
        &mut self,
        payload: T,
    ) -> Result<(), ClientPayloadSendError> {
        match self.specific.send_channel_ids.default_channel() {
            Some(channel) => Ok(self.send_payload_on(channel, payload.into())?),
            None => Err(ClientPayloadSendError::NoDefaultChannel),
        }
    }

    /// Opens a channel of the requested [ChannelConfig] and returns its [ChannelId].
    ///
    /// If no channels were previously opened, the opened channel will be the new default channel.
    ///
    /// Can fail if the Connection is closed.
    pub fn open_channel(
        &mut self,
        channel_config: ChannelConfig,
    ) -> Result<ChannelId, ChannelCreationError> {
        let channel_id = self.specific.send_channel_ids.take_id()?;
        self.create_connection_channel(channel_id, channel_config)?;
        Ok(channel_id)
    }

    /// Closes the channel with the corresponding [ChannelId].
    ///
    /// No new messages will be able to be sent on this channel, however, the channel will properly try to send all the messages that were previously pushed to it, according to its [ChannelConfig], before fully closing.
    ///
    /// If the closed channel is the current default channel, the default channel gets set to `None`.
    ///
    /// Can fail if the [ChannelId] is unknown, or if the channel is already closed.
    pub fn close_channel(&mut self, channel_id: ChannelId) -> Result<(), ChannelCloseError> {
        self.internal_close_channel(channel_id)?;
        self.specific.send_channel_ids.release_id(channel_id);
        Ok(())
    }

    pub(crate) fn open_configured_channels(
        &mut self,
        channel_configs: SendChannelsConfiguration,
    ) -> Result<(), AsyncChannelError> {
        for channel_config in channel_configs.configs() {
            // Unchecked because we know we have enough ids
            let channel_id = self.specific.send_channel_ids.take_id().unwrap();
            match self.create_unregistered_connection_channel(channel_id, *channel_config) {
                Ok(channel) => self.register_connection_channel(channel),
                Err(e) => {
                    self.specific.send_channel_ids.release_id(channel_id);
                    return Err(e);
                }
            };
        }
        Ok(())
    }

    fn internal_disconnect(
        &mut self,
        reason: CloseReason,
    ) -> Result<(), ClientConnectionCloseError> {
        match &self.specific.state {
            &InternalConnectionState::Disconnected => Ok(()),
            _ => {
                self.specific.state = InternalConnectionState::Disconnected;
                Ok(self.close(reason)?)
            }
        }
    }

    /// Attempts to reconnect to the server.
    ///
    /// This uses the initial connection configuration. Notably, channels opened by calling [`Self::open_channel`] on the connection after it was initially opened won't be automatically re-opened.
    ///
    /// Does nothing if the connection state is not [`ConnectionState::Disconnected`]
    pub fn reconnect(&mut self) -> Result<(), AsyncChannelError> {
        if let InternalConnectionState::Disconnected = &self.internal_state() {
            let (
                bytes_from_server_send,
                bytes_from_server_recv,
                to_sync_client_send,
                to_sync_client_recv,
                from_channels_send,
                from_channels_recv,
                to_channels_send,
                to_channels_recv,
                close_send,
                close_recv,
            ) = create_client_connection_async_channels();

            // Connection state reset
            self.set_state(InternalConnectionState::Connecting);
            self.specific.send_channel_ids = ChannelsIdsPool::new();
            self.specific.from_async_client_recv = to_sync_client_recv;
            self.internal_reset(
                close_send,
                to_channels_send,
                from_channels_recv,
                bytes_from_server_recv,
                self.specific.channels_config.configs().len(),
            );

            // Re-open channels
            self.open_configured_channels(self.specific.channels_config.clone())?;

            // Async connection
            let config = AsyncConnectionConfig {
                local_id: self.specific.local_id,
                endpoint_config: self.specific.addr_config.clone(),
                cert_mode: self.specific.cert_mode.clone(),
                recv_max_frame_size: self.recv_channels_cfg().max_frame_size,
                #[cfg(not(target_arch = "wasm32"))]
                transport_cfg: self.specific.transport_cfg.clone(),
            };
            let task = async move {
                async_connection_task(
                    config,
                    to_sync_client_send,
                    bytes_from_server_send,
                    to_channels_recv,
                    from_channels_send,
                    close_recv,
                )
                .await
            };
            #[cfg(not(target_arch = "wasm32"))]
            self.specific.runtime.spawn(task);
            #[cfg(target_arch = "wasm32")]
            wasm_bindgen_futures::spawn_local(task);
        }
        Ok(())
    }

    /// Immediately prevents new messages from being sent on the connection and signal the connection to close all its background tasks.
    ///
    /// Before truly closing, the connection will wait for all buffered messages in all its opened channels to be properly sent according to their respective channel type.
    #[inline(always)]
    pub fn disconnect(&mut self) -> Result<(), ClientConnectionCloseError> {
        self.internal_disconnect(CloseReason::LocalOrder)
    }

    /// Same as [Self::disconnect] but will log the error instead of returning it
    pub fn try_disconnect(&mut self) {
        if let Err(err) = &self.disconnect() {
            error!("Failed to properly close connection: {}", err);
        }
    }

    /// Logical "Disconnect", the underlying connection is already closed/lost.
    pub(crate) fn try_disconnect_closed_connection(&mut self) {
        if let Err(err) = self.internal_disconnect(CloseReason::PeerClosed) {
            error!("Failed to properly close connection: {}", err);
        }
    }

    #[inline(always)]
    pub(crate) fn try_recv_from_async(&mut self) -> Result<ClientAsyncMessage, TryRecvError> {
        self.specific.from_async_client_recv.try_recv()
    }

    #[inline(always)]
    pub(crate) fn set_state(&mut self, state: InternalConnectionState) {
        self.specific.state = state;
    }

    #[inline(always)]
    pub(crate) fn internal_state(&self) -> &InternalConnectionState {
        &self.specific.state
    }

    /// Returns the current [ConnectionState] of the connection
    #[inline(always)]
    pub fn state(&self) -> ConnectionState {
        (&self.specific.state).into()
    }

    /// Returns the client_id assigned to this client by the server.
    ///
    /// Will be [None] if the `shared-client-id` feature is disabled
    pub fn client_id(&self) -> Option<ClientId> {
        match &self.internal_state() {
            InternalConnectionState::Connected(_, client_id) => *client_id,
            _ => None,
        }
    }

    /// Returns statistics about the current connection if connected.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn quinn_connection_stats(&self) -> Option<ConnectionStats> {
        match &self.internal_state() {
            InternalConnectionState::Connected(connection, _) => Some(connection.stats()),
            _ => None,
        }
    }

    /// Set the default channel
    #[inline(always)]
    pub fn set_default_channel(&mut self, channel_id: ChannelId) {
        self.specific
            .send_channel_ids
            .set_default_channel(channel_id);
    }

    /// Get the default Channel Id
    #[inline(always)]
    pub fn default_channel(&self) -> Option<ChannelId> {
        self.specific.send_channel_ids.default_channel()
    }

    /// Returns the certificate verification configuration used by this connection
    #[inline(always)]
    pub fn certificate_verification_mode(&self) -> &CertificateVerificationMode {
        &self.specific.cert_mode
    }

    /// Returns the channels configuration used by this connection
    pub fn channels_config(&self) -> &SendChannelsConfiguration {
        &self.specific.channels_config
    }

    /// Returns the client configuration used by this connection
    pub fn client_config(&self) -> &ClientAddrConfiguration {
        &self.specific.addr_config
    }
}

impl ClientSideConnection {
    /// Attempts to receive a full payload sent by the server.
    ///
    /// - Returns an [`Ok`] result containing [`Some`] if there is a message from the server in the message buffer
    /// - Returns an [`Ok`] result containing [`None`] if there is no message from the server in the message buffer
    /// - Can return an [`Err`] if the connection is closed
    pub fn receive_payload<C: Into<ChannelId>>(
        &mut self,
        channel_id: C,
    ) -> Result<Option<Bytes>, crate::client::error::ConnectionClosed> {
        match &self.internal_state() {
            InternalConnectionState::Disconnected => Err(crate::client::error::ConnectionClosed),
            _ => Ok(self.internal_receive_payload(channel_id.into())),
        }
    }

    /// Same as [Self::receive_payload] but will log the error instead of returning it
    pub fn try_receive_payload<C: Into<ChannelId>>(&mut self, channel_id: C) -> Option<Bytes> {
        match self.receive_payload(channel_id) {
            Ok(payload) => payload,
            Err(err) => {
                error!("try_receive_payload: {}", err);
                None
            }
        }
    }
}

async fn signal_connection_failure(
    connection_id: ConnectionLocalId,
    to_sync_client_send: &ClientAsyncMsgSend,
    err: QuinnetConnectionError,
) {
    error!(
        "Connection {}, error while connecting: {}",
        connection_id, err
    );
    // Fails if the connection was closed by the app meanwhile
    let _ = to_sync_client_send
        .send(ClientAsyncMessage::ConnectionFailed(err))
        .await;
}
