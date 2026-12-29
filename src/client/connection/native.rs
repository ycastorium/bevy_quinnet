//! Raw QUIC connection of a native client.
use std::{
    error::Error,
    net::{AddrParseError, IpAddr, SocketAddr},
    sync::Arc,
};

use bevy::log::info;
use quinn::{crypto::rustls::QuicClientConfig, ClientConfig, Endpoint};
use rustls_platform_verifier::BuilderVerifierExt;
use tokio::sync::mpsc;

#[cfg(feature = "shared-client-id")]
use super::client_id;
use super::{
    signal_connection_failure, AsyncConnectionConfig, CertificateVerificationMode,
    ChannelAsyncMsgSend, ChannelSyncMsgRecv, ClientAsyncMessage, ClientAsyncMsgSend, CloseRecv,
    ConnectionLocalId, PayloadSend, QuinnetConnectionError,
};
use crate::{
    client::certificate::{
        load_known_hosts_store_from_config, SkipServerVerification, TofuServerVerification,
    },
    shared::{
        channels::tasks::{spawn_recv_channels_tasks, spawn_send_channels_tasks_spawner},
        ClientId,
    },
};

/// Configuration of a client connection, used when connecting to a server
#[derive(Debug, Clone)]
pub struct ClientAddrConfiguration {
    /// Address and port of the server to connect to.
    pub server_addr: SocketAddr,
    /// Server hostname for certificate verification, can be just the server IP.
    pub server_hostname: String,
    /// Local address and port to bind to.
    pub local_bind_addr: SocketAddr,
}

impl ClientAddrConfiguration {
    /// Creates a new ClientAddrConfiguration
    ///
    /// # Arguments
    ///
    /// * `server_addr_str` - IP address and port of the server
    /// * `local_bind_addr_str` - Local address and port to bind to separated by `:`. The address should usually be a wildcard like `0.0.0.0` (for an IPv4) or `[::]` (for an IPv6), which allow communication with any reachable IPv4 or IPv6 address. See [`std::net::SocketAddrV4`] and [`std::net::SocketAddrV6`] or [`quinn::Endpoint`] for more precision. For the local port to bind to, use 0 to get an OS-assigned port.
    ///
    /// # Examples
    ///
    /// Connect to an IPv4 server hosted on localhost (127.0.0.1), which is listening on port 6000. Use 0 as a local bind port to let the OS assign a port.
    /// ```
    /// use bevy_quinnet::client::connection::ClientAddrConfiguration;
    /// let config = ClientAddrConfiguration::from_strings(
    ///                 "127.0.0.1:6000",
    ///                 "0.0.0.0:0"
    ///             );
    /// ```
    /// Connect to an IPv6 server hosted on localhost (::1), which is listening on port 6000. Use 0 as a local bind port to let the OS assign a port.
    /// ```
    /// use bevy_quinnet::client::connection::ClientAddrConfiguration;
    /// let config = ClientAddrConfiguration::from_strings(
    ///                 "[::1]:6000",
    ///                 "[::]:0"
    ///             );
    /// ```
    pub fn from_strings(
        server_addr_str: &str,
        local_bind_addr_str: &str,
    ) -> Result<Self, AddrParseError> {
        let server_addr = server_addr_str.parse()?;
        let local_bind_addr = local_bind_addr_str.parse()?;
        Ok(Self::from_addrs(server_addr, local_bind_addr))
    }

    /// Same as [`ClientAddrConfiguration::from_strings`], but with an additional `server_hostname` for certificate verification if it is not just the server IP.
    pub fn from_strings_with_name(
        server_addr_str: &str,
        server_hostname: String,
        local_bind_addr_str: &str,
    ) -> Result<Self, AddrParseError> {
        Ok(Self::from_addrs_with_name(
            server_addr_str.parse()?,
            server_hostname,
            local_bind_addr_str.parse()?,
        ))
    }

    /// Creates a new ClientAddrConfiguration
    ///
    /// # Arguments
    ///
    /// * `server_ip` - IP address of the server
    /// * `server_port` - Port of the server
    /// * `local_bind_ip` - Local IP address to bind to. The address should usually be a wildcard like `0.0.0.0` (for an IPv4) or `0:0:0:0:0:0:0:0` (for an IPv6), which allow communication with any reachable IPv4 or IPv6 address. See [`std::net::Ipv4Addr`] and [`std::net::Ipv6Addr`] for more precision.
    /// * `local_bind_port` - Local port to bind to. Use 0 to get an OS-assigned port.
    ///
    /// # Examples
    ///
    /// Connect to an IPv4 server hosted on localhost (127.0.0.1), which is listening on port 6000. Use 0 as a local bind port to let the OS assign a port.
    /// ```
    /// use std::net::Ipv6Addr;
    /// use bevy_quinnet::client::connection::ClientAddrConfiguration;
    /// let config = ClientAddrConfiguration::from_ips(
    ///                 Ipv6Addr::LOCALHOST,
    ///                 6000,
    ///                 Ipv6Addr::UNSPECIFIED,
    ///                 0
    ///             );
    /// ```
    pub fn from_ips(
        server_ip: impl Into<IpAddr>,
        server_port: u16,
        local_bind_ip: impl Into<IpAddr>,
        local_bind_port: u16,
    ) -> Self {
        Self::from_addrs(
            SocketAddr::new(server_ip.into(), server_port),
            SocketAddr::new(local_bind_ip.into(), local_bind_port),
        )
    }

    /// Same as [`ClientAddrConfiguration::from_ips`], but with an additional `server_hostname` for certificate verification if it is not just the server IP.
    pub fn from_ips_with_name(
        server_ip: impl Into<IpAddr>,
        server_port: u16,
        server_hostname: String,
        local_bind_ip: impl Into<IpAddr>,
        local_bind_port: u16,
    ) -> Self {
        Self::from_addrs_with_name(
            SocketAddr::new(server_ip.into(), server_port),
            server_hostname,
            SocketAddr::new(local_bind_ip.into(), local_bind_port),
        )
    }

    /// Creates a new ClientAddrConfiguration
    ///
    /// # Arguments
    ///
    /// * `server_addr` - IP address and port of the server
    /// * `local_bind_addr` - Local address and port to bind to. For the local port to bind to, use 0 to get an OS-assigned port.
    ///
    /// # Examples
    ///
    /// Connect to an IPv4 server hosted on localhost (127.0.0.1), which is listening on port 6000. Use 0 as a local bind port to let the OS assign a port.
    /// ```
    /// use bevy_quinnet::client::connection::ClientAddrConfiguration;
    /// use std::{net::{IpAddr, Ipv4Addr, SocketAddr}};
    /// let config = ClientAddrConfiguration::from_addrs(
    ///        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 6000),
    ///        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 0, 0, 0)), 0),
    ///    );
    /// ```
    pub fn from_addrs(server_addr: SocketAddr, local_bind_addr: SocketAddr) -> Self {
        Self::from_addrs_with_name(server_addr, server_addr.ip().to_string(), local_bind_addr)
    }

    /// Same as [`ClientAddrConfiguration::from_addrs`], but with an additional `server_hostname` for certificate verification if it is not just the server IP.
    pub fn from_addrs_with_name(
        server_addr: SocketAddr,
        server_hostname: String,
        local_bind_addr: SocketAddr,
    ) -> Self {
        Self {
            server_addr,
            server_hostname,
            local_bind_addr,
        }
    }
}

pub(crate) async fn async_connection_task(
    AsyncConnectionConfig {
        local_id,
        endpoint_config,
        cert_mode,
        recv_max_frame_size,
        transport_cfg,
    }: AsyncConnectionConfig,
    to_sync_client_send: ClientAsyncMsgSend,
    bytes_from_server_send: PayloadSend,
    to_channels_recv: ChannelSyncMsgRecv,
    from_channels_send: ChannelAsyncMsgSend,
    close_recv: CloseRecv,
) {
    info!(
        "Connection {} trying to connect to server on: {} ...",
        local_id, endpoint_config.server_addr
    );

    // The error is converted right away: it isn't `Send`, so it can't be held across an `await`.
    let client_cfg = configure_client(cert_mode, to_sync_client_send.clone())
        .map_err(|err| QuinnetConnectionError::InvalidConfiguration(err.to_string()));
    let mut client_cfg = match client_cfg {
        Ok(client_cfg) => client_cfg,
        Err(err) => {
            signal_connection_failure(local_id, &to_sync_client_send, err).await;
            return;
        }
    };
    client_cfg.transport_config(transport_cfg);

    let mut endpoint = match Endpoint::client(endpoint_config.local_bind_addr) {
        Ok(endpoint) => endpoint,
        Err(err) => {
            let err = QuinnetConnectionError::EndpointCreation(Arc::new(err));
            signal_connection_failure(local_id, &to_sync_client_send, err).await;
            return;
        }
    };
    endpoint.set_default_client_config(client_cfg);

    let connecting = match endpoint.connect(
        endpoint_config.server_addr,
        &endpoint_config.server_hostname,
    ) {
        Ok(connecting) => connecting,
        Err(err) => {
            signal_connection_failure(local_id, &to_sync_client_send, err.into()).await;
            return;
        }
    };

    match connecting.await {
        Err(err) => signal_connection_failure(local_id, &to_sync_client_send, err.into()).await,
        Ok(connection_handle) => {
            // Spawn a task to listen for the underlying connection being closed
            {
                let conn = connection_handle.clone();
                let to_sync_client = to_sync_client_send.clone();
                tokio::spawn(async move {
                    let _conn_err = conn.closed().await;
                    info!("Connection {} closed: {}", local_id, _conn_err);
                    // Fails if the connection was closed by the app meanwhile
                    let _ = to_sync_client
                        .send(ClientAsyncMessage::ConnectionClosed)
                        .await;
                })
            };

            spawn_recv_channels_tasks(
                connection_handle.clone().into(),
                local_id,
                close_recv.resubscribe(),
                bytes_from_server_send,
                recv_max_frame_size,
            );

            spawn_send_channels_tasks_spawner(
                connection_handle.clone().into(),
                close_recv.resubscribe(),
                to_channels_recv,
                from_channels_send,
            );

            #[cfg(not(feature = "shared-client-id"))]
            signal_connected(
                connection_handle.clone(),
                local_id,
                None,
                to_sync_client_send,
            )
            .await;

            #[cfg(feature = "shared-client-id")]
            match client_id::receive_client_id(connection_handle.clone(), close_recv).await {
                client_id::ClientIdReception::Retrieved(client_id) => {
                    signal_connected(
                        connection_handle.clone(),
                        local_id,
                        Some(client_id),
                        to_sync_client_send,
                    )
                    .await
                }
                client_id::ClientIdReception::Failed(e) => {
                    bevy::log::error!(
                        "Connection {}, error while retrieving client_id: {}",
                        local_id,
                        e
                    );
                    // Signal connection failure. Fails if the connection was closed by the app meanwhile.
                    let _ = to_sync_client_send
                        .send(ClientAsyncMessage::ConnectionFailed(e))
                        .await;
                }
                client_id::ClientIdReception::Interrupted => bevy::log::trace!(
                    "Connection {}, reception of client_id was interrupted",
                    local_id
                ),
            }
        }
    }
}

async fn signal_connected(
    connection_handle: quinn::Connection,
    connection_id: ConnectionLocalId,
    client_id: Option<ClientId>,
    to_sync_client_send: mpsc::Sender<ClientAsyncMessage>,
) {
    // Signal connection. Fails if the connection was closed by the app meanwhile.
    if to_sync_client_send
        .send(ClientAsyncMessage::Connected(
            connection_handle.clone(),
            client_id,
        ))
        .await
        .is_err()
    {
        return;
    }

    info!(
        "Connection {} connected to {} with client_id {:?}",
        connection_id,
        connection_handle.remote_address(),
        client_id
    );
}

fn configure_client(
    cert_mode: CertificateVerificationMode,
    to_sync_client: mpsc::Sender<ClientAsyncMessage>,
) -> Result<ClientConfig, Box<dyn Error>> {
    // Without an explicit provider, rustls panics if the app's dependencies enable several and none is installed as default.
    // Installing the default one is up to the app, not to a library.
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config_builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?;

    let mut crypto = match cert_mode {
        CertificateVerificationMode::SkipVerification => config_builder
            .dangerous()
            .with_custom_certificate_verifier(SkipServerVerification::new(provider))
            .with_no_client_auth(),
        // Quinn's helper `ClientConfig::with_platform_verifier` does not let us specify the provider
        CertificateVerificationMode::SignedByCertificateAuthority => config_builder
            .with_platform_verifier()?
            .with_no_client_auth(),
        CertificateVerificationMode::TrustOnFirstUse(config) => {
            let (store, store_file) = load_known_hosts_store_from_config(config.known_hosts)?;
            config_builder
                .dangerous()
                .with_custom_certificate_verifier(TofuServerVerification::new(
                    store,
                    config.verifier_behaviour,
                    to_sync_client,
                    store_file,
                    provider,
                ))
                .with_no_client_auth()
        }
    };

    // Quinn defaults to true
    crypto.enable_early_data = true;

    Ok(ClientConfig::new(Arc::new(QuicClientConfig::try_from(
        crypto,
    )?)))
}
