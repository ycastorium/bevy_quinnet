//! Sends every payload back to the browser which sent it, on the same channel.
//!
//! Opens four ordered reliable channels (0 to 3) and an unreliable one (4) on `https://127.0.0.1:18781/echo`, for pages served from `http://127.0.0.1:18780`.
//!
//! Browsers accept a self-signed certificate that uses ECDSA P-256 and is valid for at most 14 days, if the page passes the hash printed by this example in `serverCertificateHashes`. See `docs/WebTransport.md` for the commands.

use std::{env, net::Ipv4Addr, time::Duration};

use bevy::{app::ScheduleRunnerPlugin, log::LogPlugin, prelude::*};
use bevy_quinnet::{
    server::{
        certificate::CertificateRetrievalMode, ConnectionEvent, ConnectionLostEvent,
        EndpointAddrConfiguration, QuinnetServer, QuinnetServerPlugin, ServerEndpointConfiguration,
        ServerEndpointConfigurationDefaultables, WebTransportConfiguration,
    },
    shared::channels::{ChannelConfig, ChannelId, SendChannelsConfiguration},
};

const RELIABLE_CHANNELS: usize = 4;
const CHANNELS: ChannelId = RELIABLE_CHANNELS as ChannelId + 1;

fn main() {
    App::new()
        .add_plugins((
            ScheduleRunnerPlugin::run_loop(Duration::from_millis(5)),
            LogPlugin::default(),
            QuinnetServerPlugin::default(),
        ))
        .add_systems(Startup, start_listening)
        .add_systems(Update, (log_connections, echo))
        .run();
}

fn start_listening(mut server: ResMut<QuinnetServer>) -> Result {
    let [cert_file, key_file] = env::args()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| "usage: webtransport-echo-server <cert.pem> <key.pem>")?;

    let mut channels = vec![ChannelConfig::default_ordered_reliable(); RELIABLE_CHANNELS];
    channels.push(ChannelConfig::default_unreliable());

    let certificate = server.start_endpoint(ServerEndpointConfiguration {
        // Raw QUIC clients
        addr_config: EndpointAddrConfiguration::from_ip(Ipv4Addr::LOCALHOST, 0),
        cert_mode: CertificateRetrievalMode::LoadFromFile {
            cert_file,
            key_file,
        },
        defaultables: ServerEndpointConfigurationDefaultables {
            send_channels_cfg: SendChannelsConfiguration::from_configs(channels)?,
            webtransport: Some(WebTransportConfiguration {
                local_bind_addr: (Ipv4Addr::LOCALHOST, 18781).into(),
                path: "/echo".into(),
                allowed_origins: vec!["http://127.0.0.1:18780".into()],
            }),
            ..default()
        },
    })?;
    info!(
        "Certificate SHA-256, in base64: {}",
        certificate.fingerprint
    );
    Ok(())
}

fn log_connections(
    mut connected: MessageReader<ConnectionEvent>,
    mut lost: MessageReader<ConnectionLostEvent>,
) {
    for client in connected.read() {
        info!("Client {} connected", client.id);
    }
    for client in lost.read() {
        info!("Client {} disconnected", client.id);
    }
}

fn echo(mut server: ResMut<QuinnetServer>) {
    let endpoint = server.endpoint_mut();
    for client_id in endpoint.clients() {
        for channel_id in 0..CHANNELS {
            while let Some(payload) = endpoint.try_receive_payload(client_id, channel_id) {
                endpoint.try_send_payload_on(client_id, channel_id, payload);
            }
        }
    }
}
