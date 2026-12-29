//! Small browser client for testing Quinnet without a renderer. JS drives Bevy's update loop.
#![cfg(target_arch = "wasm32")]

use bevy::prelude::*;
use bevy_quinnet::{
    client::{
        certificate::CertificateVerificationMode, ClientConnectionConfiguration,
        ClientConnectionConfigurationDefaultables, QuinnetClient, QuinnetClientPlugin,
    },
    shared::channels::{ChannelConfig, SendChannelsConfiguration},
};
use wasm_bindgen::prelude::*;

#[wasm_bindgen]
pub struct BrowserClient(App);

#[wasm_bindgen]
impl BrowserClient {
    #[wasm_bindgen(constructor)]
    pub fn new(url: &str, hash: &[u8]) -> Result<BrowserClient, String> {
        let mut app = App::new();
        app.add_plugins(QuinnetClientPlugin::default());
        let mut channels = vec![ChannelConfig::default_ordered_reliable(); 4];
        channels.push(ChannelConfig::Unreliable);
        let config = ClientConnectionConfiguration {
            addr_config: url.parse().map_err(|_| "Invalid URL")?,
            cert_mode: CertificateVerificationMode::ServerCertificateHashes(vec![hash
                .try_into()
                .map_err(|_| "Expected a SHA-256 digest")?]),
            defaultables: ClientConnectionConfigurationDefaultables {
                send_channels_cfg: SendChannelsConfiguration::from_configs(channels)
                    .map_err(|e| e.to_string())?,
                ..default()
            },
        };
        app.world_mut()
            .resource_mut::<QuinnetClient>()
            .open_connection(config)
            .map_err(|e| e.to_string())?;
        Ok(Self(app))
    }

    pub fn update(&mut self) -> Result<Option<u64>, String> {
        self.0.update();
        let client = self.0.world().resource::<QuinnetClient>();
        if !client.is_connected() && !client.is_connecting() {
            return Err("Disconnected".into());
        }
        Ok(client.connection().client_id())
    }

    pub fn send(&mut self, channel: u8, payload: Vec<u8>) -> Result<(), String> {
        self.0
            .world_mut()
            .resource_mut::<QuinnetClient>()
            .connection_mut()
            .send_payload_on(channel, payload)
            .map_err(|e| e.to_string())
    }

    pub fn receive(&mut self, channel: u8) -> Option<Vec<u8>> {
        self.0
            .world_mut()
            .resource_mut::<QuinnetClient>()
            .connection_mut()
            .try_receive_payload(channel)
            .map(|p| p.to_vec())
    }

    pub fn reconnect(&mut self) -> Result<(), String> {
        let mut client = self.0.world_mut().resource_mut::<QuinnetClient>();
        client
            .connection_mut()
            .disconnect()
            .map_err(|e| e.to_string())?;
        client
            .connection_mut()
            .reconnect()
            .map_err(|e| e.to_string())
    }
}
