#![cfg(feature = "webtransport-server")]

use std::{future::Future, sync::Arc};

use bevy::app::App;
use bevy_quinnet::{
    client::QuinnetClient,
    quinn::rustls,
    server::{QuinnetServer, ServerEndpointConfigurationDefaultables, WebTransportConfiguration},
    shared::channels::{ChannelConfig, ChannelId, SendChannelsConfiguration},
};
use tokio::{io::AsyncReadExt, runtime::Runtime};
use wtransport::{
    endpoint::ConnectOptions,
    error::ConnectingError,
    tls::client::{build_default_tls_config, NoServerVerification},
    ClientConfig, Connection, Endpoint, VarInt,
};

// https://github.com/rust-lang/rust/issues/46379
pub use utils::*;

mod utils;

const ORIGIN: &str = "https://game.example";
const PATH: &str = "/game";
const RELIABLE: ChannelId = 0;
const UNRELIABLE: ChannelId = 1;

fn start_server(max_connections: Option<usize>) -> App {
    start_server_app_with_defaultables(ServerEndpointConfigurationDefaultables {
        send_channels_cfg: SendChannelsConfiguration::from_configs(vec![
            ChannelConfig::default_ordered_reliable(),
            ChannelConfig::default_unreliable(),
        ])
        .unwrap(),
        max_connections,
        webtransport: Some(WebTransportConfiguration {
            local_bind_addr: (LOCAL_BIND_IP, 0).into(),
            path: PATH.into(),
            allowed_origins: vec![ORIGIN.into()],
        }),
        ..Default::default()
    })
}

/// Opens a session like a browser does: only the origin is sent by default.
async fn open_session(
    server_app: &App,
    path: &str,
    origin: Option<&str>,
) -> Result<Connection, ConnectingError> {
    let port = server_app
        .world()
        .resource::<QuinnetServer>()
        .endpoint()
        .webtransport_local_addr()
        .unwrap()
        .port();
    let tls_config = build_default_tls_config(
        Arc::new(rustls::RootCertStore::empty()),
        Some(Arc::new(NoServerVerification::new())),
    );
    let config = ClientConfig::builder()
        .with_bind_default()
        .with_custom_tls(tls_config)
        .build();

    let mut request = ConnectOptions::builder(format!("https://[{SERVER_IP}]:{port}{path}"));
    if let Some(origin) = origin {
        request = request.add_header("origin", origin);
    }
    Endpoint::client(config).unwrap().connect(request).await
}

/// Runs the server until the WebTransport client is done.
fn run<T: Send + 'static>(
    runtime: &Runtime,
    server_app: &mut App,
    client: impl Future<Output = T> + Send + 'static,
) -> T {
    let client = runtime.spawn(client);
    poll_apps_until(
        "WebTransport client",
        None,
        Some(server_app),
        DEFAULT_TEST_TIMEOUT,
        DEFAULT_POLL_INTERVAL,
        |_, _| client.is_finished().then_some(()),
    );
    runtime.block_on(client).unwrap()
}

///////////////////////////////////////////////////////////
///                                                     ///
///                        Test                         ///
///                                                     ///
///////////////////////////////////////////////////////////

#[test]
fn browser_and_quic_clients_share_an_endpoint() {
    let mut server_app = start_server(None);
    let mut quic_client_app = start_simple_client_app(server_listen_port(&server_app));
    let quic_client_id = wait_for_client_connected(&mut quic_client_app, &mut server_app);

    let runtime = Runtime::new().unwrap();
    let session = runtime
        .block_on(open_session(&server_app, PATH, Some(ORIGIN)))
        .unwrap();
    let client = session.clone();
    let id_frame = run(&runtime, &mut server_app, async move {
        let (_, mut stream) = client.accept_bi().await.unwrap();
        let mut frame = vec![];
        stream.read_to_end(&mut frame).await.unwrap();
        frame
    });
    let session_client_id = server_app
        .world()
        .resource::<ServerTestData>()
        .last_connected_client_id
        .unwrap();
    assert_ne!(session_client_id, quic_client_id);
    assert_eq!(id_frame[..4], [0, 0, 0, 8]);
    assert_eq!(id_frame[4..], session_client_id.to_be_bytes());

    // Browser to server
    let client = session.clone();
    runtime.block_on(async move {
        let mut stream = client.open_uni().await.unwrap().await.unwrap();
        // The length includes the channel id
        let frames = [0, 0, 0, 3, RELIABLE, 1, 2, 0, 0, 0, 2, RELIABLE, 3];
        stream.write_all(&frames).await.unwrap();
        client.send_datagram([UNRELIABLE, 4, 5]).unwrap();
    });
    for (channel_id, payload) in [
        (RELIABLE, &[1, 2][..]),
        (RELIABLE, &[3]),
        (UNRELIABLE, &[4, 5]),
    ] {
        let received = wait_for_client_message(session_client_id, channel_id, &mut server_app);
        assert_eq!(received, payload);
    }

    // Server to every client
    let mut server = server_app.world_mut().resource_mut::<QuinnetServer>();
    let endpoint = server.endpoint_mut();
    let max_datagram_size = endpoint
        .connection(session_client_id)
        .unwrap()
        .max_datagram_size()
        .unwrap();
    let datagram = vec![9; max_datagram_size];
    endpoint
        .broadcast_payload_on(RELIABLE, &[6, 7][..])
        .unwrap();
    endpoint
        .send_payload_on(session_client_id, UNRELIABLE, datagram.clone())
        .unwrap();
    let client = session.clone();
    let (frame, received_datagram) = run(&runtime, &mut server_app, async move {
        let mut stream = client.accept_uni().await.unwrap();
        let mut frame = [0; 7];
        stream.read_exact(&mut frame).await.unwrap();
        (frame, client.receive_datagram().await.unwrap().payload())
    });
    assert_eq!(frame, [0, 0, 0, 3, RELIABLE, 6, 7]);
    assert_eq!(received_datagram[0], UNRELIABLE);
    assert_eq!(received_datagram[1..], datagram);
    assert_eq!(
        wait_for_server_message(&mut quic_client_app, RELIABLE),
        &[6, 7][..]
    );

    // Closing the session only disconnects the browser
    session.close(VarInt::from_u32(0), b"");
    poll_apps_until(
        "session closed",
        None,
        Some(&mut server_app),
        DEFAULT_TEST_TIMEOUT,
        DEFAULT_POLL_INTERVAL,
        |_, server| {
            let clients = server?
                .world()
                .resource::<QuinnetServer>()
                .endpoint()
                .clients();
            (clients == [quic_client_id]).then_some(())
        },
    );
}

///////////////////////////////////////////////////////////
///                                                     ///
///                        Test                         ///
///                                                     ///
///////////////////////////////////////////////////////////

#[test]
fn unknown_origins_and_paths_are_refused() {
    let mut server_app = start_server(None);
    let runtime = Runtime::new().unwrap();
    for (path, origin) in [
        ("/other", Some(ORIGIN)),
        (PATH, Some("https://game.example.evil")),
        (PATH, None),
    ] {
        let result = runtime.block_on(open_session(&server_app, path, origin));
        assert!(
            matches!(result, Err(ConnectingError::SessionRejected)),
            "{path} from {origin:?}: {result:?}"
        );
    }
    server_app.update();
    let server = server_app.world().resource::<QuinnetServer>();
    assert_eq!(server.endpoint().endpoint_stats().connect_count(), 0);
}

///////////////////////////////////////////////////////////
///                                                     ///
///                        Test                         ///
///                                                     ///
///////////////////////////////////////////////////////////

#[test]
fn browsers_count_towards_max_connections() {
    let mut server_app = start_server(Some(1));
    let runtime = Runtime::new().unwrap();
    let _session = runtime
        .block_on(open_session(&server_app, PATH, Some(ORIGIN)))
        .unwrap();

    let mut quic_client_app = start_simple_client_app(server_listen_port(&server_app));
    poll_apps_until(
        "raw QUIC client refused",
        Some(&mut quic_client_app),
        Some(&mut server_app),
        DEFAULT_TEST_TIMEOUT,
        DEFAULT_POLL_INTERVAL,
        |client, _| {
            client?
                .world()
                .resource::<QuinnetClient>()
                .is_disconnected()
                .then_some(())
        },
    );
}
