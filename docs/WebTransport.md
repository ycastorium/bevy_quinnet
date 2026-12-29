# Browser clients over WebTransport

Browsers connect over HTTP/3 using the WebTransport API instead of opening raw QUIC sockets. The native server accepts both on separate UDP ports. Both listeners share the endpoint's certificate, client IDs, connection limit, channel configuration and Bevy events. Native clients still use raw QUIC.

## Server

Enable the `webtransport-server` feature. Set `ServerEndpointConfigurationDefaultables.webtransport` to `Some(WebTransportConfiguration { local_bind_addr, path, allowed_origins })`. `None` (the default) opens no WebTransport listener. Use an exact path such as `/game` and the page's origin, for example `https://play.example.org`, without a trailing slash. The origin check is not player authentication. Open the additional UDP port and use a certificate valid for the server hostname.

## Client

Build for `wasm32-unknown-unknown` with the `client` feature. Set the following in the **application workspace's** `.cargo/config.toml` because Cargo does not inherit dependency configs:

```toml
[target.wasm32-unknown-unknown]
rustflags = ["--cfg=web_sys_unstable_apis"]
```

Use the normal `QuinnetClientPlugin` and `open_connection`. On WASM, `addr_config` is a URL such as `"https://game.example.org:4433/game".parse()?` and `cert_mode` defaults to `CertificateVerificationMode::SignedByCertificateAuthority` when constructed with `Default::default()`. Native socket configuration, Quinn statistics, custom rustls verification and skipping verification are not available in browsers. Browser tasks run on the local event loop. The page needs a secure context and a browser with WebTransport datagram support. There is no HTTP/2 or WebSocket fallback.

Match the `shared-client-id` feature on both ends. When enabled the server sends the ID on a bidirectional stream before the client reports a connection. Ordered reliable channels use one unidirectional stream per channel per direction. Unordered reliable messages use separate streams, and share one stream while the server's stream limit is reached. Unreliable messages use datagrams. In a browser, `max_datagram_size()` is the limit read when the connection opened.

## Loopback check

From the repository root, install the Rust WASM target and `wasm-bindgen-cli` matching `Cargo.lock`. With OpenSSL 3, create a temporary ECDSA certificate. Keep the key outside the web root:

```sh
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --locked --version 0.2.131
d=$(mktemp -d)
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 4 \
  -subj /CN=localhost -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
  -keyout "$d/key.pem" -out "$d/cert.pem"
cargo run --locked --example webtransport-echo-server --features webtransport-server -- "$d/cert.pem" "$d/key.pem"
```

In another terminal, from the same repository:

```sh
cargo build --locked --example webtransport-client --target wasm32-unknown-unknown
wasm-bindgen --target web --out-dir target/browser --out-name client \
  target/wasm32-unknown-unknown/debug/examples/webtransport_client.wasm
cp examples/webtransport.html target/browser/index.html
python3 -m http.server 18780 --bind 127.0.0.1 --directory target/browser
```

Open `http://127.0.0.1:18780/#HASH` with `HASH` replaced by the server's base64 SHA-256 fingerprint. The page checks two messages in order on each of four reliable channels and one datagram, reconnects and repeats. Expect `PASS`. Stop both processes and discard the temporary key and certificate.

The example uses `ServerCertificateHashes` with a short-lived certificate for loopback only. In production use normal browser trust or provision hashes through a trusted channel, never from an unauthenticated server.
