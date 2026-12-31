//! Low-level WebSocket plumbing.
//!
//! This module is internal, and may incompatibly change without warning.

#[cfg(not(feature = "browser"))]
use bytes::Bytes;
#[cfg(not(feature = "browser"))]
use futures::TryStreamExt;
use futures::{SinkExt, StreamExt as _};
use futures_channel::mpsc;
use http::uri::{InvalidUri, Scheme, Uri};
use spacetimedb_client_api_messages::websocket as ws;
use spacetimedb_lib::{bsatn, ConnectionId};
#[cfg(not(feature = "browser"))]
use std::collections::VecDeque;
#[cfg(not(feature = "browser"))]
use std::fs::File;
#[cfg(not(feature = "browser"))]
use std::io::Write;
#[cfg(not(feature = "browser"))]
use std::mem;
use std::sync::Arc;
#[cfg(not(feature = "browser"))]
use std::sync::Mutex;
#[cfg(not(feature = "browser"))]
use std::time::Duration;
use thiserror::Error;
#[cfg(not(feature = "browser"))]
use tokio::{net::TcpStream, runtime, task::JoinHandle, time::Instant};
#[cfg(all(not(feature = "browser"), not(any(feature = "native-tls", feature = "rustls-tls"))))]
use tokio_tungstenite::connect_async_with_config;
#[cfg(not(feature = "browser"))]
use tokio_tungstenite::{
    tungstenite::client::IntoClientRequest,
    tungstenite::protocol::{Message as WebSocketMessage, WebSocketConfig},
    MaybeTlsStream, WebSocketStream,
};
#[cfg(feature = "browser")]
use tokio_tungstenite_wasm::{Message as WebSocketMessage, WebSocketStream};

use crate::compression::{decompress_server_message, Unpacked};
#[cfg(not(feature = "browser"))]
use crate::db_connection::debug_log;
use crate::metrics::{client_message_kind, server_message_kind, TrafficMetrics};

/// How a native connection finds out that the far end stopped answering, on
/// the WebSocket itself: a connection that receives no frame for `quiet` sends
/// a WebSocket ping, and pings again every `quiet` while nothing arrives; one
/// that receives no frame at all for `deadline` after its first ping is ended,
/// with [`WsError::Silent`] as its terminal error.
///
/// The server's WebSocket answers a ping with a pong as it reads the socket,
/// apart from the messages it is processing for the connection and the
/// transactions its database runs, so a server busy with a long call or a
/// long transaction still answers, and only a far end that stopped reading,
/// or a network that stopped carrying the connection, goes silent.
#[cfg(not(feature = "browser"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Keepalive {
    /// How long the connection receives nothing before it pings.
    pub quiet: Duration,
    /// How long the connection receives nothing after its first ping before
    /// it is ended.
    pub deadline: Duration,
}

#[cfg(not(feature = "browser"))]
impl Default for Keepalive {
    /// A ping after 30 s without a frame, and the end 30 s after it.
    fn default() -> Self {
        Self { quiet: Duration::from_secs(30), deadline: Duration::from_secs(30) }
    }
}

#[cfg(not(feature = "browser"))]
type TokioTungsteniteError = tokio_tungstenite::tungstenite::Error;
#[cfg(feature = "browser")]
type TokioTungsteniteError = tokio_tungstenite_wasm::Error;

#[derive(Error, Debug, Clone)]
pub enum UriError {
    #[error("Unknown URI scheme {scheme}, expected http, https, ws or wss")]
    UnknownUriScheme { scheme: String },

    #[error("Expected a URI without a query part, but found {query}")]
    UnexpectedQuery { query: String },

    #[error(transparent)]
    InvalidUri {
        // `Arc` is required for `Self: Clone`, as `http::uri::InvalidUri: !Clone`.
        source: Arc<http::uri::InvalidUri>,
    },

    #[error(transparent)]
    InvalidUriParts {
        // `Arc` is required for `Self: Clone`, as `http::uri::InvalidUriParts: !Clone`.
        source: Arc<http::uri::InvalidUriParts>,
    },
}

#[derive(Error, Debug, Clone)]
pub enum WsError {
    #[error(transparent)]
    UriError(#[from] UriError),

    #[error("Error in WebSocket connection with {uri}: {source}")]
    Tungstenite {
        uri: Uri,
        #[source]
        // `Arc` is required for `Self: Clone`, as `tungstenite::Error: !Clone`.
        source: Arc<TokioTungsteniteError>,
    },

    #[cfg(not(feature = "browser"))]
    #[error("Token cannot be represented as an HTTP authorization header")]
    InvalidToken,

    #[error("WebSocket closed with code {code}: {reason}")]
    Closed { code: u16, reason: String },

    /// The far end sent nothing at all, not even the pong to a WebSocket ping,
    /// for `waited` after the first ping went out ([`Keepalive`]).
    #[cfg(not(feature = "browser"))]
    #[error(
        "the server sent nothing for {}s after this client pinged its WebSocket, not even the pong, \
         so the connection ended",
        waited.as_secs_f64().round() as u64
    )]
    Silent { waited: Duration },

    #[error("The WebSocket connection did not open within {after:?}")]
    ConnectTimeout { after: std::time::Duration },

    #[cfg(not(feature = "browser"))]
    #[error("Could not open the connection to {uri}: {source}")]
    Dial {
        uri: Uri,
        #[source]
        // `Arc` is required for `Self: Clone`, as `std::io::Error: !Clone`.
        source: Arc<std::io::Error>,
    },

    #[error("Received empty raw message, but valid messages always start with a one-byte compression flag")]
    EmptyMessage,

    #[error("Failed to deserialize WebSocket message: {source}")]
    DeserializeMessage {
        #[source]
        source: bsatn::DecodeError,
    },

    #[error("Failed to decompress WebSocket message with {scheme}: {source}")]
    Decompress {
        scheme: &'static str,
        #[source]
        // `Arc` is required for `Self: Clone`, as `std::io::Error: !Clone`.
        source: Arc<std::io::Error>,
    },

    #[error("Unrecognized compression scheme: {scheme:#x}")]
    UnknownCompressionScheme { scheme: u8 },

    #[cfg(feature = "browser")]
    #[error("Token verification error: {0}")]
    TokenVerification(String),

    #[cfg(all(
        not(feature = "browser"),
        feature = "rustls-tls",
        not(any(
            feature = "native-tls",
            feature = "rustls-tls-native-roots",
            feature = "rustls-tls-webpki-roots"
        ))
    ))]
    #[error(
        "Cannot connect to {uri} over TLS: this build verifies servers with rustls against the roots of the \
         client configuration `DbConnectionBuilder::with_rustls_config` supplies, and the connection supplied none"
    )]
    NoRustlsConfig { uri: Uri },
}

/// The TLS settings a native connection's WebSocket dials with.
#[cfg(not(feature = "browser"))]
#[derive(Clone, Default)]
pub(crate) struct WsTls {
    /// The rustls client configuration a `wss://` connection verifies the
    /// server with, in place of the one the enabled root feature builds.
    #[cfg(feature = "rustls-tls")]
    pub(crate) rustls_config: Option<Arc<rustls::ClientConfig>>,
}

/// Opens the TCP connection a native connection's WebSocket runs over, given
/// the URI it connects to.
///
/// The URI is the whole request URI: scheme `ws` or `wss`, the host, the port
/// only when the caller named one (the dialer supplies 80 or 443 otherwise),
/// and the path and query of the subscribe request. The stream it answers
/// carries the WebSocket's own bytes: the TLS handshake of a `wss://` URI,
/// verified against the URI's host, then the upgrade. A dialer that reaches
/// the server through a tunnel (an HTTP proxy's `CONNECT`) answers the
/// tunnel's TCP stream once the tunnel is open; a failure, a proxy's refusal
/// among them, is an `io::Error` naming it.
#[cfg(not(feature = "browser"))]
pub type TcpDialer = Arc<
    dyn Fn(Uri) -> std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<TcpStream>> + Send>>
        + Send
        + Sync,
>;

#[cfg(all(not(feature = "browser"), any(feature = "native-tls", feature = "rustls-tls")))]
impl WsTls {
    /// The connector tokio-tungstenite dials `uri` with: the supplied rustls
    /// configuration, or `None` for the one the enabled backend builds itself.
    fn connector(&self, uri: &Uri) -> Result<Option<tokio_tungstenite::Connector>, WsError> {
        #[cfg(feature = "rustls-tls")]
        if let Some(config) = &self.rustls_config {
            return Ok(Some(tokio_tungstenite::Connector::Rustls(Arc::clone(config))));
        }
        #[cfg(all(
            feature = "rustls-tls",
            not(any(
                feature = "native-tls",
                feature = "rustls-tls-native-roots",
                feature = "rustls-tls-webpki-roots"
            ))
        ))]
        if uri.scheme_str() == Some("wss") {
            return Err(WsError::NoRustlsConfig { uri: uri.clone() });
        }
        let _ = uri;
        Ok(None)
    }
}

impl WsError {
    pub(crate) fn is_auth(&self) -> bool {
        #[cfg(not(feature = "browser"))]
        if matches!(self, Self::InvalidToken) {
            return true;
        }
        #[cfg(not(feature = "browser"))]
        if let Self::Tungstenite { source, .. } = self
            && let TokioTungsteniteError::Http(response) = &**source
        {
            return matches!(response.status().as_u16(), 400 | 401 | 403);
        }
        #[cfg(feature = "browser")]
        if let Self::TokenVerification(message) = self {
            return ["HTTP error: 400", "HTTP error: 401", "HTTP error: 403"]
                .iter()
                .any(|prefix| message.starts_with(prefix));
        }
        false
    }
    pub(crate) fn is_terminal(&self) -> bool {
        match self {
            #[cfg(not(feature = "browser"))]
            Self::InvalidToken => false,
            Self::Closed { code, .. } => matches!(code, 1002 | 1003 | 1007 | 1008),
            Self::UriError(_)
            | Self::EmptyMessage
            | Self::DeserializeMessage { .. }
            | Self::Decompress { .. }
            | Self::UnknownCompressionScheme { .. } => true,
            #[cfg(not(feature = "browser"))]
            Self::Tungstenite { source, .. } => {
                matches!(&**source, TokioTungsteniteError::Protocol(error) if !matches!(error, tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake))
            }
            #[cfg(all(not(feature = "browser"), feature = "rustls-tls"))]
            Self::NoRustlsConfig { .. } => true,
            _ => false,
        }
    }
}

pub(crate) struct WsConnection {
    db_name: Box<str>,
    #[cfg(not(feature = "browser"))]
    sock: WebSocketStream<MaybeTlsStream<TcpStream>>,
    #[cfg(feature = "browser")]
    sock: WebSocketStream,
}

fn parse_scheme(scheme: Option<Scheme>) -> Result<Scheme, UriError> {
    Ok(match scheme {
        Some(s) => match s.as_str() {
            "ws" | "wss" => s,
            "http" => "ws".parse().unwrap(),
            "https" => "wss".parse().unwrap(),
            unknown_scheme => {
                return Err(UriError::UnknownUriScheme {
                    scheme: unknown_scheme.into(),
                })
            }
        },
        None => "ws".parse().unwrap(),
    })
}

#[derive(Clone, Copy, Default)]
pub(crate) struct WsParams {
    pub compression: ws::common::Compression,
    /// `Some(true)` to enable confirmed reads for the connection,
    /// `Some(false)` to disable them.
    /// `None` to not set the parameter and let the server choose.
    pub confirmed: Option<bool>,
    pub session_id: Option<ConnectionId>,
}

#[cfg(not(feature = "browser"))]
fn make_uri(host: Uri, db_name: &str, connection_id: Option<ConnectionId>, params: WsParams) -> Result<Uri, UriError> {
    make_uri_impl(host, db_name, connection_id, params, None)
}

#[cfg(feature = "browser")]
fn make_uri(
    host: Uri,
    db_name: &str,
    connection_id: Option<ConnectionId>,
    params: WsParams,
    token: Option<&str>,
) -> Result<Uri, UriError> {
    make_uri_impl(host, db_name, connection_id, params, token)
}

fn make_uri_impl(
    host: Uri,
    db_name: &str,
    connection_id: Option<ConnectionId>,
    params: WsParams,
    token: Option<&str>,
) -> Result<Uri, UriError> {
    let mut parts = host.into_parts();
    let scheme = parse_scheme(parts.scheme.take())?;
    parts.scheme = Some(scheme);
    let mut path = if let Some(path_and_query) = parts.path_and_query {
        if let Some(query) = path_and_query.query() {
            return Err(UriError::UnexpectedQuery { query: query.into() });
        }
        path_and_query.path().to_string()
    } else {
        "/".to_string()
    };

    // Normalize the path, ensuring it ends with `/`.
    if !path.ends_with('/') {
        path.push('/');
    }

    path.push_str("v1/database/");
    path.push_str(db_name);
    path.push_str("/subscribe");

    // Specify the desired compression for host->client replies.
    match params.compression {
        ws::common::Compression::None => path.push_str("?compression=None"),
        ws::common::Compression::Gzip => path.push_str("?compression=Gzip"),
        // The host uses the same default as the sdk,
        // but in case this changes, we prefer to be explicit now.
        ws::common::Compression::Brotli => path.push_str("?compression=Brotli"),
    };

    // Provide the connection ID if the client provided one.
    if let Some(cid) = connection_id {
        // If a connection ID is provided, append it to the path.
        path.push_str("&connection_id=");
        path.push_str(&cid.to_hex());
    }

    if let Some(session_id) = params.session_id {
        path.push_str("&session_id=");
        path.push_str(&session_id.to_hex());
    }

    // Enable confirmed reads if requested.
    if let Some(confirmed) = params.confirmed {
        path.push_str("&confirmed=");
        path.push_str(if confirmed { "true" } else { "false" });
    }

    // Specify the `token` param if needed
    if let Some(token) = token {
        path.push_str(&format!("&token={token}"));
    }

    parts.path_and_query = Some(path.parse().map_err(|source: InvalidUri| UriError::InvalidUri {
        source: Arc::new(source),
    })?);
    Uri::from_parts(parts).map_err(|source| UriError::InvalidUriParts {
        source: Arc::new(source),
    })
}

// Tungstenite doesn't offer an interface to specify a WebSocket protocol, which frankly
// seems like a pretty glaring omission in its API. In order to insert our own protocol
// header, we manually the `Request` constructed by
// `tungstenite::IntoClientRequest::into_client_request`.

// TODO: `core` uses [Hyper](https://docs.rs/hyper/latest/hyper/) as its HTTP library
//       rather than having Tungstenite manage its own connections. Should this library do
//       the same?

#[cfg(not(feature = "browser"))]
fn make_request(
    host: Uri,
    db_name: &str,
    token: Option<&str>,
    connection_id: Option<ConnectionId>,
    params: WsParams,
) -> Result<http::Request<()>, WsError> {
    let uri = make_uri(host, db_name, connection_id, params)?;
    let mut req = IntoClientRequest::into_client_request(uri.clone()).map_err(|source| WsError::Tungstenite {
        uri,
        source: Arc::new(source),
    })?;
    request_insert_protocol_header(&mut req);
    request_insert_auth_header(&mut req, token)?;
    Ok(req)
}

#[cfg(not(feature = "browser"))]
fn request_insert_protocol_header(req: &mut http::Request<()>) {
    req.headers_mut().insert(
        http::header::SEC_WEBSOCKET_PROTOCOL,
        const { http::HeaderValue::from_static(ws::v2::BIN_PROTOCOL) },
    );
}

#[cfg(not(feature = "browser"))]
fn request_insert_auth_header(req: &mut http::Request<()>, token: Option<&str>) -> Result<(), WsError> {
    if let Some(token) = token {
        let auth = ["Bearer ", token]
            .concat()
            .try_into()
            .map_err(|_| WsError::InvalidToken)?;
        req.headers_mut().insert(http::header::AUTHORIZATION, auth);
    }
    Ok(())
}

#[cfg(feature = "browser")]
async fn fetch_ws_token(host: &Uri, auth_token: &str) -> Result<String, WsError> {
    use gloo_net::http::{Method, RequestBuilder};
    use js_sys::{Reflect, JSON};
    use wasm_bindgen::{JsCast, JsValue};

    let url = format!("{host}v1/identity/websocket-token");

    // helpers to convert gloo_net::Error or JsValue into WsError::TokenVerification
    let gloo_to_ws_err = |e: gloo_net::Error| match e {
        gloo_net::Error::JsError(js_err) => WsError::TokenVerification(js_err.message),
        gloo_net::Error::SerdeError(e) => WsError::TokenVerification(e.to_string()),
        gloo_net::Error::GlooError(msg) => WsError::TokenVerification(msg),
    };
    let js_to_ws_err = |e: JsValue| {
        if let Some(err) = e.dyn_ref::<js_sys::Error>() {
            WsError::TokenVerification(err.message().into())
        } else if let Some(s) = e.as_string() {
            WsError::TokenVerification(s)
        } else {
            WsError::TokenVerification(format!("{e:?}"))
        }
    };

    let res = RequestBuilder::new(&url)
        .method(Method::POST)
        .header("Authorization", &format!("Bearer {auth_token}"))
        .send()
        .await
        .map_err(gloo_to_ws_err)?;

    if !res.ok() {
        return Err(WsError::TokenVerification(format!(
            "HTTP error: {} {}",
            res.status(),
            res.status_text()
        )));
    }

    let body = res.text().await.map_err(gloo_to_ws_err)?;
    let json = JSON::parse(&body).map_err(js_to_ws_err)?;
    let token_js = Reflect::get(&json, &JsValue::from_str("token")).map_err(js_to_ws_err)?;
    token_js
        .as_string()
        .ok_or_else(|| WsError::TokenVerification("`token` parsing failed".into()))
}

/// If `res` evaluates to `Err(e)`, log a warning in the form `"{}: {:?}", $cause, e`.
///
/// Could be trivially written as a function, but macro-ifying it preserves the source location of the log.
#[cfg(not(feature = "browser"))]
macro_rules! maybe_log_error {
    ($extra_logging:expr, $cause:expr, $res:expr) => {
        if let Err(e) = $res {
            let cause = $cause;
            debug_log($extra_logging, |file| writeln!(file, "{}: {:?}", cause, e));
            log::warn!("{}: {:?}", cause, e);
        }
    };
}

impl WsConnection {
    #[cfg(not(feature = "browser"))]
    pub(crate) async fn connect(
        host: Uri,
        db_name: &str,
        token: Option<&str>,
        connection_id: Option<ConnectionId>,
        params: WsParams,
        tls: WsTls,
        dialer: Option<TcpDialer>,
    ) -> Result<Self, WsError> {
        let req = make_request(host, db_name, token, connection_id, params)?;

        // Grab the URI for error-reporting.
        let uri = req.uri().clone();

        // TODO(kim): In order to be able to replicate module WASM blobs,
        // `cloud-next` cannot have message / frame size limits. That's
        // obviously a bad default for all other clients, though.
        let config = Some(WebSocketConfig::default().max_frame_size(None).max_message_size(None));
        // Settle how the socket is secured before anything is dialed, so a
        // connection that cannot be made opens no tunnel.
        #[cfg(any(feature = "native-tls", feature = "rustls-tls"))]
        let connector = tls.connector(&uri)?;
        #[cfg(not(any(feature = "native-tls", feature = "rustls-tls")))]
        if dialer.is_some() && uri.scheme_str() == Some("wss") {
            // The direct connection refuses `wss://` without a TLS backend; a
            // dialed one would otherwise send the upgrade, token included, in
            // the clear.
            return Err(WsError::Tungstenite {
                uri,
                source: Arc::new(tokio_tungstenite::tungstenite::Error::Url(
                    tokio_tungstenite::tungstenite::error::UrlError::TlsFeatureNotEnabled,
                )),
            });
        }
        // The stream a supplied dialer opened, or `None` for the direct TCP
        // connection tokio-tungstenite opens itself. Either sends small
        // messages at once (`TCP_NODELAY`).
        let stream = match dialer {
            Some(dial) => {
                let dialed = dial(uri.clone()).await;
                let dialed = dialed.and_then(|stream| stream.set_nodelay(true).map(|()| stream));
                Some(dialed.map_err(|source| WsError::Dial {
                    uri: uri.clone(),
                    source: Arc::new(source),
                })?)
            }
            None => None,
        };
        #[cfg(any(feature = "native-tls", feature = "rustls-tls"))]
        let connected = {
            match stream {
                Some(stream) => tokio_tungstenite::client_async_tls_with_config(req, stream, config, connector).await,
                None => tokio_tungstenite::connect_async_tls_with_config(req, config, true, connector).await,
            }
        };
        #[cfg(not(any(feature = "native-tls", feature = "rustls-tls")))]
        let connected = {
            let WsTls {} = tls;
            match stream {
                Some(stream) => {
                    tokio_tungstenite::client_async_with_config(req, MaybeTlsStream::Plain(stream), config).await
                }
                None => connect_async_with_config(req, config, true).await,
            }
        };
        let (sock, _): (WebSocketStream<MaybeTlsStream<TcpStream>>, _) =
            connected.map_err(|source| WsError::Tungstenite {
                uri,
                source: Arc::new(source),
            })?;
        Ok(WsConnection {
            db_name: db_name.into(),
            sock,
        })
    }

    #[cfg(feature = "browser")]
    pub(crate) async fn connect(
        host: Uri,
        db_name: &str,
        token: Option<&str>,
        connection_id: Option<ConnectionId>,
        params: WsParams,
    ) -> Result<Self, WsError> {
        let token = if let Some(auth_token) = token {
            Some(fetch_ws_token(&host, auth_token).await?)
        } else {
            None
        };

        let uri = make_uri(host, db_name, connection_id, params, token.as_deref())?;
        let sock = tokio_tungstenite_wasm::connect_with_protocols(&uri.to_string(), &[ws::v2::BIN_PROTOCOL])
            .await
            .map_err(|source| WsError::Tungstenite {
                uri,
                source: Arc::new(source),
            })?;

        Ok(WsConnection {
            db_name: db_name.into(),
            sock,
        })
    }

    pub(crate) fn parse_response(bytes: &[u8]) -> Result<ws::v2::ServerMessage, WsError> {
        match decompress_server_message(bytes)? {
            Unpacked::AsSent(bytes) => bsatn::from_slice(bytes),
            Unpacked::Out(bytes) => bsatn::from_shared(&bytes),
        }
        .map_err(|source| WsError::DeserializeMessage { source })
    }

    /// Decode one binary frame into its server message, or why it did not decode.
    fn decode_frame(bytes: &[u8]) -> Result<ws::v2::ServerMessage, WsError> {
        crate::work_observer::observed(crate::work_observer::SdkWork::DecodingMessage, || {
            Self::parse_response(bytes)
        })
    }

    pub(crate) fn encode_message(msg: ws::v2::ClientMessage) -> WebSocketMessage {
        WebSocketMessage::Binary(bsatn::to_vec(&msg).unwrap().into())
    }

    #[cfg(not(feature = "browser"))]
    async fn message_loop(
        self,
        incoming_messages: mpsc::UnboundedSender<Result<ws::v2::ServerMessage, WsError>>,
        outgoing_messages: mpsc::UnboundedReceiver<ws::v2::ClientMessage>,
        extra_logging: Option<Arc<Mutex<File>>>,
        keepalive: Keepalive,
    ) {
        let traffic = TrafficMetrics::new(&self.db_name);
        // The socket is read and written apart, so the loop reads it and keeps
        // the keepalive while a frame waits for the far end to take it.
        let (mut sink, mut stream) = self.sock.split();

        // A socket is not always told that the far end has gone: a power-cycled
        // server, or a middlebox that drops the flow without closing it, leaves
        // it open with nothing arriving. The loop reads the connection every
        // `keepalive.quiet`: a stretch in which nothing arrived queues a ping,
        // and the connection ends once nothing has arrived for
        // `keepalive.deadline` since the first ping of the silence. A far end
        // that stopped reading also leaves the frames sent to it waiting, and
        // the ping behind them: the silence ends the connection all the same.
        let mut keepalive_interval =
            tokio::time::interval_at(Instant::now() + keepalive.quiet, keepalive.quiet);
        keepalive_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        let mut idle = true;
        let mut first_ping: Option<Instant> = None;

        // The frames waiting for the socket to take them, oldest first, each
        // with the kind it is counted under once taken.
        let mut outbox: VecDeque<(WebSocketMessage, Option<&'static str>)> = VecDeque::new();
        // Whether frames the socket took are still to be flushed onto it.
        let mut unflushed = false;
        // Whether the close frame is queued: the outgoing channel ended.
        let mut closing = false;

        let mut outgoing_messages = Some(outgoing_messages);
        loop {
            tokio::select! {
                incoming = stream.try_next() => match incoming {
                    Err(tokio_tungstenite::tungstenite::error::Error::ConnectionClosed) | Ok(None) => {
                        log::info!("Connection closed");
                        break;
                    },

                    Err(e) => {
                        let error = WsError::Tungstenite { uri: http::Uri::default(), source: Arc::new(e) };
                        let _ = incoming_messages.unbounded_send(Err(error));
                        break;
                    },

                    Ok(Some(WebSocketMessage::Close(frame))) => {
                        if let Some(frame) = frame {
                            let _ = incoming_messages.unbounded_send(Err(WsError::Closed {
                                code: frame.code.into(), reason: frame.reason.to_string(),
                            }));
                        }
                        break;
                    },


                    Ok(Some(WebSocketMessage::Binary(bytes))) => {
                        idle = false;
                        let decoded = Self::decode_frame(&bytes);
                        traffic.received(decoded.as_ref().map_or("undecodable", server_message_kind), bytes.len());
                        match decoded {
                            Err(e) => {
                                let _ = incoming_messages.unbounded_send(Err(e));
                                break;
                            },
                            Ok(msg) => maybe_log_error!(
                                &extra_logging,
                                "Error sending decoded message to incoming_messages queue",
                                incoming_messages.unbounded_send(Ok(msg))
                            ),
                        }
                    }

                    Ok(Some(WebSocketMessage::Ping(payload))) => {
                        log::trace!("received ping");
                        idle = false;
                        traffic.received("ping", payload.len());
                        // No need to explicitly respond with a `Pong`,
                        // as tungstenite handles this automatically.
                        // See [https://github.com/snapview/tokio-tungstenite/issues/88].
                    },

                    Ok(Some(WebSocketMessage::Pong(payload))) => {
                        log::trace!("received pong");
                        idle = false;
                        traffic.received("pong", payload.len());
                    },

                    Ok(Some(other)) => {
                        debug_log(&extra_logging, |file| writeln!(file, "Unexpeccted WebSocket message {other:?}"));
                        log::warn!("Unexpected WebSocket message {other:?}");
                        idle = false;
                        traffic.received("other", other.len());
                    },
                },

                _ = keepalive_interval.tick() => {
                    if !mem::replace(&mut idle, true) {
                        first_ping = None;
                        continue;
                    }
                    let now = Instant::now();
                    if let Some(waited) = first_ping.map(|first| now.duration_since(first)) {
                        if waited >= keepalive.deadline {
                            let end = WsError::Silent { waited };
                            debug_log(&extra_logging, |file| writeln!(file, "{end}"));
                            log::warn!("{end}");
                            maybe_log_error!(
                                &extra_logging,
                                "Error sending the connection's end to incoming_messages queue",
                                incoming_messages.unbounded_send(Err(end))
                            );
                            break;
                        }
                    }

                    // A closing connection waits for the far end's close
                    // frame, held to the same deadline, and pings no more.
                    if !closing {
                        log::trace!("queueing client ping");
                        outbox.push_back((WebSocketMessage::Ping(Bytes::new()), Some("ping")));
                    }
                    first_ping.get_or_insert(now);
                },

                sent = Self::send_outbox(&mut sink, &mut outbox, &mut unflushed, &traffic),
                    if !outbox.is_empty() || unflushed =>
                {
                    if let Err(e) = sent {
                        debug_log(&extra_logging, |file| writeln!(file, "Error sending outgoing message: {e:?}"));
                        log::warn!("Error sending outgoing message: {e:?}");
                        break;
                    }
                },

                // this is stupid. we want to handle the channel close *once*, and then disable this branch
                Some(outgoing) = async { Some(outgoing_messages.as_mut()?.next().await) }, if outbox.is_empty() => match outgoing {
                    Some(outgoing) => {
                        let kind = client_message_kind(&outgoing);
                        outbox.push_back((Self::encode_message(outgoing), Some(kind)));
                    }
                    None => {
                        outbox.push_back((WebSocketMessage::Close(None), None));
                        closing = true;
                        outgoing_messages = None;
                    }
                },
            }
        }
    }

    /// Hand `sink` every frame in `outbox`, oldest first, and flush them onto
    /// the socket: ready once the socket took and flushed them all, or with
    /// the error that stopped it. Each frame is counted in `traffic` as the
    /// socket takes it. Dropped while it waits, it leaves every frame not yet
    /// taken in `outbox` and `unflushed` set while taken frames await a flush.
    #[cfg(not(feature = "browser"))]
    async fn send_outbox<S>(
        sink: &mut S,
        outbox: &mut VecDeque<(WebSocketMessage, Option<&'static str>)>,
        unflushed: &mut bool,
        traffic: &TrafficMetrics,
    ) -> Result<(), S::Error>
    where
        S: futures::Sink<WebSocketMessage> + Unpin,
    {
        futures::future::poll_fn(|cx| {
            while !outbox.is_empty() {
                futures::ready!(sink.poll_ready_unpin(cx))?;
                let (frame, kind) = outbox.pop_front().expect("the outbox holds a frame");
                let len = frame.len();
                sink.start_send_unpin(frame)?;
                *unflushed = true;
                if let Some(kind) = kind {
                    traffic.sent(kind, len);
                }
            }
            futures::ready!(sink.poll_flush_unpin(cx))?;
            *unflushed = false;
            std::task::Poll::Ready(Ok(()))
        })
        .await
    }

    #[cfg(not(feature = "browser"))]
    pub(crate) fn spawn_message_loop(
        self,
        runtime: &runtime::Handle,
        extra_logging: Option<Arc<Mutex<File>>>,
        keepalive: Keepalive,
    ) -> (
        JoinHandle<()>,
        mpsc::UnboundedReceiver<Result<ws::v2::ServerMessage, WsError>>,
        mpsc::UnboundedSender<ws::v2::ClientMessage>,
    ) {
        let (outgoing_send, outgoing_recv) = mpsc::unbounded();
        let (incoming_send, incoming_recv) = mpsc::unbounded();
        let handle = runtime.spawn(crate::work_observer::observed_task(
            crate::work_observer::SdkWork::Socket,
            self.message_loop(incoming_send, outgoing_recv, extra_logging, keepalive),
        ));
        (handle, incoming_recv, outgoing_send)
    }

    #[cfg(feature = "browser")]
    pub(crate) fn spawn_message_loop(
        self,
    ) -> (
        mpsc::UnboundedReceiver<Result<ws::v2::ServerMessage, WsError>>,
        mpsc::UnboundedSender<ws::v2::ClientMessage>,
    ) {
        let traffic = TrafficMetrics::new(&self.db_name);

        let (outgoing_tx, outgoing_rx) = mpsc::unbounded::<ws::v2::ClientMessage>();
        let (incoming_tx, incoming_rx) = mpsc::unbounded::<Result<ws::v2::ServerMessage, WsError>>();

        let (mut ws_writer, ws_reader) = self.sock.split();

        wasm_bindgen_futures::spawn_local(crate::work_observer::observed_task(crate::work_observer::SdkWork::Socket, async move {
            let mut incoming = ws_reader.fuse();
            let mut outgoing = outgoing_rx.fuse();

            loop {
                futures::select! {
                    // 1) inbound WS frames
                    inbound = incoming.next() => match inbound {
                        Some(Err(tokio_tungstenite_wasm::Error::ConnectionClosed)) | None => {
                            gloo_console::log!("Connection closed");
                            break;
                        },

                        Some(Ok(WebSocketMessage::Binary(bytes))) => {
                            // parse + forward into `incoming_tx`
                            let decoded = Self::decode_frame(&bytes);
                            traffic.received(decoded.as_ref().map_or("undecodable", server_message_kind), bytes.len());
                            match decoded {
                                Ok(msg) => if let Err(_e) = incoming_tx.unbounded_send(Ok(msg)) {
                                    gloo_console::warn!("Incoming receiver dropped.");
                                    break;
                                },
                                Err(e) => {
                                    let _ = incoming_tx.unbounded_send(Err(e));
                                    break;
                                },
                            }
                        },

                        Some(Ok(WebSocketMessage::Close(r))) => {
                            if let Some(ref frame) = r {
                                let _ = incoming_tx.unbounded_send(Err(WsError::Closed {
                                    code: frame.code.into(), reason: frame.reason.to_string(),
                                }));
                            }
                            let reason: String = if let Some(r) = r {
                                format!("{}:{:?}", r, r.code)
                            } else {String::default()};
                            gloo_console::warn!("Connection Closed.", reason);
                            let _ = ws_writer.close().await;
                            break;
                        },

                        Some(Err(e)) => {
                            gloo_console::warn!(
                                "Error reading message from read WebSocket stream: ",
                                format!("{:?}",e)
                            );
                            break;
                        },

                        Some(Ok(other)) => {
                            traffic.received("other", other.len());
                            gloo_console::warn!("Unexpected WebSocket message: ", format!("{:?}",other));
                        }
                    },

                    // 2) outbound messages
                    outbound = outgoing.next() => if let Some(client_msg) = outbound {
                        let kind = client_message_kind(&client_msg);
                        let raw = Self::encode_message(client_msg);
                        let len = raw.len();
                        if let Err(e) = ws_writer.send(raw).await {
                            gloo_console::warn!("Error sending outgoing message:", format!("{:?}",e));
                            break;
                        }
                        traffic.sent(kind, len);
                    } else {
                        // channel closed, so we're done  sending
                        if let Err(e) = ws_writer.close().await {
                            gloo_console::warn!("Error sending close frame:", format!("{:?}", e));
                        }
                        break;
                    },
                }
            }
        }));

        (incoming_rx, outgoing_tx)
    }
}

#[cfg(all(test, not(feature = "browser")))]
mod dialer_tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    /// A server on a local port that accepts one WebSocket upgrade, answering
    /// the subprotocol the SDK asks for.
    async fn accept_one(listener: TcpListener) {
        let (socket, _) = listener.accept().await.unwrap();
        let answer = |_: &Request, mut response: Response| {
            response.headers_mut().insert(
                http::header::SEC_WEBSOCKET_PROTOCOL,
                http::HeaderValue::from_static(ws::v2::BIN_PROTOCOL),
            );
            Ok(response)
        };
        let _socket = tokio_tungstenite::accept_hdr_async(socket, answer).await.unwrap();
    }

    #[tokio::test]
    async fn a_supplied_dialer_carries_the_websocket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = listener.local_addr().unwrap();
        let server = tokio::spawn(accept_one(listener));
        let dialed = Arc::new(Mutex::new(Vec::<Uri>::new()));
        let seen = Arc::clone(&dialed);
        let dialer: TcpDialer = Arc::new(move |uri| {
            seen.lock().unwrap().push(uri);
            Box::pin(TcpStream::connect(local))
        });
        // `.invalid` never resolves, so the socket opening proves the dialer
        // carried it.
        let host: Uri = "ws://spacetime.invalid:3000".parse().unwrap();
        let connected = WsConnection::connect(host, "db", None, None, WsParams::default(), WsTls::default(), Some(dialer)).await;
        assert!(connected.is_ok(), "{:?}", connected.err());
        server.await.unwrap();
        let dialed = dialed.lock().unwrap();
        assert_eq!(dialed.len(), 1);
        assert_eq!(dialed[0].host(), Some("spacetime.invalid"));
        assert_eq!(dialed[0].port_u16(), Some(3000));
    }

    #[tokio::test]
    async fn a_failed_dial_names_the_uri_and_the_error() {
        let dialer: TcpDialer = Arc::new(|_| {
            Box::pin(async { Err(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "proxy refused the tunnel")) })
        });
        let host: Uri = "ws://spacetime.invalid:3000".parse().unwrap();
        let failed = WsConnection::connect(host, "db", None, None, WsParams::default(), WsTls::default(), Some(dialer))
            .await
            .err()
            .expect("a failed dial ends the connect");
        let message = failed.to_string();
        assert!(matches!(failed, WsError::Dial { .. }), "{message}");
        assert!(message.contains("spacetime.invalid") && message.contains("proxy refused the tunnel"), "{message}");
    }
}

#[cfg(all(test, not(feature = "browser")))]
mod keepalive_tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    const KEEPALIVE: Keepalive = Keepalive { quiet: Duration::from_millis(50), deadline: Duration::from_millis(200) };

    /// A connection to a local server that accepted its upgrade, and the
    /// server's end of it.
    async fn connected() -> (WsConnection, WebSocketStream<TcpStream>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host: Uri = format!("ws://{}", listener.local_addr().unwrap()).parse().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let answer = |_: &Request, mut response: Response| {
                response.headers_mut().insert(
                    http::header::SEC_WEBSOCKET_PROTOCOL,
                    http::HeaderValue::from_static(ws::v2::BIN_PROTOCOL),
                );
                Ok(response)
            };
            tokio_tungstenite::accept_hdr_async(socket, answer).await.unwrap()
        });
        let client = WsConnection::connect(host, "db", None, None, WsParams::default(), WsTls::default(), None)
            .await
            .unwrap();
        (client, server.await.unwrap())
    }

    #[tokio::test]
    async fn a_far_end_that_stops_reading_ends_the_connection_naming_the_silence() {
        let (client, _server_held_unread) = connected().await;
        let (incoming_tx, mut incoming_rx) = mpsc::unbounded();
        let (_outgoing_tx, outgoing_rx) = mpsc::unbounded();
        let started = Instant::now();
        let looped = tokio::spawn(client.message_loop(incoming_tx, outgoing_rx, None, KEEPALIVE));
        let end = tokio::time::timeout(Duration::from_secs(5), incoming_rx.next())
            .await
            .expect("the silent connection is ended within its keepalive");
        let waited = started.elapsed();
        match end {
            Some(Err(end @ WsError::Silent { .. })) => {
                assert!(end.to_string().contains("not even the pong"), "{end}");
            }
            other => panic!("expected the silence as the connection's end, got {other:?}"),
        }
        assert!(waited >= KEEPALIVE.quiet + KEEPALIVE.deadline, "ended after {waited:?}");
        tokio::time::timeout(Duration::from_secs(1), looped).await.unwrap().unwrap();
    }

    /// A reducer call carrying `len` bytes of arguments.
    fn call_of(len: usize) -> ws::v2::ClientMessage {
        ws::v2::ClientMessage::CallReducer(ws::v2::CallReducer {
            request_id: 0,
            flags: ws::v2::CallReducerFlags::Default,
            reducer: "write".into(),
            args: Bytes::from(vec![0u8; len]),
        })
    }

    #[tokio::test]
    async fn a_far_end_that_stops_reading_while_a_send_waits_on_it_ends_the_connection() {
        let (client, _server_held_unread) = connected().await;
        let (incoming_tx, mut incoming_rx) = mpsc::unbounded();
        let (outgoing_tx, outgoing_rx) = mpsc::unbounded();
        // More than the socket buffers of both ends hold, so a send waits on a
        // far end that never takes it.
        for _ in 0..64 {
            outgoing_tx.unbounded_send(call_of(1 << 20)).unwrap();
        }
        let started = Instant::now();
        let looped = tokio::spawn(client.message_loop(incoming_tx, outgoing_rx, None, KEEPALIVE));
        let end = tokio::time::timeout(Duration::from_secs(5), incoming_rx.next())
            .await
            .expect("the silent connection is ended within its keepalive while a send waits on it");
        let waited = started.elapsed();
        match end {
            Some(Err(end @ WsError::Silent { .. })) => {
                assert!(end.to_string().contains("not even the pong"), "{end}");
            }
            other => panic!("expected the silence as the connection's end, got {other:?}"),
        }
        assert!(waited >= KEEPALIVE.quiet + KEEPALIVE.deadline, "ended after {waited:?}");
        tokio::time::timeout(Duration::from_secs(1), looped).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn queued_calls_reach_the_far_end_in_order_and_the_close_follows_them() {
        let (client, mut server) = connected().await;
        let (incoming_tx, _incoming_rx) = mpsc::unbounded();
        let (outgoing_tx, outgoing_rx) = mpsc::unbounded();
        let lens = [3, 1 << 20, 5];
        for len in lens {
            outgoing_tx.unbounded_send(call_of(len)).unwrap();
        }
        drop(outgoing_tx);
        let looped = tokio::spawn(client.message_loop(incoming_tx, outgoing_rx, None, KEEPALIVE));
        let mut sizes = Vec::new();
        let closed = loop {
            let frame = tokio::time::timeout(Duration::from_secs(5), server.next())
                .await
                .expect("the far end receives the client's frames")
                .expect("the socket is open")
                .expect("the frame reads");
            match frame {
                WebSocketMessage::Binary(bytes) => sizes.push(bytes.len()),
                WebSocketMessage::Close(_) => break true,
                _ => {}
            }
        };
        assert!(closed);
        let expected: Vec<usize> = lens.iter().map(|&len| WsConnection::encode_message(call_of(len)).len()).collect();
        assert_eq!(sizes, expected, "the calls arrive whole and in the order they were sent");
        tokio::time::timeout(Duration::from_secs(5), looped).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_far_end_that_answers_pings_and_sends_nothing_else_keeps_the_connection() {
        let (client, mut server) = connected().await;
        // The server reads its socket and so answers every ping, the way a
        // server busy with a long call still does, and sends nothing else.
        let reading = tokio::spawn(async move { while let Some(Ok(_)) = server.next().await {} });
        let (incoming_tx, mut incoming_rx) = mpsc::unbounded();
        let (_outgoing_tx, outgoing_rx) = mpsc::unbounded();
        let looped = tokio::spawn(client.message_loop(incoming_tx, outgoing_rx, None, KEEPALIVE));
        let heard = tokio::time::timeout((KEEPALIVE.quiet + KEEPALIVE.deadline) * 5, incoming_rx.next()).await;
        assert!(heard.is_err(), "the connection ended or received a message: {heard:?}");
        assert!(!looped.is_finished(), "the message loop ended while the server answered its pings");
        looped.abort();
        reading.abort();
    }
}
