use std::net::SocketAddr;
use axum_server::tls_rustls::RustlsConfig;
use axum::{
    Router, extract::{
        Path, State, ws::{Message, WebSocket, WebSocketUpgrade}
    }, http::{Method, header::{ACCEPT, AUTHORIZATION}}, response::{IntoResponse, Response}, routing::get
};
use futures_util::{
    stream::{SplitSink, SplitStream},
    SinkExt, StreamExt,
};
use std::{
    collections::HashMap,
    // net::SocketAddr,
    sync::Arc,
};
use tokio::sync::{
    mpsc::{self, Receiver, Sender},
    Mutex,
};
use tower_http::cors::{CorsLayer, AllowOrigin};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};
use uuid::Uuid;

// Type alias for the MPSC Sender used to send messages back to a specific client
type ClientSender = Sender<String>;

// RoomState: A map of connected clients in a specific room
// Key: Client ID (UUID)
// Value: Sender channel to send messages back to that client
type RoomState = Arc<Mutex<HashMap<Uuid, ClientSender>>>;

// AppState: A map of all rooms currently active on the server
// Key: Room ID (String)
// Value: The RoomState (PeerMap) for that room
type RoomMap = Arc<Mutex<HashMap<String, RoomState>>>;

// Application State
#[derive(Clone)]
struct AppState {
    room_map: RoomMap,
}


#[tokio::main]
async fn main() {
tracing_subscriber::registry()
        .with(tracing_subscriber::EnvFilter::new(
            std::env::var("RUST_LOG").unwrap_or_else(|_| "webrtc_signaling_server=debug,tower_http=debug".to_string()),
        ))
        .with(tracing_subscriber::fmt::layer())
        .init();

    let state = AppState {
        room_map: RoomMap::default(),
    };

    let cors = CorsLayer::new()
        .allow_methods([Method::GET, Method::POST])
        .allow_origin(AllowOrigin::list([
            "http://localhost:5000".parse().unwrap(),
            "https://localhost:5000".parse().unwrap(),
            "http://127.0.0.1:5000".parse().unwrap(),
            "https://127.0.0.1:5000".parse().unwrap(),
            "http://192.168.205.48:5173".parse().unwrap(),
            "https://192.168.205.48:5173".parse().unwrap(),
        ]))
        .allow_headers([AUTHORIZATION, ACCEPT]);


    let app = Router::new()
        // The endpoint now includes a room_id path parameter: /ws/:room_id
        .route("/ws/:room_id", get(ws_handler))
        .layer(cors)
        .with_state(state);


    let http = tokio::spawn(http_server(app.clone(), 3000));
    let https = tokio::spawn(https_server(app, 3443));

    let _ = tokio::join!(http, https);
}

async fn http_server(router: axum::Router, port: u16) {
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!("Http server started at port {}", addr.port());
    axum_server::bind(addr)
        .serve(router.into_make_service())
        .await
        .unwrap();
}

async fn https_server(router: axum::Router, port: u16) {
      let config = RustlsConfig::from_pem_file(
        ".local/localhost.pem",
        ".local/localhost-key.pem",
    )
    .await
    .unwrap();
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    tracing::info!("Https server started at {}", addr.port());
    axum_server::bind_rustls(addr, config)
        .serve(router.into_make_service())
        .await
        .unwrap();
}

// Handler for the WebSocket connection upgrade, extracting the room_id
async fn ws_handler(
    ws: WebSocketUpgrade,
    Path(room_id): Path<String>,
    State(state): State<AppState>,
) -> Response {
    ws.on_upgrade(move |socket| handle_socket(socket, state, room_id))
}

// Core logic for handling an individual WebSocket connection within a room
async fn handle_socket(socket: WebSocket, state: AppState, room_id: String) {
    let client_id = Uuid::new_v4();
    tracing::info!("Client {} joining room: {}", client_id, room_id);

    // Get or create the room state
    let room_state = {
        let mut map = state.room_map.lock().await;
        map.entry(room_id.clone())
            .or_insert_with(|| Arc::new(Mutex::new(HashMap::new())))
            .clone()
    };

    let (mut sender, mut receiver) = socket.split();
    let (tx, mut rx): (ClientSender, Receiver<String>) = mpsc::channel(100);

    // Insert the new client's sender into the room state
    room_state.lock().await.insert(client_id, tx.clone());

    // --- Task 1: Sending messages from MPSC channel to the WebSocket sink ---
    let mut send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if sender.send(Message::Text(msg)).await.is_err() {
                break;
            }
        }
    });

    // --- Task 2: Receiving messages from the client's WebSocket stream (main signaling logic) ---
    while let Some(Ok(msg)) = receiver.next().await {
        if let Message::Text(text) = msg {
            // Prepend the sender's ID and room ID to the message payload before relaying
            // The format is now: {"senderId": "...", "room_id": "...", "payload": {...}}
            let message_to_relay = format!(
                "{{\"senderId\":\"{}\", \"room_id\":\"{}\", \"payload\":{}}}",
                client_id, room_id, text
            );

            // Relay the message to all other peers in the same room
            let peers = room_state.lock().await;
            for (&peer_id, peer_tx) in peers.iter() {
                if peer_id != client_id {
                    // Only send to others
                    if peer_tx.send(message_to_relay.clone()).await.is_err() {
                        tracing::warn!("Failed to send message to peer: {}", peer_id);
                        // The receiving task (Task 1 for the peer) has likely closed,
                        // but we will clean up the peer's entry upon its disconnection loop
                    }
                }
            }
        }
    }

    // --- Cleanup on disconnection ---

    // Stop the sending task
    send_task.abort();

    // Remove the client from the room
    room_state.lock().await.remove(&client_id);
    tracing::info!("Client {} left room: {}", client_id, room_id);

    // If the room is now empty, clean up the room itself from the AppState map
    let is_room_empty = room_state.lock().await.is_empty();
    if is_room_empty {
        state.room_map.lock().await.remove(&room_id);
        tracing::info!("Room {} is now empty and removed.", room_id);
    }
}