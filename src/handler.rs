// src/handler.rs
use crate::model::{PeerInfo, SignalMessage};
use futures::StreamExt;
use tokio::sync::mpsc;
use actix_ws::Message;
use uuid::Uuid;
use std::sync::Arc;
use dashmap::DashMap;

// Type aliases for cleaner code
pub type Peers = Arc<DashMap<String, PeerState>>;

#[derive(Debug)]
pub struct PeerState {
    pub tx: mpsc::UnboundedSender<String>,
    pub username: Option<String>,
    pub room: Option<String>,
}

pub async fn handle_connection(
    mut session: actix_ws::Session,
    mut msg_stream: actix_ws::MessageStream,
    peers: Peers,
) {
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    
    let peer_id = Uuid::new_v4().to_string();
    println!("{} connected, awaiting login", peer_id);

    // Spawn a task to send messages from the channel to the WebSocket
    let mut session_clone = session.clone();
    actix_web::rt::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if session_clone.text(msg).await.is_err() {
                break;
            }
        }
    });

    // Wait for the initial login message
    let mut username: Option<String> = None;

    if let Some(Ok(msg)) = msg_stream.next().await {
        match msg {
            Message::Text(text) => {
                if let Ok(signal_msg) = serde_json::from_str::<SignalMessage>(&text) {
                    if let SignalMessage::Login { username: login_username } = signal_msg {
                        username = Some(login_username);
                    } else {
                        eprintln!("{} first message was not a login, disconnecting.", peer_id);
                    }
                } else {
                    eprintln!("Failed to parse initial message from {}: {}", peer_id, text);
                }
            }
            Message::Close(_) => {
                println!("{} disconnected during initial handshake", peer_id);
            }
            _ => {}
        }
    } else {
        eprintln!("{} disconnected before sending initial message.", peer_id);
    }

    if let Some(user) = username {
        peers.insert(peer_id.clone(), PeerState {
            tx,
            username: Some(user.clone()),
            room: None,
        });
        println!("{} logged in as {}", peer_id, user);

        // Handle incoming messages
        while let Some(Ok(msg)) = msg_stream.next().await {
            match msg {
                Message::Text(text) => {
                    if let Ok(signal_msg) = serde_json::from_str::<SignalMessage>(&text) {
                        process_message(&peer_id, signal_msg, &peers).await;
                    } else {
                        eprintln!("Failed to parse message from {}: {}", peer_id, text);
                    }
                }
                Message::Ping(bytes) => {
                    if session.pong(&bytes).await.is_err() {
                        break;
                    }
                }
                Message::Close(_) => {
                    break;
                }
                _ => {}
            }
        }
    }

    // Cleanup
    if let Some((_, state)) = peers.remove(&peer_id) {
        if let Some(room) = state.room {
            broadcast_peer_left(&room, &peer_id, &peers).await;
        }
    }
    println!("{} disconnected", peer_id);
    
    let _ = session.close(None).await;
}

async fn process_message(peer_id: &str, msg: SignalMessage, peers: &Peers) {
    match msg {
        SignalMessage::Login { username } => {
            if let Some(mut peer) = peers.get_mut(peer_id) {
                peer.username = Some(username);
                println!("{} logged in as {:?}", peer_id, peer.username);
            }
        }
        SignalMessage::Join { room } => {
            let mut old_room = None;
            let mut username = String::new();
            
            if let Some(mut peer) = peers.get_mut(peer_id) {
                old_room = peer.room.clone();
                peer.room = Some(room.clone());
                username = peer.username.clone().unwrap_or_else(|| "Anonymous".to_string());
            }

            if let Some(r) = old_room {
                broadcast_peer_left(&r, peer_id, peers).await;
            }

            // Notify others in the new room
            broadcast_peer_joined(&room, peer_id, &username, peers).await;

            // Send existing peers in the room to the joining peer
            let existing_peers = peers.iter()
                .filter(|p| p.key() != peer_id && p.room.as_deref() == Some(&room))
                .map(|p| PeerInfo {
                    peer_id: p.key().clone(),
                    username: p.username.clone().unwrap_or_else(|| "Anonymous".to_string()),
                })
                .collect();
            
            send_message(peer_id, SignalMessage::ExistingPeers { peers: existing_peers }, peers).await;
        }
        SignalMessage::Signal { target, data } => {
            // Forward the signal to the target peer with the sender's ID
            send_message(&target, SignalMessage::Signal { target: peer_id.to_string(), data }, peers).await;
        }
        _ => {}
    }
}

async fn broadcast_peer_joined(room: &str, peer_id: &str, username: &str, peers: &Peers) {
    let msg = SignalMessage::PeerJoined {
        peer_id: peer_id.to_string(),
        username: username.to_string(),
    };
    broadcast_to_room(room, msg, peer_id, peers).await;
}

async fn broadcast_peer_left(room: &str, peer_id: &str, peers: &Peers) {
    let msg = SignalMessage::PeerLeft {
        peer_id: peer_id.to_string(),
    };
    broadcast_to_room(room, msg, peer_id, peers).await;
}

async fn broadcast_to_room(room: &str, msg: SignalMessage, exclude_peer_id: &str, peers: &Peers) {
    let json = serde_json::to_string(&msg).unwrap();
    for peer in peers.iter() {
        if peer.key() != exclude_peer_id && peer.room.as_deref() == Some(room) {
             let _ = peer.tx.send(json.clone());
        }
    }
}

async fn send_message(peer_id: &str, msg: SignalMessage, peers: &Peers) {
    if let Some(peer) = peers.get(peer_id) {
        let json = serde_json::to_string(&msg).unwrap();
        let _ = peer.tx.send(json);
    }
}
