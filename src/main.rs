mod handler;
mod model;

use std::sync::Arc;
use dashmap::DashMap;
use warp::Filter;

// Import PeerState from handler to define the PeerMap type alias
use crate::handler::PeerState;

// Define the PeerMap type alias, matching handler.rs
pub type PeerMap = Arc<DashMap<String, PeerState>>;

// Use the Shuttle entry point macro and the correct return type (Removed ServiceResult)
#[shuttle_runtime::main]
async fn main() -> shuttle_warp::ShuttleWarp<(impl warp::Reply,)> {
    let peers: PeerMap = Arc::new(DashMap::new());
    
    // Cloning peers for the filter closure
    let peers_filter = warp::any().map(move || peers.clone());

    let chat = warp::path("ws")
        .and(warp::ws())
        .and(peers_filter)
        .map(|ws: warp::ws::Ws, peers| {
            // The upgrade handler is moved into a new task by warp
            ws.on_upgrade(move |socket| handler::handle_connection(socket, peers))
        });

    // Shuttle handles running the server (warp::serve().run()), so we just return the filter.
    println!("Signaling server successfully configured. Returning Filter to Shuttle.");

    Ok(chat.boxed().into())
}