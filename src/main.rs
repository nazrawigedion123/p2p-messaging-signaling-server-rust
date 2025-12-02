// src/main.rs
mod handler;
mod model;

use actix_web::{web::{self, ServiceConfig}, HttpRequest, HttpResponse};
use shuttle_actix_web::ShuttleActixWeb;
use std::sync::Arc;
use dashmap::DashMap;

// Import PeerState from handler to define the PeerMap type alias
use crate::handler::PeerState;

// Define the PeerMap type alias, matching handler.rs
pub type PeerMap = Arc<DashMap<String, PeerState>>;

async fn websocket(
    req: HttpRequest,
    body: web::Payload,
    peers: web::Data<PeerMap>,
) -> actix_web::Result<HttpResponse> {
    let (response, session, msg_stream) = actix_ws::handle(&req, body)?;

    // Clone the peers for the handler
    let peers = peers.get_ref().clone();

    // Spawn the connection handler
    actix_web::rt::spawn(handler::handle_connection(session, msg_stream, peers));

    Ok(response)
}

#[shuttle_runtime::main]
async fn main() -> ShuttleActixWeb<impl FnOnce(&mut ServiceConfig) + Send + Clone + 'static> {
    let peers: PeerMap = Arc::new(DashMap::new());
    let app_state = web::Data::new(peers);

    let config = move |cfg: &mut ServiceConfig| {
        cfg.service(
            web::resource("/ws")
                .app_data(app_state)
                .route(web::get().to(websocket)),
        );
    };

    println!("Signaling server successfully configured. Returning config to Shuttle.");
    Ok(config.into())
}