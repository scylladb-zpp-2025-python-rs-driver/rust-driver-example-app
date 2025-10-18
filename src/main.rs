mod errors;
mod handlers;
mod models;
mod service;

use anyhow::Result;
use axum::{Router, routing::post};
use handlers::{
    insert_handler,
    //read_chunks_handler, read_paged_handler, metadata_handler};
};
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use std::sync::Arc;
use crate::handlers::insert_batch_handler;

#[tokio::main]
async fn main() -> Result<()> {
    // For now hardcoded node address
    let session: Session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .build()
        .await?;

    //idk how to name it, we can change it later
    //also idk if we should have this in main, but works for now
    session.query_unpaged("CREATE KEYSPACE IF NOT EXISTS cat_ks WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 1}", &[]).await?;

    session
        .query_unpaged(
            "CREATE TABLE IF NOT EXISTS cat_ks.cat_breed (id uuid, name text, size int, primary key (id))",
            &[],
        )
        .await?;

    let service = service::Service::new(session).await?;

    let service = Arc::new(service);

    // Create router with shared state
    let app = Router::new()
        .route("/insert_batch", post(insert_batch_handler))
        .route("/insert", post(insert_handler))
        .with_state(service);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
    axum::serve(listener, app).await.unwrap();

    Ok(())
}
