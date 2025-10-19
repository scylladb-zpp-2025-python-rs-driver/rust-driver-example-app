mod errors;
mod handlers;
mod models;
mod responses;
mod service;

use anyhow::Result;
use axum::{Router, routing::get, routing::post};
use handlers::{insert_batch_handler, insert_handler, read_handler};
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use std::sync::Arc;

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
        .query_unpaged("DROP TABLE IF EXISTS cat_ks.cat_breed", &[])
        .await?;
    session
        .query_unpaged(
            "CREATE TABLE IF NOT EXISTS cat_ks.cat_breed (id uuid, name text, size int, primary key (id))",
            &[],
        )
        .await?;
    session
        .query_unpaged(
            "INSERT INTO cat_ks.cat_breed (id, name, size) VALUES (uuid(), 'Siamese', 1)",
            &[],
        )
        .await?;
    session
        .query_unpaged(
            "INSERT INTO cat_ks.cat_breed (id, name, size) VALUES (uuid(), 'Persian', 2)",
            &[],
        )
        .await?;
    session
        .query_unpaged(
            "INSERT INTO cat_ks.cat_breed (id, name, size) VALUES (uuid(), 'Maine Coon', 3)",
            &[],
        )
        .await?;
    session
        .query_unpaged(
            "INSERT INTO cat_ks.cat_breed (id, name, size) VALUES (uuid(), 'Bengal', 2)",
            &[],
        )
        .await?;
    session
        .query_unpaged(
            "INSERT INTO cat_ks.cat_breed (id, name, size) VALUES (uuid(), 'Ragdoll', 3)",
            &[],
        )
        .await?;
    session
        .query_unpaged(
            "INSERT INTO cat_ks.cat_breed (id, name, size) VALUES (uuid(), 'Sphynx', 1)",
            &[],
        )
        .await?;

    let service = service::Service::new(session).await?;

    let service = Arc::new(service);

    // Create router with shared state
    let app = Router::new()
        .route("/insert_batch", post(insert_batch_handler))
        .route("/insert", post(insert_handler))
        .route("/read/{page}", get(read_handler))
        .with_state(service);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
    axum::serve(listener, app).await.unwrap();

    Ok(())
}
