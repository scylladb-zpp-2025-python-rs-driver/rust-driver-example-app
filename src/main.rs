mod errors;
mod handlers;
mod models;
mod service;

use anyhow::Result;
use axum::{Router, routing::post, routing::get};
use handlers::{
    insert_handler,
    //read_chunks_handler, read_paged_handler, metadata_handler};
};
use axum::{Router, routing::post};
use handlers::{insert_batch_handler, insert_handler};
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::policies::load_balancing;
use scylla::policies::retry::DefaultRetryPolicy;
use scylla::statement::Consistency;
use std::sync::Arc;
use std::time::Duration;
use crate::handlers::{insert_batch_handler, select_all_handler};

#[tokio::main]
async fn main() -> Result<()> {
    let execution_profile = ExecutionProfile::builder()
        .consistency(Consistency::LocalQuorum)
        .request_timeout(Some(Duration::from_secs(10)))
        .load_balancing_policy(Arc::new(load_balancing::DefaultPolicy::default()))
        .retry_policy(Arc::new(DefaultRetryPolicy::default()))
        .build();

    let handle = execution_profile.into_handle();

    // For now hardcoded node address, later add env variable
    let session: Session = SessionBuilder::new()
        .known_node("127.0.0.1:9042")
        .default_execution_profile_handle(handle.clone())
        .build()
        .await?;

    //idk how to name it, we can change it later
    //also idk if we should have this in main, but works for now
    session.query_unpaged("CREATE KEYSPACE IF NOT EXISTS cat_ks WITH REPLICATION = {'class' : 'NetworkTopologyStrategy', 'replication_factor' : 2}", &[]).await?;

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
        .route("/select_all", get(select_all_handler))
        .with_state(service);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
    axum::serve(listener, app).await.unwrap();

    Ok(())
}
