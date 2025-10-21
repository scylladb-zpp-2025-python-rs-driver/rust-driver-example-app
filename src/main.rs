mod errors;
mod handlers;
mod models;
mod service;

use anyhow::Result;
use axum::{Router, routing::get, routing::post};
use handlers::{insert_handler, metadata_handler, read_handler, select_all_handler};
use scylla::client::execution_profile::ExecutionProfile;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::policies::load_balancing;
use scylla::policies::retry::DefaultRetryPolicy;
use scylla::statement::Consistency;
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    let execution_profile = ExecutionProfile::builder()
        .consistency(Consistency::LocalQuorum)
        .request_timeout(Some(Duration::from_secs(10)))
        .load_balancing_policy(Arc::new(load_balancing::DefaultPolicy::default()))
        .retry_policy(Arc::new(DefaultRetryPolicy::new()))
        .build();

    let handle = execution_profile.into_handle();

    // For now hardcoded node address, later add env variable
    let session: Session = SessionBuilder::new()
        .known_node("127.0.0.2:9042")
        .default_execution_profile_handle(handle.clone())
        .build()
        .await?;
    
    session.query_unpaged("CREATE KEYSPACE IF NOT EXISTS cat_ks WITH REPLICATION = {'class' : 'SimpleStrategy', 'replication_factor' : 2}", &[]).await?;

    session
        .query_unpaged(
            "CREATE TABLE IF NOT EXISTS cat_ks.cat(id uuid, name text, registered_number text, primary key (id))",
            &[],
        )
        .await?;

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
        .route("/insert", post(insert_handler))
        .route("/read", get(read_handler))
        .route("/select_all", get(select_all_handler))
        .route("/metadata", get(metadata_handler))
        .with_state(service);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await.unwrap();
    axum::serve(listener, app).await.unwrap();

    Ok(())
}
