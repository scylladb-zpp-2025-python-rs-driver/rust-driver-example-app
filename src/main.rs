mod errors;
mod handlers;
mod models;
mod service;
mod traits;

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

    // Drop existing tables first to ensure clean recreation
    session
        .query_unpaged("DROP TABLE IF EXISTS cat_ks.cat", &[])
        .await?;

    session
        .query_unpaged("DROP TABLE IF EXISTS cat_ks.cat_breed", &[])
        .await?;

    // Create User Defined Type for RegisteredNumber
    session
        .query_unpaged(
            "CREATE TYPE IF NOT EXISTS cat_ks.registered_number (country_id int, local_number int)",
            &[],
        )
        .await?;

    // Create cat table using the UDT
    session
           .query_unpaged(
               "CREATE TABLE cat_ks.cat(id uuid, name text, registered_number cat_ks.registered_number, primary key (id))",
               &[],
           )
           .await?;

    // Create cat_breed table
    session
        .query_unpaged(
            "CREATE TABLE cat_ks.cat_breed (id uuid, name text, size int, primary key (id))",
            &[],
        )
        .await?;

    // Insert sample data for cat table using UDT syntax
    session
           .query_unpaged(
               "INSERT INTO cat_ks.cat (id, name, registered_number) VALUES (uuid(), 'Patch', {country_id: 2313311, local_number: 11111})",
               &[],
           )
           .await?;

    session
           .query_unpaged(
               "INSERT INTO cat_ks.cat (id, name, registered_number) VALUES (uuid(), 'Fluffy', {country_id: 1234567, local_number: 98765})",
               &[],
           )
           .await?;

    session
           .query_unpaged(
               "INSERT INTO cat_ks.cat (id, name, registered_number) VALUES (uuid(), 'Puffy', {country_id: 5555555, local_number: 12345})",
               &[],
           )
           .await?;
    session
           .query_unpaged(
               "INSERT INTO cat_ks.cat (id, name, registered_number) VALUES (uuid(), 'PLayboy', {country_id: 5555555, local_number: 12345})",
               &[],
           )
           .await?;
    session
           .query_unpaged(
               "INSERT INTO cat_ks.cat (id, name, registered_number) VALUES (uuid(), 'Pumba', {country_id: 5555555, local_number: 12345})",
               &[],
           )
           .await?;
    session
            .query_unpaged(
                "INSERT INTO cat_ks.cat (id, name, registered_number) VALUES (uuid(), 'Roomba', {country_id: 5555555, local_number: 12345})",
                &[],
            )
            .await?;

    // Insert sample data for cat_breed table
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
