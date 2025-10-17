mod service;
mod models;

use anyhow::Result;
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use crate::models::CatBreed;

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

    Ok(())
}
