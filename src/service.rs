use crate::models::{CatBreed, CatBreedDto, QueryOptions};
use anyhow::Result;
use scylla::client::session::Session;
use scylla::observability::history::{HistoryCollector, StructuredHistory};
use scylla::policies::load_balancing::NodeIdentifier::NodeAddress;
use scylla::policies::load_balancing::{LoadBalancingPolicy, SingleTargetLoadBalancingPolicy};
use scylla::statement::batch::Batch;
use scylla::statement::prepared::PreparedStatement;
use std::net::SocketAddr;
use std::sync::Arc;
use futures::StreamExt;
use uuid::Uuid;
// For now we are using anyhow result but in future we should do custom errors, for the users

// I think each of us can make statement for their endpoint prepared and add it to fields
// in service idk if this is how it should be done just my idea
pub struct Service {
    session: Session,
    prepared_insert: PreparedStatement,
    history_collector: Arc<HistoryCollector>,
}
impl Service {
    pub async fn new(session: Session) -> Result<Self> {
        // We have to decide if we want to have 1 history collector for all endpoints
        // or for each. They have not specified it in the docs so probably does not matter.
        let history_collector = Arc::new(HistoryCollector::new());

        let mut prepared_insert = session
            .prepare("INSERT INTO cat_ks.cat_breed (id, name, size) VALUES (uuid(), ?, ?)")
            .await?;

        prepared_insert.set_history_listener(history_collector.clone());

        Ok(Service {
            session,
            prepared_insert,
            history_collector,
        })
    }

    fn handle_debug_option(&self, debug: &Option<bool>, history_collector: &HistoryCollector) {
        if let Some(true) = debug {
            let structured_history: StructuredHistory =
                history_collector.clone_structured_history();
            println!("Query history: {}", structured_history)
        }
    }

    // I believe this works but there is problem with connecting to our other nodes,
    // as the driver believes that the other nodes are 172.42.0.3:9042, 172.42.0.4:9042
    // and not localhost:9043, localhost:9044 and when we try to connect to the other ip address
    // i get error that i cannot do that (idk some private docker network??) so if someone could
    // take a look at this.
    fn handle_node_option(&self, node: Option<String>) -> Option<Arc<dyn LoadBalancingPolicy>> {
        node.and_then(|node_str| node_str.parse::<SocketAddr>().ok())
            .map(|addr| SingleTargetLoadBalancingPolicy::new(NodeAddress(addr), None))
    }

    pub async fn insert(&self, cat_breed: CatBreedDto, options: QueryOptions) -> Result<()> {
        let mut ps = self.prepared_insert.clone();
        self.handle_debug_option(&options.debug, &self.history_collector);
        // If user gives a node parameter set load balancing policy for this query, if not
        // use session default policy. Here if handle_node_option returns None it clears policies
        // set earlier, but it is not a problem for our program as we use only session default policies
        ps.set_load_balancing_policy(self.handle_node_option(options.node));

        self.session.execute_unpaged(&ps, cat_breed).await?;

        Ok(())
    }

    pub async fn insert_batch(
        &self,
        cat_breeds: Vec<CatBreedDto>,
        options: QueryOptions,
    ) -> Result<()> {
        self.handle_debug_option(&options.debug, &self.history_collector);

        if cat_breeds.is_empty() {
            return Ok(());
        }

        let mut batch: Batch = Default::default();
        batch.set_history_listener(self.history_collector.clone());
        batch.set_load_balancing_policy(self.handle_node_option(options.node));

        for _ in &cat_breeds {
            batch.append_statement(self.prepared_insert.clone());
        }

        self.session.batch(&batch, cat_breeds).await?;

        Ok(())
    }


    pub async fn select_all(&self, options: QueryOptions) -> Result<Vec<CatBreedDto>> {
        let mut prepared: PreparedStatement = self.session
            // Table name hardcoded for now.
            .prepare("SELECT * FROM cat_ks.cat_breed")
            .await?;

        self.handle_debug_option(&options.debug, &self.history_collector);
        prepared.set_load_balancing_policy(self.handle_node_option(options.node));

        let mut rows_stream = self.session
            .execute_iter(prepared, &[])
            .await?
            .rows_stream::<CatBreed>()?;

        let mut result : Vec<CatBreedDto> = Vec::new();
        while let Some(next_row_res) = rows_stream.next().await {
            let c: CatBreed = next_row_res?;
            let name = c.name;
            let size = c.size;
            result.push(CatBreedDto{name, size});
        }

        Ok(result)
    }

    //Here should be implementation of 2 remaining endpoints.
}
