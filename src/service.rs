use crate::models::{CatBreed, CatBreedDto, QueryOptions};
use anyhow::{Ok, Result};
use scylla::client::session::Session;
use scylla::observability::history::{HistoryCollector, StructuredHistory};
use scylla::policies::load_balancing::NodeIdentifier::NodeAddress;

use scylla::client::pager::TypedRowStream;
use scylla::policies::load_balancing::{LoadBalancingPolicy, SingleTargetLoadBalancingPolicy};
use scylla::response::PagingState;
use scylla::statement::Statement;
use scylla::statement::batch::Batch;
use scylla::statement::prepared::PreparedStatement;
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::sync::Arc;
// For now we are using anyhow result but in future we should do custom errors, for the users

// I think each of us can make statement for their endpoint prepared and add it to fields
// in service idk if this is how it should be done just my idea
pub struct Service {
    session: Session,
    prepared_insert: PreparedStatement,
    prepared_read: PreparedStatement,
    prepared_select: PreparedStatement,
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

        let mut prepared_read = session
            .prepare(Statement::new("SELECT * FROM cat_ks.cat_breed").with_page_size(3))
            .await?;

        prepared_read.set_history_listener(history_collector.clone());

        let mut prepared_select = session.prepare("SELECT * FROM cat_ks.cat_breed").await?;

        prepared_select.set_is_idempotent(true);
        prepared_select.set_history_listener(history_collector.clone());

        Ok(Service {
            session,
            prepared_insert,
            prepared_read,
            prepared_select,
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

    pub async fn read_page(&self, page: usize) -> Result<String> {
        let mut paging_state = PagingState::start();

        let mut page_idx = 0;

        let mut breeds = Vec::new();
        loop {
            page_idx += 1;
            let (res, paging_state_response) = self
                .session
                .execute_single_page(&self.prepared_read, &[], paging_state)
                .await?;

            match paging_state_response.into_paging_control_flow() {
                ControlFlow::Break(()) => break,
                ControlFlow::Continue(new_paging_state) => {
                    paging_state = new_paging_state;
                }
            }
            if page_idx == page {
                for row in res.into_rows_result()?.rows::<CatBreed>()? {
                    let breed = row?;
                    breeds.push(breed);
                }
            }
        }
        if breeds.is_empty() {
            return Err(anyhow::Error::msg("Page not found"));
        }
        let mut result = String::new();
        result.push_str(format!("Page: {}\n", page).as_str());

        let mut total = 0;
        for breed in breeds {
            result.push_str(
                format!(
                    "id : '{}', name: '{}', size: '{}'\n",
                    breed.id, breed.name, breed.size
                )
                .as_str(),
            );
            total += breed.size;
        }

        result.push_str(format!("All these cats together weigh: {}!!!\n", total).as_str());
        Ok(result)
    }

    // In case it's ok to store everything in one vector.
    // pub async fn select_all(&self, options: QueryOptions) -> Result<Vec<CatBreedDto>> {
    //     let mut prepared = self.prepared_select.clone();
    //     self.handle_debug_option(&options.debug, &self.history_collector);
    //     prepared.set_load_balancing_policy(self.handle_node_option(options.node));
    //
    //     let mut rows_stream = self
    //         .session
    //         .execute_iter(prepared, &[])
    //         .await?
    //         .rows_stream::<CatBreed>()?;
    //
    //     let mut result: Vec<CatBreedDto> = Vec::new();
    //     while let Some(next_row_res) = rows_stream.next().await {
    //         let c: CatBreed = next_row_res?;
    //         result.push(c.into());
    //     }
    //
    //     Ok(result)
    // }

    pub async fn select_all(&self, options: QueryOptions) -> Result<TypedRowStream<CatBreed>> {
        let prepared = self.prepared_select.clone();
        self.handle_debug_option(&options.debug, &self.history_collector);

        let rows_stream = self
            .session
            .execute_iter(prepared, &[])
            .await?
            .rows_stream::<CatBreed>()?;

        Ok(rows_stream)
    }

    // Here should be implementation of 1 remaining endpoint.
}
