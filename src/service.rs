use crate::models::{CatBreed, CatBreedDto, OneOrMany, QueryOptions};
use anyhow::{Ok, Result};
use futures::StreamExt;
use scylla::client::session::Session;
use scylla::observability::history::{HistoryCollector, StructuredHistory};
use scylla::policies::load_balancing::NodeIdentifier::NodeAddress;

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

        Ok(Service {
            session,
            prepared_insert,
            prepared_read,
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

    fn handle_node_option(&self, node: Option<String>) -> Option<Arc<dyn LoadBalancingPolicy>> {
        node.and_then(|node_str| node_str.parse::<SocketAddr>().ok())
            .map(|addr| SingleTargetLoadBalancingPolicy::new(NodeAddress(addr), None))
    }

    async fn insert_one(&self, cat_breed: CatBreedDto, options: QueryOptions) -> Result<()> {
        let mut ps = self.prepared_insert.clone();
        // If user gives a node parameter set load balancing policy for this query, if not
        // use session default policy. Here if handle_node_option returns None it clears policies
        // set earlier, but it is not a problem for our program as we use only session default policies
        let load_balance_policy = self.handle_node_option(options.node);
        ps.set_load_balancing_policy(load_balance_policy);

        self.session.execute_unpaged(&ps, cat_breed).await?;

        Ok(())
    }

    pub async fn insert_many(
        &self,
        cat_breeds: Vec<CatBreedDto>,
        options: QueryOptions,
    ) -> Result<()> {
        if cat_breeds.is_empty() {
            return Ok(());
        }

        let mut batch: Batch = Default::default();
        batch.set_history_listener(self.history_collector.clone());

        let load_balance_policy = self.handle_node_option(options.node);
        batch.set_load_balancing_policy(load_balance_policy);

        for _ in &cat_breeds {
            batch.append_statement(self.prepared_insert.clone());
        }

        self.session.batch(&batch, cat_breeds).await?;

        Ok(())
    }

    pub async fn insert(
        &self,
        payload: OneOrMany<CatBreedDto>,
        options: QueryOptions,
    ) -> Result<()> {
        self.handle_debug_option(&options.debug, &self.history_collector);

        match payload {
            OneOrMany::One(cat_breed) => self.insert_one(cat_breed, options).await?,
            OneOrMany::Many(cat_breeds) => self.insert_many(cat_breeds, options).await?,
        }

        Ok(())
    }

    pub async fn read_page(&self, options: QueryOptions) -> Result<String> {
        self.handle_debug_option(&options.debug, &self.history_collector);
        let mut ps = self.prepared_read.clone();
        ps.set_load_balancing_policy(self.handle_node_option(options.node));
        let mut paging_state = PagingState::start();

        let mut page_idx = 0;

        let mut breeds = Vec::new();
        let page = options.page.unwrap_or(0);
        loop {
            let (res, paging_state_response) = self
                .session
                .execute_single_page(&ps, &[], paging_state)
                .await?;

            if page_idx == page {
                for row in res.into_rows_result()?.rows::<CatBreed>()? {
                    let breed = row?;
                    breeds.push(breed);
                }
            }
            match paging_state_response.into_paging_control_flow() {
                ControlFlow::Break(()) => break,
                ControlFlow::Continue(new_paging_state) => {
                    paging_state = new_paging_state;
                }
            }
            page_idx += 1;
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

    pub async fn select_all(&self, options: QueryOptions) -> Result<Vec<CatBreedDto>> {
        let mut prepared: PreparedStatement = self
            .session
            // Table name hardcoded for now.
            .prepare("SELECT * FROM cat_ks.cat_breed")
            .await?;

        self.handle_debug_option(&options.debug, &self.history_collector);
        prepared.set_load_balancing_policy(self.handle_node_option(options.node));

        let mut rows_stream = self
            .session
            .execute_iter(prepared, &[])
            .await?
            .rows_stream::<CatBreed>()?;

        let mut result: Vec<CatBreedDto> = Vec::new();
        while let Some(next_row_res) = rows_stream.next().await {
            let c: CatBreed = next_row_res?;
            let name = c.name;
            let size = c.size;
            result.push(CatBreedDto { name, size });
        }

        Ok(result)
    }

    // Here should be implementation of 1 remaining endpoint.
}
