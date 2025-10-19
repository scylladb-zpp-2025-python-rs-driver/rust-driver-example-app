use crate::models::CatBreed;
use crate::models::{CreateCatBreedDto, QueryOptions};
use anyhow::Result;
use scylla::client::session::Session;
use scylla::observability::history::{HistoryCollector, StructuredHistory};
use scylla::policies::load_balancing::NodeIdentifier::NodeAddress;
use scylla::policies::load_balancing::SingleTargetLoadBalancingPolicy;
use scylla::response::PagingState;
use scylla::statement::Statement;
use scylla::statement::batch::Batch;
use scylla::statement::prepared::PreparedStatement;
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

    fn apply_options(
        ps: &mut PreparedStatement,
        history_collector: &HistoryCollector,
        options: QueryOptions,
    ) {
        // We have to fix this (sometimes works)
        if let Some(node_str) = options.node {
            if let Ok(addr) = node_str.parse() {
                let load_balancing_policy =
                    SingleTargetLoadBalancingPolicy::new(NodeAddress(addr), None);
                ps.set_load_balancing_policy(Some(load_balancing_policy));
            }
        }

        if let Some(true) = options.debug {
            let structured_history: StructuredHistory =
                history_collector.clone_structured_history();
            println!("Query history: {}", structured_history)
        }
    }

    pub async fn insert(&self, row: CreateCatBreedDto, options: QueryOptions) -> Result<()> {
        let mut ps = self.prepared_insert.clone();
        Self::apply_options(&mut ps, &self.history_collector, options);

        self.session.execute_unpaged(&ps, row).await?;

        Ok(())
    }

    pub async fn insert_batch(
        &self,
        rows: Vec<CreateCatBreedDto>,
        options: QueryOptions,
    ) -> Result<()> {
        let mut ps = self.prepared_insert.clone();
        Self::apply_options(&mut ps, &self.history_collector, options);

        if rows.is_empty() {
            return Ok(());
        }

        let mut batch: Batch = Default::default();

        for _ in &rows {
            batch.append_statement(ps.clone());
        }

        self.session.batch(&batch, rows).await?;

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

    //Here should be implementation of our 4 enpoints that are listed in docs
}
