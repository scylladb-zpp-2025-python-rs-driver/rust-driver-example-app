use crate::models::{Cat, CatBreed, CatBreedDto, OneOrMany, QueryOptions,
    TableSelector, ColumnInfoDto, TableMetadataDto, IndexInfoDto};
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
use std::collections::HashMap;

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
            .prepare(Statement::new("SELECT * FROM cat_ks.cat").with_page_size(3))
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

        let mut cats = Vec::new();
        let page = options.page.unwrap_or(0);
        loop {
            let (res, paging_state_response) = self
                .session
                .execute_single_page(&ps, &[], paging_state)
                .await?;

            if page_idx == page {
                for row in res.into_rows_result()?.rows::<Cat>()? {
                    let cat = row?;
                    cats.push(cat);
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
        if cats.is_empty() {
            return Err(anyhow::Error::msg("Page not found"));
        }
        let mut result = String::new();
        result.push_str(format!("Page: {}\n", page).as_str());

        for cat in cats {
            result.push_str(
                format!(
                    "name: '{}', country_id: '{}', local_number: '{}', \n",
                    cat.name, cat.registered_number.country_id, cat.registered_number.local_number
                )
                .as_str(),
            );
        }

        // result.push_str(format!("All these cats together weigh: {}!!!\n", total).as_str());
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

    pub async fn table_metadata(&self,  selector: TableSelector, options: QueryOptions)
        -> Result<TableMetadataDto> {
        self.handle_debug_option(&options.debug, &self.history_collector);

        let mut ps_columns: PreparedStatement = self
            .session
            .prepare("SELECT column_name, kind, position, type, clustering_order \
                FROM system_schema.columns \
                WHERE keyspace_name = ? AND table_name = ?",
            )
            .await?;
        ps_columns.set_history_listener(self.history_collector.clone());
        ps_columns.set_load_balancing_policy(self.handle_node_option(options.node.clone()));


        let mut ps_indexes: PreparedStatement = self
            .session
            .prepare(
                "SELECT index_name, kind, options \
                FROM system_schema.indexes \
                WHERE keyspace_name = ? AND table_name = ?",
            )
            .await?;
        ps_indexes.set_history_listener(self.history_collector.clone());
        ps_indexes.set_load_balancing_policy(self.handle_node_option(options.node.clone()));

        let mut cols_stream = self
            .session
            .execute_iter(ps_columns, (selector.keyspace.as_str(), selector.table.as_str()),
            )
            .await?
            .rows_stream::<(String, String, Option<i32>, String, Option<String>)>()?;

        let mut columns: Vec<ColumnInfoDto> = Vec::new();
        let mut partition_key: Vec<(i32, String)> = Vec::new();
        let mut clustering_key: Vec<(i32, String, String)> = Vec::new(); // (pos, name, order)

        while let Some(next_row_res) = cols_stream.next().await {
            let (name, kind, position, r#type, clustering_order) = next_row_res?;

            if kind == "partition_key" {
                let pos = position.unwrap_or(0);
                partition_key.push((pos, name.clone()));
            } else if kind == "clustering" {
                let pos = position.unwrap_or(0);
                let ord = clustering_order.clone().unwrap_or_else(|| "asc".to_string());
                clustering_key.push((pos, name.clone(), ord));
            }

            columns.push(ColumnInfoDto {
                name,
                kind,
                position,
                r#type,
                clustering_order,
            });
        }

        // Sort partition_key and clustering_key by position
        partition_key.sort_by_key(|(pos, _)| *pos);
        clustering_key.sort_by_key(|(pos, _, _)| *pos);

        let partition_key: Vec<String> = partition_key.into_iter().map(|(_, n)| n).collect();
        let clustering_key_names: Vec<String> = clustering_key.iter().map(|(_, n, _)| n.clone()).collect();
        let clustering_order: Vec<String> = clustering_key.into_iter().map(|(_, _, o)| o).collect();

        let mut idx_stream = self
            .session
            .execute_iter(
                ps_indexes,
                (selector.keyspace.as_str(), selector.table.as_str()),
            )
            .await?
            .rows_stream::<(String, String, HashMap<String, String>)>()?;

        let mut indexes: Vec<IndexInfoDto> = Vec::new();
        while let Some(next_row_res) = idx_stream.next().await {
            let (index_name, kind, options) = next_row_res?;
            indexes.push(IndexInfoDto { index_name, kind, options });
        }

        Ok(TableMetadataDto {
            keyspace: selector.keyspace,
            table: selector.table,
            columns,
            partition_key,
            clustering_key: clustering_key_names,
            clustering_order,
            indexes,
        })
    }
}
