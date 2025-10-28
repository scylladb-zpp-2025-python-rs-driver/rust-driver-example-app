use crate::models::{
    Cat, CatBreed, CatBreedDto, ColumnInfoDto, IndexInfoDto, OneOrMany, QueryOptions,
    TableMetadataDto, TableSelector,
};
use anyhow::{Ok, Result};
use scylla::client::session::Session;
use scylla::observability::history::HistoryCollector;
use scylla::policies::load_balancing::NodeIdentifier::NodeAddress;

use scylla::client::pager::TypedRowStream;
use scylla::policies::load_balancing::SingleTargetLoadBalancingPolicy;
use scylla::response::PagingState;
use scylla::statement::Statement;
use scylla::statement::batch::Batch;
use scylla::statement::prepared::PreparedStatement;
use std::fmt::Write;
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};
// For now we are using anyhow result but in future we should implement custom errors, for the users
use crate::traits::Configurable;
use futures_util::StreamExt;
use std::collections::HashMap;

pub struct Service {
    session: Session,
    prepared_insert: PreparedStatement,
    prepared_read: PreparedStatement,
    prepared_select: PreparedStatement,
    paging_state: Mutex<Option<Arc<[u8]>>>,
}

impl Service {
    pub async fn new(session: Session) -> Result<Self> {
        let prepared_insert = session
            .prepare("INSERT INTO cat_ks.cat_breed (id, name, size) VALUES (uuid(), ?, ?)")
            .await?;

        let prepared_read = session
            .prepare(Statement::new("SELECT * FROM cat_ks.cat").with_page_size(3))
            .await?;

        let mut prepared_select = session.prepare("SELECT * FROM cat_ks.cat_breed").await?;

        prepared_select.set_is_idempotent(true);

        Ok(Service {
            session,
            prepared_insert,
            prepared_read,
            prepared_select,
            paging_state: Mutex::new(None),
        })
    }

    pub fn show_history(&self, history: &Option<Arc<HistoryCollector>>) {
        if let Some(history_collector) = history {
            let structured_history = history_collector.clone_structured_history();
            println!("Query history: {}", structured_history)
        }
    }

    fn set_history_collector<T: Configurable>(
        &self,
        debug: &Option<bool>,
        statement: &mut T,
    ) -> Option<Arc<HistoryCollector>> {
        match debug {
            Some(true) => {
                let history_collector = Arc::new(HistoryCollector::new());
                statement.set_history(history_collector.clone());
                Some(history_collector)
            }
            _ => None,
        }
    }

    fn handle_node_option<T: Configurable>(&self, node: Option<String>, statement: &mut T) {
        let policy = node
            .and_then(|node_str| node_str.parse::<SocketAddr>().ok())
            .map(|addr| SingleTargetLoadBalancingPolicy::new(NodeAddress(addr), None));
        statement.set_load_balancing(policy);
    }

    async fn insert_one(&self, cat_breed: &CatBreedDto, options: QueryOptions) -> Result<()> {
        let mut ps = self.prepared_insert.clone();
        let history_collector = self.set_history_collector(&options.debug, &mut ps);
        self.handle_node_option(options.node, &mut ps);

        self.session.execute_unpaged(&ps, cat_breed).await?;

        self.show_history(&history_collector);

        Ok(())
    }

    pub async fn insert_many(
        &self,
        cat_breeds: &Vec<CatBreedDto>,
        options: QueryOptions,
    ) -> Result<()> {
        if cat_breeds.is_empty() {
            return Ok(());
        }

        let mut batch: Batch = Default::default();
        let history_collector = self.set_history_collector(&options.debug, &mut batch);
        self.handle_node_option(options.node, &mut batch);

        for _ in cat_breeds {
            batch.append_statement(self.prepared_insert.clone());
        }

        self.session.batch(&batch, cat_breeds).await?;

        self.show_history(&history_collector);

        Ok(())
    }

    pub async fn insert(
        &self,
        payload: &OneOrMany<CatBreedDto>,
        options: QueryOptions,
    ) -> Result<()> {
        match payload {
            OneOrMany::One(cat_breed) => self.insert_one(cat_breed, options).await?,
            OneOrMany::Many(cat_breeds) => self.insert_many(cat_breeds, options).await?,
        }

        Ok(())
    }

    pub async fn read_page(&self, options: QueryOptions) -> Result<String> {
        let mut ps = self.prepared_read.clone();
        let history_collector = self.set_history_collector(&options.debug, &mut ps);
        self.handle_node_option(options.node, &mut ps);
        let current_paging_state = {
            let guard = self.paging_state.lock().unwrap();
            // Take Option<&Arc<[u8]>> from &Option<Arc<[u8]>> and clone it as cloning Arc is cheap
            guard.as_ref().map(Arc::clone)
        };

        let paging_state = if let Some(paging_state_bytes) = current_paging_state {
            PagingState::new_from_raw_bytes(paging_state_bytes)
        } else {
            PagingState::start()
        };

        let (res, paging_state_response) = self
            .session
            .execute_single_page(&ps, &[], paging_state)
            .await?;

        let mut cats = String::new();
        for row in res.into_rows_result()?.rows::<Cat>()? {
            let cat = row?;
            write!(cats, "{}", cat)?;
        }
        {
            let mut guard = self.paging_state.lock().unwrap();
            *guard = match paging_state_response.into_paging_control_flow() {
                ControlFlow::Continue(new_paging_state) => {
                    match new_paging_state.as_bytes_slice() {
                        Some(bytes) => Some(Arc::clone(bytes)),
                        _ => None,
                    }
                }
                _ => None,
            }
        }

        if cats.is_empty() {
            return Err(anyhow::Error::msg("Page not found"));
        }

        self.show_history(&history_collector);

        Ok(cats)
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

    pub async fn select_all(
        &self,
        options: QueryOptions,
    ) -> Result<(TypedRowStream<CatBreed>, Option<Arc<HistoryCollector>>)> {
        let mut prepared = self.prepared_select.clone();
        let history_collector = self.set_history_collector(&options.debug, &mut prepared);

        let rows_stream = self
            .session
            .execute_iter(prepared, &[])
            .await?
            .rows_stream::<CatBreed>()?;

        Ok((rows_stream, history_collector))
    }

    pub async fn table_metadata(
        &self,
        selector: TableSelector,
        options: QueryOptions,
    ) -> Result<TableMetadataDto> {
        let mut ps_columns: PreparedStatement = self
            .session
            .prepare(
                "SELECT column_name, kind, position, type, clustering_order \
                FROM system_schema.columns \
                WHERE keyspace_name = ? AND table_name = ?",
            )
            .await?;
        self.handle_node_option(options.node.clone(), &mut ps_columns);

        let mut ps_indexes: PreparedStatement = self
            .session
            .prepare(
                "SELECT index_name, kind, options \
                FROM system_schema.indexes \
                WHERE keyspace_name = ? AND table_name = ?",
            )
            .await?;
        self.handle_node_option(options.node.clone(), &mut ps_indexes);

        let mut cols_stream = self
            .session
            .execute_iter(
                ps_columns,
                (selector.keyspace.as_str(), selector.table.as_str()),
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
                let ord = clustering_order
                    .clone()
                    .unwrap_or_else(|| "asc".to_string());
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
        let clustering_key_names: Vec<String> =
            clustering_key.iter().map(|(_, n, _)| n.clone()).collect();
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
            indexes.push(IndexInfoDto {
                index_name,
                kind,
                options,
            });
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
