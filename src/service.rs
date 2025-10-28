use crate::models::{
    Cat, CatBreed, CatBreedDto, ColumnInfoDto, OneOrMany, QueryOptions,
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
use scylla::cluster::metadata::ColumnKind;
use std::fmt::Write;
use std::net::SocketAddr;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};
// For now we are using anyhow result but in future we should implement custom errors, for the users
use crate::traits::Configurable;
// use futures_util::StreamExt;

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
        _options: QueryOptions,
    ) -> Result<TableMetadataDto> {
        // Refresh metadata to get the latest schema information
        self.session.refresh_metadata().await?;

        let cluster = self.session.get_cluster_state();

        let ks = cluster.keyspaces_iter()
            .find(|(name, _)| *name == selector.keyspace)
            .map(|(_, info)| info)
            .ok_or_else(|| anyhow::anyhow!(format!("Keyspace not found: {}", selector.keyspace)))?;

        let tbl = ks.tables.get(&selector.table)
            .ok_or_else(|| anyhow::anyhow!(format!("Table not found: {}.{}", selector.keyspace, selector.table)))?;


        let mut columns: Vec<ColumnInfoDto> = Vec::with_capacity(tbl.columns.len());
        for (name, col) in &tbl.columns {
            let kind = match col.kind {
                ColumnKind::PartitionKey => "partition_key",
                ColumnKind::Clustering   => "clustering",
                ColumnKind::Regular      => "regular",
                ColumnKind::Static       => "static",
                _ => "unknown",
            }.to_string();

            // Converting to string manually, because to_string() is not implemented for ColumnType
            let type_str = format!("{:?}", col.typ);

            columns.push(ColumnInfoDto {
                name: name.clone(),
                r#type: type_str,
                kind,
            });
        }

        Ok(TableMetadataDto {
            keyspace: selector.keyspace,
            table: selector.table,
            columns,
        })
    }
}
