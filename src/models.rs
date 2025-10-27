use scylla::{DeserializeRow, DeserializeValue, SerializeRow, SerializeValue};
use serde::{Deserialize, Serialize};
use std::fmt::Display;
use uuid::Uuid;

#[derive(Debug, Serialize, DeserializeValue, SerializeValue, DeserializeRow, SerializeRow)]
pub struct RegisteredNumber {
    pub country_id: i32,
    pub local_number: i32,
}

impl Display for RegisteredNumber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "RegisteredNumber {{ country_id: {}, local_number: {} }}",
            self.country_id, self.local_number
        )
    }
}

#[derive(Debug, Serialize, DeserializeRow, SerializeRow)]
pub struct Cat {
    pub id: Uuid,
    pub name: String,
    pub registered_number: RegisteredNumber,
}

impl Display for Cat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Cat {{ id: {}, name: {}, registered_number: {} }}",
            self.id, self.name, self.registered_number
        )
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum OneOrMany<T> {
    One(T),
    Many(Vec<T>),
}
#[derive(Debug, SerializeRow, DeserializeRow)]
pub struct CatBreed {
    pub id: Uuid,
    pub name: String,
    pub size: i32,
}

#[derive(Debug, Deserialize, Serialize, SerializeRow)]
pub struct CatBreedDto {
    pub name: String,
    pub size: i32,
}

impl From<CatBreed> for CatBreedDto {
    fn from(cat: CatBreed) -> Self {
        CatBreedDto {
            name: cat.name,
            size: cat.size,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct QueryOptions {
    pub debug: Option<bool>,
    pub node: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct TableSelector {
    pub keyspace: String,
    pub table: String,
}

#[derive(Debug, Serialize)]
pub struct ColumnInfoDto {
    pub name: String,
    pub kind: String,          // partition_key / clustering / regular / static
    pub position: Option<i32>, // position in key (if applicable)
    pub r#type: String,        // type (ie. text, int, uuid)
    pub clustering_order: Option<String>, // ASC / DESC (if applicable)
}

#[derive(Debug, Serialize)]
pub struct IndexInfoDto {
    pub index_name: String,
    pub kind: String, // ie. CUSTOM / COMPOSITES
    pub options: std::collections::HashMap<String, String>, // target, class, etc.
}

#[derive(Debug, Serialize)]
pub struct TableMetadataDto {
    pub keyspace: String,
    pub table: String,
    pub columns: Vec<ColumnInfoDto>,
    pub partition_key: Vec<String>,
    pub clustering_key: Vec<String>,
    pub clustering_order: Vec<String>, // ASC / DESC
    pub indexes: Vec<IndexInfoDto>,
}
