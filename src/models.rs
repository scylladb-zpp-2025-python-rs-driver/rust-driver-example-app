use scylla::deserialize::DeserializationError;
use scylla::deserialize::row::{ColumnIterator, DeserializeRow};
use scylla::errors::{SerializationError, TypeCheckError};
use scylla::frame::response::result::ColumnSpec;
use scylla::serialize::row::{RowSerializationContext, SerializeRow};
use scylla::serialize::writers::RowWriter;
use scylla::{DeserializeRow, SerializeRow};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

//Later here should be some model with custom serialization/deserialization
//error messages
//
#[derive(Debug)]
pub struct RegisteredNumberParseError(String);

impl std::fmt::Display for RegisteredNumberParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Failed to parse registered number: {}", self.0)
    }
}

impl std::error::Error for RegisteredNumberParseError {}

#[derive(Debug, Deserialize, Serialize)]
pub struct RegisteredNumber {
    pub country_id: u32,
    pub local_number: u32,
}

impl RegisteredNumber {
    fn as_string(&self) -> String {
        format!("{}-{}", self.country_id, self.local_number)
    }

    fn from_str(s: &str) -> Result<Self, RegisteredNumberParseError> {
        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() != 2 {
            return Err(RegisteredNumberParseError("Invalid format".to_string()));
        }
        let country_id: u32 = parts[0]
            .parse()
            .map_err(|_| RegisteredNumberParseError("Invalid country ID".to_string()))?;
        let local_number: u32 = parts[1]
            .parse()
            .map_err(|_| RegisteredNumberParseError("Invalid local number".to_string()))?;
        Ok(RegisteredNumber {
            country_id,
            local_number,
        })
    }
}

pub struct Cat {
    pub id: Uuid,
    pub name: String,
    pub registered_number: RegisteredNumber,
}

impl SerializeRow for Cat {
    fn serialize(
        &self,
        ctx: &RowSerializationContext<'_>,
        writer: &mut RowWriter<'_>,
    ) -> Result<(), SerializationError> {
        let registered_number = &self.registered_number.as_string();
        (&self.id, &self.name, registered_number).serialize(ctx, writer)
    }
    fn is_empty(&self) -> bool {
        false
    }
}

impl<'frame, 'metadata> DeserializeRow<'frame, 'metadata> for Cat {
    fn type_check(specs: &[ColumnSpec<'_>]) -> Result<(), TypeCheckError> {
        <(Uuid, String, String) as DeserializeRow<'_, '_>>::type_check(specs)
    }

    fn deserialize(row: ColumnIterator<'frame, 'metadata>) -> Result<Self, DeserializationError> {
        let (id, name, registered_number_str): (Uuid, String, String) =
            <(Uuid, String, String) as DeserializeRow<'frame, 'metadata>>::deserialize(row)?;

        let registered_number = RegisteredNumber::from_str(&registered_number_str)
            .map_err(DeserializationError::new)?;

        Ok(Cat {
            id,
            name,
            registered_number,
        })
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
    pub page: Option<usize>,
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
    pub kind: String,                  // partition_key / clustering / regular / static
    pub position: Option<i32>,         // position in key (if applicable)
    pub r#type: String,                // type (ie. text, int, uuid)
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
