use scylla::{DeserializeRow, SerializeRow};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

//Later here should be some model with custom serialization/deserialization
//error messages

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
