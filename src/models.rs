use scylla::{DeserializeRow, SerializeRow};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

//Later here should be some model with custom serialization/deserialization
//error messages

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

#[derive(Debug, Deserialize)]
pub struct QueryOptions {
    pub page: Option<usize>,
    pub debug: Option<bool>,
    pub node: Option<String>,
}
