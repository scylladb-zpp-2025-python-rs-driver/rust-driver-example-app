use scylla::{DeserializeRow, SerializeRow};
use serde::Deserialize;
use std::fmt::Display;
use uuid::Uuid;

//Later here should be some model with custom serialization/deserialization
//error messages

#[derive(Debug, SerializeRow, DeserializeRow)]
pub struct CatBreed {
    pub id: Uuid,
    pub name: String,
    pub size: i32,
}

// impl CatBreed {
//     pub fn to_strit(&self) -> String {
//         format!("name : '{}', '{}', '{}'\n", self.id, self.name, self.size)
//     }
// }

#[derive(Debug, Deserialize, SerializeRow)]
pub struct CreateCatBreedDto {
    pub name: String,
    pub size: i32,
}

// Just for debuging etc
impl Display for CatBreed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}, {}, {}\n", self.id, self.name, self.size)
    }
}

#[derive(Debug, Deserialize)]
pub struct QueryOptions {
    pub debug: Option<bool>,
    pub node: Option<String>,
}
