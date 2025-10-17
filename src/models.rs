use std::fmt::Display;
use scylla::{DeserializeRow, SerializeRow};
use uuid::Uuid;

//Later here should be some model with custom serialization/deserialization

#[derive(Debug, SerializeRow, DeserializeRow)]
pub struct CatBreed {
    pub id: Uuid,
    pub name: String,
    pub size: i32,
}

// Just for debuging etc
impl Display for CatBreed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}, {}, {}\n", self.id, self.name, self.size)
    }
}
