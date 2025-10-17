use anyhow::Result;
use futures::{TryStreamExt as _};
use scylla::client::session::Session;
use scylla::statement::prepared::PreparedStatement;
use crate::models::{CatBreed};

// I think each of us can make statement for their endpoint prepared and add it to fields
// in service idk if this is how it should be done just my idea
pub struct Service {
    session: Session,
}
impl Service {
    pub async fn new(session: Session) -> Result<Self> {
        Ok(Service {
            session,
        })
    }
    
    //Here should be implementation of our 4 enpoints that are listed in docs

}
