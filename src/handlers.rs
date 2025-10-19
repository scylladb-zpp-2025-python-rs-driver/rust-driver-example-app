use crate::models::{CatBreedDto, QueryOptions};
use crate::service::Service;
use axum::extract::Path;
use axum::extract::{Json, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use std::sync::Arc;

//It needs to implement better errors
pub async fn insert_batch_handler(
    State(service): State<Arc<Service>>,
    Query(options): Query<QueryOptions>,
    Json(payload): Json<Vec<CatBreedDto>>,
) -> impl IntoResponse {
    match service.insert_batch(payload, options).await {
        Ok(_) => (StatusCode::CREATED, "Inserted successfully").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

pub async fn insert_handler(
    State(service): State<Arc<Service>>,
    Query(options): Query<QueryOptions>,
    Json(payload): Json<CatBreedDto>,
) -> impl IntoResponse {
    match service.insert(payload, options).await {
        Ok(_) => (StatusCode::CREATED, "Inserted successfully").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

pub async fn read_handler(
    State(service): State<Arc<Service>>,
    Query(_options): Query<QueryOptions>,
    Path(page): Path<usize>,
) -> impl IntoResponse {
    match service.read_page(page).await {
        Ok(breeds) => (StatusCode::OK, breeds).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

pub async fn select_all_handler(
    State(service): State<Arc<Service>>,
    Query(options): Query<QueryOptions>,
) -> impl IntoResponse {
    match service.select_all(options).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}
