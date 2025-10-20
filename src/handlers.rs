use crate::models::{CatBreedDto, QueryOptions};
use crate::service::Service;
use axum::body::{Body, Bytes};
use axum::extract::Path;
use axum::extract::{Json, Query, State};
use axum::http::{Response, StatusCode};
use axum::response::IntoResponse;
use futures_util::StreamExt;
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

// In case it's ok to store everything in one vector.
// pub async fn select_all_handler(
//     State(service): State<Arc<Service>>,
//     Query(options): Query<QueryOptions>,
// ) -> impl IntoResponse {
//     match service.select_all(options).await {
//         Ok(result) => (StatusCode::OK, Json(result)).into_response(),
//         Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
//     }
// } }

pub async fn select_all_handler(
    State(service): State<Arc<Service>>,
    Query(options): Query<QueryOptions>,
) -> impl IntoResponse {
    match service.select_all(options).await {
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),

        Ok(rows_stream) => {
            let body_stream = rows_stream
                .take_while(|row_res| futures::future::ready(row_res.is_ok()))
                .map(|row_res| {
                    let row = row_res.unwrap();
                    let dto: CatBreedDto = row.into();
                    let json = serde_json::to_string(&dto).unwrap();
                    Ok::<Bytes, std::io::Error>(Bytes::from(json + "\n"))
                });

            Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "application/json")
                .body(Body::from_stream(body_stream))
                .unwrap()
        }
    }
}
