use crate::models::{CatBreedDto, OneOrMany, QueryOptions, TableSelector};
use crate::service::Service;
use axum::body::{Body, Bytes};
use axum::extract::{Json, Query, State};
use axum::http::{Response, StatusCode};
use axum::response::IntoResponse;
use futures_util::StreamExt;
use std::sync::Arc;

//It needs to implement better errors
pub async fn insert_handler(
    State(service): State<Arc<Service>>,
    Query(options): Query<QueryOptions>,
    Json(payload): Json<OneOrMany<CatBreedDto>>,
) -> impl IntoResponse {
    match service.insert(&payload, options).await {
        Ok(_) => (StatusCode::CREATED, "Inserted successfully").into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

pub async fn read_handler(
    State(service): State<Arc<Service>>,
    Query(options): Query<QueryOptions>,
) -> impl IntoResponse {
    match service.read_page(options).await {
        Ok(cats) => (StatusCode::OK, cats).into_response(),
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

        Ok((rows_stream, history)) => {
            let body_stream = rows_stream
                .take_while(|row_res| futures::future::ready(row_res.is_ok()))
                .map(|row_res| {
                    let row = row_res.unwrap();
                    let dto: CatBreedDto = row.into();
                    let json = serde_json::to_string(&dto).unwrap();
                    Ok::<Bytes, std::io::Error>(Bytes::from(json + "\n"))
                });

            let tail = futures::stream::once(async move {
                service.show_history(&history);
                Ok::<Bytes, std::io::Error>(Bytes::new())
            });

            let body_stream = body_stream.chain(tail);

            Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "application/json")
                .body(Body::from_stream(body_stream))
                .unwrap()
        }
    }
}

pub async fn metadata_handler(
    State(service): State<Arc<Service>>,
    Query(selector): Query<TableSelector>,
    Query(options): Query<QueryOptions>,
) -> impl IntoResponse {
    match service.table_metadata(selector, options).await {
        Ok(result) => (StatusCode::OK, Json(result)).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}
