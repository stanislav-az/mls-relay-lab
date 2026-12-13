//! Loopback control API for the fixture. Only the debugger projections and
//! fixed error codes cross this boundary, never storage or provider errors.

mod runs;

use crate::relay::TracePage;
use crate::scenario::debugger::Snapshot;
use crate::submission::Device;
use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::{StatusCode, header},
    middleware,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use runs::Runs;
use serde::{Deserialize, Serialize};
use std::{
    io::{self, IsTerminal},
    net::Ipv4Addr,
};
use tokio::net::TcpListener;

async fn listen(port: u16) -> io::Result<TcpListener> {
    TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await
}

#[tokio::main(flavor = "current_thread")]
pub(crate) async fn serve(port: u16) -> io::Result<()> {
    let listener = listen(port).await?;
    println!("Control API listening on http://{}", listener.local_addr()?);
    axum::serve(listener, router())
        .with_graceful_shutdown(shutdown())
        .await
}

/// Allow a terminal user to drain requests and drop the private run directories.
async fn shutdown() {
    if !io::stdin().is_terminal() {
        return std::future::pending().await;
    }
    println!("Press Enter to stop and remove temporary runs.");
    let _ = tokio::task::spawn_blocking(|| io::stdin().read_line(&mut String::new())).await;
}

fn router() -> Router {
    Router::new()
        .route("/runs", post(create))
        .route("/runs/{run_id}", get(snapshot))
        .route("/runs/{run_id}/commands", post(command))
        .route("/runs/{run_id}/events", get(events))
        .fallback(|| async { ApiError::RouteNotFound })
        .method_not_allowed_fallback(|| async { ApiError::MethodNotAllowed })
        .layer(DefaultBodyLimit::max(4096))
        .layer(middleware::map_response(
            |mut response: Response| async move {
                response.headers_mut().insert(
                    header::CACHE_CONTROL,
                    header::HeaderValue::from_static("no-store"),
                );
                response
            },
        ))
        .with_state(Runs::default())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateRun {
    scenario: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Created {
    run_id: u64,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "camelCase", deny_unknown_fields)]
enum Command {
    Step {},
    PauseLink { device: String },
    ResumeLink { device: String },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Paging {
    #[serde(default)]
    after: u64,
    limit: Option<usize>,
}

type RunPath = Result<Path<u64>, PathRejection>;

async fn create(
    State(runs): State<Runs>,
    request: Result<Json<CreateRun>, JsonRejection>,
) -> Result<(StatusCode, Json<Created>), ApiError> {
    let Json(request) = request.map_err(ApiError::Json)?;
    if request.scenario != "demo" {
        return Err(ApiError::UnknownScenario);
    }
    let run_id = runs.create().await?;
    Ok((StatusCode::CREATED, Json(Created { run_id })))
}

async fn snapshot(State(runs): State<Runs>, path: RunPath) -> Result<Json<Snapshot>, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::InvalidRunId)?;
    runs.execute(id, |run| {
        run.snapshot().map(Json).map_err(|_| ApiError::Internal)
    })
    .await
}

async fn command(
    State(runs): State<Runs>,
    path: RunPath,
    request: Result<Json<Command>, JsonRejection>,
) -> Result<Json<Snapshot>, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::InvalidRunId)?;
    let Json(command) = request.map_err(ApiError::Json)?;
    runs.execute(id, move |run| {
        if run.is_terminal() {
            return Err(ApiError::RunFinished);
        }
        let device =
            |name: String| Device::from_identity(name.as_bytes()).ok_or(ApiError::InvalidDevice);
        match command {
            Command::Step {} => run.step().map(|_| ()),
            Command::PauseLink { device: name } => run.pause_link(device(name)?),
            Command::ResumeLink { device: name } => run.resume_link(device(name)?),
        }
        .map_err(|_| ApiError::Internal)?;
        // Return this command's result before another command can advance the run.
        run.snapshot().map(Json).map_err(|_| ApiError::Internal)
    })
    .await
}

async fn events(
    State(runs): State<Runs>,
    path: RunPath,
    query: Result<Query<Paging>, QueryRejection>,
) -> Result<Json<TracePage>, ApiError> {
    let Path(id) = path.map_err(|_| ApiError::InvalidRunId)?;
    let Query(page) = query.map_err(|_| ApiError::InvalidPage)?;
    let limit = page.limit.unwrap_or(100);
    if limit == 0 {
        return Err(ApiError::InvalidPage);
    }
    runs.execute(id, move |run| {
        run.events(page.after, limit)
            .map(Json)
            .map_err(|_| ApiError::Internal)
    })
    .await
}

enum ApiError {
    Json(JsonRejection),
    UnknownScenario,
    InvalidDevice,
    InvalidRunId,
    InvalidPage,
    RunNotFound,
    RunFinished,
    RouteNotFound,
    MethodNotAllowed,
    Internal,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        use ApiError::*;
        let (status, code) = match self {
            Json(error) => (error.status(), "invalid_json"),
            UnknownScenario => (StatusCode::BAD_REQUEST, "unknown_scenario"),
            InvalidDevice => (StatusCode::BAD_REQUEST, "invalid_device"),
            InvalidRunId => (StatusCode::BAD_REQUEST, "invalid_run_id"),
            InvalidPage => (StatusCode::BAD_REQUEST, "invalid_page"),
            RunNotFound => (StatusCode::NOT_FOUND, "run_not_found"),
            RunFinished => (StatusCode::CONFLICT, "run_finished"),
            RouteNotFound => (StatusCode::NOT_FOUND, "route_not_found"),
            MethodNotAllowed => (StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed"),
            Internal => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
        };
        (
            status,
            axum::Json(serde_json::json!({ "error": { "code": code } })),
        )
            .into_response()
    }
}

#[cfg(test)]
mod tests;
