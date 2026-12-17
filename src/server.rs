use crate::models::{DocType, SearchRequest, SearchResponse};
use crate::pipeline::{self, AppCtx};
use axum::extract::{DefaultBodyLimit, Multipart, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use std::path::Path;
use std::sync::Arc;
use tower_http::cors::CorsLayer;
use tower_http::services::ServeDir;

type Ctx = State<Arc<AppCtx>>;

struct ApiError(StatusCode, String);
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}
fn bad(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.into())
}
fn internal(e: anyhow::Error) -> ApiError {
    ApiError(StatusCode::INTERNAL_SERVER_ERROR, format!("{e:#}"))
}

pub async fn serve(ctx: Arc<AppCtx>, port: u16) -> anyhow::Result<()> {
    let api = Router::new()
        .route("/upload", post(upload))
        .route("/ingest", post(ingest))
        .route("/status", get(status))
        .route("/dlq", get(dlq))
        .route("/search", post(search))
        .layer(DefaultBodyLimit::max(512 * 1024 * 1024));

    let app = Router::new()
        .nest("/api", api)
        .fallback_service(ServeDir::new(&ctx.cfg.static_dir).append_index_html_on_directories(true))
        .layer(CorsLayer::permissive())
        .with_state(ctx.clone());

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
    ctx.stats.log(format!("dashboard listening on http://localhost:{port}"));
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

async fn status(State(ctx): Ctx) -> impl IntoResponse {
    Json(ctx.stats.snapshot())
}

async fn ingest(State(ctx): Ctx) -> impl IntoResponse {
    let started = pipeline::spawn_run(ctx);
    Json(json!({ "started": started, "queued": !started }))
}

async fn dlq(State(ctx): Ctx) -> impl IntoResponse {
    Json(pipeline::read_dlq(&ctx.cfg.dlq_file).await)
}

async fn upload(State(ctx): Ctx, mut mp: Multipart) -> Result<Json<serde_json::Value>, ApiError> {
    tokio::fs::create_dir_all(&ctx.cfg.input_dir).await.map_err(|e| internal(e.into()))?;
    let (mut saved, mut rejected) = (vec![], vec![]);
    while let Some(mut field) = mp.next_field().await.map_err(|e| bad(e.to_string()))? {
        let Some(raw_name) = field.file_name().map(str::to_string) else { continue };
        // Strip any directory components (path traversal) from the client-supplied name.
        let name = raw_name.rsplit(['/', '\\']).next().unwrap_or("").trim().to_string();
        if name.is_empty() || name.starts_with('.') || DocType::from_path(Path::new(&name)).is_none() {
            rejected.push(raw_name);
            continue;
        }
        let dest = ctx.cfg.input_dir.join(&name);
        let tmp = ctx.cfg.input_dir.join(format!(".upload-{}.tmp", uuid::Uuid::new_v4()));
        let mut f = tokio::fs::File::create(&tmp).await.map_err(|e| internal(e.into()))?;
        {
            use tokio::io::AsyncWriteExt;
            while let Some(chunk) = field.chunk().await.map_err(|e| bad(e.to_string()))? {
                f.write_all(&chunk).await.map_err(|e| internal(e.into()))?;
            }
            f.flush().await.map_err(|e| internal(e.into()))?;
        }
        // Atomic rename so a scan never sees a half-written file.
        tokio::fs::rename(&tmp, &dest).await.map_err(|e| internal(e.into()))?;
        saved.push(name);
    }
    let started = if saved.is_empty() { false } else { pipeline::spawn_run(ctx.clone()) };
    Ok(Json(json!({ "saved": saved, "rejected": rejected, "ingest_started": started, "ingest_queued": !saved.is_empty() && !started })))
}

async fn search(State(ctx): Ctx, Json(req): Json<SearchRequest>) -> Result<Json<SearchResponse>, ApiError> {
    if req.query.trim().is_empty() {
        return Err(bad("query must not be empty"));
    }
    let top_k = req.top_k.clamp(1, 50);
    let vector = ctx.embedder.embed_query(&req.query).await.map_err(internal)?;
    let results = ctx.store.search(vector, top_k).await.map_err(internal)?;
    Ok(Json(SearchResponse { results }))
}
