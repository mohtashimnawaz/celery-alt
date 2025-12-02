use axum::{Json, extract::{Extension, Query, Path}};
use axum::response::sse::{Sse, Event};
use serde::{Deserialize, Serialize};
use sea_orm::{EntityTrait, PaginatorTrait, QueryOrder, QueryFilter, ColumnTrait};
use tokio_stream::wrappers::BroadcastStream;
use futures::StreamExt;
use std::convert::Infallible;

use crate::job_queue::{Job, JobHistory, JobSender};
use tokio::sync::broadcast;
use crate::db::{Entity as JobEntity, Model as JobModel, Column};

#[derive(Deserialize)]
pub struct EnqueueRequest {
    pub name: String,
    pub payload: serde_json::Value,
}

#[derive(Clone)]
pub struct AppState {
    pub sender: JobSender,
    pub history: JobHistory,
    pub broadcaster: broadcast::Sender<String>,
}

#[derive(Deserialize)]
pub struct Pagination {
    pub page: Option<u64>,
    pub per_page: Option<u64>,
}

#[derive(Serialize)]
pub struct PaginatedJobs {
    pub items: Vec<Job>,
    pub page: u64,
    pub per_page: u64,
    pub total: u64,
    pub total_pages: u64,
}

pub async fn list_jobs(Query(p): Query<Pagination>, Extension(state): Extension<AppState>) -> Json<PaginatedJobs> {
    let page = p.page.unwrap_or(1).max(1);
    let per_page = p.per_page.unwrap_or(50).clamp(1, 1000);

    // If DATABASE_URL present, query DB with pagination; otherwise paginate in-memory history
    if let Ok(db_url) = std::env::var("DATABASE_URL") {
        if let Ok(db) = crate::db::init_db(&db_url).await {
            let paginator = JobEntity::find()
                .order_by_desc(Column::CreatedAt)
                .paginate(&db.0, per_page as u64);
            let total = paginator.num_items().await.unwrap_or(0);
            let total_pages = if total == 0 { 0 } else { (total + per_page - 1) / per_page };
            let page_index = page.saturating_sub(1) as u64;
            if let Ok(models) = paginator.fetch_page(page_index).await {
                let jobs: Vec<Job> = models.into_iter().map(|m: JobModel| {
                    let payload = serde_json::from_str(&m.payload).unwrap_or(serde_json::json!(null));
                    Job { id: m.id, name: m.name, payload, attempts: m.attempts as u32, max_retries: m.max_retries as u32 }
                }).collect();
                return Json(PaginatedJobs { items: jobs, page, per_page, total, total_pages });
            }
        }
    }

    // In-memory fallback
    let h = state.history.lock().await;
    let total = h.len() as u64;
    let total_pages = if total == 0 { 0 } else { (total + per_page - 1) / per_page };
    let start = ((page - 1) * per_page) as usize;
    let end = ((page * per_page) as usize).min(h.len());
    let items = if start < h.len() { h[start..end].to_vec() } else { Vec::new() };
    Json(PaginatedJobs { items, page, per_page, total, total_pages })
}

pub async fn enqueue_job(
    Extension(state): Extension<AppState>,
    Json(req): Json<EnqueueRequest>,
) -> Json<serde_json::Value> {
    let job = Job {
        id: uuid::Uuid::new_v4().to_string(),
        name: req.name,
        payload: req.payload,
        attempts: 0,
        max_retries: 5,
    };
    match state.sender.send(job.clone()).await {
        Ok(_) => {
            let _ = state.broadcaster.send(serde_json::to_string(&job).unwrap_or_default());
            Json(serde_json::json!({"status":"ok","id":job.id}))
        }
        Err(e) => Json(serde_json::json!({"status":"error","msg":format!("{}", e)})),
    }
}

#[derive(Deserialize)]
pub struct TaskEnqueueRequest {
    pub task_name: String,
    pub payload: serde_json::Value,
}

pub async fn enqueue_task(
    Extension(state): Extension<AppState>,
    Json(req): Json<TaskEnqueueRequest>,
) -> Json<serde_json::Value> {
    let job = Job {
        id: uuid::Uuid::new_v4().to_string(),
        name: req.task_name,
        payload: req.payload,
        attempts: 0,
        max_retries: 5,
    };
    match state.sender.send(job.clone()).await {
        Ok(_) => {
            let _ = state.broadcaster.send(serde_json::to_string(&job).unwrap_or_default());
            Json(serde_json::json!({"status":"ok","id":job.id}))
        }
        Err(e) => Json(serde_json::json!({"status":"error","msg":format!("{}", e)})),
    }
}

pub async fn list_registered_tasks(Extension(_state): Extension<AppState>) -> Json<Vec<String>> {
    Json(crate::task_registry::list_tasks())
}

pub async fn job_details(Path(id): Path<String>, Extension(state): Extension<AppState>) -> Json<Option<Job>> {
    // If DB available, query by id
    if let Ok(db_url) = std::env::var("DATABASE_URL") {
        if let Ok(db) = crate::db::init_db(&db_url).await {
            // use raw query to find by id if Entity helper not present
            if let Ok(models) = crate::db::Entity::find().filter(crate::db::Column::Id.eq(id.clone())).all(&db.0).await {
                if let Some(m) = models.into_iter().next() {
                    let payload = serde_json::from_str(&m.payload).unwrap_or(serde_json::json!(null));
                    let job = Job { id: m.id, name: m.name, payload, attempts: m.attempts as u32, max_retries: m.max_retries as u32 };
                    return Json(Some(job));
                }
            }
        }
    }
    // fallback to in-memory
    let h = state.history.lock().await;
    let found = h.iter().find(|j| j.id == id).cloned();
    Json(found)
}

pub async fn sse_events(Extension(state): Extension<AppState>) -> Sse<impl futures::Stream<Item = Result<Event, Infallible>>> {
    let rx = state.broadcaster.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|res| async move { res.ok() }).map(|msg| Ok(Event::default().data(msg)));
    Sse::new(stream)
}

use axum::http::HeaderMap;

pub async fn admin_migrate(headers: HeaderMap) -> Json<serde_json::Value> {
    let token = headers.get("x-admin-token").and_then(|v| v.to_str().ok()).unwrap_or("");
    if let Ok(secret) = std::env::var("ADMIN_TOKEN") {
        if token != secret {
            return Json(serde_json::json!({"status":"error","msg":"unauthorized"}));
        }
    } else {
        return Json(serde_json::json!({"status":"error","msg":"no admin token configured"}));
    }
    if let Ok(db_url) = std::env::var("DATABASE_URL") {
        match crate::db::init_db(&db_url).await {
            Ok(_) => Json(serde_json::json!({"status":"ok"})),
            Err(e) => Json(serde_json::json!({"status":"error","msg":format!("{}", e)})),
        }
    } else {
        Json(serde_json::json!({"status":"error","msg":"DATABASE_URL not set"}))
    }
}

#[derive(Deserialize)]
pub struct AdminRunTaskRequest {
    pub task_name: String,
    pub payload: serde_json::Value,
}

pub async fn admin_run_task(
    headers: HeaderMap,
    Json(req): Json<AdminRunTaskRequest>,
) -> Json<serde_json::Value> {
    let token = headers.get("x-admin-token").and_then(|v| v.to_str().ok()).unwrap_or("");
    if let Ok(secret) = std::env::var("ADMIN_TOKEN") {
        if token != secret {
            return Json(serde_json::json!({"status":"error","msg":"unauthorized"}));
        }
    } else {
        return Json(serde_json::json!({"status":"error","msg":"no admin token configured"}));
    }
    match crate::task_registry::run_task(&req.task_name, req.payload).await {
        Ok(_) => Json(serde_json::json!({"status":"ok"})),
        Err(e) => Json(serde_json::json!({"status":"error","msg":e})),
    }
}
