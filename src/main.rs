
use axum::{Router, routing::get, extract::Extension, serve};
use tokio::net::TcpListener;
use std::net::SocketAddr;

mod job_queue;
mod worker_pool;
mod scheduler;
mod dashboard;
mod db;
mod task_registry;

use job_queue::JobHistory;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio::sync::broadcast;

#[tokio::main]
async fn main() {
    // Simple CLI: allow `migrate` command to run migrations and exit
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|a| a == "migrate" || a == "--migrate") {
        if let Ok(db_url) = std::env::var("DATABASE_URL") {
            match crate::db::init_db(&db_url).await {
                Ok(_db) => {
                    println!("Migrations applied (or already present) for {}", db_url);
                    return;
                }
                Err(e) => {
                    eprintln!("Migration error: {}", e);
                    std::process::exit(1);
                }
            }
        } else {
            eprintln!("DATABASE_URL not set; cannot run migrations");
            std::process::exit(1);
        }
    }

    // Example task using the new proc-macro scaffold (task-macro crate)
    // This expands to a const `__TASK_INFO_HELLO_TASK` with the task name.
    #[task_macro::task(name = "hello_task")]
    async fn hello_task() {
        println!("hello from task");
    }

    // Print registered tasks from the runtime registry
    println!("Registered tasks: {:?}", crate::task_registry::list_tasks());
    // initialize in-memory history (DB will persist records when available)
    let history: JobHistory = Arc::new(Mutex::new(Vec::new()));

    // initialize DB if DATABASE_URL provided
    if let Ok(db_url) = std::env::var("DATABASE_URL") {
        match crate::db::init_db(&db_url).await {
            Ok(_db) => println!("Connected to DB: {}", db_url),
            Err(e) => eprintln!("DB init error: {}", e),
        }
    }

    // create broadcaster for SSE events
    let (broadcaster_tx, _) = broadcast::channel::<String>(256);

    // choose queue mode: Redis (if REDIS_URL set) or in-memory
    if let Some(url) = std::env::var("REDIS_URL").ok() {
        if let Ok(client) = redis::Client::open(url) {
            // start redis-backed workers
            let _handles = worker_pool::start_worker_pool_redis(client.clone(), history.clone(), 2, broadcaster_tx.clone());
            // scheduler will use Redis via env var fallback when sender is closed
        }
    }

    // in-memory fallback sender/receiver (also used when not using Redis)
    let (sender, receiver) = job_queue::new_queue(128);
    let receiver = Arc::new(Mutex::new(receiver));
    let _handles_mem = worker_pool::start_worker_pool(receiver.clone(), history.clone(), 2, broadcaster_tx.clone());

    // scheduler: always create with in-memory sender; when Redis is used, scheduler falls back to Redis enqueue
    scheduler::start_scheduler(sender.clone(), "0/30 * * * * *", "scheduled_task", serde_json::json!({"from":"scheduler"}));

    // Set up Axum router and state
    let state = dashboard::AppState { sender: sender.clone(), history, broadcaster: broadcaster_tx.clone() };

    let app = Router::new()
        .route("/", get(root_handler))
        .route("/api/jobs", get(dashboard::list_jobs))
        .route("/api/jobs/enqueue", axum::routing::post(dashboard::enqueue_job))
        .route("/api/tasks/enqueue", axum::routing::post(dashboard::enqueue_task))
        .route("/api/tasks", get(dashboard::list_registered_tasks))
        .route("/api/events", get(dashboard::sse_events))
        .route("/api/jobs/:id", get(dashboard::job_details))
        .route("/admin/migrate", axum::routing::post(dashboard::admin_migrate))
        .route("/admin/run_task", axum::routing::post(dashboard::admin_run_task))
        .layer(Extension(state));

    // Note: CORS is handled by the frontend dev server proxy configuration.

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    // (Static frontend serving skipped - run frontend dev server separately or build and serve files externally)

    println!("Starting API server at http://{}", addr);
    let listener = TcpListener::bind(addr).await.unwrap();
    serve(listener, app.into_make_service()).await.unwrap();
}

async fn root_handler() -> &'static str {
    "Rust Distributed Job Scheduler API"
}
