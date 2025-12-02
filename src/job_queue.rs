// Job Queue module
// Handles enqueuing, dequeuing, retries, and backoff
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc, broadcast};
use redis::Client;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct Job {
    pub id: String,
    pub name: String,
    pub payload: serde_json::Value,
    pub attempts: u32,
    pub max_retries: u32,
}

pub type JobHistory = Arc<Mutex<Vec<Job>>>;
pub type JobSender = mpsc::Sender<Job>;
pub type JobReceiver = mpsc::Receiver<Job>;

pub fn new_queue(capacity: usize) -> (JobSender, JobReceiver) {
    mpsc::channel(capacity)
}

// In-memory enqueue helper removed (was unused). Use `sender.send(job).await` directly.

pub async fn record_history(history: &JobHistory, job: Job, broadcaster: Option<broadcast::Sender<String>>) {
    let mut h = history.lock().await;
    h.push(job.clone());
    if let Some(tx) = broadcaster {
        if let Ok(s) = serde_json::to_string(&job) {
            let _ = tx.send(s);
        }
    }
}

// Redis-backed enqueue/dequeue helpers
pub async fn enqueue_redis(client: &Client, job: Job) -> Result<String, String> {
    let mut conn = client.get_connection().map_err(|e| format!("conn err: {}", e))?;
    let s = serde_json::to_string(&job).map_err(|e| format!("serde err: {}", e))?;
    // use explicit command to avoid trait ambiguity
    let _: i32 = redis::cmd("LPUSH").arg("job_queue").arg(s).query(&mut conn).map_err(|e| format!("lpush err: {}", e))?;
    Ok(job.id)
}

pub async fn dequeue_redis(client: &Client, timeout_seconds: usize) -> Result<Option<Job>, String> {
    let mut conn = client.get_connection().map_err(|e| format!("conn err: {}", e))?;
    // BLPOP: use explicit command; BLPOP returns array [key, value]
    let res: Option<Vec<String>> = redis::cmd("BLPOP").arg("job_queue").arg(timeout_seconds as f64).query(&mut conn).map_err(|e| format!("blpop err: {}", e))?;
    if let Some(arr) = res {
        let v = arr.get(1).cloned().unwrap_or_default();
        let job: Job = serde_json::from_str(&v).map_err(|e| format!("serde err: {}", e))?;
        Ok(Some(job))
    } else {
        Ok(None)
    }
}
