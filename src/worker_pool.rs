use crate::job_queue::{JobHistory, JobReceiver, record_history, dequeue_redis};
use tokio::sync::broadcast;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tokio::time::{sleep, Duration};
use tokio::sync::Mutex;
use redis::Client;
use rand::Rng;
use rand::rngs::StdRng;
use rand::SeedableRng;

pub fn start_worker_pool(receiver: Arc<Mutex<JobReceiver>>, history: JobHistory, num_workers: usize, broadcaster: broadcast::Sender<String>) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    for i in 0..num_workers {
        let rx = Arc::clone(&receiver);
        let history = Arc::clone(&history);
        let b = broadcaster.clone();
        let handle = tokio::spawn(async move {
            let worker_id = format!("worker-{}", i);
            loop {
                let mut guard = rx.lock().await;
                match guard.recv().await {
                    Some(mut job) => {
                        drop(guard);
                        println!("{} picked job {} ({})", worker_id, job.id, job.name);
                        // execute registered task if present (in-memory worker)
                        let task_result = crate::task_registry::run_task(&job.name, job.payload.clone()).await;
                        match task_result {
                            Ok(_) => {
                                sleep(Duration::from_millis(100)).await;
                                job.attempts += 1;
                                record_history(&history, job.clone(), Some(b.clone())).await;
                            }
                            Err(e) => {
                                eprintln!("task {} failed to run: {}", job.name, e);
                                // still record attempt and history
                                job.attempts += 1;
                                record_history(&history, job.clone(), Some(b.clone())).await;
                            }
                        }
                    }
                    None => {
                        // channel closed
                        break;
                    }
                }
                // heartbeat simulation
                sleep(Duration::from_secs(1)).await;
            }
        });
        handles.push(handle);
    }
    handles
}

// Redis-backed worker pool
pub fn start_worker_pool_redis(client: Client, history: JobHistory, num_workers: usize, broadcaster: broadcast::Sender<String>) -> Vec<JoinHandle<()>> {
    let mut handles = Vec::new();
    for i in 0..num_workers {
        let client = client.clone();
        let history = Arc::clone(&history);
        let b = broadcaster.clone();
        let handle = tokio::spawn(async move {
            let worker_id = format!("worker-{}", i);
            loop {
                // heartbeat
                if let Ok(mut conn) = client.get_connection() {
                    let _ : Result<(), _> = redis::cmd("SETEX")
                        .arg(format!("worker:{}:hb", worker_id))
                        .arg(10)
                        .arg(chrono::Utc::now().to_rfc3339())
                        .query(&mut conn);
                }

                match dequeue_redis(&client, 5).await {
                    Ok(Some(mut job)) => {
                        println!("{} picked job {} ({})", worker_id, job.id, job.name);
                        // simulate random failure to test retries
                        let mut rng = StdRng::from_entropy();
                        let fail: bool = rng.gen_bool(0.2);
                        if fail {
                            eprintln!("{} simulated failure for job {}", worker_id, job.id);
                            // exponential backoff before retrying
                            let next_delay = 2u64.pow(job.attempts.min(6));
                            job.attempts += 1;
                                if job.attempts <= job.max_retries {
                                let wait = Duration::from_secs(next_delay);
                                sleep(wait).await;
                                let _ = crate::job_queue::enqueue_redis(&client, job.clone()).await;
                            } else {
                                // record final failure
                                record_history(&history, job.clone(), Some(b.clone())).await;
                                // persist to DB if available
                                if let Ok(url) = std::env::var("DATABASE_URL") {
                                    if let Ok(db) = crate::db::init_db(&url).await {
                                        let _ = crate::db::insert_job_history(&db, &job, "failed").await;
                                    }
                                }
                            }
                        } else {
                            // execute registered task if present
                            let task_result = crate::task_registry::run_task(&job.name, job.payload.clone()).await;
                                match task_result {
                                    Ok(_) => {
                                        record_history(&history, job.clone(), Some(b.clone())).await;
                                        if let Ok(url) = std::env::var("DATABASE_URL") {
                                            if let Ok(db) = crate::db::init_db(&url).await {
                                                let _ = crate::db::insert_job_history(&db, &job, "success").await;
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        eprintln!("task {} failed to run: {}", job.name, e);
                                        // treat as failure and retry according to existing logic
                                        job.attempts += 1;
                                        if job.attempts <= job.max_retries {
                                            let wait = Duration::from_secs(2u64.pow(job.attempts.min(6)));
                                            sleep(wait).await;
                                            let _ = crate::job_queue::enqueue_redis(&client, job.clone()).await;
                                        } else {
                                            record_history(&history, job.clone(), Some(b.clone())).await;
                                        }
                                    }
                                }
                        }
                    }
                    Ok(None) => {
                        sleep(Duration::from_secs(1)).await;
                    }
                    Err(e) => {
                        eprintln!("worker {} redis error: {}", worker_id, e);
                        sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
        handles.push(handle);
    }
    handles
}
