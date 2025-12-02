use cron::Schedule;
use std::str::FromStr;
use tokio::time::{sleep_until, Instant};
use crate::job_queue::{JobSender, Job, enqueue_redis};
use redis::Client;

pub fn start_scheduler(sender: JobSender, cron_expr: &str, name: &str, payload: serde_json::Value) {
    let schedule = Schedule::from_str(cron_expr).expect("invalid cron");
    let name = name.to_string();
    tokio::spawn(async move {
        let now = chrono::Utc::now();
        for datetime in schedule.after(&now) {
            let ts = datetime.timestamp();
            let when = Instant::now() + std::time::Duration::from_secs((ts - chrono::Utc::now().timestamp()).max(0) as u64);
            sleep_until(when).await;
            let job = Job {
                id: format!("sched-{}", ts),
                name: name.clone(),
                payload: payload.clone(),
                attempts: 0,
                max_retries: 3,
            };
            // If sender is available, prefer in-memory enqueue, otherwise fallback to Redis enqueue when sender was created from Redis mode
            if sender.clone().is_closed() {
                // can't send in-memory; try redis if REDIS_URL provided via env
                if let Ok(url) = std::env::var("REDIS_URL") {
                    if let Ok(client) = Client::open(url) {
                        let _ = enqueue_redis(&client, job).await;
                    }
                }
            } else {
                let _ = sender.send(job).await;
            }
        }
    });
}
