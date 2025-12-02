use std::collections::HashMap;
use std::sync::Mutex;
use once_cell::sync::Lazy;
use futures::future::BoxFuture;
use serde_json::Value;

// TaskFn takes a JSON payload and returns a boxed future
pub type TaskFn = fn(Value) -> BoxFuture<'static, ()>;

static REGISTRY: Lazy<Mutex<HashMap<String, TaskFn>>> = Lazy::new(|| Mutex::new(HashMap::new()));

pub fn register(name: &str, f: TaskFn) {
    let mut reg = REGISTRY.lock().unwrap();
    reg.insert(name.to_string(), f);
}

pub fn get(name: &str) -> Option<TaskFn> {
    let reg = REGISTRY.lock().unwrap();
    reg.get(name).cloned()
}

pub fn list_tasks() -> Vec<String> {
    let reg = REGISTRY.lock().unwrap();
    reg.keys().cloned().collect()
}

pub async fn run_task(name: &str, payload: Value) -> Result<(), String> {
    if let Some(f) = get(name) {
        (f)(payload).await;
        Ok(())
    } else {
        Err(format!("task not found: {}", name))
    }
}
