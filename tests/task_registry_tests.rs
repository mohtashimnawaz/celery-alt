use celery_alt::task_registry;
use serde_json::json;

#[test]
fn register_and_list_task() {
    fn dummy(_v: serde_json::Value) -> futures::future::BoxFuture<'static, ()> {
        Box::pin(async move {})
    }
    task_registry::register("__test_task", dummy);
    let list = task_registry::list_tasks();
    assert!(list.contains(&"__test_task".to_string()));
}
