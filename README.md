# Celery-alt (Rust)

Rust-native distributed job scheduler & worker pool (Celery/Airflow-inspired) — MVP.

Modes

- In-memory (default): runs an in-process tokio MPSC queue, useful for local development and tests.
- Redis mode: set `REDIS_URL` environment variable (e.g. `redis://127.0.0.1/`) to enable Redis-backed workers, queue, heartbeat, and retries.
- DB persistence: set `DATABASE_URL` (e.g. `sqlite://./jobs.db`) to persist job execution history. When provided, the server will create a `job_history` table if missing and record job outcomes.

Quick start (development)

1. Build and run (in-memory):

```bash
cargo run
```

2. Enqueue a job:

```bash
curl -X POST http://127.0.0.1:3000/api/jobs/enqueue \
  -H "Content-Type: application/json" \
  -d '{"name":"my_task","payload":{"hello":"world"}}'
```

3. View job history (in-memory or DB-backed):

```bash
curl http://127.0.0.1:3000/api/jobs
```

Run with Redis and DB

```bash
# Redis (must be running locally or reachable)
export REDIS_URL=redis://127.0.0.1/
# DB persistence (SQLite example)
export DATABASE_URL=sqlite://./jobs.db
cargo run
```

Notes

- This project is an MVP foundation: next steps include a `#[task]` proc-macro, dashboard UI, and robust migrations.
- SeaORM is used for persistence; a simple `CREATE TABLE IF NOT EXISTS` is run on startup if `DATABASE_URL` is set.

