-- V1: create job_history table
CREATE TABLE IF NOT EXISTS job_history (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    payload TEXT,
    attempts INTEGER,
    max_retries INTEGER,
    status TEXT,
    created_at TEXT
);
