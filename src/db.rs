use sea_orm::{Database, DatabaseConnection, ActiveModelTrait, Set};
use sea_orm::entity::prelude::*;
use crate::job_queue::Job;
use std::fs;
use std::path::Path;

#[derive(Clone)]
pub struct DbConn(pub DatabaseConnection);

#[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
#[sea_orm(table_name = "job_history")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: String,
    pub name: String,
    pub payload: String,
    pub attempts: i32,
    pub max_retries: i32,
    pub status: String,
    pub created_at: DateTimeUtc,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

pub async fn init_db(db_url: &str) -> anyhow::Result<DbConn> {
    let conn = Database::connect(db_url).await?;
    // Ensure table exists (works for SQLite/Postgres basic types)
    let sql = r#"
    CREATE TABLE IF NOT EXISTS job_history (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        payload TEXT,
        attempts INTEGER,
        max_retries INTEGER,
        status TEXT,
        created_at TEXT
    );
    "#;
    let stmt = sea_orm::Statement::from_string(conn.get_database_backend(), sql.to_owned());
    conn.execute(stmt).await?;
    // Run any SQL migrations present in ./migrations
    let db_conn = DbConn(conn.clone());
    if Path::new("./migrations").exists() {
        if let Err(e) = run_migrations(&db_conn, "./migrations").await {
            // Log but don't fail init — migrations are best-effort here
            eprintln!("migration error: {}", e);
        }
    }
    Ok(DbConn(conn))
}

pub async fn insert_job_history(db: &DbConn, job: &Job, status: &str) -> anyhow::Result<()> {
    let active = ActiveModel {
        id: Set(job.id.clone()),
        name: Set(job.name.clone()),
        payload: Set(serde_json::to_string(&job.payload)?),
        attempts: Set(job.attempts as i32),
        max_retries: Set(job.max_retries as i32),
        status: Set(status.to_string()),
        created_at: Set(chrono::Utc::now()),
    };
    active.insert(&db.0).await?;
    Ok(())
}

pub async fn run_migrations(db: &DbConn, migrations_dir: &str) -> anyhow::Result<()> {
    let mut entries: Vec<_> = fs::read_dir(migrations_dir)?
        .filter_map(|r| r.ok())
        .filter(|e| {
            if let Some(ext) = e.path().extension() {
                ext == "sql"
            } else {
                false
            }
        })
        .collect();

    // Sort by file name so migrations apply deterministically
    entries.sort_by_key(|e| e.path());

    for entry in entries {
        let path = entry.path();
        if let Ok(sql) = fs::read_to_string(&path) {
            if sql.trim().is_empty() { continue; }
            // Execute raw SQL (may contain multiple statements)
            let stmt = sea_orm::Statement::from_string(db.0.get_database_backend(), sql);
            db.0.execute(stmt).await?;
        }
    }

    Ok(())
}
