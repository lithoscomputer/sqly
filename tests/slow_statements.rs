#![cfg(any(feature = "sqlite", feature = "postgres"))]
#[cfg(feature = "postgres")]
use std::env;
use std::fmt;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

#[cfg(feature = "sqlite")]
use sqly::SqliteOptions;
use sqly::{Database, DatabaseBuilder, Result};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::set_global_default;
use tracing::{Event, Level, Metadata, Subscriber};

/// A warning SQLx emitted on the `sqlx::query` target.
struct Warning {
    message: String,
    summary: String,
}

static WARNINGS: Mutex<Vec<Warning>> = Mutex::new(Vec::new());

/// Records warnings globally, because SQLite's driver logs from its own thread.
struct Recorder;
impl Subscriber for Recorder {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query" && *metadata.level() == Level::WARN
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut warning = Warning {
            message: String::new(),
            summary: String::new(),
        };
        event.record(&mut warning);
        WARNINGS.lock().expect("recorder").push(warning);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}
impl Visit for Warning {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "summary" {
            value.clone_into(&mut self.summary);
        }
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}

fn warned(summary: &str) -> bool {
    WARNINGS
        .lock()
        .expect("recorder")
        .iter()
        .any(|w| w.summary == summary && w.message.starts_with("slow statement"))
}

async fn contract<F>(backend: &str, connect: impl Fn(DatabaseBuilder) -> F) -> Result<()>
where
    F: Future<Output = Result<Database>>,
{
    static INSTALLED: OnceLock<()> = OnceLock::new();
    INSTALLED.get_or_init(|| {
        set_global_default(Recorder).expect("first subscriber");
    });
    // Each statement is unique and at most four words, which SQLx logs as its
    // summary.
    let cases = [
        (
            Database::builder().log_slow_statements(Duration::ZERO),
            "slow",
            true,
        ),
        (
            Database::builder().log_slow_statements(Duration::from_hours(1)),
            "fast",
            false,
        ),
        (Database::builder(), "unset", false),
    ];
    for (builder, case, expected) in cases {
        let sql: &'static str = format!("SELECT 1 AS sqly_{backend}_{case}").leak();
        let db = connect(builder).await?;
        db.query(sql).fetch_one().await?;
        db.close().await;
        assert_eq!(warned(sql), expected, "{backend} {case}");
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_warns_only_past_an_opted_in_threshold() -> Result<()> {
    contract("sqlite", |builder| {
        builder.connect(SqliteOptions::in_memory())
    })
    .await
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn postgres_warns_only_past_an_opted_in_threshold() -> Result<()> {
    let url =
        env::var("SQLY_TEST_POSTGRES_URL").expect("use mise run test to provision PostgreSQL");
    contract("postgres", |builder| {
        let url = url.clone();
        async move { builder.connect(url.as_str()).await }
    })
    .await
}
