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

/// An event SQLx emitted on the `sqlx::query` target, at any level.
struct Logged {
    level:   Level,
    message: String,
    summary: String,
    fields:  String,
}

static LOGGED: Mutex<Vec<Logged>> = Mutex::new(Vec::new());

/// Records events globally, because SQLite's driver logs from its own thread.
struct Recorder;
impl Subscriber for Recorder {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "sqlx::query"
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut logged = Logged {
            level:   *event.metadata().level(),
            message: String::new(),
            summary: String::new(),
            fields:  String::new(),
        };
        event.record(&mut logged);
        LOGGED.lock().expect("recorder").push(logged);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}
impl Visit for Logged {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "summary" {
            value.clone_into(&mut self.summary);
        }
        self.fields.push_str(value);
    }
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let value = format!("{value:?}");
        if field.name() == "message" {
            self.message.clone_from(&value);
        }
        self.fields.push_str(&value);
    }
}

const SENTINEL: &str = "sqly-bound-value";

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
    for (builder, case, slow) in cases {
        let sql: &'static str = format!("SELECT $1 AS sqly_{backend}_{case}").leak();
        let db = connect(builder).await?;
        db.query(sql).bind(SENTINEL).fetch_one().await?;
        db.close().await;
        let logged = LOGGED.lock().expect("recorder");
        let events: Vec<_> = logged.iter().filter(|e| e.summary == sql).collect();
        // Only the opted-in slow warning is logged, never a regular statement event.
        assert_eq!(!events.is_empty(), slow, "{backend} {case}");
        assert!(
            events
                .iter()
                .all(|e| e.level == Level::WARN && e.message.starts_with("slow statement")),
            "{backend} {case}"
        );
        assert!(
            logged.iter().all(|e| !e.fields.contains(SENTINEL)),
            "{backend} {case} logged a bound value"
        );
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
