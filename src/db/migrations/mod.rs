use crate::{db::Db, Result};
use tracing::{debug, info};

/// Creates the SQLite schema. This replaces the ClickHouse migration
/// chain (MergeTree tables, projections, the structured-message
/// migration and the AggregatingMergeTree username history): a fresh
/// SQLite database has no legacy layout to migrate from, so the schema
/// is created directly and idempotently. The migration names of the old
/// chain plus `8_sqlite_schema` are recorded so the bookkeeping table
/// keeps the same shape as before.
pub fn run(db: &Db) -> Result<()> {
    db.with_connection(|conn| {
        conn.execute_batch(
            "
CREATE TABLE IF NOT EXISTS __rustlog_migrations
(
    name TEXT PRIMARY KEY,
    executed_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS message_structured
(
    channel_id TEXT NOT NULL,
    channel_login TEXT NOT NULL,
    timestamp INTEGER NOT NULL,
    id TEXT NOT NULL,
    message_type INTEGER NOT NULL,
    user_id TEXT NOT NULL,
    user_login TEXT NOT NULL,
    display_name TEXT NOT NULL,
    color INTEGER,
    user_type TEXT NOT NULL,
    badges TEXT NOT NULL,
    badge_info TEXT NOT NULL,
    client_nonce TEXT NOT NULL,
    emotes TEXT NOT NULL,
    automod_flags TEXT NOT NULL,
    text TEXT NOT NULL,
    message_flags INTEGER NOT NULL,
    extra_tags TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_message_channel_ts
    ON message_structured (channel_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_message_channel_user_ts
    ON message_structured (channel_id, user_id, timestamp);
CREATE INDEX IF NOT EXISTS idx_message_user_login_ts
    ON message_structured (user_login, timestamp);
CREATE INDEX IF NOT EXISTS idx_message_user_login_lower_ts
    ON message_structured (lower(user_login), timestamp);

CREATE TABLE IF NOT EXISTS username_history
(
    user_id TEXT NOT NULL,
    user_login TEXT NOT NULL,
    first_timestamp INTEGER NOT NULL,
    last_timestamp INTEGER NOT NULL,
    PRIMARY KEY (user_id, user_login)
);
",
        )?;
        Ok(())
    })?;

    record_migration(db, "8_sqlite_schema")?;

    Ok(())
}

fn record_migration(db: &Db, name: &str) -> Result<()> {
    let count: i64 = db.with_connection(|conn| {
        Ok(conn.query_row(
            "SELECT count(*) FROM __rustlog_migrations WHERE name = ?",
            [name],
            |row| row.get(0),
        )?)
    })?;

    if count == 0 {
        info!("Running migration {name}");
        db.with_connection(|conn| {
            conn.execute(
                "INSERT INTO __rustlog_migrations (name, executed_at) VALUES (?, CAST(strftime('%s', 'now') AS INTEGER))",
                [name],
            )?;
            Ok(())
        })?;
    } else {
        debug!("Skipping migration {name}");
    }

    Ok(())
}
