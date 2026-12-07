mod migrations;
pub mod schema;
pub mod writer;
use std::{
    collections::HashSet,
    path::Path,
    sync::{Arc, Mutex},
};

pub use migrations::run as setup_db;
use writer::FlushBuffer;

use crate::{
    error::Error,
    logs::{
        schema::LogRangeParams,
        stream::{FlushBufferResponse, LogsStream},
    },
    web::schema::{AvailableLogDate, LogsParams, PreviousName, UserLogsStats},
    Result,
};
use chrono::{DateTime, Datelike, Duration, Utc};
use rand::{rng, seq::IteratorRandom};
use rusqlite::{params_from_iter, Connection};
use schema::{MessageType, StructuredMessage, MESSAGE_COLUMNS};
use tracing::debug;

/// SQLite database handle. rusqlite is synchronous, so all access is
/// serialized through a single connection guarded by a mutex. Write
/// volume (JOIN/PART events flushed every few seconds) and the indexed
/// read queries are far below what a single connection sustains.
#[derive(Clone)]
pub struct Db {
    conn: Arc<Mutex<Connection>>,
}

impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.busy_timeout(std::time::Duration::from_secs(5))?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    #[allow(dead_code)] // used by tests and the smoke-test path
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn with_connection<T>(
        &self,
        f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T> {
        let conn = self.conn.lock().expect("database mutex poisoned");
        Ok(f(&conn)?)
    }

    /// Inserts messages in a single transaction and keeps
    /// `username_history` up to date in the same transaction.
    pub fn insert_messages(&self, messages: &[StructuredMessage<'_>]) -> Result<()> {
        if messages.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().expect("database mutex poisoned");
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(&format!(
                "INSERT INTO {} ({MESSAGE_COLUMNS}) VALUES ({})",
                schema::MESSAGES_STRUCTURED_TABLE,
                std::iter::repeat_n("?", 18).collect::<Vec<_>>().join(", ")
            ))?;
            let mut history_stmt = tx.prepare(
                "INSERT INTO username_history (user_id, user_login, first_timestamp, last_timestamp)
                 VALUES (?1, ?2, ?3, ?3)
                 ON CONFLICT(user_id, user_login) DO UPDATE SET
                     first_timestamp = min(first_timestamp, excluded.first_timestamp),
                     last_timestamp = max(last_timestamp, excluded.last_timestamp)",
            )?;
            for message in messages {
                stmt.execute(params_from_iter(message.insert_params()))?;
                history_stmt.execute(rusqlite::params![
                    message.user_id.as_ref(),
                    message.user_login.as_ref(),
                    message.timestamp as i64,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn query_messages(
        &self,
        query: &str,
        params: &[SqlParam],
    ) -> Result<Vec<StructuredMessage<'static>>> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(query)?;
            let rows = stmt.query_map(params_from_iter(params.iter()), |row| {
                StructuredMessage::from_sql_row(row)
            })?;
            let mut messages = Vec::new();
            for row in rows {
                messages.push(row?);
            }
            Ok(messages)
        })
    }

    fn query_scalar<T: rusqlite::types::FromSql>(&self, query: &str, params: &[SqlParam]) -> Result<T> {
        self.with_connection(|conn| {
            Ok(conn.query_row(query, params_from_iter(params.iter()), |row| row.get(0))?)
        })
    }

    fn query_column<T: rusqlite::types::FromSql>(
        &self,
        query: &str,
        params: &[SqlParam],
    ) -> Result<Vec<T>> {
        self.with_connection(|conn| {
            let mut stmt = conn.prepare(query)?;
            let rows = stmt.query_map(params_from_iter(params.iter()), |row| row.get(0))?;
            let mut values = Vec::new();
            for row in rows {
                values.push(row?);
            }
            Ok(values)
        })
    }
}

/// A dynamically typed SQL parameter (owned, so queries can be built up
/// conditionally like the ClickHouse version did).
#[derive(Clone, Debug)]
pub enum SqlParam {
    Text(String),
    Int(i64),
}

impl rusqlite::types::ToSql for SqlParam {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use rusqlite::types::{ToSqlOutput, Value};
        Ok(match self {
            SqlParam::Text(value) => ToSqlOutput::Owned(Value::Text(value.clone())),
            SqlParam::Int(value) => ToSqlOutput::Owned(Value::Integer(*value)),
        })
    }
}

impl From<&str> for SqlParam {
    fn from(value: &str) -> Self {
        SqlParam::Text(value.to_owned())
    }
}

impl From<String> for SqlParam {
    fn from(value: String) -> Self {
        SqlParam::Text(value)
    }
}

impl From<i64> for SqlParam {
    fn from(value: i64) -> Self {
        SqlParam::Int(value)
    }
}

const CHANNEL_MULTI_QUERY_SIZE_DAYS: i64 = 14;

pub async fn read_channel(
    db: &Db,
    channel_id: &str,
    params: LogsParams,
    flush_buffer: &FlushBuffer,
    (from, to): (DateTime<Utc>, DateTime<Utc>),
) -> Result<LogsStream> {
    let buffer_response =
        FlushBufferResponse::new(flush_buffer, channel_id, None, params, (from, to)).await;

    let suffix = if params.reverse { "DESC" } else { "ASC" };

    let query = format!("SELECT {MESSAGE_COLUMNS} FROM message_structured WHERE channel_id = ? AND message_type IN (7, 8) AND timestamp >= ? AND timestamp < ? ORDER BY timestamp {suffix}");

    if to - from > Duration::days(CHANNEL_MULTI_QUERY_SIZE_DAYS) {
        let count: i64 = db.query_scalar(
            "SELECT count(*) FROM (SELECT timestamp FROM message_structured WHERE channel_id = ? AND message_type IN (7, 8) AND timestamp >= ? AND timestamp < ? LIMIT 1)",
            &[
                channel_id.into(),
                from.timestamp_millis().into(),
                to.timestamp_millis().into(),
            ],
        )?;
        if count == 0 {
            return Err(Error::NotFound);
        }

        let mut streams = Vec::with_capacity(1);

        let interval = Duration::days(CHANNEL_MULTI_QUERY_SIZE_DAYS);

        let mut current_from = from;
        let mut current_to = current_from + interval;

        loop {
            let rows = db.query_messages(
                &query,
                &[
                    channel_id.into(),
                    current_from.timestamp_millis().into(),
                    current_to.timestamp_millis().into(),
                ],
            )?;
            streams.push(rows);

            current_from += interval;
            current_to += interval;

            if current_to > to {
                let rows = db.query_messages(
                    &query,
                    &[
                        channel_id.into(),
                        current_from.timestamp_millis().into(),
                        to.timestamp_millis().into(),
                    ],
                )?;
                streams.push(rows);
                break;
            }
        }

        if params.reverse {
            streams.reverse();
        }

        debug!("Using {} queries for multi-query stream", streams.len());

        LogsStream::new_multi_query(streams, buffer_response)
    } else {
        let mut query = query;
        apply_limit_offset(&mut query, &buffer_response);

        let rows = db.query_messages(
            &query,
            &[
                channel_id.into(),
                from.timestamp_millis().into(),
                to.timestamp_millis().into(),
            ],
        )?;
        LogsStream::new_cursor(rows, buffer_response).await
    }
}

pub async fn read_user(
    db: &Db,
    channel_id: &str,
    user_id: &str,
    params: LogsParams,
    flush_buffer: &FlushBuffer,
    (from, to): (DateTime<Utc>, DateTime<Utc>),
) -> Result<LogsStream> {
    let buffer_response =
        FlushBufferResponse::new(flush_buffer, channel_id, Some(user_id), params, (from, to)).await;

    let suffix = if params.reverse { "DESC" } else { "ASC" };
    let mut query = format!("SELECT {MESSAGE_COLUMNS} FROM message_structured WHERE channel_id = ? AND user_id = ? AND message_type IN (7, 8) AND timestamp >= ? AND timestamp < ? ORDER BY timestamp {suffix}");
    apply_limit_offset(&mut query, &buffer_response);

    let rows = db.query_messages(
        &query,
        &[
            channel_id.into(),
            user_id.into(),
            from.timestamp_millis().into(),
            to.timestamp_millis().into(),
        ],
    )?;
    LogsStream::new_cursor(rows, buffer_response).await
}

pub async fn read_available_channel_logs(
    db: &Db,
    channel_id: &str,
) -> Result<Vec<AvailableLogDate>> {
    // Start-of-day in whole seconds: integer division of the millisecond
    // timestamp by the milliseconds in a day.
    let timestamps: Vec<i64> = db.query_column(
        "SELECT (timestamp / 86400000) * 86400 AS date FROM message_structured WHERE channel_id = ? AND message_type IN (7, 8) GROUP BY date ORDER BY date DESC",
        &[channel_id.into()],
    )?;

    let dates = timestamps
        .into_iter()
        .map(|timestamp| {
            let naive = DateTime::from_timestamp(timestamp, 0).expect("Invalid DateTime");

            AvailableLogDate {
                year: naive.year().to_string(),
                month: naive.month().to_string(),
                day: Some(naive.day().to_string()),
            }
        })
        .collect();

    Ok(dates)
}

pub async fn read_available_user_logs(
    db: &Db,
    channel_id: &str,
    user_id: &str,
) -> Result<Vec<AvailableLogDate>> {
    let timestamps: Vec<i64> = db.query_column(
        "SELECT CAST(strftime('%s', strftime('%Y-%m-01', timestamp / 1000, 'unixepoch')) AS INTEGER) AS date FROM message_structured WHERE channel_id = ? AND user_id = ? AND message_type IN (7, 8) GROUP BY date ORDER BY date DESC",
        &[channel_id.into(), user_id.into()],
    )?;

    let dates = timestamps
        .into_iter()
        .map(|timestamp| {
            let naive = DateTime::from_timestamp(timestamp, 0).expect("Invalid DateTime");

            AvailableLogDate {
                year: naive.year().to_string(),
                month: naive.month().to_string(),
                day: None,
            }
        })
        .collect();

    Ok(dates)
}

#[derive(Debug)]
pub struct JoinPartEvent {
    pub channel_login: String,
    pub timestamp_ms: i64,
    pub message_type: MessageType,
}

/// Finds the newest JOIN/PART events for a Twitch login in the configured channels.
pub async fn find_join_part_events(
    db: &Db,
    user_login: &str,
    channel_ids: &[String],
) -> Result<Vec<JoinPartEvent>> {
    if channel_ids.is_empty() {
        return Ok(Vec::new());
    }

    let channel_placeholders = std::iter::repeat_n("?", channel_ids.len())
        .collect::<Vec<_>>()
        .join(", ");
    let query_string = format!(
        "SELECT channel_login, timestamp AS timestamp_ms, message_type \
         FROM message_structured \
         WHERE channel_id IN ({channel_placeholders}) \
           AND lower(user_login) = ? \
           AND message_type IN (7, 8) \
         ORDER BY timestamp DESC \
         LIMIT 20"
    );

    let mut params: Vec<SqlParam> =
        channel_ids.iter().map(|id| SqlParam::Text(id.clone())).collect();
    params.push(SqlParam::Text(user_login.to_owned()));

    db.with_connection(|conn| {
        let mut stmt = conn.prepare(&query_string)?;
        let rows = stmt.query_map(params_from_iter(params.iter()), |row| {
            Ok(JoinPartEvent {
                channel_login: row.get(0)?,
                timestamp_ms: row.get(1)?,
                message_type: MessageType::from_u8(row.get::<_, i64>(2)? as u8)
                    .unwrap_or(MessageType::PrivMsg),
            })
        })?;
        let mut events = Vec::new();
        for row in rows {
            events.push(row?);
        }
        Ok(events)
    })
}

pub async fn read_random_user_line(
    db: &Db,
    channel_id: &str,
    user_id: &str,
) -> Result<StructuredMessage<'static>> {
    let total_count: i64 = db.query_scalar(
        "SELECT count(*) FROM message_structured WHERE channel_id = ? AND user_id = ? AND message_type IN (7, 8)",
        &[channel_id.into(), user_id.into()],
    )?;

    if total_count == 0 {
        return Err(Error::NotFound);
    }

    let offset = {
        let mut rng = rng();
        (0..total_count).choose(&mut rng).ok_or(Error::NotFound)
    }?;

    let rows = db.query_messages(
        &format!("SELECT {MESSAGE_COLUMNS} FROM message_structured WHERE channel_id = ? AND user_id = ? AND message_type IN (7, 8) LIMIT 1 OFFSET ?"),
        &[channel_id.into(), user_id.into(), offset.into()],
    )?;

    rows.into_iter().next().ok_or(Error::NotFound)
}

pub async fn read_random_channel_line(
    db: &Db,
    channel_id: &str,
) -> Result<StructuredMessage<'static>> {
    let total_count: i64 = db.query_scalar(
        "SELECT count(*) FROM message_structured WHERE channel_id = ? AND message_type IN (7, 8)",
        &[channel_id.into()],
    )?;

    if total_count == 0 {
        return Err(Error::NotFound);
    }

    let offset = {
        let mut rng = rng();
        (0..total_count).choose(&mut rng).ok_or(Error::NotFound)
    }?;

    let rows = db.query_messages(
        &format!("SELECT {MESSAGE_COLUMNS} FROM message_structured WHERE channel_id = ? AND message_type IN (7, 8) LIMIT 1 OFFSET ?"),
        &[channel_id.into(), offset.into()],
    )?;

    rows.into_iter().next().ok_or(Error::NotFound)
}

pub async fn delete_user_logs(_db: &Db, _user_id: &str) -> Result<()> {
    // Deleting user logs was already disabled in the ClickHouse version.
    Ok(())
}

pub async fn search_user_logs(
    db: &Db,
    channel_id: &str,
    user_id: &str,
    search: &str,
    params: LogsParams,
) -> Result<LogsStream> {
    let buffer_response = FlushBufferResponse::empty(params);

    let suffix = if params.reverse { "DESC" } else { "ASC" };

    let mut query = format!("SELECT {MESSAGE_COLUMNS} FROM message_structured WHERE channel_id = ? AND user_id = ? AND message_type IN (7, 8) AND instr(lower(text), lower(?)) > 0 ORDER BY timestamp {suffix}");
    apply_limit_offset(&mut query, &buffer_response);

    let rows = db.query_messages(
        &query,
        &[channel_id.into(), user_id.into(), search.into()],
    )?;
    LogsStream::new_cursor(rows, buffer_response).await
}

pub struct StatsRow {
    pub cnt: u64,
    pub user_id: String,
}

pub async fn get_channel_stats(
    db: &Db,
    channel_id: &str,
    range_params: LogRangeParams,
) -> Result<(u64, Vec<StatsRow>)> {
    let mut query =
        "SELECT count(*) FROM message_structured WHERE channel_id = ? AND message_type IN (7, 8)"
            .to_owned();

    if range_params.range().is_some() {
        query.push_str(" AND timestamp >= ? AND timestamp < ?");
    }

    let mut params: Vec<SqlParam> = vec![channel_id.into()];
    if let Some((from, to)) = range_params.range() {
        params.push(from.timestamp_millis().into());
        params.push(to.timestamp_millis().into());
    }

    let total_count: i64 = db.query_scalar(&query, &params)?;

    let mut query =
        "SELECT count(*) as cnt, user_id FROM message_structured WHERE channel_id = ? AND message_type IN (7, 8) AND user_id != ''".to_owned();

    if range_params.range().is_some() {
        query.push_str(" AND timestamp >= ? AND timestamp < ?");
    }

    query.push_str(" GROUP BY user_id ORDER BY cnt DESC LIMIT 5");

    let stats_rows = db.with_connection(|conn| {
        let mut stmt = conn.prepare(&query)?;
        let rows = stmt.query_map(params_from_iter(params.iter()), |row| {
            Ok(StatsRow {
                cnt: row.get::<_, i64>(0)? as u64,
                user_id: row.get(1)?,
            })
        })?;
        let mut values = Vec::new();
        for row in rows {
            values.push(row?);
        }
        Ok(values)
    })?;

    Ok((total_count as u64, stats_rows))
}

pub async fn get_user_stats(
    db: &Db,
    channel_id: &str,
    user_id: String,
    user_login: Option<String>,
    range_params: LogRangeParams,
) -> Result<UserLogsStats> {
    let mut query =
        "SELECT count(*) FROM message_structured WHERE channel_id = ? AND user_id = ? AND message_type IN (7, 8)".to_owned();

    if range_params.range().is_some() {
        query.push_str(" AND timestamp >= ? AND timestamp < ?");
    }

    let mut params: Vec<SqlParam> = vec![channel_id.into(), user_id.clone().into()];
    if let Some((from, to)) = range_params.range() {
        params.push(from.timestamp_millis().into());
        params.push(to.timestamp_millis().into());
    }

    let count: i64 = db.query_scalar(&query, &params)?;

    Ok(UserLogsStats {
        message_count: count as u64,
        user_login,
        user_id,
    })
}

pub async fn get_user_name_history(db: &Db, user_id: &str) -> Result<Vec<PreviousName>> {
    struct SingleNameHistory {
        user_login: String,
        last_timestamp: i64,
        first_timestamp: i64,
    }

    let query = "
        SELECT ltrim(user_login, ':') as user_login,
        max(last_timestamp) AS last_timestamp,
        min(first_timestamp) AS first_timestamp
        FROM username_history
        WHERE user_id = ?
        GROUP BY user_login";

    let name_history_rows: Vec<SingleNameHistory> = db.with_connection(|conn| {
        let mut stmt = conn.prepare(query)?;
        let rows = stmt.query_map([user_id], |row| {
            Ok(SingleNameHistory {
                user_login: row.get(0)?,
                last_timestamp: row.get(1)?,
                first_timestamp: row.get(2)?,
            })
        })?;
        let mut values = Vec::new();
        for row in rows {
            values.push(row?);
        }
        Ok(values)
    })?;

    let mut seen_logins = HashSet::new();

    let names = name_history_rows
        .into_iter()
        .filter_map(|row| {
            if seen_logins.insert(row.user_login.clone()) {
                Some(PreviousName {
                    user_login: row.user_login,
                    last_timestamp: DateTime::from_timestamp_millis(row.last_timestamp)
                        .expect("Invalid DateTime"),
                    first_timestamp: DateTime::from_timestamp_millis(row.first_timestamp)
                        .expect("Invalid DateTime"),
                })
            } else {
                None
            }
        })
        .collect();

    Ok(names)
}

fn apply_limit_offset(query: &mut String, buffer_response: &FlushBufferResponse) {
    if let Some(limit) = buffer_response.normalized_limit() {
        *query = format!("{query} LIMIT {limit}");
    }
    if let Some(offset) = buffer_response.normalized_offset() {
        *query = format!("{query} OFFSET {offset}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::schema::{MessageType, UnstructuredMessage};

    fn test_db() -> Db {
        let db = Db::open_in_memory().unwrap();
        setup_db(&db).unwrap();
        db
    }

    fn join_message(user_login: &str, timestamp: u64) -> StructuredMessage<'static> {
        let raw = format!(":{user_login}!{user_login}@{user_login}.tmi.twitch.tv JOIN #rustlog");
        let unstructured = UnstructuredMessage {
            channel_id: "12345",
            user_id: "999",
            timestamp,
            raw: Box::leak(raw.into_boxed_str()),
        };
        StructuredMessage::from_unstructured(&unstructured)
            .unwrap()
            .into_owned()
    }

    #[tokio::test]
    async fn insert_and_find_join_part_events() {
        let db = test_db();
        db.insert_messages(&[
            join_message("alice", 1_700_000_000_000),
            join_message("alice", 1_700_000_060_000),
            join_message("bob", 1_700_000_030_000),
        ])
        .unwrap();

        let events = find_join_part_events(&db, "alice", &["12345".to_owned()])
            .await
            .unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].timestamp_ms, 1_700_000_060_000);
        assert_eq!(events[0].message_type, MessageType::Join);
        assert_eq!(events[0].channel_login, "rustlog");
    }

    #[tokio::test]
    async fn insert_and_read_channel_and_history() {
        let db = test_db();
        db.insert_messages(&[join_message("alice", 1_700_000_000_000)])
            .unwrap();

        let dates = read_available_channel_logs(&db, "12345").await.unwrap();
        assert_eq!(dates.len(), 1);
        assert_eq!(dates[0].year, "2023");
        assert_eq!(dates[0].month, "11");
        assert_eq!(dates[0].day.as_deref(), Some("14"));

        let history = get_user_name_history(&db, "999").await.unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].user_login, "alice");

        let random = read_random_channel_line(&db, "12345").await.unwrap();
        assert_eq!(random.user_login, "alice");
    }
}
