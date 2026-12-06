//! Benchmark: plain SQLite vs sqlite-zstd transparent compression for
//! rustlog's JOIN/PART-only workload.
//!
//! Generates `rows` synthetic JOIN/PART events (50 channels, 5000
//! users, timestamps spread over 30 days, text is the literal "JOIN" /
//! "PART" string, exactly like the production collector stores), once
//! in a plain database and once in a database where the `text` column
//! is transparently compressed with sqlite-zstd. Reports the database
//! file size after VACUUM and the time of the `/find`-equivalent query
//! (latest 20 events for a user across 10 channels).

use rusqlite::{params, Connection};
use std::{
    path::PathBuf,
    time::{Duration, Instant},
};

const CHANNELS: i64 = 50;
const USERS: i64 = 5000;
const BASE_TS_MS: i64 = 1_700_000_000_000;
const SPAN_MS: i64 = 30 * 24 * 3600 * 1000;

fn generate_rows(rows: i64) -> Vec<(i64, String, String, String, i64, i64, String)> {
    (0..rows)
        .map(|i| {
            let channel = i % CHANNELS;
            let user = (i * 7919) % USERS;
            let message_type = if i % 2 == 0 { 7 } else { 8 };
            (
                1000 + channel,
                format!("chan{channel}"),
                (2000 + user).to_string(),
                format!("user{user}"),
                BASE_TS_MS + (i * SPAN_MS) / rows.max(1),
                message_type,
                if message_type == 7 { "JOIN" } else { "PART" }.to_owned(),
            )
        })
        .collect()
}

fn create_schema(conn: &Connection) -> rusqlite::Result<()> {
    // Note: no expression index on lower(user_login) here, unlike the
    // production schema: sqlite-zstd's transparent-compression DDL
    // handling fails on expression indexes (its table_info parsing
    // hits a NULL column name). The find query below therefore does
    // the same full scan in both variants, keeping the comparison
    // fair; the production backend keeps the expression index and
    // does not use transparent compression.
    conn.execute_batch(
        "CREATE TABLE events (
            id INTEGER PRIMARY KEY,
            channel_id TEXT NOT NULL,
            channel_login TEXT NOT NULL,
            user_id TEXT NOT NULL,
            user_login TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            message_type INTEGER NOT NULL,
            text TEXT NOT NULL
        );
        CREATE INDEX idx_events_channel_ts ON events (channel_id, timestamp);
        CREATE INDEX idx_events_user_login_ts ON events (user_login, timestamp);",
    )
}

fn insert_rows(
    conn: &mut Connection,
    rows: &[(i64, String, String, String, i64, i64, String)],
) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    {
        let mut stmt = tx.prepare(
            "INSERT INTO events (channel_id, channel_login, user_id, user_login, timestamp, message_type, text)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )?;
        for row in rows {
            stmt.execute(params![row.0.to_string(), row.1, row.2, row.3, row.4, row.5, row.6])?;
        }
    }
    tx.commit()
}

fn find_query_time(conn: &Connection, iterations: usize) -> (Duration, usize) {
    let channel_ids: Vec<String> = (0..10).map(|i| (1000 + i).to_string()).collect();
    let placeholders = channel_ids.iter().map(|_| "?").collect::<Vec<_>>().join(",");
    let sql = format!(
        "SELECT channel_login, timestamp, message_type FROM events
         WHERE channel_id IN ({placeholders}) AND lower(user_login) = ?
         ORDER BY timestamp DESC LIMIT 20"
    );
    let mut stmt = conn.prepare(&sql).unwrap();
    let started = Instant::now();
    let mut total_rows = 0;
    for i in 0..iterations {
        let user = format!("user{}", (i as i64 * 37) % USERS);
        let mut params: Vec<&dyn rusqlite::types::ToSql> =
            channel_ids.iter().map(|id| id as &dyn rusqlite::types::ToSql).collect();
        params.push(&user);
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params), |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?, row.get::<_, i64>(2)?))
            })
            .unwrap();
        total_rows += rows.count();
    }
    (started.elapsed(), total_rows)
}

fn file_size(path: &PathBuf) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

fn main() -> rusqlite::Result<()> {
    let rows: i64 = std::env::args()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .unwrap_or(100_000);
    let extension_path = std::env::args().nth(2).expect(
        "usage: sqlite-zstd-bench [rows] <path to libsqlite_zstd.so> (build it with ./run.sh)",
    );
    let iterations: usize = 50;

    let dir = std::env::temp_dir().join("rustlog-sqlite-zstd-bench");
    std::fs::create_dir_all(&dir).unwrap();
    let data = generate_rows(rows);

    // ---- plain ----
    let plain_path = dir.join("plain.db");
    let _ = std::fs::remove_file(&plain_path);
    let plain_size;
    let plain_time;
    {
        let mut conn = Connection::open(&plain_path)?;
        create_schema(&conn)?;
        let started = Instant::now();
        insert_rows(&mut conn, &data)?;
        println!("plain: inserted {rows} rows in {:?}", started.elapsed());
        conn.execute_batch("VACUUM")?;
        let (time, found) = find_query_time(&conn, iterations);
        println!("plain: find query x{iterations} = {time:?} ({found} rows)");
        plain_time = time;
        plain_size = file_size(&plain_path);
    }
    println!("plain: file size = {plain_size} bytes");

    // ---- sqlite-zstd transparent compression on the text column ----
    let zstd_path = dir.join("zstd.db");
    let _ = std::fs::remove_file(&zstd_path);
    let zstd_size;
    let zstd_time;
    {
        let mut conn = Connection::open(&zstd_path)?;
        unsafe {
            conn.load_extension_enable()?;
            conn.load_extension(&extension_path, Some("sqlite3_sqlitezstd_init"))?;
            conn.load_extension_disable()?;
        }
        create_schema(&conn)?;
        let started = Instant::now();
        insert_rows(&mut conn, &data)?;
        println!("zstd: inserted {rows} rows in {:?}", started.elapsed());
        let _: rusqlite::types::Value = conn.query_row(
            "SELECT zstd_enable_transparent('{\"table\": \"events\", \"column\": \"text\", \"compression_level\": 3, \"dict_chooser\": \"''a''\"}')",
            [],
            |row| row.get(0),
        )?;
        let started = Instant::now();
        let more: bool = conn.query_row("SELECT zstd_incremental_maintenance(NULL, 1)", [], |row| row.get(0))?;
        println!("zstd: maintenance done in {:?} (more work: {more})", started.elapsed());
        conn.execute_batch("VACUUM")?;
        let (time, found) = find_query_time(&conn, iterations);
        println!("zstd: find query x{iterations} = {time:?} ({found} rows)");
        zstd_time = time;
        zstd_size = file_size(&zstd_path);
    }
    println!("zstd: file size = {zstd_size} bytes");

    println!(
        "summary: rows={rows} plain_size={plain_size} zstd_size={zstd_size} size_ratio={:.3} plain_find={plain_time:?} zstd_find={zstd_time:?}",
        zstd_size as f64 / plain_size.max(1) as f64
    );
    Ok(())
}
