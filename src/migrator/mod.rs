mod reader;

use self::reader::{LogsReader, COMPRESSED_CHANNEL_FILE, UNCOMPRESSED_CHANNEL_FILE};
use crate::{
    db::{
        schema::{StructuredMessage, UnstructuredMessage},
        Db,
    },
    logs::extract::{extract_raw_timestamp, extract_user_id},
    migrator::reader::ChannelLogDateMap,
};
use anyhow::{anyhow, Context};
use chrono::{DateTime, Datelike, TimeZone, Utc};
use flate2::bufread::GzDecoder;
use indexmap::IndexMap;
use std::{
    convert::TryInto,
    fs::File,
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Instant,
};
use tmi::Command;
use tokio::sync::Semaphore;
use tracing::{debug, error, info, warn};

const INSERT_BATCH_SIZE: usize = 50_000;

#[derive(Clone)]
pub struct Migrator {
    db: Db,
    source_logs_path: String,
    channel_ids: Arc<Vec<String>>,
}

impl Migrator {
    pub async fn new(
        db: Db,
        source_logs_path: String,
        channel_ids: Vec<String>,
    ) -> anyhow::Result<Migrator> {
        Ok(Self {
            db,
            source_logs_path,
            channel_ids: Arc::new(channel_ids),
        })
    }

    pub async fn run(self, parallel_count: usize) -> anyhow::Result<()> {
        let source_logs = LogsReader::new(&self.source_logs_path)?;

        let started_at = Instant::now();
        let channels = source_logs.get_stored_channels().await?;

        let semaphore = Arc::new(Semaphore::new(parallel_count));
        let mut handles = Vec::with_capacity(parallel_count);

        let filtered_channels: Vec<_> = channels
            .into_iter()
            .filter(|channel| self.channel_ids.is_empty() || self.channel_ids.contains(channel))
            .collect();

        info!("Migrating channels {filtered_channels:?}");

        let mut channel_logs: IndexMap<String, ChannelLogDateMap> = IndexMap::new();

        info!("Checking available logs");

        let mut total_bytes = 0;

        for channel_id in filtered_channels {
            let (available_logs, channel_bytes) =
                source_logs.get_available_channel_logs(&channel_id)?;
            total_bytes += channel_bytes;
            channel_logs.insert(channel_id, available_logs);
        }

        let channel_count = channel_logs.len();
        let total_mb = total_bytes / 1024 / 1024;

        info!("Migrating {channel_count} channels with {total_mb} MiB of logs");
        info!("NOTE: the estimation numbers will be wrong if you use gzip compressed logs");

        let mut i = 1;

        let total_read_bytes = Arc::new(AtomicU64::new(0));
        let migrated_percentage = Arc::new(AtomicU64::new(0));

        for (channel_id, available_logs) in channel_logs {
            info!("Reading channel {channel_id} ({i}/{channel_count})");

            for (year, months) in available_logs {
                for (month, days) in months {
                    debug!("Waiting for free job slot");
                    let permit = semaphore.clone().acquire_owned().await.unwrap();
                    let migrator = self.clone();
                    let channel_id = channel_id.clone();
                    let root_path = source_logs.root_path.clone();
                    let total_read_bytes = total_read_bytes.clone();
                    let migrated_percentage = migrated_percentage.clone();

                    let handle = tokio::spawn(async move {
                        let mut batch: Vec<StructuredMessage<'static>> = Vec::new();

                        info!("Migrating channel {channel_id} date {year}-{month}");

                        for day in days {
                            let date = Utc
                                .with_ymd_and_hms(year.try_into().unwrap(), month, day, 0, 0, 0)
                                .unwrap();
                            let day_bytes = migrator
                                .migrate_day(&root_path, &channel_id, date, &mut batch)
                                .await
                                .with_context(|| {
                                    format!("Could not migrate channel {channel_id} date {date}")
                                })?;

                            total_read_bytes.fetch_add(day_bytes as u64, Ordering::SeqCst);
                            let processed_bytes = total_read_bytes.load(Ordering::SeqCst);

                            let old_percentage = migrated_percentage.load(Ordering::SeqCst);
                            let new_percentage =
                                (processed_bytes as f64 / total_bytes as f64 * 100.0) as u64;

                            if new_percentage - old_percentage >= 1 {
                                let processed_mb = processed_bytes / 1024 / 1024;
                                info!(
                                    "Progress estimation: {processed_mb}/{total_mb} MiB ({new_percentage}%)",
                                );
                                migrated_percentage.store(new_percentage, Ordering::SeqCst);
                            }
                        }

                        debug!("Flushing messages");
                        if !batch.is_empty() {
                            let rows = batch.len();
                            migrator
                                .db
                                .insert_messages(&batch)
                                .context("Could not flush messages")?;
                            info!("DB: {} entries have been inserted", rows);
                        }

                        drop(permit);
                        Result::<_, anyhow::Error>::Ok(())
                    });
                    handles.push(handle);
                }
            }
            i += 1;
        }

        for handle in handles {
            handle.await.unwrap()?;
        }

        let elapsed = started_at.elapsed();
        info!("Migration finished in {elapsed:?}");

        if let Some(throughput) =
            (total_read_bytes.load(Ordering::SeqCst) / 1024 / 1024).checked_div(elapsed.as_secs())
        {
            info!("Average migration speed: {throughput} MiB/s");
        }

        Ok(())
    }

    // Returns the number of read bytes
    async fn migrate_day(
        &self,
        root_path: &Path,
        channel_id: &str,
        date: DateTime<Utc>,
        batch: &mut Vec<StructuredMessage<'static>>,
    ) -> anyhow::Result<usize> {
        let day_path = get_day_path(root_path, channel_id, date);

        let compressed_file_path = day_path.join(COMPRESSED_CHANNEL_FILE);
        let uncompressed_file_path = day_path.join(UNCOMPRESSED_CHANNEL_FILE);

        if compressed_file_path.exists() {
            debug!("Reading compressed log {compressed_file_path:?}");
            let file_reader = BufReader::new(File::open(&compressed_file_path)?);
            let gz = BufReader::new(GzDecoder::new(file_reader));

            self.migrate_reader(gz, date, channel_id, batch).await
        } else if uncompressed_file_path.exists() {
            debug!("Reading uncompressed log {uncompressed_file_path:?}");
            let file_reader = BufReader::new(File::open(&uncompressed_file_path)?);

            self.migrate_reader(file_reader, date, channel_id, batch)
                .await
        } else {
            Err(anyhow!("File does not exist"))
        }
    }

    async fn migrate_reader<R: BufRead>(
        &self,
        reader: R,
        datetime: DateTime<Utc>,
        channel_id: &str,
        batch: &mut Vec<StructuredMessage<'static>>,
    ) -> anyhow::Result<usize> {
        let mut read_bytes = 0;

        for (i, line) in reader.lines().enumerate() {
            let line = line.with_context(|| format!("Could not read line {i} from input"))?;
            read_bytes += line.len() + 1; // Add 1 byte for newline symbol
            write_line(channel_id, line, batch, datetime)
                .await
                .with_context(|| format!("Could not write line {i} to the batch"))?;

            if batch.len() >= INSERT_BATCH_SIZE {
                let rows = batch.len();
                self.db.insert_messages(batch)?;
                batch.clear();
                info!("DB: {} entries have been inserted", rows);
            }
        }

        if !batch.is_empty() {
            let rows = batch.len();
            self.db.insert_messages(batch)?;
            batch.clear();
            info!("DB: {} entries have been inserted", rows);
        }

        Ok(read_bytes)
    }
}

async fn write_line(
    channel_id: &str,
    raw: String,
    batch: &mut Vec<StructuredMessage<'static>>,
    datetime: DateTime<Utc>,
) -> anyhow::Result<()> {
    match tmi::IrcMessageRef::parse(&raw) {
        Some(irc_message) => {
            let timestamp = extract_raw_timestamp(&irc_message)
                .unwrap_or_else(|| datetime.timestamp_millis() as u64);
            let user_id = extract_user_id(&irc_message).unwrap_or_else(|| {
                if irc_message.command() == Command::Privmsg {
                    warn!(
                        "Could not extract user id from PRIVMSG, partially malformed message: `{}`",
                        irc_message.raw()
                    );
                }
                ""
            });

            let unstructured = UnstructuredMessage {
                channel_id,
                user_id,
                timestamp,
                raw: irc_message.raw(),
            };
            match StructuredMessage::from_unstructured(&unstructured) {
                Ok(msg) => {
                    batch.push(msg.into_owned());
                }
                Err(err) => {
                    error!("Could not convert message {unstructured:?}: {err}");
                }
            }
        }
        None => {
            warn!("Could not parse message `{raw}`");
        }
    }

    Ok(())
}

fn get_day_path(root_path: &Path, channel_id: &str, date: DateTime<Utc>) -> PathBuf {
    root_path
        .join(channel_id)
        .join(date.year().to_string())
        .join(date.month().to_string())
        .join(date.day().to_string())
}
