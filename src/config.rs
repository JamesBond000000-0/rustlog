use anyhow::Context;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::fs;
use std::{
    collections::{HashMap, HashSet},
    sync::RwLock,
};
use tracing::info;

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Config {
    /// Legacy ClickHouse settings. They are still accepted so existing
    /// config files keep loading, but they are ignored since the
    /// SQLite backend replaced ClickHouse.
    #[serde(default)]
    pub clickhouse_url: String,
    #[serde(default)]
    pub clickhouse_db: String,
    #[serde(default)]
    pub clickhouse_username: Option<String>,
    #[serde(default)]
    pub clickhouse_password: Option<String>,
    #[serde(default = "default_sqlite_path")]
    pub sqlite_path: String,
    #[serde(default = "clickhouse_flush_interval", alias = "flushInterval")]
    pub clickhouse_flush_interval: u64,
    #[serde(default = "default_listen_address")]
    pub listen_address: String,
    pub channels: RwLock<HashSet<String>>,
    #[serde(rename = "clientID")]
    pub client_id: String,
    pub client_secret: String,
    pub admins: Vec<String>,
    #[serde(default)]
    pub opt_out: DashMap<String, bool>,
    #[serde(rename = "adminAPIKey")]
    pub admin_api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub telegram_bot_token: Option<String>,
    #[serde(default)]
    pub telegram_allowed_user_ids: Vec<i64>,
    #[serde(default)]
    pub telegram_alerts: RwLock<HashMap<i64, HashSet<String>>>,
    #[serde(skip)]
    config_path: Option<std::path::PathBuf>,
}

impl Config {
    pub fn load(config_path: &std::path::Path) -> anyhow::Result<Self> {
        let contents = fs::read_to_string(config_path)
            .with_context(|| format!("Failed to load config from {}", config_path.display()))?;
        let mut s: Self = serde_json::from_str(&contents).context("Config deserializtion error")?;
        s.config_path = Some(config_path.to_owned());
        Ok(s)
    }

    pub fn save(&self) -> anyhow::Result<()> {
        info!("Updating config");
        let json = serde_json::to_string_pretty(self)?;
        fs::write(self.config_path.as_ref().expect("config path should always be available"), json)?;

        Ok(())
    }
}

fn default_listen_address() -> String {
    String::from("0.0.0.0:8025")
}

fn clickhouse_flush_interval() -> u64 {
    10
}

fn default_sqlite_path() -> String {
    String::from("rustlog.db")
}
