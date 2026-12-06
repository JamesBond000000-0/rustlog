use crate::{
    app::App,
    bot::BotMessage,
    db::{find_join_part_events, JoinPartEvent},
    ShutdownRx,
};
use anyhow::{anyhow, Context};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use std::{collections::HashSet, time::Duration};
use tokio::{sync::mpsc::Sender, time::sleep};
use tracing::{debug, info, warn};

const LONG_POLL_SECONDS: u64 = 25;
const REQUEST_TIMEOUT_SECONDS: u64 = 35;
const RETRY_INTERVAL_SECONDS: u64 = 5;
const LIST_CHANNEL_LIMIT: usize = 50;
const HELP_MESSAGE: &str = "Rustlog Telegramコマンド:\n/add <channel> [channel ...] — Twitchチャンネルを監視対象に追加\n/remove <channel> [channel ...] — 監視対象から解除\n/channels — 監視対象一覧\n/find <username> — JOIN/PART検出先と時刻（UTC）を表示\n/help — このヘルプを表示";

pub async fn run(app: App, bot_tx: Sender<BotMessage>, mut shutdown_rx: ShutdownRx) {
    let token = app
        .config
        .telegram_bot_token
        .as_deref()
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(ToOwned::to_owned);

    let Some(token) = token else {
        debug!("Telegram integration is disabled (no bot token configured)");
        let _ = shutdown_rx.changed().await;
        return;
    };

    if app.config.telegram_allowed_user_ids.is_empty() {
        warn!("Telegram bot is configured, but telegramAllowedUserIds is empty; all commands will be denied");
    }

    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECONDS))
        .build()
    {
        Ok(client) => client,
        Err(_) => {
            warn!("Could not create Telegram HTTP client");
            let _ = shutdown_rx.changed().await;
            return;
        }
    };

    info!("Telegram bot polling started");
    let mut offset = None;

    loop {
        let updates = tokio::select! {
            changed = shutdown_rx.changed() => {
                let _ = changed;
                debug!("Shutting down Telegram polling task");
                return;
            }
            result = get_updates(&client, &token, offset) => match result {
                Ok(updates) => updates,
                Err(error) => {
                    warn!(error = %error, "Telegram getUpdates failed; retrying shortly");
                    tokio::select! {
                        _ = sleep(Duration::from_secs(RETRY_INTERVAL_SECONDS)) => {},
                        _ = shutdown_rx.changed() => {
                            debug!("Shutting down Telegram polling task");
                            return;
                        }
                    }
                    continue;
                }
            }
        };

        for update in updates {
            offset = Some(update.update_id.saturating_add(1));
            process_update(&client, &token, &app, &bot_tx, update).await;
        }
    }
}

async fn get_updates(
    client: &reqwest::Client,
    token: &str,
    offset: Option<i64>,
) -> anyhow::Result<Vec<TelegramUpdate>> {
    let url = telegram_method_url(token, "getUpdates");
    let mut request = client.get(url).query(&[
        ("timeout", LONG_POLL_SECONDS.to_string()),
        ("allowed_updates", "[\"message\"]".to_owned()),
    ]);
    if let Some(offset) = offset {
        request = request.query(&[("offset", offset.to_string())]);
    }

    let response = request.send().await.map_err(|error| {
        debug!(
            is_timeout = error.is_timeout(),
            is_connect = error.is_connect(),
            "Telegram polling HTTP request failed"
        );
        anyhow!("Telegram polling request failed")
    })?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|_| anyhow!("Could not read Telegram polling response"))?;
    let api_response: TelegramApiResponse<Vec<TelegramUpdate>> =
        serde_json::from_str(&body).context("Invalid Telegram polling response")?;

    if !status.is_success() || !api_response.ok {
        return Err(anyhow!(
            "Telegram getUpdates failed with HTTP status {} (ok={})",
            status.as_u16(),
            api_response.ok
        ));
    }

    api_response
        .result
        .ok_or_else(|| anyhow!("Telegram getUpdates response had no result"))
}

async fn process_update(
    client: &reqwest::Client,
    token: &str,
    app: &App,
    bot_tx: &Sender<BotMessage>,
    update: TelegramUpdate,
) {
    let Some(message) = update.message else {
        return;
    };
    if message.chat.kind != "private" {
        return;
    }
    let Some(text) = message.text.as_deref() else {
        return;
    };
    let Some(command) = parse_command(text) else {
        return;
    };
    let Some(sender) = message.sender else {
        return;
    };

    let response = if app
        .config
        .telegram_allowed_user_ids
        .contains(&sender.id)
    {
        match execute_command(app, bot_tx, &command).await {
            Ok(response) => response,
            Err(_) => {
                warn!(command = %command.name, "Telegram command failed");
                "処理に失敗しました。Rustlogのログを確認してください。".to_owned()
            }
        }
    } else {
        format!(
            "この操作は許可されていません。あなたのTelegram user ID: {}。管理者はこのIDをtelegramAllowedUserIdsに追加してください。",
            sender.id
        )
    };

    if let Err(error) = send_message(client, token, message.chat.id, &response).await {
        warn!(error = %error, "Telegram sendMessage failed");
    }
}

async fn execute_command(
    app: &App,
    bot_tx: &Sender<BotMessage>,
    command: &ParsedCommand,
) -> anyhow::Result<String> {
    match command.name.as_str() {
        "start" | "help" => Ok(HELP_MESSAGE.to_owned()),
        "add" | "join" if command.args.is_empty() => {
            Ok("使い方: /add <チャンネル名> [チャンネル名 ...]".to_owned())
        }
        "add" | "join" => add_channels(app, bot_tx, &command.args).await,
        "remove" | "leave" | "part" if command.args.is_empty() => {
            Ok("使い方: /remove <チャンネル名> [チャンネル名 ...]".to_owned())
        }
        "remove" | "leave" | "part" => {
            remove_channels(app, bot_tx, &command.args).await
        }
        "channels" => list_channels(app).await,
        "find" | "where" | "seen" if command.args.len() != 1 => {
            Ok("使い方: /find <Twitchユーザー名>".to_owned())
        }
        "find" | "where" | "seen" => find_user(app, &command.args).await,
        _ => Ok("不明なコマンドです。/help で使い方を確認してください。".to_owned()),
    }
}

async fn add_channels(
    app: &App,
    bot_tx: &Sender<BotMessage>,
    args: &[String],
) -> anyhow::Result<String> {
    let requested = normalize_login_args(args, "追加するチャンネル名を指定してください")?;
    let users = app.get_users(vec![], requested.clone(), true).await?;
    let ids_by_login = users
        .into_iter()
        .map(|(id, login)| (login.to_ascii_lowercase(), id))
        .collect::<std::collections::HashMap<_, _>>();
    let missing = requested
        .iter()
        .filter(|login| !ids_by_login.contains_key(*login))
        .cloned()
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Ok(format!(
            "Twitchでチャンネルを確認できませんでした。追加されていません: {}",
            format_channel_names(&missing)
        ));
    }

    let monitored = app.config.channels.read().unwrap();
    let channels_to_add = requested
        .into_iter()
        .filter(|login| {
            ids_by_login
                .get(login)
                .is_some_and(|id| !monitored.contains(id))
        })
        .collect::<Vec<_>>();
    drop(monitored);

    if channels_to_add.is_empty() {
        return Ok("指定されたチャンネルはすでに監視対象です。".to_owned());
    }

    bot_tx
        .send(BotMessage::JoinChannels(channels_to_add.clone()))
        .await
        .context("Could not queue channel add request")?;

    Ok(format!(
        "監視対象への追加を受け付けました: {}",
        format_channel_names(&channels_to_add)
    ))
}

async fn remove_channels(
    app: &App,
    bot_tx: &Sender<BotMessage>,
    args: &[String],
) -> anyhow::Result<String> {
    let requested = normalize_login_args(args, "解除するチャンネル名を指定してください")?;
    let users = app.get_users(vec![], requested.clone(), true).await?;
    let ids_by_login = users
        .into_iter()
        .map(|(id, login)| (login.to_ascii_lowercase(), id))
        .collect::<std::collections::HashMap<_, _>>();
    let missing = requested
        .iter()
        .filter(|login| !ids_by_login.contains_key(*login))
        .cloned()
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return Ok(format!(
            "Twitchでチャンネルを確認できませんでした。変更していません: {}",
            format_channel_names(&missing)
        ));
    }

    let monitored = app.config.channels.read().unwrap();
    let channels_to_remove = requested
        .into_iter()
        .filter(|login| {
            ids_by_login
                .get(login)
                .is_some_and(|id| monitored.contains(id))
        })
        .collect::<Vec<_>>();
    drop(monitored);

    if channels_to_remove.is_empty() {
        return Ok("指定されたチャンネルは監視対象にありません。".to_owned());
    }

    bot_tx
        .send(BotMessage::PartChannels(channels_to_remove.clone()))
        .await
        .context("Could not queue channel remove request")?;

    Ok(format!(
        "監視解除を受け付けました: {}",
        format_channel_names(&channels_to_remove)
    ))
}

async fn list_channels(app: &App) -> anyhow::Result<String> {
    let channel_ids = app
        .config
        .channels
        .read()
        .unwrap()
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    if channel_ids.is_empty() {
        return Ok("監視対象チャンネルはありません。".to_owned());
    }

    let users = app.get_users(channel_ids.clone(), vec![], false).await?;
    let mut names = channel_ids
        .iter()
        .filter_map(|id| users.get(id).cloned())
        .collect::<Vec<_>>();
    names.sort_unstable();

    let truncated = names.len() > LIST_CHANNEL_LIMIT;
    names.truncate(LIST_CHANNEL_LIMIT);
    let mut response = format!("監視対象チャンネル ({}):", channel_ids.len());
    for name in names {
        response.push_str(&format!("\n#{name}"));
    }
    if truncated {
        response.push_str("\n... (先頭50件のみ表示)");
    }
    Ok(response)
}

async fn find_user(app: &App, args: &[String]) -> anyhow::Result<String> {
    let requested = normalize_login_args(args, "検索するTwitchユーザー名を指定してください")?;
    if requested.len() != 1 {
        return Ok("/find にはユーザー名を1つだけ指定してください。".to_owned());
    }
    let user_login = &requested[0];

    match app.get_user_id_by_name(user_login).await {
        Ok(user_id) if app.config.opt_out.contains_key(&user_id) => {
            return Ok("このユーザーはログ記録をオプトアウトしています。".to_owned());
        }
        Ok(_) | Err(crate::error::Error::NotFound) => {}
        Err(err) => return Err(err.into()),
    }

    let channel_ids = app
        .config
        .channels
        .read()
        .unwrap()
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    if channel_ids.is_empty() {
        return Ok("監視対象チャンネルがありません。".to_owned());
    }

    let events = find_join_part_events(&app.db, user_login, &channel_ids).await?;
    if events.is_empty() {
        return Ok(format!(
            "{user_login} は現在の監視対象にJOIN/PART記録がありません。"
        ));
    }

    Ok(format_join_part_events(user_login, &events))
}

fn format_join_part_events(user_login: &str, events: &[JoinPartEvent]) -> String {
    let mut response = format!("{user_login} のJOIN/PART記録（最新{}件、UTC）:", events.len());
    for event in events {
        let event_name = match event.message_type {
            crate::db::schema::MessageType::Join => "JOIN",
            crate::db::schema::MessageType::Part => "PART",
            _ => continue,
        };
        let timestamp = DateTime::<Utc>::from_timestamp_millis(event.timestamp_ms)
            .map(|timestamp| timestamp.format("%Y-%m-%d %H:%M:%S UTC").to_string())
            .unwrap_or_else(|| "時刻不明".to_owned());
        response.push_str(&format!("\n#{} {event_name} — {timestamp}", event.channel_login));
    }
    response
}

fn normalize_login_args(args: &[String], empty_message: &str) -> anyhow::Result<Vec<String>> {
    if args.is_empty() {
        return Err(anyhow!("{}", empty_message));
    }

    let mut seen = HashSet::new();
    let mut logins = Vec::with_capacity(args.len());
    for arg in args {
        let login = normalize_twitch_login(arg)
            .ok_or_else(|| anyhow!("無効なTwitchチャンネル名またはユーザー名です: {arg}"))?;
        if seen.insert(login.clone()) {
            logins.push(login);
        }
    }
    Ok(logins)
}

fn normalize_twitch_login(value: &str) -> Option<String> {
    let login = value
        .trim()
        .trim_start_matches(|character| character == '#' || character == '@')
        .to_ascii_lowercase();
    if (1..=25).contains(&login.len())
        && login
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        Some(login)
    } else {
        None
    }
}

fn format_channel_names(names: &[String]) -> String {
    names
        .iter()
        .map(|name| format!("#{name}"))
        .collect::<Vec<_>>()
        .join(", ")
}

async fn send_message(
    client: &reqwest::Client,
    token: &str,
    chat_id: i64,
    text: &str,
) -> anyhow::Result<()> {
    let url = telegram_method_url(token, "sendMessage");
    let payload = serde_json::json!({
        "chat_id": chat_id,
        "text": text,
        "disable_web_page_preview": true
    });
    let body = serde_json::to_vec(&payload)?;
    let response = client
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .map_err(|_| anyhow!("Telegram sendMessage request failed"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|_| anyhow!("Could not read Telegram sendMessage response"))?;
    let api_response: TelegramApiResponse<serde_json::Value> =
        serde_json::from_str(&body).context("Invalid Telegram sendMessage response")?;

    if !status.is_success() || !api_response.ok {
        return Err(anyhow!(
            "Telegram sendMessage failed with HTTP status {} (ok={})",
            status.as_u16(),
            api_response.ok
        ));
    }
    Ok(())
}

fn telegram_method_url(token: &str, method: &str) -> String {
    format!("https://api.telegram.org/bot{token}/{method}")
}

#[derive(Debug)]
struct ParsedCommand {
    name: String,
    args: Vec<String>,
}

fn parse_command(text: &str) -> Option<ParsedCommand> {
    let mut parts = text.split_whitespace();
    let command = parts.next()?.strip_prefix('/')?;
    let name = command.split('@').next()?.to_ascii_lowercase();
    if name.is_empty() {
        return None;
    }

    Some(ParsedCommand {
        name,
        args: parts.map(ToOwned::to_owned).collect(),
    })
}

#[derive(Deserialize)]
struct TelegramApiResponse<T> {
    ok: bool,
    #[serde(default)]
    result: Option<T>,
}

#[derive(Deserialize)]
struct TelegramUpdate {
    update_id: i64,
    #[serde(default)]
    message: Option<TelegramMessage>,
}

#[derive(Deserialize)]
struct TelegramMessage {
    #[serde(rename = "from", default)]
    sender: Option<TelegramUser>,
    chat: TelegramChat,
    #[serde(default)]
    text: Option<String>,
}

#[derive(Deserialize)]
struct TelegramUser {
    id: i64,
}

#[derive(Deserialize)]
struct TelegramChat {
    id: i64,
    #[serde(rename = "type")]
    kind: String,
}

#[cfg(test)]
mod tests {
    use super::{format_join_part_events, normalize_twitch_login, parse_command};
    use crate::db::{schema::MessageType, JoinPartEvent};

    #[test]
    fn parses_telegram_commands_with_bot_mentions() {
        let command = parse_command("/add@myrustlogbot #SomeChannel other_channel").unwrap();
        assert_eq!(command.name, "add");
        assert_eq!(
            command.args,
            vec!["#SomeChannel".to_owned(), "other_channel".to_owned()]
        );
    }

    #[test]
    fn normalizes_twitch_logins() {
        assert_eq!(normalize_twitch_login("#SomeChannel").as_deref(), Some("somechannel"));
        assert_eq!(normalize_twitch_login("@Some_User").as_deref(), Some("some_user"));
        assert_eq!(normalize_twitch_login("not a login"), None);
        assert_eq!(normalize_twitch_login("name-with-dash"), None);
    }

    #[test]
    fn formats_channel_and_utc_detection_time() {
        let events = [JoinPartEvent {
            channel_login: "rustlog".to_owned(),
            timestamp_ms: 1_700_000_000_000,
            message_type: MessageType::Join,
        }];
        let result = format_join_part_events("alice", &events);

        assert!(result.contains("#rustlog JOIN"));
        assert!(result.contains("2023-11-14 22:13:20 UTC"));
    }
}
