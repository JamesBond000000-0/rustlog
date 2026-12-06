use crate::{
    app::App,
    db::schema::{StructuredMessage, UnstructuredMessage},
    logs::extract::{extract_raw_timestamp, extract_user_id, MessageWithTags},
    telegram::AlertNotification,
    ShutdownRx,
};
use anyhow::{anyhow, Context};
use chrono::{DateTime, Utc};
use lazy_static::lazy_static;
use prometheus::{register_int_counter_vec, IntCounterVec};
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::{
    sync::mpsc::{Receiver, Sender},
    time::sleep,
};
use tracing::{debug, error, info, log::warn, trace};
use twitch_irc::{
    login::LoginCredentials,
    message::{AsRawIRC, IRCMessage, ServerMessage},
    ClientConfig, SecureTCPTransport, TwitchIRCClient,
};

const CHANNEL_REJOIN_INTERVAL_SECONDS: u64 = 3600;
const CHANENLS_REFETCH_RETRY_INTERVAL_SECONDS: u64 = 5;
const ALERT_USER_REFRESH_INTERVAL_SECONDS: u64 = 300;

type TwitchClient<C> = TwitchIRCClient<SecureTCPTransport, C>;

#[derive(Debug)]
pub enum BotMessage {
    JoinChannelIds(Vec<String>),
    PartChannelIds(Vec<String>),
}

lazy_static! {
    static ref MESSAGES_RECEIVED_COUNTERS: IntCounterVec = register_int_counter_vec!(
        "rustlog_messages_received",
        "How many JOIN/PART events were written",
        &["channel_id"]
    )
    .unwrap();
}

const COMMAND_PREFIX: &str = "!rustlog ";

pub async fn run<C: LoginCredentials>(
    login_credentials: C,
    app: App,
    writer_tx: Sender<StructuredMessage<'static>>,
    shutdown_rx: ShutdownRx,
    command_rx: Receiver<BotMessage>,
    alert_tx: Sender<AlertNotification>,
) {
    let bot = Bot::new(app, writer_tx, alert_tx);
    bot.run(login_credentials, shutdown_rx, command_rx).await;
}

#[derive(Clone)]
struct Bot {
    app: App,
    writer_tx: Sender<StructuredMessage<'static>>,
    alert_tx: Sender<AlertNotification>,
}

impl Bot {
    pub fn new(
        app: App,
        writer_tx: Sender<StructuredMessage<'static>>,
        alert_tx: Sender<AlertNotification>,
    ) -> Bot {
        Self {
            app,
            writer_tx,
            alert_tx,
        }
    }

    pub async fn run<C: LoginCredentials>(
        self,
        login_credentials: C,
        mut shutdown_rx: ShutdownRx,
        mut command_rx: Receiver<BotMessage>,
    ) {
        let client_config = ClientConfig::new_simple(login_credentials);
        let (mut receiver, client) = TwitchIRCClient::<SecureTCPTransport, C>::new(client_config);

        // Twitch membership JOIN/PART lines often omit user IDs. Refresh alert target
        // IDs into the login cache so renamed targets continue matching by their current login.
        let refresh_app = self.app.clone();
        let mut refresh_shutdown_rx = shutdown_rx.clone();
        tokio::spawn(async move {
            loop {
                let target_user_ids = refresh_app
                    .config
                    .telegram_alerts
                    .read()
                    .unwrap()
                    .values()
                    .flat_map(|user_ids| user_ids.iter().cloned())
                    .collect::<HashSet<_>>();

                if !target_user_ids.is_empty()
                    && refresh_app
                        .config
                        .telegram_bot_token
                        .as_deref()
                        .is_some_and(|token| !token.trim().is_empty())
                {
                    if let Err(err) = refresh_app
                        .get_users(target_user_ids.into_iter().collect(), vec![], true)
                        .await
                    {
                        warn!("Could not refresh alert target users: {err}");
                    }
                }

                tokio::select! {
                    _ = sleep(Duration::from_secs(ALERT_USER_REFRESH_INTERVAL_SECONDS)) => {},
                    _ = refresh_shutdown_rx.changed() => {
                        debug!("Stopping alert target refresh task");
                        break;
                    }
                }
            }
        });

        let app = self.app.clone();
        let join_client = client.clone();
        tokio::spawn(async move {
            loop {
                let channel_ids = app.config.channels.read().unwrap().clone();

                let interval = match app
                    .get_users(Vec::from_iter(channel_ids), vec![], true)
                    .await
                {
                    Ok(users) => {
                        info!("Joining {} channels", users.len());
                        for channel_login in users.into_values() {
                            debug!("Logging channel {channel_login}");
                            join_client
                                .join(channel_login)
                                .expect("Failed to join channel");
                        }
                        CHANNEL_REJOIN_INTERVAL_SECONDS
                    }
                    Err(err) => {
                        error!("Could not fetch users list: {err}");
                        CHANENLS_REFETCH_RETRY_INTERVAL_SECONDS
                    }
                };
                sleep(Duration::from_secs(interval)).await;
            }
        });

        let bot = self.clone();
        let msg_client = client.clone();
        tokio::spawn(async move {
            while let Some(msg) = command_rx.recv().await {
                match msg {
                    BotMessage::JoinChannelIds(channel_ids) => {
                        if let Err(err) = bot
                            .update_channel_ids(&msg_client, &channel_ids, ChannelAction::Join)
                            .await
                        {
                            error!("Could not join channels: {err}");
                        }
                    }
                    BotMessage::PartChannelIds(channel_ids) => {
                        if let Err(err) = bot
                            .update_channel_ids(&msg_client, &channel_ids, ChannelAction::Part)
                            .await
                        {
                            error!("Could not part channels: {err}");
                        }
                    }
                }
            }
        });

        loop {
            tokio::select! {
                Some(msg) = receiver.recv() => {
                    if let Err(e) = self.handle_message(msg, &client).await {
                        error!("Could not handle message: {e}");
                    }
                }
                _ = shutdown_rx.changed() => {
                    debug!("Shutting down bot task");
                    break;
                }
            }
        }
    }

    async fn handle_message<C: LoginCredentials>(
        &self,
        msg: ServerMessage,
        client: &TwitchClient<C>,
    ) -> anyhow::Result<()> {
        if let ServerMessage::Privmsg(privmsg) = &msg {
            trace!("Processing message {}", privmsg.message_text);
            if let Some(cmd) = privmsg.message_text.strip_prefix(COMMAND_PREFIX) {
                if let Err(err) = self
                    .handle_command(cmd, client, &privmsg.sender.id, &privmsg.sender.login)
                    .await
                {
                    warn!("Could not handle command {cmd}: {err:#}");
                }
            }
        }

        self.write_message(msg).await?;

        Ok(())
    }

    fn check_admin(&self, user_login: &str) -> anyhow::Result<()> {
        if self
            .app
            .config
            .admins
            .iter()
            .any(|login| login == user_login)
        {
            Ok(())
        } else {
            Err(anyhow!("User {user_login} is not an admin"))
        }
    }

    async fn write_message(&self, msg: ServerMessage) -> anyhow::Result<()> {
        let irc_message = IRCMessage::from(msg);
        let raw_irc = irc_message.as_raw_irc();
        let Some(parsed) = tmi::IrcMessageRef::parse(&raw_irc) else {
            return Ok(());
        };

        // The membership capability can deliver other IRC commands too. Persist only
        // user JOIN/PART events, never chat messages or room-state updates.
        if !matches!(parsed.command(), tmi::Command::Join | tmi::Command::Part) {
            return Ok(());
        }

        let Some(channel_login) = parsed.channel() else {
            return Ok(());
        };
        let channel_login = channel_login
            .trim_start_matches('#')
            .to_ascii_lowercase();
        if channel_login.is_empty() {
            return Ok(());
        }

        // Twitch membership JOIN/PART lines usually do not carry room-id tags, so
        // resolve their channel login through the existing Helix user cache.
        let channel_id = match parsed.get_tag(tmi::Tag::RoomId) {
            Some(channel_id) => channel_id.to_owned(),
            None => match self.app.get_user_id_by_name(&channel_login).await {
                Ok(channel_id) => channel_id,
                Err(crate::error::Error::NotFound) => return Ok(()),
                Err(err) => return Err(err.into()),
            },
        };

        // Guard at ingestion time as well as joining only configured channels. This
        // prevents unrelated membership messages from entering the database.
        if !self
            .app
            .config
            .channels
            .read()
            .unwrap()
            .contains(&channel_id)
        {
            return Ok(());
        }

        let event_name = match parsed.command() {
            tmi::Command::Join => "JOIN",
            tmi::Command::Part => "PART",
            _ => unreachable!("Only JOIN/PART commands are accepted above"),
        };
        let user_login = parsed
            .prefix()
            .and_then(|prefix| prefix.nick)
            .unwrap_or_default()
            .to_ascii_lowercase();
        let user_id = extract_user_id(&parsed)
            .map(ToOwned::to_owned)
            .or_else(|| {
                if user_login.is_empty() {
                    None
                } else {
                    self.app.users.get_id(&user_login).flatten()
                }
            })
            .unwrap_or_default();

        if self
            .app
            .check_opted_out(
                &channel_id,
                (!user_id.is_empty()).then_some(user_id.as_str()),
            )
            .is_err()
        {
            return Ok(());
        }

        MESSAGES_RECEIVED_COUNTERS
            .with_label_values(&[channel_id.as_str()])
            .inc();

        let timestamp = extract_raw_timestamp(&parsed)
            .unwrap_or_else(|| Utc::now().timestamp_millis().try_into().unwrap());
        let unstructured = UnstructuredMessage {
            channel_id: &channel_id,
            user_id: &user_id,
            timestamp,
            raw: &raw_irc,
        };
        let logged = match StructuredMessage::from_unstructured(&unstructured) {
            Ok(msg) => {
                self.writer_tx.send(msg.into_owned()).await?;
                true
            }
            Err(err) => {
                error!("Could not convert JOIN/PART event {unstructured:?} to be logged: {err}");
                false
            }
        };

        if logged && !user_id.is_empty() && !user_login.is_empty() {
            self.notify_alert_subscribers(
                &user_id,
                &user_login,
                &channel_login,
                event_name,
                timestamp,
            )
            .await;
        }

        Ok(())
    }

    async fn notify_alert_subscribers(
        &self,
        user_id: &str,
        user_login: &str,
        channel_login: &str,
        event_name: &str,
        timestamp: u64,
    ) {
        let telegram_enabled = self
            .app
            .config
            .telegram_bot_token
            .as_deref()
            .is_some_and(|token| !token.trim().is_empty());
        if !telegram_enabled {
            return;
        }

        let recipients = {
            let subscriptions = self.app.config.telegram_alerts.read().unwrap();
            subscriptions
                .iter()
                .filter_map(|(telegram_user_id, target_user_ids)| {
                    (self
                        .app
                        .config
                        .telegram_allowed_user_ids
                        .contains(telegram_user_id)
                        && target_user_ids.contains(user_id))
                    .then_some(*telegram_user_id)
                })
                .collect::<Vec<_>>()
        };
        if recipients.is_empty() {
            return;
        }

        let text = format_alert_message(user_login, channel_login, event_name, timestamp);
        for telegram_user_id in recipients {
            let notification = AlertNotification {
                telegram_user_id,
                text: text.clone(),
            };
            if self.alert_tx.try_send(notification).is_err() {
                warn!("Could not queue Telegram alert (queue full or notifier unavailable)");
            }
        }
    }

    async fn handle_command<C: LoginCredentials>(
        &self,
        cmd: &str,
        client: &TwitchClient<C>,
        sender_id: &str,
        sender_login: &str,
    ) -> anyhow::Result<()> {
        debug!("Processing command {cmd}");
        let mut split = cmd.split_whitespace();
        if let Some(action) = split.next() {
            let args: Vec<&str> = split.collect();

            match action {
                "join" => {
                    self.check_admin(sender_login)?;
                    self.update_channels(client, &args, ChannelAction::Join)
                        .await?
                }
                "leave" | "part" => {
                    self.check_admin(sender_login)?;
                    self.update_channels(client, &args, ChannelAction::Part)
                        .await?
                }
                "optout" => {
                    self.optout_user(&args, sender_login, sender_id).await?;
                }
                _ => (),
            }
        }

        Ok(())
    }

    async fn optout_user(
        &self,
        args: &[&str],
        sender_login: &str,
        sender_id: &str,
    ) -> anyhow::Result<()> {
        let arg = args.first().context("No optout code provided")?;
        if self.app.optout_codes.remove(*arg).is_some() {
            self.app.optout_user(sender_id).await?;

            Ok(())
        } else if self.check_admin(sender_login).is_ok() {
            let user_id = self.app.get_user_id_by_name(arg).await?;

            self.app.optout_user(&user_id).await?;

            Ok(())
        } else {
            Err(anyhow!("Invalid optout code"))
        }
    }

    async fn update_channels<C: LoginCredentials>(
        &self,
        client: &TwitchClient<C>,
        channels: &[&str],
        action: ChannelAction,
    ) -> anyhow::Result<()> {
        if channels.is_empty() {
            return Err(anyhow!("no channels specified"));
        }

        let resolved_channels = self
            .app
            .get_users(
                vec![],
                channels.iter().map(ToString::to_string).collect(),
                false,
            )
            .await?;

        self.update_resolved_channels(client, resolved_channels, action)
            .await
    }

    async fn update_channel_ids<C: LoginCredentials>(
        &self,
        client: &TwitchClient<C>,
        channel_ids: &[String],
        action: ChannelAction,
    ) -> anyhow::Result<()> {
        if channel_ids.is_empty() {
            return Err(anyhow!("no channel ids specified"));
        }

        // Resolve IDs back to their current Twitch logins only for IRC JOIN/PART.
        // The stable IDs, not those mutable logins, are what we persist in config.
        let resolved_channels = self
            .app
            .get_users(channel_ids.to_vec(), vec![], true)
            .await?;
        let requested_ids = channel_ids.iter().cloned().collect::<HashSet<_>>();
        let missing_ids = requested_ids
            .iter()
            .filter(|channel_id| !resolved_channels.contains_key(*channel_id))
            .cloned()
            .collect::<Vec<_>>();
        if !missing_ids.is_empty() {
            return Err(anyhow!("Could not resolve channel IDs: {missing_ids:?}"));
        }

        self.update_resolved_channels(client, resolved_channels, action)
            .await
    }

    async fn update_resolved_channels<C: LoginCredentials>(
        &self,
        client: &TwitchClient<C>,
        channels: HashMap<String, String>,
        action: ChannelAction,
    ) -> anyhow::Result<()> {
        {
            let mut config_channels = self.app.config.channels.write().unwrap();

            for (channel_id, channel_name) in channels {
                match action {
                    ChannelAction::Join => {
                        if !config_channels.contains(&channel_id) {
                            info!("Joining channel {channel_name}");
                            client.join(channel_name)?;
                            config_channels.insert(channel_id);
                        }
                    }
                    ChannelAction::Part => {
                        if config_channels.remove(&channel_id) {
                            info!("Parting channel {channel_name}");
                            client.part(channel_name);
                        }
                    }
                }
            }
        }

        self.app.config.save()?;
        Ok(())
    }
}

enum ChannelAction {
    Join,
    Part,
}

fn format_alert_message(
    user_login: &str,
    channel_login: &str,
    event_name: &str,
    timestamp: u64,
) -> String {
    let timestamp = i64::try_from(timestamp)
        .ok()
        .and_then(DateTime::<Utc>::from_timestamp_millis)
        .map(|timestamp| timestamp.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| "時刻不明".to_owned());

    format!(
        "🔔 Alert: @{user_login} が監視対象チャンネル #{channel_login} で {event_name} を検知しました（{timestamp}）"
    )
}

#[cfg(test)]
mod tests {
    use super::format_alert_message;

    #[test]
    fn formats_alert_with_channel_event_and_utc_timestamp() {
        assert_eq!(
            format_alert_message("alice", "rustlog", "JOIN", 1_700_000_000_000),
            "🔔 Alert: @alice が監視対象チャンネル #rustlog で JOIN を検知しました（2023-11-14 22:13:20 UTC）"
        );
    }
}
