# Configuration

Configuration is stored in a `config.json` file.

Available options:
- `sqlitePath` (string): Path of the SQLite database file. Defaults to `rustlog.db`. The database is created automatically on first start (WAL mode, `synchronous=NORMAL`).
- `clickhouseFlushInterval` (number, alias `flushInterval`): Interval (in seconds) of how often messages should be flushed to the database. A lower value means that logs are available sooner at the expense of higher database load. Defaults to 10.
- Legacy `clickhouseUrl` / `clickhouseDb` / `clickhouseUsername` / `clickhousePassword` values are still accepted so old config files keep loading, but they are ignored: storage is SQLite now and no ClickHouse server is needed.
- `listenAddress` (string): Listening address for the web server. Defaults to `0.0.0.0:8025`.
- `channels` (array of strings): List of channel ids to be logged.
- `clientId` (string): Twitch client id.
- `clientSecret` (string): Twitch client secret.
- `admins` (array of strings): List of usernames who are allowed to use administration commands.
- `optOut` (object of strings: booleans): List of user ids who opted out from being logged.
- `adminAPIKey` (string): API key for admin requests.
- `telegramBotToken` (string or `null`, optional): Telegram Bot API token. When omitted or `null`, Telegram integration is disabled.
- `telegramAllowedUserIds` (array of integers): Telegram **user IDs** allowed to manage channels, query JOIN/PART logs, and manage personal alerts. An empty list denies all commands. Use the sender's `from.id`, not the chat ID.
- `telegramAlerts` (object, optional): Alert subscriptions maintained automatically by Telegram commands. Keys are Telegram user IDs and values are Twitch user ID lists; normally you should not edit this field manually.

## JOIN/PART capture

Rustlog subscribes to Twitch's membership capability and stores only `JOIN` and `PART` events from the channel IDs in `channels`. Other IRC messages are ignored. Channel names added through Telegram are resolved to Twitch channel IDs and saved in the config; the bot passes those IDs to its worker and resolves the current login only when it needs to IRC `JOIN` or `PART`. On startup and periodic rejoin, it looks up the current login by the saved ID, so a channel login rename does not lose the monitored channel.

When Telegram is enabled, use these commands in a private chat with your bot:

- `/add <channel> [channel ...]` — add one or more Twitch channels to the monitored list.
- `/remove <channel> [channel ...]` — stop monitoring channels.
- `/channels` — list monitored channels.
- `/find <username>` — show the latest JOIN/PART records for that username across monitored channels, with UTC timestamps.
- `/alert <username>` — subscribe yourself to Telegram alerts when that Twitch user JOINs or PARTs a monitored channel.
- `/unalert <username>` — remove one of your alert subscriptions.
- `/alerts` — list your alert subscriptions.
- `/help` — show help.

Alerts are delivered by private Telegram message only to the authorized user who subscribed. Only new JOIN/PART events are sent; registering an alert does not replay old records. The target is saved by Twitch user ID, so the subscription follows username changes; the current login cache is refreshed about every five minutes. Alert subscriptions are saved automatically in `telegramAlerts`.

For example:
```json
{
  "telegramBotToken": "123456789:replace-with-your-bot-token",
  "telegramAllowedUserIds": [123456789]
}
```

Keep the bot token secret. Commands are processed only in private chats and are ignored unless the Telegram sender's numeric user ID is in `telegramAllowedUserIds`. The lookup searches usernames as they appeared in Twitch IRC; it does not merge records across username changes. Existing rows are not deleted or rewritten, but log-reading APIs now filter to JOIN/PART events; only new JOIN/PART events are ingested.

Example config:
```json
{
  "sqlitePath": "rustlog.db",
  "listenAddress": "0.0.0.0:8025",
  "channels": ["12345"],
  "clientID": "id",
  "clientSecret": "secret",
  "admins": [],
  "optOut": {},
  "adminAPIKey": "verysecurekey",
  "telegramBotToken": null,
  "telegramAllowedUserIds": [],
  "telegramAlerts": {}
}
```
