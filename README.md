# Rustlog

## Description
Rustlog is a Twitch logging service based on [justlog](https://github.com/gempir/justlog). It provides the same web UI and API, but it utilizes [Clickhouse](https://clickhouse.com) for storage instead of text files. The IRC collector can be configured to retain only JOIN/PART membership events for selected channels, with optional Telegram commands for channel management, user activity lookups, and per-user JOIN/PART alerts.


## Installation

Create a `config.json` file (see [CONFIG.md](./docs/CONFIG.md))

### Docker
```yaml
version: "3.8"
  
services:
  clickhouse:
    image: clickhouse/clickhouse-server:latest
    container_name: clickhouse
    volumes:
      - "./ch-data:/var/lib/clickhouse:rw"
    environment:
      CLICKHOUSE_DB: "rustlog"
      CLICKHOUSE_USER: "user"
      CLICKHOUSE_PASSWORD: "SuperSecretPassword"
    restart: unless-stopped
        
  rustlog:
    image: ghcr.io/boring-nick/rustlog:master
    container_name: rustlog
    ports:
      - 8025:8025 
    volumes:
      - "./config.json:/config.json"
    depends_on: 
      - clickhouse
    restart: unless-stopped
```

### Linux binary from GitHub Actions

The **Linux binary** workflow builds and tests an `x86_64-unknown-linux-gnu` release on Ubuntu 22.04. Successful runs provide a `rustlog-linux-x86_64` artifact under **Actions** (retained for 90 days). When you publish a GitHub Release, the workflow also attaches `rustlog-linux-x86_64.tar.gz` to that release's **Assets**. The archive contains the executable, `config.dist.json`, this README, and the license. To retry or refresh an existing release asset, manually run the workflow and provide its tag in the optional **release_tag** input.

Actions artifact downloads are wrapped in a ZIP; if you download the `.tar.gz` directly from a GitHub Release, skip the `unzip` command below.

```sh
unzip rustlog-linux-x86_64.zip  # Actions artifact wrapper only
tar -xzf rustlog-linux-x86_64.tar.gz
cd rustlog-linux-x86_64
cp config.dist.json config.json
# Edit config.json for your ClickHouse and Twitch settings.
./rustlog
```

This binary targets x86_64 Linux with glibc 2.35 or newer. The workflow also runs on pull requests and can be started manually from **Actions → Linux binary → Run workflow**.

### From source

- Follow the [Contributing](Contributing) excluding the last step
- `cargo build --release`
- The resulting binary will be at `target/release/rustlog`

## Advantages over justlog

- Significantly better storage efficiency (3x+ improvement) thanks to not duplicating log files, more efficient structure and better compression (using ZSTD in Clickhouse)
- Blazing fast log queries with response streaming and a [highly performant IRC parser](https://github.com/jprochazk/twitch-rs)
- Support for ndjson logs responses

## Contributing

Requirements:
- rust
- yarn
- docker with docker-compose (optional, will need to set up Clickhouse manually without it)

Steps:

0. Clone the repository (make sure to include submodules!):
```
git clone --recursive https://github.com/boring-nick/rustlog
```
If you already cloned the repo without `--recursive`, you can initialize submodules with:
```
git submodule update --init --recursive
```

1. Set up the database (Clickhouse):

This repository provides a docker-compose to quickly set up Clickhouse. You can use it with:
```
docker-compose -f docker-compose.dev.yml up -d
```
Alternatively, you can install Clickhouse manually using the [official guide](https://clickhouse.com/docs/en/install).

2. Create a config file

Copy `config.dist.json` to `config.json` and configure your database and twitch credentials. If you installed Clickhouse with Docker, the default database configuration works.

3. Build the frontend:
```
cd web
yarn install
yarn build
cd ..
```
4. Build and run rustlog:
```
cargo run
```

You can now access rustlog at http://localhost:8025.

## Migrating from justlog
See [MIGRATION.md](./docs/MIGRATION.md)
