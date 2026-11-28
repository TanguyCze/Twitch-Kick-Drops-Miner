# Twitch & Kick Drops Miner

A unified, headless Linux bot that combines the features of **[DevilXD/TwitchDropsMiner](https://github.com/DevilXD/TwitchDropsMiner)** and **[HyperBeats/KickDropsMiner](https://github.com/HyperBeats/KickDropsMiner)** into a single lightweight application with a real-time Web Dashboard.

Designed for 24/7 headless operation on **Pterodactyl**, Linux servers, VPS, Raspberry Pi, or Docker—**no desktop GUI, X11, or headless browser required**.

---

## Key Features

- **Dual-Platform Simultaneous Mining**: Mines both **Twitch** and **Kick** drops concurrently in a single headless process with atomic crash-safe JSON persistence (`data/config.json`, `data/credentials.json`, `data/claims.json`).
- **Stream-less Bandwidth-Saving Simulation**:
  - **Twitch**: Full campaign discovery (`Inventory` + `twitch-drops-api.sunkwi.com` catalog with disk cache fallback) + OAuth2 SmartBox Device login + inline GraphQL fallbacks + PubSub WebSockets + HLS segment `HEAD` requests and `SendEvents` Spade telemetry (zero video bandwidth).
  - **Kick**: `curl_cffi` TLS/HTTP2 Chrome impersonation (bypassing Cloudflare WAF headlessly) + Kick Viewer WebSocket (`wss://websockets.kick.com/viewer/v1/connect`) sending `channel_handshake`, `ping`, and `tracking.user.watch.livestream` events.
- **Auto-Claim & Rich Alerts**:
  - Automatically claims time-based drops on both Twitch and Kick as soon as they reach 100% or become claimable, plus optional Twitch Channel Points bonus chest claiming.
  - Supports **Discord Webhook** notifications for claimed drops, full campaign completions, and 24/7 session expiration alerts, plus optional desktop browser notifications.
- **Smart Priority Queues, Watchdogs & Manual Channel Queue**:
  - **Per-Platform Game Priority Lists**: Reorder games on the Web UI with per-platform **Strict Priority Only** toggles (`kick_priority_only` enabled by default so Kick never mines unlisted games), **Excluded Games** list, **Badge/Emote** toggle, and optional **Skip Unlinked Accounts** filter.
  - **Unfinishable & Sequential Drop Intelligence**: Automatically skips drops that cannot finish before campaign expiry and unlocks sequential precondition chains in order.
  - **Stall Watchdog & Auto-Switch**: Automatically switches away from offline channels, wrong categories, or stalled streams (0 progress for 7–8m -> 30m cooldown), while allowing temporary manual **📌 Channel Pinning**.
  - **Manual Channel Queue (Kick & Twitch)**: Queue specific streamer URLs with reorder controls and automatic alternate-channel failover.
- **Real-Time Web Dashboard (Port `8920` default) & Security**:
  - Live WebSocket telemetry (heartbeat age, completion ETA clock, session watch time, server uptime, live browser tab title), campaign search/sorting, CSV claim export, searchable logs, JSON config backup/restore, `/api/health` endpoint, and optional **`WEB_PASSWORD`** dashboard protection.

---

## Hosting on Pterodactyl (Recommended)

This repository includes a ready-to-import Pterodactyl Egg: **[`egg-twitch-kick-drops-miner.json`](./egg-twitch-kick-drops-miner.json)**.

1. Download **`egg-twitch-kick-drops-miner.json`**.
2. In your **Pterodactyl Admin Panel**, go to **Nests** -> select a Nest -> click **Import Egg**, and upload `egg-twitch-kick-drops-miner.json`.
3. Create a new Server using the **Twitch & Kick Drops Miner** egg:
   - **Primary Allocation Port**: `8920` (the bot automatically binds to `{{SERVER_PORT}}` / `8920`).
   - **Memory**: `256 MB` – `512 MB` RAM is plenty.
   - **Disk**: `1024 MB`+.
   - **Optional Security (`WEB_PASSWORD`)**: Set the `WEB_PASSWORD` startup variable in Pterodactyl to password-protect the Web UI & API behind a `/login` screen.
4. Start the server and open **`http://<your-node-ip>:8920`** in your browser!

---

## Other Linux Deployment Options

### Option 2: Native Linux Installation (with optional `systemd` service)

```bash
chmod +x install_linux.sh
./install_linux.sh
```

To run manually:
```bash
./run.sh --host 0.0.0.0 --port 8920
```

Then open **`http://<your-linux-ip>:8920`** in your browser.

---

### Option 3: Docker Compose

```bash
docker compose up -d --build
```

Data, credentials, and settings are persisted in `./data`. Open **`http://<your-linux-ip>:8920`** in your browser.

---

## Authenticating Your Accounts

All authentication is done directly from the **Web Dashboard**:

### 1. Twitch Login (OAuth2 Device Code)
1. Click **Login with Code** in the **Twitch Miner** card.
2. A verification code (e.g., `ABCD-EFGH`) and link to `https://www.twitch.tv/activate` will appear.
3. Authorize on any device—the bot automatically detects authorization and starts mining.

### 2. Kick Login (QR Code, 1-Click PC Linker, or Token)
Click **Accounts** -> **Generate Kick QR / PC Link Code** (or **Manage Kick Auth**):
- **QR Code (Kick Mobile App)**: Scan the QR code shown in the dashboard with the Kick Mobile App.
- **1-Click PC Browser Linker**: Drag the **⚡ Link Kick to Miner** bookmarklet to your Bookmarks Bar (or click **Copy PC Console Command** -> paste in `F12` Console while on `kick.com`).
- **Session Token / `cookies.json` Import**: Paste your `session_token` or Cookie-Editor JSON directly in the Accounts modal.

---

## Project Structure

- `egg-twitch-kick-drops-miner.json` — Pterodactyl Panel Egg (`PTDL_v2`)
- `main.py` — Application entrypoint & CLI arguments (defaults to port `8920` or `SERVER_PORT`)
- `core/models.py` — Unified data models for campaigns, drops, channels, and state
- `core/config.py` — Persistent JSON configuration, credentials, and claims store
- `core/events.py` — EventBus for WebSocket live broadcasting and Discord notifications
- `core/twitch_miner.py` — Twitch OAuth2 device auth, GQL client, PubSub listener, HLS watch loop
- `core/kick_miner.py` — Kick TLS-impersonated API client, Viewer WebSocket loop, auto-claimer
- `core/orchestrator.py` — Coordinates Twitch & Kick engines and unified actions
- `web/server.py` — FastAPI REST + WebSocket server
- `web/static/index.html` — Single-page responsive Web UI
