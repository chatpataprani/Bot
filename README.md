# BotMaster — Telegram Multi-Bot Management System

A production-ready system where **one master bot controls any number of child bots** — adding, removing, starting, stopping, and auto-recovering them, all from a single Telegram interface.

---

## Architecture

```
botmaster/
├── main.py              # Entry point, signal handling, startup hooks
├── bot_manager.py       # BotManager singleton + ManagedBot lifecycle
├── database.py          # Async SQLite (aiosqlite) — all persistence
├── handlers/
│   ├── __init__.py
│   ├── bot_commands.py  # /addbot /removebot /listbots /start* /stop* etc.
│   └── admin_commands.py# /addadmin /removeadmin /listadmins
├── utils/
│   ├── __init__.py
│   └── helpers.py       # Rate limiter, formatters, decorators
├── data/                # Created automatically (DB + logs)
├── requirements.txt
├── .env.example
└── botmaster.service    # systemd unit for production
```

### Key design decisions

| Concern | Solution |
|---|---|
| Concurrency | Each child bot runs as an independent `asyncio.Task` |
| Crash isolation | One crashing bot cannot affect others or the master |
| Auto-recovery | Supervisor loop with exponential back-off (5s → 300s) |
| Error ceiling | Bot disabled after 10 consecutive crashes (configurable) |
| DB safety | WAL mode + FK enforcement; all ops via `aiosqlite` |
| Rate limiting | Token-bucket, 5 admin cmds / 30 s per user |
| Auth | Decorator-based; unauthorised access logged & rejected |

---

## Quick Start

### 1. Prerequisites

- Python 3.11+
- A Telegram bot token from [@BotFather](https://t.me/BotFather) for the **master bot**
- Your Telegram **user ID** (get it from [@userinfobot](https://t.me/userinfobot))

### 2. Clone & install

```bash
git clone https://github.com/yourname/botmaster
cd botmaster

python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Configure environment

```bash
cp .env.example .env
nano .env   # or use any text editor
```

Set:
```
MASTER_BOT_TOKEN=<your master bot token>
ADMIN_IDS=<your Telegram user ID>
```

### 4. Run

```bash
# Load .env automatically (Linux/macOS)
export $(grep -v '^#' .env | xargs)
python main.py

# Or on Windows (PowerShell)
Get-Content .env | ForEach-Object { if ($_ -notmatch '^#') { $env:($_ -split '=')[0] = ($_ -split '=',2)[1] } }
python main.py
```

The master bot will start. Open Telegram and send `/start` to it.

---

## Production Deployment (Linux + systemd)

```bash
# Create a dedicated user
sudo useradd -r -s /bin/false botmaster
sudo mkdir -p /opt/botmaster
sudo cp -r . /opt/botmaster/
sudo chown -R botmaster:botmaster /opt/botmaster

# Set up virtualenv as the service user
sudo -u botmaster python -m venv /opt/botmaster/venv
sudo -u botmaster /opt/botmaster/venv/bin/pip install -r /opt/botmaster/requirements.txt

# Configure
sudo nano /opt/botmaster/.env

# Install service
sudo cp botmaster.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable botmaster
sudo systemctl start botmaster

# Check logs
sudo journalctl -u botmaster -f
```

---

## Commands Reference

| Command | Description |
|---|---|
| `/start` | Show help + live stats |
| `/addbot <token>` | Validate, persist, and start a child bot |
| `/removebot <id>` | Stop and permanently remove a bot |
| `/listbots` | Table of all bots with live status |
| `/startbot <id>` | Start a stopped bot |
| `/stopbot <id>` | Gracefully stop a running bot |
| `/restartbot <id>` | Stop → wait → restart |
| `/statusbot <id>` | Full details: status, error count, timestamps |
| `/broadcast <ids> <text>` | Send text via all running bots to given chat IDs |
| `/logs <id>` | Last 15 lifecycle events for a bot |
| `/addadmin <user_id>` | Grant admin access |
| `/removeadmin <user_id>` | Revoke admin access |
| `/listadmins` | List all admin user IDs |

**Broadcast example:**
```
/broadcast 123456789,987654321 Hello from all bots!
```

---

## Auto-Recovery Behaviour

When a child bot crashes:

1. Error is logged to DB (`bot_events`) and to file
2. `error_count` incremented
3. Bot status → `restarting`
4. Waits for back-off delay (5s, 10s, 20s… up to 300s)
5. Bot restarts
6. On success: `error_count` resets to 0, delay resets to 5s
7. After **10 consecutive failures**: bot status → `error`, auto-restart disabled
   - Use `/restartbot <id>` to manually re-enable and reset count

---

## Extending Child Bots

By default child bots are headless (they accept messages but don't respond). To add functionality, extend `_build_bot_and_dp()` in `bot_manager.py`:

```python
def _build_bot_and_dp(self):
    bot = Bot(token=self.token, ...)
    dp  = Dispatcher()

    @dp.message(Command("ping"))
    async def ping(msg):
        await msg.reply("pong")

    return bot, dp
```

Or load per-bot routers from a plugin directory based on `self.bot_id`.

---

## Environment Variables

| Variable | Required | Description |
|---|---|---|
| `MASTER_BOT_TOKEN` | ✅ | Token for the master/admin bot |
| `ADMIN_IDS` | ✅ | Comma-separated Telegram user IDs |
| `LOG_LEVEL` | ❌ | `DEBUG` / `INFO` / `WARNING` (default: `INFO`) |

---

## Security Notes

- Admin IDs are seeded at startup **and** persisted in DB — consistent across restarts
- Bot tokens are stored in SQLite; protect the `data/` directory (`chmod 700`)
- Rate limiter prevents admin command spam (5 calls / 30s per user)
- Token validation hits Telegram's API before any persistence
- The systemd unit uses `PrivateTmp`, `NoNewPrivileges`, and `ProtectSystem=strict`
