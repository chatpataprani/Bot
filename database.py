"""
database.py — Async SQLite layer using aiosqlite.
Handles all persistence: bots, admins, and event logs.
"""

import aiosqlite
import asyncio
import logging
from datetime import datetime
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

DB_PATH = Path("data/botmaster.db")


async def init_db() -> None:
    """Initialize database schema. Idempotent — safe to call on every startup."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)

    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA foreign_keys=ON;

            CREATE TABLE IF NOT EXISTS admins (
                user_id     INTEGER PRIMARY KEY,
                added_at    TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                added_by    INTEGER
            );

            CREATE TABLE IF NOT EXISTS bots (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                token       TEXT    NOT NULL UNIQUE,
                username    TEXT,
                display_name TEXT,
                status      TEXT    NOT NULL DEFAULT 'stopped',
                added_at    TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
                added_by    INTEGER NOT NULL,
                last_start  TEXT,
                last_stop   TEXT,
                error_count INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS bot_events (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                bot_id      INTEGER NOT NULL REFERENCES bots(id) ON DELETE CASCADE,
                event       TEXT    NOT NULL,
                detail      TEXT,
                ts          TEXT    NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
            );

            CREATE INDEX IF NOT EXISTS idx_bot_events_bot_id ON bot_events(bot_id);
            CREATE INDEX IF NOT EXISTS idx_bots_status        ON bots(status);
        """)
        await db.commit()
    logger.info("Database initialized at %s", DB_PATH)


# ─── Admin helpers ─────────────────────────────────────────────────────────────

async def add_admin(user_id: int, added_by: Optional[int] = None) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        try:
            await db.execute(
                "INSERT INTO admins (user_id, added_by) VALUES (?, ?)",
                (user_id, added_by),
            )
            await db.commit()
            return True
        except aiosqlite.IntegrityError:
            return False


async def remove_admin(user_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("DELETE FROM admins WHERE user_id = ?", (user_id,))
        await db.commit()
        return cur.rowcount > 0


async def get_admins() -> list[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT user_id FROM admins")
        rows = await cur.fetchall()
        return [r[0] for r in rows]


async def is_admin(user_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT 1 FROM admins WHERE user_id = ?", (user_id,))
        return await cur.fetchone() is not None


# ─── Bot helpers ───────────────────────────────────────────────────────────────

async def add_bot(token: str, username: str, display_name: str, added_by: int) -> int:
    """Returns new bot id."""
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            """INSERT INTO bots (token, username, display_name, added_by)
               VALUES (?, ?, ?, ?)""",
            (token, username, display_name, added_by),
        )
        await db.commit()
        return cur.lastrowid


async def remove_bot(bot_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("DELETE FROM bots WHERE id = ?", (bot_id,))
        await db.commit()
        return cur.rowcount > 0


async def get_bot(bot_id: int) -> Optional[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM bots WHERE id = ?", (bot_id,))
        row = await cur.fetchone()
        return dict(row) if row else None


async def get_bot_by_token(token: str) -> Optional[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM bots WHERE token = ?", (token,))
        row = await cur.fetchone()
        return dict(row) if row else None


async def list_bots() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM bots ORDER BY id")
        rows = await cur.fetchall()
        return [dict(r) for r in rows]


async def set_bot_status(bot_id: int, status: str) -> None:
    ts_col = "last_start" if status == "running" else "last_stop" if status == "stopped" else None
    now = datetime.utcnow().isoformat()
    async with aiosqlite.connect(DB_PATH) as db:
        if ts_col:
            await db.execute(
                f"UPDATE bots SET status = ?, {ts_col} = ? WHERE id = ?",
                (status, now, bot_id),
            )
        else:
            await db.execute("UPDATE bots SET status = ? WHERE id = ?", (status, bot_id))
        await db.commit()


async def increment_error_count(bot_id: int) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE bots SET error_count = error_count + 1 WHERE id = ?", (bot_id,)
        )
        await db.commit()
        cur = await db.execute("SELECT error_count FROM bots WHERE id = ?", (bot_id,))
        row = await cur.fetchone()
        return row[0] if row else 0


async def reset_error_count(bot_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE bots SET error_count = 0 WHERE id = ?", (bot_id,))
        await db.commit()


async def update_bot_meta(bot_id: int, username: str, display_name: str) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE bots SET username = ?, display_name = ? WHERE id = ?",
            (username, display_name, bot_id),
        )
        await db.commit()


# ─── Event logging ─────────────────────────────────────────────────────────────

async def log_event(bot_id: int, event: str, detail: str = "") -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO bot_events (bot_id, event, detail) VALUES (?, ?, ?)",
            (bot_id, event, detail),
        )
        await db.commit()


async def get_bot_events(bot_id: int, limit: int = 20) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM bot_events WHERE bot_id = ? ORDER BY id DESC LIMIT ?",
            (bot_id, limit),
        )
        rows = await cur.fetchall()
        return [dict(r) for r in rows]
