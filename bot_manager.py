"""
bot_manager.py — Full bot lifecycle management.

Each child bot gets its own asyncio.Task. A supervisor loop watches for
crashes and restarts with exponential back-off. Thread-safe via asyncio.Lock.
"""

import asyncio
import logging
from typing import Optional

import aiohttp
from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode

import database as db
from utils.helpers import mask_token, utcnow_str

logger = logging.getLogger(__name__)

# ── Constants ──────────────────────────────────────────────────────────────────
MAX_ERRORS      = 10        # give up after this many consecutive crashes
BASE_RETRY_DELAY = 5.0      # seconds — doubled each retry, capped at MAX_RETRY
MAX_RETRY_DELAY  = 300.0    # 5 minutes ceiling


class ManagedBot:
    """Wraps a single child bot with its task, dispatcher and retry state."""

    def __init__(self, bot_id: int, token: str, username: str):
        self.bot_id   = bot_id
        self.token    = token
        self.username = username

        self.task:       Optional[asyncio.Task] = None
        self.bot:        Optional[Bot]          = None
        self.dp:         Optional[Dispatcher]   = None
        self.stop_event: asyncio.Event          = asyncio.Event()

        self._retry_delay = BASE_RETRY_DELAY
        self._running     = False

    @property
    def is_running(self) -> bool:
        return self._running and self.task is not None and not self.task.done()

    def _build_bot_and_dp(self) -> tuple[Bot, Dispatcher]:
        bot = Bot(
            token=self.token,
            default=DefaultBotProperties(parse_mode=ParseMode.HTML),
        )
        dp = Dispatcher()

        # Minimal handler so child bots respond to /start
        @dp.message()
        async def _echo(message, bot: Bot):
            pass  # Child bots are headless by default; extend as needed.

        return bot, dp

    async def start(self) -> None:
        if self.is_running:
            logger.warning("[Bot %d] Already running — ignoring start()", self.bot_id)
            return

        self.stop_event.clear()
        self._running = True
        self.task = asyncio.get_event_loop().create_task(
            self._supervisor_loop(), name=f"bot-{self.bot_id}"
        )
        logger.info("[Bot %d] @%s supervisor task created", self.bot_id, self.username)

    async def stop(self) -> None:
        self._running = False
        self.stop_event.set()

        if self.task and not self.task.done():
            self.task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(self.task), timeout=10)
            except (asyncio.CancelledError, asyncio.TimeoutError):
                pass

        if self.bot:
            await self.bot.session.close()
            self.bot = None

        await db.set_bot_status(self.bot_id, "stopped")
        await db.log_event(self.bot_id, "stop", "graceful shutdown")
        logger.info("[Bot %d] @%s stopped", self.bot_id, self.username)

    # ── Internal supervisor ─────────────────────────────────────────────────

    async def _supervisor_loop(self) -> None:
        """Runs the bot polling; restarts on crash with back-off."""
        consecutive_errors = 0

        while self._running and not self.stop_event.is_set():
            try:
                self.bot, self.dp = self._build_bot_and_dp()
                await db.set_bot_status(self.bot_id, "running")
                await db.log_event(self.bot_id, "start", f"polling started at {utcnow_str()}")
                await db.reset_error_count(self.bot_id)
                consecutive_errors = 0
                self._retry_delay = BASE_RETRY_DELAY

                logger.info("[Bot %d] @%s polling started", self.bot_id, self.username)
                await self.dp.start_polling(self.bot, handle_signals=False)

            except asyncio.CancelledError:
                logger.info("[Bot %d] @%s task cancelled", self.bot_id, self.username)
                break

            except Exception as exc:
                if not self._running:
                    break

                consecutive_errors += 1
                error_count = await db.increment_error_count(self.bot_id)
                detail = f"{type(exc).__name__}: {exc}"
                await db.log_event(self.bot_id, "crash", detail)
                logger.error(
                    "[Bot %d] @%s crashed (#%d): %s",
                    self.bot_id, self.username, consecutive_errors, detail,
                )

                if error_count >= MAX_ERRORS:
                    logger.critical(
                        "[Bot %d] @%s exceeded %d errors — disabling auto-restart",
                        self.bot_id, self.username, MAX_ERRORS,
                    )
                    await db.set_bot_status(self.bot_id, "error")
                    await db.log_event(self.bot_id, "disabled", "too many consecutive errors")
                    self._running = False
                    break

                # close old session before retry
                if self.bot:
                    try:
                        await self.bot.session.close()
                    except Exception:
                        pass
                    self.bot = None

                await db.set_bot_status(self.bot_id, "restarting")
                await db.log_event(self.bot_id, "restart", f"retry in {self._retry_delay:.0f}s")
                logger.info(
                    "[Bot %d] @%s restarting in %.0fs",
                    self.bot_id, self.username, self._retry_delay,
                )

                try:
                    await asyncio.wait_for(
                        self.stop_event.wait(), timeout=self._retry_delay
                    )
                except asyncio.TimeoutError:
                    pass

                self._retry_delay = min(self._retry_delay * 2, MAX_RETRY_DELAY)

        self._running = False


# ── BotManager singleton ───────────────────────────────────────────────────────

class BotManager:
    """
    Singleton that tracks all ManagedBot instances.
    All public methods are coroutine-safe via _lock.
    """

    def __init__(self):
        self._bots:  dict[int, ManagedBot] = {}
        self._lock:  asyncio.Lock          = asyncio.Lock()

    # ── Lifecycle ──────────────────────────────────────────────────────────

    async def load_and_start_all(self) -> None:
        """Called once at master bot startup. Starts all DB bots concurrently."""
        rows = await db.list_bots()
        if not rows:
            logger.info("No child bots in database — nothing to auto-start")
            return

        tasks = [self._safe_start_from_row(row) for row in rows]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        ok  = sum(1 for r in results if r is not True)
        logger.info("Auto-start complete: %d/%d bots launched", len(rows) - ok, len(rows))

    async def _safe_start_from_row(self, row: dict) -> bool:
        try:
            mb = ManagedBot(row["id"], row["token"], row["username"] or f"bot_{row['id']}")
            async with self._lock:
                self._bots[row["id"]] = mb
            await mb.start()
            return True
        except Exception as exc:
            logger.error("Auto-start failed for bot_id=%d: %s", row["id"], exc)
            return False

    async def add_bot(self, token: str, added_by: int) -> tuple[bool, str, Optional[int]]:
        """
        Validates token, persists bot, starts it.
        Returns (success, message, bot_id).
        """
        # Deduplicate
        existing = await db.get_bot_by_token(token)
        if existing:
            return False, f"Bot already exists (id={existing['id']})", None

        # Validate token against Telegram API
        ok, username, display_name, err = await _validate_token(token)
        if not ok:
            return False, f"Invalid token: {err}", None

        bot_id = await db.add_bot(token, username, display_name, added_by)
        await db.log_event(bot_id, "added", f"added by user_id={added_by}")

        mb = ManagedBot(bot_id, token, username)
        async with self._lock:
            self._bots[bot_id] = mb

        await mb.start()
        return True, f"Bot @{username} added and started (id={bot_id})", bot_id

    async def remove_bot(self, bot_id: int) -> tuple[bool, str]:
        async with self._lock:
            mb = self._bots.get(bot_id)

        if not mb:
            exists = await db.get_bot(bot_id)
            if not exists:
                return False, f"Bot id={bot_id} not found"
        else:
            await mb.stop()
            async with self._lock:
                del self._bots[bot_id]

        removed = await db.remove_bot(bot_id)
        if removed:
            return True, f"Bot id={bot_id} removed"
        return False, f"Bot id={bot_id} not found in database"

    async def start_bot(self, bot_id: int) -> tuple[bool, str]:
        mb = await self._get_or_create(bot_id)
        if mb is None:
            return False, f"Bot id={bot_id} not found"
        if mb.is_running:
            return False, f"Bot id={bot_id} is already running"
        await mb.start()
        return True, f"Bot id={bot_id} (@{mb.username}) started"

    async def stop_bot(self, bot_id: int) -> tuple[bool, str]:
        async with self._lock:
            mb = self._bots.get(bot_id)
        if mb is None:
            return False, f"Bot id={bot_id} not found or not running"
        if not mb.is_running:
            return False, f"Bot id={bot_id} is already stopped"
        await mb.stop()
        return True, f"Bot id={bot_id} (@{mb.username}) stopped"

    async def restart_bot(self, bot_id: int) -> tuple[bool, str]:
        async with self._lock:
            mb = self._bots.get(bot_id)

        if mb is None:
            mb = await self._get_or_create(bot_id)
        if mb is None:
            return False, f"Bot id={bot_id} not found"

        if mb.is_running:
            await mb.stop()
            await asyncio.sleep(1)

        await db.reset_error_count(bot_id)
        await mb.start()
        await db.log_event(bot_id, "restart", "manual restart")
        return True, f"Bot id={bot_id} (@{mb.username}) restarted"

    async def get_status(self, bot_id: int) -> Optional[dict]:
        row = await db.get_bot(bot_id)
        if not row:
            return None
        async with self._lock:
            mb = self._bots.get(bot_id)
        row["live_running"] = mb.is_running if mb else False
        return row

    async def list_all(self) -> list[dict]:
        rows = await db.list_bots()
        async with self._lock:
            bots_snapshot = dict(self._bots)
        for row in rows:
            mb = bots_snapshot.get(row["id"])
            row["live_running"] = mb.is_running if mb else False
        return rows

    # ── Broadcast ──────────────────────────────────────────────────────────

    async def broadcast(self, chat_ids: list[int], text: str) -> dict:
        """Send text to list of chat_ids via every running child bot. Returns stats."""
        async with self._lock:
            running = [mb for mb in self._bots.values() if mb.is_running and mb.bot]

        sent = failed = 0
        for chat_id in chat_ids:
            for mb in running:
                try:
                    await mb.bot.send_message(chat_id, text)
                    sent += 1
                except Exception as exc:
                    logger.warning("Broadcast failed chat=%d bot=%d: %s", chat_id, mb.bot_id, exc)
                    failed += 1
        return {"sent": sent, "failed": failed}

    # ── Helpers ────────────────────────────────────────────────────────────

    async def _get_or_create(self, bot_id: int) -> Optional[ManagedBot]:
        async with self._lock:
            mb = self._bots.get(bot_id)
        if mb:
            return mb
        row = await db.get_bot(bot_id)
        if not row:
            return None
        mb = ManagedBot(row["id"], row["token"], row["username"] or f"bot_{row['id']}")
        async with self._lock:
            self._bots[bot_id] = mb
        return mb

    async def shutdown(self) -> None:
        """Gracefully stop all running bots. Called on SIGINT/SIGTERM."""
        async with self._lock:
            managed = list(self._bots.values())
        logger.info("Shutting down %d child bots…", len(managed))
        await asyncio.gather(*[mb.stop() for mb in managed], return_exceptions=True)
        logger.info("All child bots stopped")


# ── Token validation ───────────────────────────────────────────────────────────

async def _validate_token(token: str) -> tuple[bool, str, str, str]:
    """
    Calls getMe against the Telegram Bot API.
    Returns (ok, username, display_name, error_msg).
    """
    url = f"https://api.telegram.org/bot{token}/getMe"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                data = await resp.json()
    except Exception as exc:
        return False, "", "", f"Network error: {exc}"

    if not data.get("ok"):
        desc = data.get("description", "unknown error")
        return False, "", "", desc

    result   = data["result"]
    username = result.get("username", "")
    name     = result.get("first_name", username)
    return True, username, name, ""


# ── Module-level singleton ─────────────────────────────────────────────────────
manager = BotManager()
