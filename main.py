"""
main.py — Entry point for BotMaster.

Startup sequence:
  1. Load config from environment
  2. Init DB schema
  3. Seed initial admins
  4. Start master bot polling
  5. Auto-start all child bots concurrently
  6. On SIGINT/SIGTERM: graceful shutdown of all tasks
"""

import asyncio
import logging
import os
import signal
import sys
from typing import Optional

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode

import database as db
from bot_manager import manager
from handlers import admin_router, bot_router

# ── Logging ────────────────────────────────────────────────────────────────────

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("data/botmaster.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────────

def _require_env(key: str) -> str:
    value = os.getenv(key, "").strip()
    if not value:
        logger.critical("Missing required environment variable: %s", key)
        sys.exit(1)
    return value


def _parse_admin_ids() -> list[int]:
    raw = os.getenv("ADMIN_IDS", "").strip()
    if not raw:
        logger.critical("ADMIN_IDS env var is empty. Set at least one admin user ID.")
        sys.exit(1)
    try:
        return [int(uid.strip()) for uid in raw.split(",") if uid.strip()]
    except ValueError as exc:
        logger.critical("Invalid ADMIN_IDS: %s", exc)
        sys.exit(1)


# ── Main ───────────────────────────────────────────────────────────────────────

async def main() -> None:
    # ── Config ──────────────────────────────────────────────────────────────
    master_token = _require_env("BOT_TOKEN")
    admin_ids    = _parse_admin_ids()

    # ── DB init ─────────────────────────────────────────────────────────────
    import pathlib
    pathlib.Path("data").mkdir(exist_ok=True)
    await db.init_db()

    # ── Seed admins ─────────────────────────────────────────────────────────
    for uid in admin_ids:
        seeded = await db.add_admin(uid)
        if seeded:
            logger.info("Admin seeded: user_id=%d", uid)

    # ── Master bot setup ────────────────────────────────────────────────────
    bot = Bot(
        token=master_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher()
    dp.include_router(bot_router)
    dp.include_router(admin_router)

    # ── Lifecycle hooks ─────────────────────────────────────────────────────

    @dp.startup()
    async def on_startup(b: Bot) -> None:
        me = await b.get_me()
        logger.info("Master bot started: @%s (id=%d)", me.username, me.id)
        # Auto-start all child bots — failures are isolated, never block startup
        asyncio.create_task(manager.load_and_start_all())

    @dp.shutdown()
    async def on_shutdown(b: Bot) -> None:
        logger.info("Master bot shutting down…")
        await manager.shutdown()

    # ── Graceful SIGTERM support ─────────────────────────────────────────────
    loop = asyncio.get_event_loop()

    def _handle_signal(sig):
        logger.info("Received %s — initiating shutdown", sig.name)
        loop.create_task(dp.stop_polling())

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle_signal, sig)

    # ── Start polling ────────────────────────────────────────────────────────
    try:
        await dp.start_polling(bot, handle_signals=False)
    finally:
        await bot.session.close()
        logger.info("Master bot session closed")


if __name__ == "__main__":
    asyncio.run(main())
