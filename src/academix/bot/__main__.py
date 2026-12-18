"""Starts the Telegram runtime and its single summary worker pool."""

import asyncio
import functools
import logging
import os
import pathlib

import aiohttp
import aiogram
from aiogram.client.session import aiohttp as aiogram_aiohttp
from aiogram.fsm.storage import memory
from aiogram.utils import token as aiogram_token

from academix.bot import config
from academix.bot import generation_config
from academix.bot import handlers
from academix.bot import request_queue
from academix.db import storage
from academix.telegram import receiver
from academix_agent import async_generation


async def main() -> None:
    """Runs Telegram polling alongside bounded D2 processing and delivery."""
    bot_config = config.load_config()
    limits = generation_config.GenerationConfig.from_env()
    bot = aiogram.Bot(
        token=bot_config["token"],
        session=aiogram_aiohttp.AiohttpSession(
            proxy=bot_config.get("proxy"), timeout=40,
        ),
    )
    dispatcher = aiogram.Dispatcher(storage=memory.MemoryStorage())
    db_path = pathlib.Path(
        os.environ.get("ACADEMIX_DB", storage.DEFAULT_DB_PATH)
    )
    queue = request_queue.RequestQueue(db_path, limits)
    dispatcher.include_router(handlers.build_router(bot_config, queue))
    try:
        await queue.initialize()
        store = await asyncio.to_thread(storage.Storage, db_path)
        async with aiohttp.ClientSession(trust_env=True) as session:
            queue.generation = async_generation.Generation(
                session, store, calls_per_minute=limits.calls_per_minute,
                failure_threshold=limits.failure_threshold,
                cooldown=limits.cooldown,
                attempt_seconds=limits.attempt_seconds,
                backup_delay=limits.backup_delay,
                max_concurrent_calls=limits.max_concurrent_calls,
            )
            generate = functools.partial(
                handlers.generate_summary, zone=bot_config["timezone"]
            )
            worker = asyncio.create_task(queue.run(bot, generate))
            telegram = asyncio.create_task(receiver.run(bot, dispatcher))
            try:
                done, _ = await asyncio.wait(
                    (worker, telegram), return_when=asyncio.FIRST_COMPLETED,
                )
                for task in done:
                    task.result()
            finally:
                worker.cancel()
                telegram.cancel()
                await asyncio.gather(worker, telegram, return_exceptions=True)
    finally:
        await dispatcher.storage.close()
        await bot.session.close()


if __name__ == "__main__":
    logging.basicConfig(
        level=os.environ.get("ACADEMIX_LOG_LEVEL", "INFO"),
        format="%(levelname)s: %(name)s: %(message)s",
    )
    try:
        asyncio.run(main())
    except (ValueError, aiogram_token.TokenValidationError):
        raise SystemExit(
            "Проверьте BOT_TOKEN, BOT_TIMEZONE и настройки ACADEMIX_SUMMARY_*."
        ) from None
