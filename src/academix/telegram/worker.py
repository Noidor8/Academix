"""A collector process whose blocked storage calls cannot trap runtime shutdown."""
from __future__ import annotations

import asyncio
import logging
import math
import multiprocessing
from pathlib import Path

LOGGER = logging.getLogger(__name__)


class _StopSignal:
    """Child-only flag: no shared lock can be stranded by terminate()."""

    def __init__(self, connection):
        self._connection = connection
        self._stopped = False

    def is_set(self):
        if not self._stopped and self._connection.poll():
            try:
                self._connection.recv_bytes()
            except EOFError:
                pass  # A closed parent also means stop.
            self._stopped = True
        return self._stopped

    def wait(self, timeout):
        if not self.is_set():
            self._connection.poll(timeout)
        return self.is_set()


def _collector_entry(path, connection):
    stop = _StopSignal(connection)
    try:
        try:
            from .receiver import _collect

            _collect(path, stop)
        except BaseException as error:
            LOGGER.error("Telegram collector failed (%s)", type(error).__name__)
            raise SystemExit(1) from None
        if not stop.is_set():
            LOGGER.error("Telegram collector stopped unexpectedly")
            raise SystemExit(1)
    finally:
        connection.close()


class CollectorProcess:
    def __init__(self, path: Path, shutdown_timeout: float = 5.0):
        if not math.isfinite(shutdown_timeout) or shutdown_timeout <= 0:
            raise ValueError("Collector shutdown timeout must be a positive finite number")
        context = multiprocessing.get_context("spawn")
        self._reader, self._sender = context.Pipe(duplex=False)
        self._stop_requested = False
        self._process = context.Process(
            target=_collector_entry, args=(path, self._reader),
            name="academix-telegram-collector", daemon=True,
        )
        self._shutdown_timeout = shutdown_timeout
        self._termination_failed = False

    def start(self):
        try:
            self._process.start()
        except BaseException:
            self._process.close()
            self._sender.close()
            raise
        finally:
            self._reader.close()

    async def wait(self):
        while self._process.exitcode is None:
            if self._termination_failed:
                raise RuntimeError("Telegram collector could not be terminated")
            await asyncio.sleep(0.02)
        if self._process.exitcode != 0 or not self._stop_requested:
            LOGGER.error("Telegram collector exited unexpectedly (code %s)", self._process.exitcode)
            raise RuntimeError("Telegram collector exited unexpectedly")

    async def _wait_until_exit(self, timeout):
        deadline = asyncio.get_running_loop().time() + timeout
        while self._process.exitcode is None:
            if asyncio.get_running_loop().time() >= deadline:
                return False
            await asyncio.sleep(0.02)
        self._process.join(timeout=0)
        return True

    async def stop(self):
        if not self._stop_requested:
            self._stop_requested = True
            try:
                self._sender.send_bytes(b"stop")
            except OSError:
                pass  # The worker may already have exited.
            finally:
                self._sender.close()
        if await self._wait_until_exit(self._shutdown_timeout):
            return
        LOGGER.error("Telegram collector shutdown timed out; terminating worker; pending inbox retained")
        self._process.terminate()
        if await self._wait_until_exit(1.0):
            return
        self._process.kill()
        if not await self._wait_until_exit(1.0):
            self._termination_failed = True
            raise RuntimeError("Telegram collector could not be terminated")

    def close(self):
        self._sender.close()
        if not self._process.is_alive():
            self._process.close()
