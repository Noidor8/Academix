"""Tests synchronous and asynchronous membership checks."""

from __future__ import annotations

import asyncio
import json
import pathlib
import sys
import types
from unittest import mock

import aiogram
from aiogram import exceptions, methods
from aiogram.client.session import base
import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "src"))

from academix.telegram import access, receiver

MEMBER = access.AccessDecision(True, "member")
NOT_MEMBER = access.AccessDecision(False, "membership_not_confirmed")
FAILED = access.AccessDecision(False, "membership_check_failed")


def check_with_adapter(member, asynchronous):
    method = (
        mock.AsyncMock(return_value=member)
        if asynchronous
        else mock.Mock(return_value=member)
    )
    bot = types.SimpleNamespace(get_chat_member=method)
    if asynchronous:
        return asyncio.run(
            access.AsyncTelegramAccessChecker(bot).check(-100123, 42)
        )
    return access.TelegramAccessChecker(bot).check(-100123, 42)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "member, expected",
    [
        ({"status": "creator"}, MEMBER),
        ({"status": "administrator"}, MEMBER),
        ({"status": "member"}, MEMBER),
        ({"status": "restricted", "is_member": True}, MEMBER),
        ({"status": "restricted", "is_member": False}, NOT_MEMBER),
        ({"status": "left"}, NOT_MEMBER),
        ({"status": "kicked"}, NOT_MEMBER),
    ],
)
def test_membership_statuses_have_consistent_decisions(
    member, expected, asynchronous
):
    assert check_with_adapter(member, asynchronous) == expected


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "member",
    [
        None,
        [],
        {},
        "member",
        {"status": []},
        {"status": "unknown"},
        {"status": "restricted"},
        {"status": "restricted", "is_member": "true"},
        {"status": "restricted", "is_member": 1},
        {"status": "member", "user": None},
        {"status": "member", "user": {"id": 99}},
        {"status": "member", "user": {"id": "42"}},
    ],
)
def test_malformed_or_wrong_user_response_is_check_failure(
    member, asynchronous
):
    assert check_with_adapter(member, asynchronous) == FAILED


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "chat_id, user_id",
    [
        (0, 42),
        (42, 42),
        ("-100123", 42),
        (True, 42),
        (-100123, 0),
        (-100123, -1),
        (-100123, "42"),
        (-100123, True),
    ],
)
def test_invalid_identity_is_rejected_without_api_call(
    chat_id, user_id, asynchronous
):
    method = mock.AsyncMock() if asynchronous else mock.Mock()
    bot = types.SimpleNamespace(get_chat_member=method)
    if asynchronous:
        result = asyncio.run(
            access.AsyncTelegramAccessChecker(bot).check(chat_id, user_id)
        )
    else:
        result = access.TelegramAccessChecker(bot).check(chat_id, user_id)
    assert result == FAILED
    method.assert_not_called()


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    "error_type", [receiver.TelegramApiError, TimeoutError, OSError, ValueError]
)
def test_adapter_errors_are_safe_denials(error_type, asynchronous, caplog):
    error = error_type("secret token and private response")
    method = (
        mock.AsyncMock(side_effect=error)
        if asynchronous
        else mock.Mock(side_effect=error)
    )
    bot = types.SimpleNamespace(get_chat_member=method)
    if asynchronous:
        decision = asyncio.run(
            access.AsyncTelegramAccessChecker(bot).check(-100123, 42)
        )
    else:
        decision = access.TelegramAccessChecker(bot).check(-100123, 42)
    assert decision == FAILED
    assert "secret" not in repr(decision) + caplog.text


class MembershipSession(base.BaseSession):
    def __init__(self):
        super().__init__()
        self.calls = []
        self.status = "member"
        self.http_status = 200
        self.network_error = False
        self.hang = False
        self.started = None
        self.finished = False

    async def close(self):
        pass

    async def stream_content(self, *args, **kwargs):
        raise AssertionError("Unexpected download")
        yield b""

    async def make_request(self, bot, method, timeout=None):
        assert isinstance(method, methods.GetChatMember)
        self.calls.append((method.chat_id, method.user_id, timeout))
        if self.started is not None:
            self.started.set()
        if self.hang:
            try:
                await asyncio.Event().wait()
            finally:
                self.finished = True
        if self.network_error:
            raise exceptions.TelegramNetworkError(
                method=method, message="secret network detail"
            )
        if self.http_status != 200:
            payload = {
                "ok": False,
                "error_code": self.http_status,
                "description": "secret API detail",
            }
            if self.http_status == 429:
                payload["parameters"] = {"retry_after": 30}
        else:
            status = "left" if method.chat_id == -100999 else self.status
            payload = {
                "ok": True,
                "result": {
                    "status": status,
                    "user": {
                        "id": method.user_id,
                        "is_bot": False,
                        "first_name": "Test",
                    },
                },
            }
        return self.check_response(
            bot, method, self.http_status, json.dumps(payload)
        ).result


def test_real_aiogram_bot_checks_each_chat_and_rechecks_after_user_leaves():
    async def scenario():
        session = MembershipSession()
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        checker = access.AsyncTelegramAccessChecker(bot, timeout=1)
        try:
            assert await checker.check(-100123, 42) == MEMBER
            assert await checker.check(-100999, 42) == NOT_MEMBER
            session.status = "left"
            assert await checker.check(-100123, 42) == NOT_MEMBER
            assert session.calls == [
                (-100123, 42, 1),
                (-100999, 42, 1),
                (-100123, 42, 1),
            ]
        finally:
            await bot.session.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "http_status, network_error",
    [(400, False), (403, False), (429, False), (200, True)],
)
def test_real_aiogram_api_errors_deny_without_retries_or_secret_output(
    http_status, network_error, caplog
):
    async def scenario():
        session = MembershipSession()
        session.http_status = http_status
        session.network_error = network_error
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        try:
            result = await access.AsyncTelegramAccessChecker(bot).check(
                -100123, 42
            )
            assert result == FAILED
            assert len(session.calls) == 1
            assert "secret" not in repr(result) + caplog.text
        finally:
            await bot.session.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "cancel", [False, True], ids=["timeout", "caller-cancellation"]
)
def test_async_check_is_cancellable_without_blocking_event_loop(cancel):
    async def scenario():
        session = MembershipSession()
        session.hang = True
        session.started = asyncio.Event()
        bot = aiogram.Bot(token="123456:TEST_TOKEN", session=session)
        checker = access.AsyncTelegramAccessChecker(
            bot, timeout=1 if cancel else 0.02
        )
        task = asyncio.create_task(checker.check(-100123, 42))
        try:
            # This await can progress while the real Bot's transport is waiting.
            await asyncio.wait_for(session.started.wait(), timeout=1)
            assert not task.done()
            if cancel:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task
            else:
                assert await asyncio.wait_for(task, timeout=1) == FAILED
            assert session.finished
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            await bot.session.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf")])
def test_invalid_async_timeout_is_rejected(timeout):
    with pytest.raises(ValueError, match="positive finite"):
        access.AsyncTelegramAccessChecker(mock.Mock(), timeout=timeout)


def test_membership_timeout_leaves_polling_timeout_unchanged():
    payload = mock.Mock()
    payload.__enter__ = mock.Mock(return_value=payload)
    payload.__exit__ = mock.Mock(return_value=False)
    with mock.patch(
        "urllib.request.urlopen", return_value=payload
    ) as request, mock.patch(
        "json.load", return_value={"ok": True, "result": {"status": "member"}}
    ):
        api = receiver.TelegramBotApi("test-token")
        assert access.TelegramAccessChecker(api).check(-100123, 42) == MEMBER
        assert request.call_args.kwargs["timeout"] == 5
        assert b"request_timeout" not in request.call_args.args[0].data
        api.get_updates(0, 1)
        assert request.call_args.kwargs["timeout"] == 40
