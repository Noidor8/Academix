"""Checks Telegram group membership for summary access."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
import dataclasses
import math
from typing import TYPE_CHECKING, Literal

from academix.telegram import receiver

if TYPE_CHECKING:
    import aiogram


@dataclasses.dataclass(frozen=True)
class AccessDecision:
    """Represents a membership decision and its stable reason."""

    allowed: bool
    reason: Literal[
        "member", "membership_not_confirmed", "membership_check_failed"
    ]


_CHECK_FAILED = AccessDecision(False, "membership_check_failed")
_NOT_MEMBER = AccessDecision(False, "membership_not_confirmed")
_MEMBER = AccessDecision(True, "member")


def _valid_ids(chat_id: int, user_id: int) -> bool:
    return (
        type(chat_id) is int
        and chat_id < 0
        and type(user_id) is int
        and user_id > 0
    )


def _member_decision(member: object, user_id: int) -> AccessDecision:
    if not isinstance(member, Mapping):
        return _CHECK_FAILED
    # Minimal synchronous adapters may only return status/is_member. If the
    # response identifies a user (as Bot API does), it must be the requested
    # one.
    if "user" in member:
        user = member["user"]
        if (
            not isinstance(user, Mapping)
            or type(user.get("id")) is not int
            or user["id"] != user_id
        ):
            return _CHECK_FAILED
    status = member.get("status")
    if not isinstance(status, str):
        return _CHECK_FAILED
    if status in {"creator", "administrator", "member"}:
        return _MEMBER
    if status in {"left", "kicked"}:
        return _NOT_MEMBER
    if status == "restricted":
        is_member = member.get("is_member")
        if type(is_member) is bool:
            return _MEMBER if is_member else _NOT_MEMBER
    return _CHECK_FAILED


class TelegramAccessChecker:
    """Fail-closed membership check for a requested chat and user."""

    def __init__(self, bot: receiver.TelegramBotApi) -> None:
        self._bot = bot

    def check(self, chat_id: int, user_id: int) -> AccessDecision:
        """Checks whether the given Telegram user can access the chat."""
        if not _valid_ids(chat_id, user_id):
            return _CHECK_FAILED
        try:
            member = self._bot.get_chat_member(chat_id, user_id)
            return _member_decision(member, user_id)
        except Exception:
            return _CHECK_FAILED


class AsyncTelegramAccessChecker:
    """Checks membership through the existing asynchronous aiogram bot.

    No permission cache or retries. Cancellation propagates to the caller;
    network/API errors and malformed responses deny access with a safe reason.
    The caller must take user_id from a trusted Telegram event.
    """

    def __init__(self, bot: aiogram.Bot, *, timeout: float = 5.0) -> None:
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError(
                "Membership timeout must be a positive finite number"
            )
        self._bot = bot
        self._timeout = timeout

    async def check(self, chat_id: int, user_id: int) -> AccessDecision:
        """Checks whether the given Telegram user can access the chat."""
        if not _valid_ids(chat_id, user_id):
            return _CHECK_FAILED
        try:
            member = await asyncio.wait_for(
                self._bot.get_chat_member(
                    chat_id, user_id, request_timeout=self._timeout
                ),
                timeout=self._timeout,
            )
            if not isinstance(member, Mapping):
                from aiogram import types

                if not isinstance(member, types.ChatMember):
                    return _CHECK_FAILED
                member = member.model_dump(mode="python")
            return _member_decision(member, user_id)
        except Exception:
            return _CHECK_FAILED
