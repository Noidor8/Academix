"""Telegram integration contracts and adapters."""

from academix.telegram import contracts

HistoryGapV1 = contracts.HistoryGapV1
SaveReport = contracts.SaveReport
SourceRegistrationV1 = contracts.SourceRegistrationV1
TelegramMessageStore = contracts.TelegramMessageStore
TelegramMessageV1 = contracts.TelegramMessageV1

__all__ = [
    "HistoryGapV1",
    "SaveReport",
    "SourceRegistrationV1",
    "TelegramMessageStore",
    "TelegramMessageV1",
]
