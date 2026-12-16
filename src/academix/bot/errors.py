"""User-facing error copy and recovery actions."""

from aiogram.types import InlineKeyboardButton, InlineKeyboardMarkup


ERRORS = {
    "timeout": ("Сводка заняла слишком много времени. Повторите запрос или выберите период покороче.", ("retry", "period")),
    "unavailable": ("Сервис сводок временно недоступен. Попробуйте чуть позже.", ("retry",)),
    "rate_limit": ("Сервис сводок временно ограничил число запросов. Попробуйте чуть позже.", ("retry",)),
    "invalid_response": ("Ответ пришёл в неожиданном формате. Попробуйте получить сводку ещё раз.", ("retry",)),
    "invalid_sources": ("Не удалось подтвердить источники сводки. Попробуйте ещё раз или сократите период.", ("retry", "period")),
    "context_too_large": ("За этот период слишком много сообщений. Выберите период покороче.", ("period",)),
    "database": ("Не удалось прочитать или сохранить данные. Попробуйте чуть позже.", ("retry",)),
    "access_check_failed": ("Не удалось проверить доступ через Telegram. Попробуйте чуть позже.", ("retry",)),
    "access_changed": ("Доступ к одному из выбранных курсов изменился. Выберите курсы заново.", ("courses",)),
    "configuration": ("Сервис сводок пока недоступен. Попробуйте чуть позже.", ("retry",)),
    "interrupted": ("Обработка прервалась. Можно запустить запрос заново.", ("retry",)),
    "provider_rejected": (
        "Модель отклонила запрос. Попробуйте выбрать период покороче.",
        ("retry", "period"),
    ),
    "queue_full": (
        "Очередь сводок заполнена. Попробуйте отправить запрос чуть позже.",
        ("courses",),
    ),
    "unknown": ("Не удалось получить сводку. Попробуйте ещё раз.", ("retry",)),
}
LABELS = {"retry": "Повторить", "period": "Изменить период", "courses": "Выбрать курсы"}


def error_text(code: str) -> str:
    return ERRORS.get(code, ERRORS["unknown"])[0]


def error_keyboard(code: str, request_id: str | None = None) -> InlineKeyboardMarkup:
    actions = ERRORS.get(code, ERRORS["unknown"])[1]
    if request_id is None:
        return InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="Выбрать курсы", callback_data="u3:start")
        ]])
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text=LABELS[action], callback_data=f"u3:{action}:{request_id}")
        for action in actions
    ]])


class SummaryError(Exception):
    def __init__(self, code: str):
        super().__init__(error_text(code))
        self.code = code
