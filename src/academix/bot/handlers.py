"""Telegram handlers for selecting courses and delivering summaries."""

import asyncio
import datetime
import logging
import sqlite3
from typing import Any
from secrets import token_hex

from aiogram import Bot, F, Router
from aiogram.enums import ChatType
from aiogram.fsm.context import FSMContext
from aiogram.types import CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, Message

from academix import db
from academix.bot import course_aliases
from academix.bot import integration
from academix.telegram.access import AsyncTelegramAccessChecker

from .errors import error_keyboard, error_text
from .formatting import format_summary, split_message
from .history import cache_note, format_period, history_notes
from .request_queue import STATUSES, RequestQueue
from .service import SummaryError, create_summary
from .validation import CUSTOM_PERIOD_HINT, extract_period, parse_custom_period


HELP = (
    "🎓 Academix — сводки учебных чатов.\n\n"
    "/summary — выбрать курсы и получить сводку\n"
    "/cancel — закрыть выбор или отменить ожидающий запрос\n"
    "/help — помощь"
)
PAGE_SIZE = 8
TYPES = {
    "assignments": ("📝 Задания", "homework"),
    "deadlines": ("⏰ Сроки", "deadlines"),
    "announcements": ("📣 Объявления", "key_points"),
    "full": ("📚 Полная сводка", None),
}
PERIODS = {
    "today": "Сегодня",
    "yesterday": "Вчера",
    "week": "Последние 7 дней",
    "custom": "Свой период",
}


async def available_courses(bot, user_id: int) -> tuple[dict[int, str], bool]:
    catalog = await asyncio.to_thread(db.list_chats)
    checker = AsyncTelegramAccessChecker(bot)
    courses = {}
    check_failed = False
    active = [row for row in catalog if row["active"] is not False]
    for offset in range(0, len(active), PAGE_SIZE):
        batch = active[offset:offset + PAGE_SIZE]
        decisions = await asyncio.gather(
            *(checker.check(row["chat_id"], user_id) for row in batch)
        )
        for row, decision in zip(batch, decisions):
            if decision.allowed:
                title = (row["chat_title"] or "").strip() or "Учебный чат"
                courses[row["chat_id"]] = title
            elif decision.reason == "membership_check_failed":
                check_failed = True
    return courses, check_failed


async def generate_summary(
    bot: Bot, user_id: int, data: dict[str, Any],
    *, zone: datetime.tzinfo | None = None,
) -> tuple[str, list[list[int | str | None]]]:
    """Produces independent course outcomes for delivery through D2."""
    start = datetime.datetime.fromisoformat(data["period_start"])
    end = datetime.datetime.fromisoformat(data["period_end"])
    zone = zone or start.tzinfo
    if zone is None:
        raise ValueError("The period must include a time zone")
    period = format_period(start, end, zone)
    start = start.astimezone(datetime.timezone.utc)
    end = end.astimezone(datetime.timezone.utc)
    request_data = {
        **data, "period_start": start.isoformat(), "period_end": end.isoformat()
    }
    selected = list(dict.fromkeys(data["selected"]))
    if not selected:
        code = "access_changed"
        return "failed", [[None, error_text(code), code]]
    checker = AsyncTelegramAccessChecker(bot)
    titles = {
        row["chat_id"]: row["chat_title"] or "Учебный чат"
        for row in await asyncio.to_thread(db.list_chats)
        if row["active"] is not False
    }
    known = [chat_id for chat_id in selected if chat_id in titles]
    checked = await asyncio.gather(
        *(checker.check(chat_id, user_id) for chat_id in known)
    )
    decisions = dict(zip(known, checked))
    kind = data["summary_type"]
    authorized = tuple(
        chat_id for chat_id in known if decisions[chat_id].allowed
    )
    if authorized == tuple(selected):
        await asyncio.to_thread(
            db.save_user_preferences, user_id,
            db.UserPreferences(authorized, kind),
        )

    async def render(chat_id: int) -> tuple[list[list[int | str | None]], bool]:
        decision = decisions.get(chat_id)
        code = "access_changed"
        if decision is not None and decision.allowed:
            try:
                async with asyncio.timeout(integration.remaining_time()):
                    if len(selected) > 1:
                        # Membership can change during another course's work.
                        decision = await checker.check(chat_id, user_id)
                    if decision.allowed:
                        parts, code = await _render_course(
                            chat_id, titles[chat_id], period, request_data,
                            start, end, zone,
                        )
                        return parts, code is None
            except TimeoutError:
                integration.request_retry()
                code = "timeout"
        if (
            decision is not None
            and decision.reason == "membership_check_failed"
        ):
            code = "access_check_failed"
        return [[None, error_text(code), code]], False

    slots = asyncio.Semaphore(2)

    async def render_bounded(
        chat_id: int,
    ) -> tuple[list[list[int | str | None]], bool]:
        async with slots:
            return await render(chat_id)

    # A cached course frees its slot immediately; delivery keeps selection order.
    async with asyncio.TaskGroup() as tasks:
        results = [
            tasks.create_task(render_bounded(chat_id)) for chat_id in selected
        ]
    chunks = []
    completed = 0
    for task in results:
        parts, success = task.result()
        chunks.extend(parts)
        completed += success
    if not completed:
        return "failed", chunks
    return ("ready" if completed == len(selected) else "partial"), chunks


async def _render_course(
    chat_id: int, title: str, period: str, data: dict[str, Any],
    start: datetime.datetime, end: datetime.datetime, zone: datetime.tzinfo,
) -> tuple[list[list[int | str | None]], str | None]:
    kind = data["summary_type"]
    section = TYPES[kind][1]
    request = {**data, "chat_id": str(chat_id)}
    try:
        history = await asyncio.to_thread(
            history_notes, chat_id, start, end, zone,
        )
    except (sqlite3.Error, ValueError, db.TelegramIngestError) as error:
        if (
            isinstance(error, db.TelegramIngestError)
            and error.code != "storage_unavailable"
        ):
            raise
        history = "Не удалось проверить полноту и свежесть истории."

    code = None
    cached = ""
    try:
        result = await create_summary(request)
        cached = cache_note(result.get("cached_at_utc"), zone)
        if section:
            projected = {
                section: result.get(section),
                "has_messages": result.get("has_messages"),
            }
            if kind == "deadlines":
                projected["homework"] = [
                    item for item in result.get("homework") or []
                    if item.get("deadline")
                ]
            elif kind == "assignments":
                projected["key_points"] = result.get("key_points")
            result = projected
        body = format_summary(result, chat_id=chat_id)
    except SummaryError as error:
        code = error.code
        body = error_text(code)
    except ValueError:
        code = "invalid_response"
        body = error_text(code)
    header = f"🎓 {title[:120]}\n📅 {period}"
    text = "\n\n".join(part for part in (
        header, cached, body, f"История курса\n{history}",
    ) if part)
    chunks = [
        [chat_id, part, code] for part in split_message(text) if part.strip()
    ]
    return chunks, code


def build_router(config: dict, queue: RequestQueue) -> Router:
    router = Router()
    busy: set[int] = set()
    zone = config["timezone"]

    async def screen(message, state, step, title, rows, *, edit=False):
        token = token_hex(6)
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text=label, callback_data=f"u1:{token}:{action}")
             for label, action in row]
            for row in rows
        ])
        if edit:
            panel = await message.edit_text(title, reply_markup=keyboard)
        else:
            panel = await message.answer(title, reply_markup=keyboard)
        await state.set_state(f"summary:{step}")
        await state.update_data(token=token, panel_id=panel.message_id)

    async def show_courses(message, state, *, edit=False):
        data = await state.get_data()
        courses = data["courses"]
        selected = data["selected"]
        page = data["page"]
        start = page * PAGE_SIZE
        rows = [
            [(f"{'✅' if chat_id in selected else '⬜'} {title[:48]}", f"toggle:{chat_id}")]
            for chat_id, title in list(courses.items())[start:start + PAGE_SIZE]
        ]
        navigation = []
        if page:
            navigation.append(("‹ Назад", f"page:{page - 1}"))
        if start + PAGE_SIZE < len(courses):
            navigation.append(("Дальше ›", f"page:{page + 1}"))
        if navigation:
            rows.append(navigation)
        if selected:
            rows.append([(f"Готово · {len(selected)}", "periods")])
        rows.append([("Закрыть", "cancel")])
        hint = "Отметьте один или несколько курсов."
        if data["check_failed"]:
            hint += "\nЧасть курсов может отсутствовать: проверка доступа временно недоступна."
        await screen(message, state, "courses", f"🎓 Курсы\n\n{hint}", rows, edit=edit)

    async def show_periods(message, state, *, edit=True):
        rows = [
            [(PERIODS["today"], "period:today"), (PERIODS["yesterday"], "period:yesterday")],
            [(PERIODS["week"], "period:week")],
            [(PERIODS["custom"], "period:custom")],
            [("‹ К курсам", "courses")],
        ]
        await screen(message, state, "periods", "📅 За какой период нужна сводка?", rows, edit=edit)

    async def show_types(message, state, *, edit=False):
        data = await state.get_data()
        selected_type = data["summary_type"]
        rows = [
            [(f"{'✓ ' if kind == selected_type else ''}{label}", f"type:{kind}")]
            for kind, (label, _) in TYPES.items()
        ]
        rows.append([("‹ К периоду", "periods")])
        await screen(message, state, "types", "🗂 Что включить в сводку?", rows, edit=edit)

    async def confirm(message, state, summary_type, *, edit=True):
        data = await state.get_data()
        selected = data["selected"]
        titles = [data["courses"][chat_id][:60] for chat_id in selected[:12]]
        if len(selected) > len(titles):
            titles.append(f"и ещё {len(selected) - len(titles)}")
        text = (
            "📋 Проверьте выбор\n\n"
            f"Курсы · {', '.join(titles)}\n"
            f"Период · {data['period_label']}\n"
            f"Тип · {TYPES[summary_type][0]}"
        )
        await state.update_data(summary_type=summary_type)
        await screen(message, state, "confirm", text, [
            [("Получить сводку", "run")],
            [("‹ К типу сводки", "types"), ("Закрыть", "cancel")],
        ], edit=edit)

    async def start(message, state, user_id, initial, *, previous=None, action="courses"):
        await state.clear()
        active = await queue.active_status(user_id)
        if active:
            await message.answer(STATUSES[active])
            return
        courses, check_failed = await available_courses(message.bot, user_id)
        if not courses:
            if check_failed:
                await message.answer(
                    error_text("access_check_failed"),
                    reply_markup=error_keyboard("access_check_failed"),
                )
            else:
                await message.answer(
                    "Пока нет доступных курсов. Если бот уже добавлен в ваш учебный чат, "
                    "попросите администратора проверить его настройки."
                )
            return
        preferences = None if previous else await asyncio.to_thread(db.get_user_preferences, user_id)
        stored_selection = previous["selected"] if previous else preferences.chat_ids if preferences else ()
        summary_type = previous["summary_type"] if previous else preferences.summary_type if preferences else "full"
        selected = [chat_id for chat_id in stored_selection if chat_id in courses]
        course_query = course_aliases.parse(initial)
        if course_query is not None and previous is None:
            names, initial = course_query
            selected, needs_choice = course_aliases.resolve(names, courses)
            if needs_choice:
                await message.answer(
                    "Уточните курс кнопками. Проверьте уже отмеченные курсы."
                )
        await state.set_data({
            **(previous or {}),
            "courses": courses,
            "check_failed": check_failed,
            "selected": selected,
            "summary_type": summary_type,
            "page": 0,
            "user_request": initial,
        })
        if action != "courses" and len(selected) != len(stored_selection):
            code = "access_check_failed" if check_failed else "access_changed"
            await message.answer(error_text(code))
        elif action == "retry":
            await confirm(message, state, summary_type, edit=False)
            return
        elif action == "period":
            await show_periods(message, state, edit=False)
            return
        await show_courses(message, state)

    @router.callback_query(F.data.startswith("u3:"))
    async def recover_request(query: CallbackQuery, state: FSMContext) -> None:
        message = query.message
        if not isinstance(message, Message) or message.chat.type != ChatType.PRIVATE:
            await query.answer()
            return
        user_id = query.from_user.id
        if user_id in busy:
            await query.answer("Подождите немного.")
            return
        busy.add(user_id)
        try:
            await query.answer()
            if query.data == "u3:start":
                await start(message, state, user_id, "")
                return
            _, action, request_id = query.data.split(":", 2)
            payload = await queue.recovery_payload(request_id, user_id)
            if action not in {"retry", "period", "courses"} or not payload:
                await message.answer("Этот запрос уже недоступен. Начните новый через /summary.")
                return
            await start(message, state, user_id, payload["user_request"], previous=payload, action=action)
        except SummaryError as error:
            await message.answer(
                error_text(error.code), reply_markup=error_keyboard(error.code)
            )
        except sqlite3.Error:
            await message.answer(error_text("database"), reply_markup=error_keyboard("database"))
        finally:
            busy.discard(user_id)

    @router.callback_query(F.data.startswith("u2:"))
    async def cancel_request(query: CallbackQuery) -> None:
        message = query.message
        if not isinstance(message, Message) or message.chat.type != ChatType.PRIVATE:
            await query.answer()
            return
        cancelled = await queue.cancel(
            message.bot, query.from_user.id, query.data.removeprefix("u2:")
        )
        await query.answer(
            "Запрос отменён." if cancelled else "Этот запрос уже обрабатывается или завершён."
        )

    @router.callback_query(F.data.startswith("u1:"))
    async def handle_button(query: CallbackQuery, state: FSMContext) -> None:
        message = query.message
        if not isinstance(message, Message) or message.chat.type != ChatType.PRIVATE:
            await query.answer()
            return
        user_id = query.from_user.id
        if user_id in busy:
            await query.answer("Подождите немного.")
            return
        busy.add(user_id)
        try:
            _, token, action = query.data.split(":", 2)
            step = await state.get_state()
            data = await state.get_data()
            if token != data.get("token") or message.message_id != data.get("panel_id"):
                await query.answer("Эта кнопка устарела. Начните заново: /summary.")
                return
            await query.answer()
            if action == "cancel":
                await state.clear()
                await message.edit_text("Выбор закрыт. Чтобы начать снова, отправьте /summary.")
            elif step == "summary:courses" and action.startswith("toggle:"):
                value = action.removeprefix("toggle:")
                chat_id = next((key for key in data["courses"] if str(key) == value), None)
                if chat_id is not None:
                    selected = data["selected"].copy()
                    if chat_id in selected:
                        selected.remove(chat_id)
                    else:
                        selected.append(chat_id)
                    await state.update_data(selected=selected)
                    await show_courses(message, state, edit=True)
            elif step == "summary:courses" and action.startswith("page:"):
                value = action.removeprefix("page:")
                pages = range((len(data["courses"]) + PAGE_SIZE - 1) // PAGE_SIZE)
                page = next((index for index in pages if str(index) == value), None)
                if page is not None:
                    await state.update_data(page=page)
                    await show_courses(message, state, edit=True)
            elif step == "summary:periods" and action == "courses":
                await show_courses(message, state, edit=True)
            elif step == "summary:courses" and action == "periods" and data["selected"]:
                try:
                    period = extract_period(data["user_request"], zone)
                except ValueError:
                    period = None
                if period and not data.get("period_start"):
                    start_date = datetime.datetime.fromisoformat(
                        period["period_start"]
                    ).astimezone(zone)
                    end_date = datetime.datetime.fromisoformat(
                        period["period_end"]
                    ).astimezone(zone)
                    label = f"{start_date:%d.%m.%Y %H:%M} — {end_date:%d.%m.%Y %H:%M}"
                    await state.update_data(**period, period_label=label)
                    await show_types(message, state, edit=True)
                else:
                    await show_periods(message, state)
            elif step in {"summary:custom", "summary:types"} and action == "periods":
                await show_periods(message, state)
            elif step == "summary:periods" and action.startswith("period:"):
                key = action.removeprefix("period:")
                if key == "custom":
                    await screen(message, state, "custom", f"📅 Ваш период\n\n{CUSTOM_PERIOD_HINT}\nЧасовой пояс · {zone.key}", [
                        [("‹ К периоду", "periods")],
                    ], edit=True)
                elif key in PERIODS:
                    label = PERIODS[key]
                    period = extract_period(label, zone)
                    await state.update_data(**period, period_label=label)
                    await show_types(message, state, edit=True)
            elif step == "summary:types" and action.startswith("type:") and action[5:] in TYPES:
                await confirm(message, state, action.removeprefix("type:"))
            elif step == "summary:confirm" and action == "types":
                await show_types(message, state, edit=True)
            elif step == "summary:confirm" and action == "run":
                payload = {
                    key: data[key] for key in (
                        "selected", "summary_type", "user_request",
                        "period_start", "period_end", "period_label",
                    )
                }
                accepted = await queue.submit(
                    message.bot, token, user_id, message.chat.id, message.message_id, payload,
                )
                await state.clear()
                if not accepted:
                    active = await queue.active_status(user_id)
                    await message.answer(STATUSES[active] if active else "Этот запрос уже принят.")
        except sqlite3.Error:
            await message.answer(error_text("database"), reply_markup=error_keyboard("database"))
        except Exception as error:
            logging.getLogger(__name__).warning("Ошибка кнопки сводки: %s", type(error).__name__)
            await state.clear()
            await message.answer("Не удалось продолжить. Откройте /summary заново.")
        finally:
            busy.discard(user_id)

    @router.message()
    async def handle(message: Message, state: FSMContext) -> None:
        if message.chat.type != ChatType.PRIVATE or message.from_user is None:
            await message.answer("Для запроса сводки напишите боту в личные сообщения.")
            return
        text = (message.text or "").strip()
        parts = text.split(maxsplit=1)
        command = parts[0].split("@")[0].lower() if parts else ""
        if command in {"/start", "/help"}:
            await message.answer(HELP)
            return
        user_id = message.from_user.id
        if user_id in busy:
            await message.answer("Предыдущий запрос ещё обрабатывается.")
            return
        busy.add(user_id)
        try:
            if command == "/cancel":
                await state.clear()
                if await queue.cancel(message.bot, user_id):
                    await message.answer(STATUSES["cancelled"])
                elif await queue.active_status(user_id) == "running":
                    await message.answer("Запрос уже обрабатывается. Отменить можно только до начала.")
                else:
                    await message.answer("Выбор закрыт. Чтобы начать снова, отправьте /summary.")
            elif len(text) > 4000:
                await message.answer("Сократите запрос до 4000 символов.")
            elif command.startswith("/") and command != "/summary":
                await message.answer("Неизвестная команда. Список команд: /help.")
            elif command == "/summary":
                await start(message, state, user_id, parts[1] if len(parts) == 2 else "")
            elif await state.get_state() == "summary:custom":
                try:
                    period = parse_custom_period(text, zone)
                except ValueError as error:
                    await message.answer(str(error))
                    return
                await state.update_data(**period, period_label=text)
                await show_types(message, state)
            elif await state.get_state():
                await message.answer("Продолжите кнопками под сообщением или отправьте /cancel.")
            elif text:
                await start(message, state, user_id, text)
            else:
                await message.answer("Чтобы получить сводку, отправьте /summary.")
        except sqlite3.Error:
            await message.answer(error_text("database"), reply_markup=error_keyboard("database"))
        except Exception as error:
            logging.getLogger(__name__).warning("Ошибка обработчика: %s", type(error).__name__)
            await state.clear()
            await message.answer("Не удалось обработать запрос. Начните заново: /summary.")
        finally:
            busy.discard(user_id)

    return router
