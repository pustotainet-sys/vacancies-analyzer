"""Карточки фильтров: отдельное сообщение на фильтр, все фильтры равноправны."""

import asyncio
import itertools
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import bot
import jobs
import storage

CHAT_ID = 42
FULL_CARD_ACTIONS = ["top", "vacs", "trend", "diff", "collect", "area", "area", "edit", "del"]


def _fake_bot():
    message_ids = itertools.count(100)
    return SimpleNamespace(
        send_message=AsyncMock(side_effect=lambda *args, **kwargs: SimpleNamespace(
            message_id=next(message_ids))),
        edit_message_text=AsyncMock(),
        delete_messages=AsyncMock(),
    )


@pytest.fixture
def chat():
    with closing(storage.connect(":memory:")) as conn:
        storage.init_schema(conn)
        storage.register_user(conn, CHAT_ID)
        storage.get_chat_state(conn, CHAT_ID, bot.STATE_DEFAULTS)
        context = SimpleNamespace(application=SimpleNamespace(bot_data={"conn": conn}),
                                  bot=_fake_bot(), chat_data={})
        yield conn, context


def _save(conn, *pairs):
    for query, area in pairs:
        storage.save_filter(conn, CHAT_ID, query, area)


def _state(conn):
    return storage.get_chat_state(conn, CHAT_ID, bot.STATE_DEFAULTS)


def _press(context, data, message_id=7):
    callback = SimpleNamespace(
        data=data, message=SimpleNamespace(chat=SimpleNamespace(id=CHAT_ID), message_id=message_id),
        answer=AsyncMock(), edit_message_text=AsyncMock(), edit_message_reply_markup=AsyncMock())
    asyncio.run(bot.on_callback(SimpleNamespace(callback_query=callback, effective_user=None),
                                context))
    return callback


def _callbacks(keyboard):
    return [button.callback_data for row in keyboard.inline_keyboard for button in row]


def _sent_texts(context):
    return [call.args[1] if len(call.args) > 1 else call.kwargs["text"]
            for call in context.bot.send_message.await_args_list]


@pytest.mark.parametrize(("query", "area"), [
    pytest.param("python", "all", id="world"),
    pytest.param("python", "113", id="russia"),
    pytest.param("агентные системы", "all", id="cyrillic"),
    pytest.param("x" * 64, "113", id="longest-query"),
])
def test_every_card_has_full_action_set_bound_to_its_filter(query, area):
    # Arrange
    token = bot._saved_filter_token(query, area)
    # Act
    callbacks = _callbacks(bot.filter_card_kb(query, area))
    # Assert
    actions = [bot._parse_card_cb(data)[0] for data in callbacks]
    assert actions == FULL_CARD_ACTIONS, f"набор кнопок карточки: {actions}"
    assert all(bot._parse_card_cb(data)[1] == token for data in callbacks), (
        f"кнопка карточки привязана к чужому фильтру: {callbacks}")
    assert all(len(data.encode()) <= 64 for data in callbacks), callbacks


@pytest.mark.parametrize(("snapshot", "status", "expected"), [
    pytest.param({"ts_msk": "14.12 11:50", "vacancy_count": 512}, None,
                 "Данные от 14.12 11:50 · вакансий: 512", id="has-data"),
    pytest.param(None, "running", "Идёт первый сбор вакансий…", id="running"),
    pytest.param(None, "queued", "Идёт первый сбор вакансий…", id="queued"),
    pytest.param(None, None, "Данных пока нет — нажмите «⟳ Обновить данные».", id="no-data"),
    pytest.param(None, "error", "Данных пока нет — нажмите «⟳ Обновить данные».", id="error"),
])
def test_card_text_shows_filter_and_data_state(snapshot, status, expected):
    # Act
    lines = bot.filter_card_text("python", "all", snapshot, status).splitlines()
    # Assert
    assert lines == ["🔍 python · Весь мир", expected], f"текст карточки: {lines}"


@pytest.mark.parametrize(("pairs", "expected_settings_rows"), [
    pytest.param([], 0, id="no-filters-only-new-request"),
    pytest.param([("python", "all")], 2, id="one-filter"),
    pytest.param([("python", "all"), ("ai ии", "all"), ("python", "113")], 2,
                 id="three-filters"),
])
def test_filters_send_card_per_filter_and_settings(chat, pairs, expected_settings_rows):
    # Arrange
    conn, context = chat
    _save(conn, *pairs)
    # Act
    asyncio.run(bot._send_filter_cards(context, CHAT_ID))
    # Assert
    calls = context.bot.send_message.await_args_list
    assert len(calls) == len(pairs) + 1, f"ожидалась карточка на фильтр и настройки: {calls}"
    for call in calls[:-1]:
        actions = [bot._parse_card_cb(data)[0] for data in _callbacks(call.kwargs["reply_markup"])]
        assert actions == FULL_CARD_ACTIONS, f"у фильтра неполный набор кнопок: {actions}"
    footer = _callbacks(calls[-1].kwargs["reply_markup"])
    assert footer[-1] == "text:custom", footer
    assert len(footer) - 1 == 3 * expected_settings_rows, f"настройки в подвале: {footer}"
    cards = context.chat_data[bot.CARD_CHAT_KEY]["cards"]
    assert set(cards) == {bot._saved_filter_token(*pair) for pair in pairs}, cards


def test_reopening_filters_deletes_previous_cards(chat):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"))
    asyncio.run(bot._send_filter_cards(context, CHAT_ID))
    first_ids = [*context.chat_data[bot.CARD_CHAT_KEY]["cards"].values(),
                 context.chat_data[bot.CARD_CHAT_KEY]["footer"]]
    # Act
    asyncio.run(bot._send_filter_cards(context, CHAT_ID))
    # Assert
    deleted = context.bot.delete_messages.await_args.args[1]
    assert deleted == sorted(first_ids), f"удалены не прежние карточки: {deleted}"


@pytest.mark.parametrize("action", ["top", "vacs", "trend", "diff", "collect", "relm"])
def test_card_action_runs_for_its_own_filter(chat, monkeypatch, action):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"))
    storage.set_chat_state(conn, CHAT_ID, period_days=60, top_n=10)
    ran = []
    monkeypatch.setattr(bot, "_run_card_action", AsyncMock(
        side_effect=lambda ctx, chat_id, name, view: ran.append((name, view))))
    # Act
    _press(context, bot._card_cb(action, "golang", "113"))
    # Assert
    assert len(ran) == 1, ran
    name, view = ran[0]
    assert (name, view["query_text"], view["area"]) == (action, "golang", "113"), ran
    assert (view["period_days"], view["top_n"]) == (60, 10), "не применены общие настройки"


@pytest.mark.parametrize(("data", "field", "expected"), [
    pytest.param("set:period:60", "period_days", 60, id="period-60"),
    pytest.param("set:period:90", "period_days", 90, id="period-90"),
    pytest.param("set:period:45", "period_days", 30, id="period-unknown-ignored"),
    pytest.param("set:topn:10", "top_n", 10, id="top-10"),
    pytest.param("set:topn:30", "top_n", 30, id="top-30"),
    pytest.param("set:topn:x", "top_n", 15, id="top-garbage-ignored"),
    pytest.param("set:topn", "top_n", 15, id="top-missing-ignored"),
    pytest.param("set:other:10", "top_n", 15, id="unknown-field-ignored"),
])
def test_settings_buttons_change_shared_state(chat, data, field, expected):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"))
    # Act
    callback = _press(context, data)
    # Assert
    assert _state(conn)[field] == expected, f"{field}: {_state(conn)[field]}"
    changed = expected != bot.STATE_DEFAULTS[field]
    assert callback.edit_message_reply_markup.await_count == int(changed), (
        "клавиатура настроек должна обновляться только при смене значения")


def test_delete_asks_confirmation_first(chat):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"))
    # Act
    callback = _press(context, bot._card_cb("del", "python", "all"))
    # Assert
    actions = [bot._parse_card_cb(data)[0]
               for data in _callbacks(callback.edit_message_text.await_args.kwargs["reply_markup"])]
    assert actions == ["delok", "show"], actions
    assert storage.user_saved_filters(conn, CHAT_ID) == [("python", "all")], "удалено без подтверждения"


@pytest.mark.parametrize("deleted", [("golang", "113"), ("python", "all")])
def test_confirmed_delete_removes_only_that_filter(chat, deleted):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"))
    # Act
    _press(context, bot._card_cb("delok", *deleted), message_id=7)
    # Assert
    remaining = storage.user_saved_filters(conn, CHAT_ID)
    assert deleted not in remaining and len(remaining) == 1, remaining
    assert 7 in context.bot.delete_messages.await_args.args[1], "старая карточка не удалена"
    assert len(_sent_texts(context)) == 2, _sent_texts(context)


@pytest.mark.parametrize(("existing", "expected_saved", "expected_notice"), [
    pytest.param([("python", "all")], [("python", "113")], None, id="moves-filter"),
    pytest.param([("python", "all"), ("python", "113")], [("python", "all"), ("python", "113")],
                 "Фильтр «python» · Россия уже есть.", id="target-exists"),
])
def test_region_on_card_moves_filter(chat, monkeypatch, existing, expected_saved, expected_notice):
    # Arrange
    conn, context = chat
    _save(conn, *existing)
    monkeypatch.setattr(bot, "_wake_workers", lambda ctx: None)
    # Act
    _press(context, bot._card_cb("area", "python", "all", "113"))
    # Assert
    assert storage.user_saved_filters(conn, CHAT_ID) == expected_saved, (
        storage.user_saved_filters(conn, CHAT_ID))
    texts = _sent_texts(context)
    assert (texts[0] == expected_notice) if expected_notice else texts[0].startswith(
        "🔍 python · Россия"), texts


@pytest.mark.parametrize("data", [
    pytest.param(bot._card_cb("top", "rust", "all"), id="deleted-filter"),
    pytest.param("fc:top", id="truncated"),
    pytest.param("fc:top:deadbeef:1:2", id="too-long"),
])
def test_stale_card_button_resends_cards_and_keeps_pressed_message(chat, monkeypatch, data):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"))
    monkeypatch.setattr(bot, "_run_card_action", AsyncMock())
    # Act
    _press(context, data, message_id=7)
    # Assert
    bot._run_card_action.assert_not_awaited()
    assert _sent_texts(context)[0].startswith("Этот фильтр уже удалён"), _sent_texts(context)
    assert not context.bot.delete_messages.await_count, "удалено сообщение с результатом"


@pytest.mark.parametrize("action", ["use", "show", "period", "topn"])
def test_old_card_buttons_rerender_card(chat, action):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"))
    # Act
    callback = _press(context, bot._card_cb(action, "python", "all", "60"))
    # Assert
    kwargs = callback.edit_message_text.await_args.kwargs
    assert kwargs["text"].startswith("🔍 python · Весь мир"), kwargs
    assert _state(conn)["period_days"] == 30, "кнопка старой карточки изменила настройки"


@pytest.mark.parametrize("data", [
    "flt", "track", "delete_filter", "edit_area", "saved:0:abcd1234", "move:113",
    "area:all", "period:60", "topn:10", "top", "vacs", "trend", "diff", "collect",
    "re_llm", "home",
])
def test_old_menu_buttons_open_cards_without_side_effects(chat, monkeypatch, data):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"))
    monkeypatch.setattr(bot, "_submit", AsyncMock())
    # Act
    _press(context, data)
    # Assert
    texts = _sent_texts(context)
    assert any(text.startswith("🔍 python · Весь мир") for text in texts), texts
    bot._submit.assert_not_awaited()
    assert _state(conn)["period_days"] == 30, "старая кнопка изменила настройки"


@pytest.mark.parametrize("button", [*bot.LEGACY_REPLY_BUTTONS[:-1]])
def test_old_bottom_buttons_replace_keyboard_and_open_cards(chat, button):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"))
    update = SimpleNamespace(message=SimpleNamespace(text=button),
                             effective_chat=SimpleNamespace(id=CHAT_ID), effective_user=None)
    # Act
    asyncio.run(bot.on_reply_button(update, context))
    # Assert
    first = context.bot.send_message.await_args_list[0]
    keyboard = [b for row in first.kwargs["reply_markup"].keyboard for b in row]
    assert first.args[1] == bot.CARDS_HINT, first
    assert [b.text for b in keyboard] == ["⚙️ Фильтры", "ℹ️ Статус"], keyboard
    assert _sent_texts(context)[1].startswith("🔍 python · Весь мир"), _sent_texts(context)


def test_status_lists_every_filter(chat):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"))
    storage.write_snapshot(conn, {"query_text": "python", "area": "all", "method": "llm"},
                           {"n": 3, "df": {}, "source": {}, "cooccur": {}}, [])
    update = SimpleNamespace(effective_chat=SimpleNamespace(id=CHAT_ID), effective_user=None,
                             message=SimpleNamespace(text="ℹ️ Статус"))
    # Act
    asyncio.run(bot.cmd_status(update, context))
    # Assert
    text = "\n".join(_sent_texts(context))
    assert "Фильтры (2):" in text, text
    assert "🔍 python / Весь мир" in text and "🔍 golang / Россия" in text, text
    assert "анализ: llm" in text, text
    assert "данных пока нет" in text, text
    assert "активный" not in text.lower(), text


@pytest.mark.parametrize("chat_state_query", ["", "python", "golang"])
def test_finished_collect_sends_top_to_every_requester(chat, chat_state_query):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"))
    storage.set_chat_state(conn, CHAT_ID, query_text=chat_state_query)
    job_id, _, _ = jobs.enqueue(conn, "collect", "python", "all", 100, "llm", CHAT_ID)
    run_id = storage.write_snapshot(conn, {"query_text": "python", "area": "all", "method": "llm"},
                                    {"n": 1, "df": {"Git": 1}, "source": {}, "cooccur": {}}, [])
    app = SimpleNamespace(bot_data={"conn": conn}, bot=context.bot)
    job = {"job_id": job_id, "kind": "collect", "query_text": "python", "area": "all"}
    # Act
    asyncio.run(bot._announce_result(app, job, {"status": "ok", "method": "llm", "n": 1,
                                                "new": 1, "reused": 0, "run_id": run_id}))
    # Assert
    last = context.bot.send_message.await_args_list[-1]
    assert "Топ требований: python / Весь мир" in last.args[1], last
    callbacks = _callbacks(last.kwargs["reply_markup"])
    assert bot._card_cb("top", "python", "all") in callbacks, (
        f"кнопки под топом не привязаны к его фильтру: {callbacks}")


@pytest.mark.parametrize("presses", [1, 2, 3])
def test_filters_button_replaces_old_bottom_keyboard_once(chat, presses):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"))
    update = SimpleNamespace(message=SimpleNamespace(text="⚙️ Фильтры"),
                             effective_chat=SimpleNamespace(id=CHAT_ID), effective_user=None)
    # Act
    for _ in range(presses):
        asyncio.run(bot.on_reply_button(update, context))
    # Assert
    notices = [call for call in context.bot.send_message.await_args_list
               if call.args[1:] == (bot.REPLY_KB_UPDATED_TEXT,)]
    assert len(notices) == 1, f"уведомлений об обновлении меню: {len(notices)}"
    keyboard = [b.text for row in notices[0].kwargs["reply_markup"].keyboard for b in row]
    assert keyboard == ["⚙️ Фильтры", "ℹ️ Статус"], keyboard
    cards = [text for text in _sent_texts(context) if text.startswith("🔍 python")]
    assert len(cards) == presses, f"карточки должны приходить на каждое нажатие: {cards}"


def test_status_carries_new_bottom_keyboard(chat):
    # Arrange
    conn, context = chat
    update = SimpleNamespace(effective_chat=SimpleNamespace(id=CHAT_ID), effective_user=None,
                             message=SimpleNamespace(text="ℹ️ Статус"))
    # Act
    asyncio.run(bot.cmd_status(update, context))
    # Assert
    markup = context.bot.send_message.await_args_list[-1].kwargs["reply_markup"]
    assert [b.text for row in markup.keyboard for b in row] == ["⚙️ Фильтры", "ℹ️ Статус"], markup
