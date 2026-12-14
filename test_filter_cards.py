"""Карточки фильтров: отдельное сообщение на фильтр, действия в активной карточке."""

import asyncio
import itertools
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import bot
import storage

CHAT_ID = 42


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


def _save(conn, *pairs, active=None):
    for query, area in pairs:
        storage.save_filter(conn, CHAT_ID, query, area)
    if active is not None:
        storage.set_chat_state(conn, CHAT_ID, query_text=active[0], area=active[1])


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


STATE = {"query_text": "python", "area": "all", "period_days": 30, "top_n": 15}


@pytest.mark.parametrize(("query", "area", "expected_actions"), [
    pytest.param("python", "all", ["top", "vacs", "trend", "diff", "collect", "area", "area",
                                   "period", "period", "period", "topn", "topn", "topn",
                                   "edit", "del"], id="active-has-all-actions"),
    pytest.param("python", "113", ["use", "edit", "del"], id="same-query-other-region"),
    pytest.param("golang", "all", ["use", "edit", "del"], id="other-query"),
])
def test_card_keyboard_depends_on_active(query, area, expected_actions):
    # Arrange
    token = bot._saved_filter_token(query, area)
    # Act
    callbacks = _callbacks(bot.filter_card_kb(query, area, STATE))
    # Assert
    actions = [bot._parse_card_cb(data)[0] for data in callbacks]
    assert actions == expected_actions, f"набор кнопок карточки: {actions}"
    assert all(bot._parse_card_cb(data)[1] == token for data in callbacks), (
        f"кнопка карточки привязана к чужому фильтру: {callbacks}")
    assert all(len(data.encode()) <= 64 for data in callbacks), callbacks


@pytest.mark.parametrize(("query", "area", "expected_lines"), [
    pytest.param("python", "all", ["▶️ Активный фильтр", "🔍 python · Весь мир",
                                   "Тренд за 30 дн. · топ-15"], id="active-shows-settings"),
    pytest.param("golang", "113", ["Фильтр", "🔍 golang · Россия"], id="inactive-is-compact"),
])
def test_card_text_marks_active_filter(query, area, expected_lines):
    # Arrange
    snapshot = {"ts_msk": "14.12 11:50", "vacancy_count": 512}
    # Act
    text = bot.filter_card_text(query, area, STATE, snapshot)
    # Assert
    lines = text.splitlines()
    assert all(line in lines for line in expected_lines), f"текст карточки: {lines}"
    assert "Данные от 14.12 11:50 · вакансий: 512" in lines, lines
    assert ("Тренд за 30 дн. · топ-15" in lines) == (query == "python"), lines


@pytest.mark.parametrize(("snapshot", "status", "expected"), [
    pytest.param(None, "running", "Идёт первый сбор вакансий…", id="running"),
    pytest.param(None, "queued", "Идёт первый сбор вакансий…", id="queued"),
    pytest.param(None, None, "Данных пока нет — нажмите «⟳ Обновить данные».", id="no-data"),
    pytest.param(None, "error", "Данных пока нет — нажмите «⟳ Обновить данные».", id="error"),
])
def test_card_text_explains_missing_data(snapshot, status, expected):
    # Act
    text = bot.filter_card_text("python", "all", STATE, snapshot, status)
    # Assert
    assert expected in text.splitlines(), text


@pytest.mark.parametrize(("pairs", "expected_footer"), [
    pytest.param([], bot.NO_FILTERS_TEXT, id="no-filters"),
    pytest.param([("python", "all")], bot.ADD_FILTER_TEXT, id="one-filter"),
    pytest.param([("python", "all"), ("ai ии", "all"), ("python", "113")], bot.ADD_FILTER_TEXT,
                 id="three-filters"),
])
def test_filters_send_card_per_filter_and_footer(chat, pairs, expected_footer):
    # Arrange
    conn, context = chat
    _save(conn, *pairs, active=pairs[0] if pairs else None)
    # Act
    asyncio.run(bot._send_filter_cards(context, CHAT_ID))
    # Assert
    texts = _sent_texts(context)
    assert len(texts) == len(pairs) + 1, f"ожидалась карточка на фильтр и подвал: {texts}"
    assert texts[-1] == expected_footer, texts
    cards = context.chat_data[bot.CARD_CHAT_KEY]["cards"]
    assert set(cards) == {bot._saved_filter_token(*pair) for pair in pairs}, cards
    active_cards = [text for text in texts if text.startswith("▶️")]
    assert len(active_cards) == (1 if pairs else 0), f"активных карточек: {active_cards}"


def test_reopening_filters_deletes_previous_cards(chat):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"), active=("python", "all"))
    asyncio.run(bot._send_filter_cards(context, CHAT_ID))
    first_ids = [*context.chat_data[bot.CARD_CHAT_KEY]["cards"].values(),
                 context.chat_data[bot.CARD_CHAT_KEY]["footer"]]
    # Act
    asyncio.run(bot._send_filter_cards(context, CHAT_ID))
    # Assert
    deleted = context.bot.delete_messages.await_args.args[1]
    assert deleted == sorted(first_ids), f"удалены не прежние карточки: {deleted}"


@pytest.mark.parametrize("action", ["top", "vacs", "trend", "diff", "collect"])
def test_card_action_activates_own_filter_then_runs(chat, monkeypatch, action):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"), active=("python", "all"))
    ran = []
    monkeypatch.setattr(bot, "_run_card_action", AsyncMock(
        side_effect=lambda ctx, chat_id, name: ran.append((name, _state(conn)["query_text"]))))
    # Act
    _press(context, bot._card_cb(action, "golang", "113"))
    # Assert
    assert ran == [(action, "golang")], f"действие выполнено не по фильтру карточки: {ran}"
    assert str(_state(conn)["area"]) == "113", _state(conn)


@pytest.mark.parametrize(("action", "arg", "field", "expected"), [
    pytest.param("period", "60", "period_days", 60, id="period-60"),
    pytest.param("period", "90", "period_days", 90, id="period-90"),
    pytest.param("period", "45", "period_days", 30, id="period-unknown-ignored"),
    pytest.param("topn", "10", "top_n", 10, id="top-10"),
    pytest.param("topn", "30", "top_n", 30, id="top-30"),
    pytest.param("topn", "x", "top_n", 15, id="top-garbage-ignored"),
    pytest.param("topn", None, "top_n", 15, id="top-missing-ignored"),
])
def test_card_settings_change_shared_state(chat, action, arg, field, expected):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), active=("python", "all"))
    # Act
    _press(context, bot._card_cb(action, "python", "all", arg))
    # Assert
    assert _state(conn)[field] == expected, f"{field}: {_state(conn)[field]}"


def test_switching_active_rerenders_previous_card(chat):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"), active=("python", "all"))
    asyncio.run(bot._send_filter_cards(context, CHAT_ID))
    cards = context.chat_data[bot.CARD_CHAT_KEY]["cards"]
    python_id = cards[bot._saved_filter_token("python", "all")]
    golang_id = cards[bot._saved_filter_token("golang", "113")]
    # Act
    _press(context, bot._card_cb("use", "golang", "113"), message_id=golang_id)
    # Assert
    edits = {call.kwargs["message_id"]: call.kwargs["text"]
             for call in context.bot.edit_message_text.await_args_list}
    assert edits[golang_id].startswith("▶️ Активный фильтр"), edits
    assert edits[python_id].startswith("Фильтр\n"), edits
    assert _state(conn)["query_text"] == "golang", _state(conn)


def test_delete_asks_confirmation_first(chat):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), active=("python", "all"))
    # Act
    callback = _press(context, bot._card_cb("del", "python", "all"))
    # Assert
    actions = [bot._parse_card_cb(data)[0]
               for data in _callbacks(callback.edit_message_text.await_args.kwargs["reply_markup"])]
    assert actions == ["delok", "show"], actions
    assert storage.user_saved_filters(conn, CHAT_ID) == [("python", "all")], "удалено без подтверждения"


@pytest.mark.parametrize(("deleted", "expected_active"), [
    pytest.param(("golang", "113"), ("python", "all"), id="inactive-keeps-active"),
    pytest.param(("python", "all"), ("golang", "113"), id="active-selects-remaining"),
])
def test_confirmed_delete_removes_filter_and_resends_cards(chat, deleted, expected_active):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), ("golang", "113"), active=("python", "all"))
    # Act
    _press(context, bot._card_cb("delok", *deleted), message_id=7)
    # Assert
    assert deleted not in storage.user_saved_filters(conn, CHAT_ID), "фильтр не удалён"
    state = _state(conn)
    assert (state["query_text"], str(state["area"])) == expected_active, state
    assert 7 in context.bot.delete_messages.await_args.args[1], "старая карточка не удалена"
    assert len(_sent_texts(context)) == 2, _sent_texts(context)


def test_region_on_card_moves_filter_and_resends_cards(chat, monkeypatch):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), active=("python", "all"))
    monkeypatch.setattr(bot, "_wake_workers", lambda ctx: None)
    # Act
    _press(context, bot._card_cb("area", "python", "all", "113"))
    # Assert
    assert storage.user_saved_filters(conn, CHAT_ID) == [("python", "113")], (
        storage.user_saved_filters(conn, CHAT_ID))
    assert _sent_texts(context)[0].startswith("▶️ Активный фильтр\n🔍 python · Россия"), (
        _sent_texts(context))


@pytest.mark.parametrize("data", [
    pytest.param(bot._card_cb("top", "rust", "all"), id="deleted-filter"),
    pytest.param("fc:top", id="truncated"),
    pytest.param("fc:top:deadbeef:1:2", id="too-long"),
])
def test_stale_card_button_resends_current_cards(chat, monkeypatch, data):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), active=("python", "all"))
    monkeypatch.setattr(bot, "_run_card_action", AsyncMock())
    # Act
    _press(context, data)
    # Assert
    bot._run_card_action.assert_not_awaited()
    assert _sent_texts(context)[0].startswith("Этот фильтр уже удалён"), _sent_texts(context)
    assert _state(conn)["query_text"] == "python", "устаревшая кнопка сменила активный фильтр"


@pytest.mark.parametrize("data", [
    "flt", "track", "delete_filter", "edit_area", "saved:0:abcd1234", "move:113",
    "area:all", "period:60", "topn:10",
])
def test_old_filter_menu_buttons_open_cards(chat, data):
    # Arrange
    conn, context = chat
    _save(conn, ("python", "all"), active=("python", "all"))
    # Act
    _press(context, data)
    # Assert
    texts = _sent_texts(context)
    assert texts[-1] == bot.ADD_FILTER_TEXT, f"не прислан актуальный набор карточек: {texts}"
    assert any(text.startswith("▶️ Активный фильтр") for text in texts), texts
    assert _state(conn)["period_days"] == 30, "старая кнопка изменила настройки"
