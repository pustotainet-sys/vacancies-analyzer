"""Проверки списка вакансий и переходов между карточками Telegram."""

import asyncio
from contextlib import closing
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

import bot
import storage


@pytest.fixture
def vacancy_chat():
    with closing(storage.connect(":memory:")) as conn:
        storage.init_schema(conn)
        chat_id = 42
        storage.register_user(conn, chat_id)
        storage.save_filter(conn, chat_id, "агентные системы", "all")
        storage.get_chat_state(conn, chat_id, bot.STATE_DEFAULTS)
        storage.set_chat_state(conn, chat_id, query_text="агентные системы", area="all")
        context = SimpleNamespace(
            application=SimpleNamespace(bot_data={"conn": conn}),
            bot=SimpleNamespace(send_message=AsyncMock()),
        )
        yield conn, chat_id, context


def _vacancy(vacancy_id, city, *, title="Инженер ИИ", description="Интеграция моделей"):
    return {
        "vac_id": str(vacancy_id),
        "name": title,
        "company": "Компания",
        "area": city,
        "description": description,
        "published_at": "2026-11-01T12:00:00+0300",
        "alternate_url": f"https://hh.ru/vacancy/{vacancy_id}",
    }


def _write_snapshot(conn, vacancies):
    return storage.write_snapshot(
        conn, {"query_text": "агентные системы", "area": "all"},
        {"n": len(vacancies), "df": {}, "source": {}, "cooccur": {}},
        vacancies,
    )


def _press(context, chat_id, data):
    callback = SimpleNamespace(
        data=data, message=SimpleNamespace(chat=SimpleNamespace(id=chat_id)),
        answer=AsyncMock(), edit_message_reply_markup=AsyncMock(),
    )
    update = SimpleNamespace(callback_query=callback, effective_user=None)
    asyncio.run(bot.on_callback(update, context))
    return callback


def _buttons(keyboard):
    return [button for row in keyboard.inline_keyboard for button in row]


def test_list_uses_group_position_and_city_for_singleton(vacancy_chat, monkeypatch):
    # Arrange
    conn, chat_id, context = vacancy_chat
    monkeypatch.setattr(bot, "VACS_LIST_N", 2)
    run_id = _write_snapshot(conn, [
        _vacancy(1, "Казань"), _vacancy(2, "Москва"),
        _vacancy(3, "Пермь", title="Аналитик", description="Анализ данных"),
    ])

    # Act
    _press(context, chat_id, f"vacr:{run_id}")

    # Assert
    message = context.bot.send_message.await_args
    buttons = _buttons(message.kwargs["reply_markup"])
    assert "позиций: 2" in message.args[1], message.args[1]
    assert [button.callback_data for button in buttons] == [
        f"vacg:{run_id}:1:0", f"vacd:{run_id}:3", "flt",
    ], buttons
    assert "2 публ." in buttons[0].text, buttons[0]
    assert "Пермь" in buttons[1].text, buttons[1]
    assert all(len(button.callback_data.encode()) <= 64 for button in buttons), buttons


def test_group_navigation_exposes_every_source_link_without_repeating_message(vacancy_chat, monkeypatch):
    # Arrange
    conn, chat_id, context = vacancy_chat
    monkeypatch.setattr(bot, "VACS_GROUP_PAGE_SIZE", 2)
    run_id = _write_snapshot(conn, [_vacancy(1, "Казань"), _vacancy(2, "Москва"),
                                   _vacancy(3, "Пермь"), _vacancy(4, "Самара"),
                                   _vacancy(5, "Казань")])

    # Act
    _press(context, chat_id, f"vacg:{run_id}:1:0")
    first_message = context.bot.send_message.await_args
    first = _buttons(first_message.kwargs["reply_markup"])
    second_page = _press(context, chat_id, first[-2].callback_data)
    second = _buttons(second_page.edit_message_reply_markup.await_args.kwargs["reply_markup"])
    third_page = _press(context, chat_id, second[-2].callback_data)
    third = _buttons(third_page.edit_message_reply_markup.await_args.kwargs["reply_markup"])
    previous_page = _press(context, chat_id, third[-2].callback_data)
    previous = _buttons(previous_page.edit_message_reply_markup.await_args.kwargs["reply_markup"])

    # Assert
    assert "Интеграция моделей" in first_message.args[1], first_message.args[1]
    assert "Публикаций на hh.ru: 5" in first_message.args[1], first_message.args[1]
    assert [b.url for b in first + second + third if b.url] == [
        f"https://hh.ru/vacancy/{vacancy_id}" for vacancy_id in range(1, 6)
    ], (first, second, third)
    assert [b.text.split(". ", 1)[1].partition(" · ")[0]
            for b in first + second + third if b.url] == [
        "Казань", "Москва", "Пермь", "Самара", "Казань",
    ], (first, second, third)
    assert previous == second, previous
    assert context.bot.send_message.await_count == 1, context.bot.send_message.await_args_list


def test_old_vacancy_callback_displays_city_and_original_link(vacancy_chat):
    # Arrange
    conn, chat_id, context = vacancy_chat
    _write_snapshot(conn, [_vacancy(1, "Ростов-на-Дону")])

    # Act
    _press(context, chat_id, "vac:1")

    # Assert
    message = context.bot.send_message.await_args
    assert "Ростов-на-Дону" in message.args[1], message.args[1]
    assert _buttons(message.kwargs["reply_markup"])[0].url == "https://hh.ru/vacancy/1", (
        "старая кнопка должна вести на исходную публикацию")


@pytest.mark.parametrize("data", [
    pytest.param("vacg:bad:1:0", id="bad-run-id"),
    pytest.param("vacg:99999999999999999999:1:0", id="out-of-range-run-id"),
    pytest.param("vacg:99:1:0", id="missing-run"),
    pytest.param("vacgp:1:1:-1", id="negative-page"),
    pytest.param("vacgp:1:1:+0", id="malformed-page"),
    pytest.param("vacgp:1:1:1000", id="past-last-page"),
    pytest.param("vacgp:1:" + "1" * 64 + ":0", id="oversized-input"),
])
def test_invalid_vacancy_group_callback_offers_to_reopen_the_list(vacancy_chat, data):
    # Arrange
    conn, chat_id, context = vacancy_chat
    _write_snapshot(conn, [_vacancy(1, "Казань"), _vacancy(2, "Москва")])

    # Act
    callback = _press(context, chat_id, data)

    # Assert
    message = context.bot.send_message.await_args
    assert "Откройте список вакансий заново." in message.args[1], message.args[1]
    assert not callback.edit_message_reply_markup.await_count, (
        "испорченная кнопка не должна менять клавиатуру")


@pytest.mark.parametrize(("data", "expected_back"), [
    pytest.param("vacd:{run_id}:1", "vacr:{run_id}", id="from-list-returns-to-list"),
    pytest.param("vac:1", "flt", id="old-button-leads-to-filters"),
    pytest.param("vacd:bad:1", "flt", id="broken-run-id"),
])
def test_vacancy_detail_back_button_knows_its_list(vacancy_chat, data, expected_back):
    # Arrange
    conn, chat_id, context = vacancy_chat
    run_id = _write_snapshot(conn, [_vacancy(1, "Казань")])
    # Act
    _press(context, chat_id, data.format(run_id=run_id))
    # Assert
    message = context.bot.send_message.await_args
    back = _buttons(message.kwargs["reply_markup"])[-1].callback_data
    assert back == expected_back.format(run_id=run_id), back


@pytest.mark.parametrize("data", [
    pytest.param("vacr:999", id="missing-run"),
    pytest.param("vacr:abc", id="garbage"),
    pytest.param("vacr:" + "9" * 30, id="huge-number"),
])
def test_back_to_list_for_unknown_snapshot_opens_filters(vacancy_chat, data):
    # Arrange
    conn, chat_id, context = vacancy_chat
    context.chat_data = {}
    context.bot.send_message = AsyncMock(return_value=SimpleNamespace(message_id=1))
    context.bot.delete_messages = AsyncMock()
    # Act
    _press(context, chat_id, data)
    # Assert
    texts = [call.args[1] if len(call.args) > 1 else call.kwargs["text"]
             for call in context.bot.send_message.await_args_list]
    assert texts[0] == "Снимок не найден — откройте вакансии из фильтра.", texts
    assert texts[1].startswith("🔍 агентные системы · Весь мир"), texts
