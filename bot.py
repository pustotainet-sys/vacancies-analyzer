"""Telegram-бот анализа требований hh.ru (технологии, тренды, дифф).

Многопользовательский: доступ по инвайт-коду, все сборы идут через очередь задач
(jobs) с дедупликацией одинаковых запросов, LLM-режим ограничен суточными квотами.
По расписанию собираются отслеживаемые запросы (tracked_queries); по кнопкам —
текущий топ технологий, тренд за период, дифф с прошлого сбора и фильтры.

Запуск:
    export TELEGRAM_BOT_TOKEN="123:ABC..."       # от @BotFather
    export HH_CLIENT_ID=... HH_CLIENT_SECRET=...  # приложение hh (для токена)
    .venv/bin/python bot.py
Токен также читается из token.txt рядом со скриптом.
"""

import asyncio
import hashlib
import json
import os
import secrets
from datetime import datetime, timedelta, timezone

import envfile
envfile.load()  # .env -> os.environ ДО чтения параметров модулями и константами ниже

from telegram import (BotCommand, BotCommandScopeChat, InlineKeyboardButton,
                      InlineKeyboardMarkup, ReplyKeyboardMarkup, Update)
from telegram.error import TelegramError
from telegram.ext import (AIORateLimiter, Application, CallbackQueryHandler,
                          CommandHandler, ContextTypes, ConversationHandler,
                          MessageHandler, filters)

import analysis
import collector
import jobs
import llm
import storage

HERE = os.path.dirname(os.path.abspath(__file__))
MSK = timezone(timedelta(hours=3))
TG_LIMIT = 3800

DEFAULT_QUERY = os.environ.get("DEFAULT_QUERY_TEXT", "python")
DEFAULT_AREA = os.environ.get("DEFAULT_AREA", "113")
TOP_N_DEFAULT = int(os.environ.get("TOP_N_DEFAULT", "15"))
PERIOD_DEFAULT = int(os.environ.get("TREND_PERIOD_DAYS", "30"))
ANALYZE_TOP_N = int(os.environ.get("ANALYZE_TOP_N", "200"))
ONDEMAND_TOP_N = int(os.environ.get("ONDEMAND_TOP_N", "200"))
VACS_LIST_N = int(os.environ.get("VACS_LIST_N", "12"))
VACS_GROUP_PAGE_SIZE = 12
DETAIL_THROTTLE = float(os.environ.get("DETAIL_THROTTLE", "0.2"))
COLLECT_INTERVAL = int(float(os.environ.get("COLLECT_HOURS", "6")) * 3600)
# сколько секунд снимок кастомного запроса считается свежим: пока свеж — /top читает
# его из базы без пересбора и обращений к LLM. Принудительный сбор (⟳/refresh) — всегда.
CUSTOM_FRESH_SECONDS = int(float(os.environ.get("CUSTOM_FRESH_HOURS",
                                               os.environ.get("COLLECT_HOURS", "6"))) * 3600)
DB_PATH = os.environ.get("DB_PATH", os.path.join(HERE, "hh_stats.db"))

WORKERS = int(os.environ.get("WORKERS", "2"))
QUEUE_POLL_SEC = 2.0
LLM_QUOTA_USER = int(os.environ.get("LLM_DAILY_QUOTA_USER", "5"))
LLM_QUOTA_ADMIN = int(os.environ.get("LLM_DAILY_QUOTA_ADMIN", "50"))
LLM_QUOTA_GLOBAL = int(os.environ.get("LLM_DAILY_QUOTA_GLOBAL", "100"))
TRACK_SWEEP_BATCH = max(1, int(os.environ.get("TRACK_SWEEP_BATCH", "40")))
# Подписки используют тот же интервал, что основной запрос; короткий опрос
# расписания подхватывает новые фильтры без ожидания следующего шестичасового тика.
TRACK_INTERVAL = COLLECT_INTERVAL
TRACK_SWEEP_SECONDS = 900
QUERY_MAX_LEN = 64

AREA_NAMES = {"all": "Весь мир", "113": "Россия", "1": "Москва", "2": "СПб"}
STATE_DEFAULTS = {"query_text": "", "area": DEFAULT_AREA,
                  "period_days": PERIOD_DEFAULT, "top_n": TOP_N_DEFAULT}
AWAIT_TEXT = 1    # состояние ConversationHandler: свой запрос
AWAIT_INVITE = 2  # состояние ConversationHandler: инвайт-код при регистрации
AWAIT_EDIT = 3    # исправление сохранённого фильтра


# --- токен / доступ ----------------------------------------------------------
def get_token():
    tok = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    if not tok:
        path = os.path.join(HERE, "token.txt")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                tok = f.read().strip()
    if not tok:
        raise SystemExit("Не задан TELEGRAM_BOT_TOKEN (env или token.txt)")
    return tok


def _id_set(env):
    return {c.strip() for c in os.environ.get(env, "").split(",") if c.strip()}


# TELEGRAM_ALLOWED_CHATS больше не гейт — только сидинг существующих пользователей
# в таблицу users при первом запуске новой схемы.
SEED_CHATS = _id_set("TELEGRAM_ALLOWED_CHATS")
ADMINS = _id_set("TELEGRAM_ADMIN_CHATS")


def _is_admin(chat_id):
    return str(chat_id) in ADMINS


def _llm_quota_for(chat_id):
    return LLM_QUOTA_ADMIN if _is_admin(chat_id) else LLM_QUOTA_USER


async def _admin_only(update, context):
    """Проверить админство и сказать вслух, если его нет: молчание читается как поломка."""
    cid = update.effective_chat.id
    if _is_admin(cid):
        return True
    await context.bot.send_message(
        cid, f"Команда только для админа. Ваш chat_id: {cid}.")
    return False


def _gate(context, chat_id):
    """Статус доступа: 'active' | 'banned' | 'unknown'.

    Кэш в bot_data — гейт дёргается на каждое нажатие кнопки, а меняется редко.
    """
    if _is_admin(chat_id):
        return "active"
    cache = context.application.bot_data.setdefault("user_status", {})
    if chat_id not in cache:
        u = storage.get_user(_conn(context), chat_id)
        cache[chat_id] = u["status"] if u else "unknown"
    return cache[chat_id]


def _drop_gate_cache(context, chat_id=None):
    cache = context.application.bot_data.setdefault("user_status", {})
    if chat_id is None:
        cache.clear()
    else:
        cache.pop(chat_id, None)


NEED_INVITE = ("Бот доступен по приглашению. Пришлите инвайт-код одним сообщением "
               "(или /start, чтобы попробовать снова).")


async def _deny(context, chat_id, status):
    if status == "banned":
        await context.bot.send_message(chat_id, "Доступ закрыт.")
    else:
        await context.bot.send_message(chat_id, NEED_INVITE)


async def _pass(update, context):
    """Проверить доступ и отметить активность. False — дальше обработку не вести."""
    chat_id = update.effective_chat.id
    status = _gate(context, chat_id)
    if status != "active":
        await _deny(context, chat_id, status)
        return False
    _touch(context, chat_id, update.effective_user)
    return True


def _touch(context, chat_id, user):
    """Обновить last_seen не чаще раза в час — иначе запись в БД на каждую кнопку."""
    seen = context.application.bot_data.setdefault("touched", {})
    now = datetime.now(timezone.utc).timestamp()
    if now - seen.get(chat_id, 0) < 3600:
        return
    seen[chat_id] = now
    storage.touch_user(_conn(context), chat_id, user.username if user else None)


def norm_query(text):
    """Канонизировать поисковый запрос: регистр и пробелы не должны плодить снимки."""
    return " ".join((text or "").strip().lower().split())[:QUERY_MAX_LEN]


# --- форматирование ----------------------------------------------------------
def _esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _area_label(area):
    return AREA_NAMES.get(str(area), f"area {area}")


def _chunk(text_lines, header):
    """Собрать строки в сообщения <pre> под лимитом Telegram."""
    msgs, cur = [], header + "\n"
    for ln in text_lines:
        if len(cur) + len(ln) + 1 > TG_LIMIT:
            msgs.append(cur)
            cur = ""
        cur += ln + "\n"
    msgs.append(cur)
    return [f"<pre>{_esc(m)}</pre>" for m in msgs]


def render_top(res, state):
    if res.get("error") == "no_data":
        le = res.get("last_error")
        extra = f"\nПоследняя ошибка: {le}" if le else ""
        return [f"Данные ещё не собраны.{extra}\nНажмите ⟳ Собрать сейчас."]
    snap = res["snapshot"]
    if snap["vacancy_count"] == 0:
        return ["По этому фильтру вакансий не найдено."]
    header = (f"Топ требований: {state['query_text']} / {_area_label(state['area'])}\n"
              f"Снимок: {snap['ts_msk']}; вакансий: {snap['vacancy_count']}")
    lines = []
    for i, (tech, df, share, src) in enumerate(res["rows"], 1):
        lines.append(f"{i:>2}. {share*100:4.0f}%  {df:>4}  {tech}")
    return _chunk(lines, header)


def _fmt_movers(rose, fell, new, gone):
    lines = []
    if rose:
        lines.append("▲ выросли:")
        lines += [f"   +{d:4.1f} п.п.  {t}  ({a*100:.0f}%→{b*100:.0f}%)" for t, d, a, b in rose]
    if fell:
        lines.append("▼ упали:")
        lines += [f"   {d:5.1f} п.п.  {t}  ({a*100:.0f}%→{b*100:.0f}%)" for t, d, a, b in fell]
    if new:
        lines.append("✚ появились:")
        lines += [f"   {b*100:.0f}%  {t}" for t, b in new]
    if gone:
        lines.append("✖ исчезли:")
        lines += [f"   было {a*100:.0f}%  {t}" for t, a in gone]
    if not lines:
        lines.append("Заметных изменений нет.")
    return lines


def render_trend(res, state, title):
    if res.get("error") == "no_data":
        return ["Данные ещё не собраны."]
    if res.get("error") == "insufficient_history":
        since = res.get("have_since")
        s = f" (история с {since[:10]})" if since else ""
        return [f"Недостаточно истории для тренда{s}.\n"
                "Следующие сборы по сохранённому фильтру заполнят историю автоматически."]
    if res.get("error") == "need_two_snapshots":
        return ["Нужно минимум два сбора. Пока есть только один — подождите следующего "
                "или нажмите ⟳ Собрать сейчас."]
    a, b = res["from"], res["to"]
    header = (f"{title}: {state['query_text']} / {_area_label(state['area'])}\n"
              f"{a['ts_msk']}  →  {b['ts_msk']}")
    return _chunk(_fmt_movers(res["rose"], res["fell"], res["new"], res["gone"]), header)


def _fmt_date(s):
    return s[:10] if s else "—"


def _vac_url(row):
    return row.get("alternate_url") or f"https://hh.ru/vacancy/{row['vac_id']}"


def _vacancy_area(row):
    return row.get("area") or "Регион не указан"


def _short_button_label(text, limit):
    return text[:limit - 1] + "…" if len(text) > limit else text


def _btn_label(i, row, group_size=1):
    title = _short_button_label(row.get("name") or "—", 30)
    company = _short_button_label(row.get("company") or "—", 20)
    if group_size > 1:
        return f"{i}. {group_size} публ. · {title} · {company}"
    area = _short_button_label(_vacancy_area(row), 20)
    date = (row.get("published_at") or "")[5:10]
    label = f"{i}. {area} · {title} · {company}"
    return f"{label} · {date}" if date else label


def _vacancy_list_button(i, group, run_id):
    row = group[0]
    vacancy_id = row["vac_id"]
    if len(group) > 1:
        last_page = (len(group) - 1) // VACS_GROUP_PAGE_SIZE
        longest_callback = f"vacgp:{run_id}:{vacancy_id}:{last_page}"
        if ":" not in vacancy_id and len(longest_callback.encode()) <= InlineKeyboardButton.MAX_CALLBACK_DATA:
            return InlineKeyboardButton(_btn_label(i, row, len(group)),
                                        callback_data=f"vacg:{run_id}:{vacancy_id}:0")
    else:
        callback = f"vac:{vacancy_id}"
        if len(callback.encode()) <= InlineKeyboardButton.MAX_CALLBACK_DATA:
            return InlineKeyboardButton(_btn_label(i, row), callback_data=callback)
    return InlineKeyboardButton(_btn_label(i, row), url=_vac_url(row))


def render_vacancies(groups, snap, state):
    if snap["vacancy_count"] == 0:
        return ["По этому фильтру вакансий не найдено."], main_kb()
    if not groups:
        return [f"<pre>{_esc('В последнем снимке нет вакансий.')}</pre>"], None
    header = (f"Актуальные вакансии: {state['query_text']} / {_area_label(state['area'])}\n"
              f"Снимок: {snap['ts_msk']} (позиций: {len(groups)})\n"
              "Нажмите на позицию, чтобы открыть описание и ссылки.")
    kb_rows = [[_vacancy_list_button(i, group, snap["run_id"])]
               for i, group in enumerate(groups, 1)]
    kb_rows.append([InlineKeyboardButton("⬅️ Меню", callback_data="home")])
    return [f"<pre>{_esc(header)}</pre>"], InlineKeyboardMarkup(kb_rows)


def _vacancy_description(row):
    body = (row.get("description")
            or " ".join(x for x in (row.get("snippet_req"), row.get("snippet_resp")) if x)
            or "Подробного описания нет.")
    return body[:2500] + "…" if len(body) > 2500 else body


def render_vacancy_detail(row):
    skills = []
    if row.get("key_skills_json"):
        try:
            skills = [k.get("name") if isinstance(k, dict) else k
                      for k in json.loads(row["key_skills_json"])]
        except Exception:
            skills = []
    lines = [row.get("name") or "—",
             f"{row.get('company') or '—'} · {_vacancy_area(row)} · {_fmt_date(row['published_at'])}",
             ""]
    if skills:
        lines.append("Навыки: " + ", ".join(skills))
        lines.append("")
    lines.append(_vacancy_description(row))
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔗 Открыть на hh.ru", url=_vac_url(row))],
        [InlineKeyboardButton("⬅️ К списку", callback_data="vacs")],
    ])
    return _chunk(lines, ""), kb


def _vacancy_group_keyboard(group, run_id, page):
    start = page * VACS_GROUP_PAGE_SIZE
    end = start + VACS_GROUP_PAGE_SIZE
    rows = [
        [InlineKeyboardButton(f"{i}. {_short_button_label(_vacancy_area(row), 40)} · "
                              f"{_fmt_date(row['published_at'])}", url=_vac_url(row))]
        for i, row in enumerate(group[start:end], start + 1)
    ]
    page_callback = f"vacgp:{run_id}:{group[0]['vac_id']}"
    navigation = []
    if page > 0:
        navigation.append(InlineKeyboardButton("⬅️ Предыдущие", callback_data=f"{page_callback}:{page - 1}"))
    if end < len(group):
        navigation.append(InlineKeyboardButton("Следующие ➡️", callback_data=f"{page_callback}:{page + 1}"))
    if navigation:
        rows.append(navigation)
    rows.append([InlineKeyboardButton("⬅️ К списку", callback_data="vacs")])
    return InlineKeyboardMarkup(rows)


def render_vacancy_group(group, run_id):
    row = group[0]
    lines = [row["name"], row["company"], "", _vacancy_description(row), "",
             f"Публикаций на hh.ru: {len(group)}"]
    return _chunk(lines, ""), _vacancy_group_keyboard(group, run_id, 0)


# --- клавиатуры --------------------------------------------------------------
def main_kb():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 Топ требований", callback_data="top"),
         InlineKeyboardButton("📋 Вакансии", callback_data="vacs")],
        [InlineKeyboardButton("📈 Тренд за месяц", callback_data="trend"),
         InlineKeyboardButton("🔁 Что изменилось", callback_data="diff")],
        [InlineKeyboardButton("🧠 Проанализировать заново (LLM)", callback_data="re_llm")],
        [InlineKeyboardButton("⚙️ Фильтры", callback_data="flt"),
         InlineKeyboardButton("⟳ Загрузить свежие", callback_data="collect")],
    ])


# Нижняя клавиатура: те же действия, что в inline-меню, но всегда под рукой.
# Нажатие приходит обычным текстом — отсюда и диспетчеризация по подписи.
REPLY_ACTIONS = {
    "📊 Топ": "top",
    "📋 Вакансии": "vacs",
    "📈 Тренд": "trend",
    "🔁 Изменения": "diff",
    "⚙️ Фильтры": "flt",
    "⟳ Обновить": "collect",
    "ℹ️ Статус": "status",
}
REPLY_LAYOUT = [["📊 Топ", "📋 Вакансии"],
                ["📈 Тренд", "🔁 Изменения"],
                ["⚙️ Фильтры", "⟳ Обновить"],
                ["ℹ️ Статус"]]
ADMIN_BUTTON = "🛠 Админ"
LEGACY_TRACK_BUTTON = "📌 Отслеживать"
REPLY_ACTIONS[ADMIN_BUTTON] = "admin"  # кнопка видна только админам, но фильтр общий


def reply_kb(chat_id=None):
    """Нижняя клавиатура; админу добавляется вход в панель."""
    layout = list(REPLY_LAYOUT)
    if chat_id is not None and _is_admin(chat_id):
        layout = layout + [[ADMIN_BUTTON]]
    return ReplyKeyboardMarkup(layout, resize_keyboard=True, is_persistent=True)


def _mark(cur, val, label):
    return ("• " + label) if str(cur) == str(val) else label


def _saved_filter_token(query, area):
    return hashlib.blake2s(f"{query}\0{area}".encode(), digest_size=4).hexdigest()


def _filter_by_token(saved_filters, token):
    """Найти сохранённую пару по токену кнопки; None — фильтр удалён или изменён."""
    return next((pair for pair in saved_filters if _saved_filter_token(*pair) == token), None)


# Карточка фильтра: отдельное сообщение на каждый сохранённый фильтр. Кнопки несут
# токен своей пары, поэтому нажатие в старой карточке действует на её фильтр, а не
# на тот, что выбран сейчас.
CARD_PREFIX = "fc"
CARD_ACTIONS = ("top", "vacs", "trend", "diff", "collect")
CARD_CHAT_KEY = "filter_cards"  # chat_data: {"cards": {token: message_id}, "footer": message_id}
AREA_CHOICES = (("all", "Весь мир"), ("113", "Россия"))
PERIOD_CHOICES = (30, 60, 90)
TOP_N_CHOICES = (10, 15, 30)
CARD_DELETE_BATCH = 100  # предел deleteMessages в Bot API


def _card_cb(action, query, area, arg=None):
    data = f"{CARD_PREFIX}:{action}:{_saved_filter_token(query, area)}"
    return data if arg is None else f"{data}:{arg}"


def _parse_card_cb(callback_data):
    """Разобрать fc:<action>:<token>[:<arg>] в (action, token, arg)."""
    parts = callback_data.split(":")
    if len(parts) not in (3, 4) or parts[0] != CARD_PREFIX:
        return None
    return parts[1], parts[2], parts[3] if len(parts) == 4 else None


def _is_active(state, query, area):
    return state["query_text"] == query and str(state["area"]) == str(area)


def filter_card_text(query, area, state, snapshot=None, collect_status=None):
    active = _is_active(state, query, area)
    lines = ["▶️ Активный фильтр" if active else "Фильтр",
             f"🔍 {query} · {_area_label(area)}"]
    if snapshot is not None:
        lines.append(f"Данные от {snapshot['ts_msk']} · вакансий: {snapshot['vacancy_count']}")
    elif collect_status in ("queued", "running"):
        lines.append("Идёт первый сбор вакансий…")
    else:
        lines.append("Данных пока нет — нажмите «⟳ Обновить данные».")
    if active:
        lines.append(f"Тренд за {state['period_days']} дн. · топ-{state['top_n']}")
    return "\n".join(lines)


def filter_card_kb(query, area, state):
    if not _is_active(state, query, area):
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("✅ Сделать активным", callback_data=_card_cb("use", query, area))],
            [InlineKeyboardButton("✏️ Переименовать", callback_data=_card_cb("edit", query, area)),
             InlineKeyboardButton("🗑 Удалить", callback_data=_card_cb("del", query, area))],
        ])
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 Топ", callback_data=_card_cb("top", query, area)),
         InlineKeyboardButton("📋 Вакансии", callback_data=_card_cb("vacs", query, area))],
        [InlineKeyboardButton("📈 Тренд", callback_data=_card_cb("trend", query, area)),
         InlineKeyboardButton("🔁 Изменения", callback_data=_card_cb("diff", query, area))],
        [InlineKeyboardButton("⟳ Обновить данные", callback_data=_card_cb("collect", query, area))],
        [InlineKeyboardButton(_mark(area, code, label), callback_data=_card_cb("area", query, area, code))
         for code, label in AREA_CHOICES],
        [InlineKeyboardButton(_mark(state["period_days"], days, f"{days}д"),
                              callback_data=_card_cb("period", query, area, days))
         for days in PERIOD_CHOICES],
        [InlineKeyboardButton(_mark(state["top_n"], size, f"топ-{size}"),
                              callback_data=_card_cb("topn", query, area, size))
         for size in TOP_N_CHOICES],
        [InlineKeyboardButton("✏️ Переименовать", callback_data=_card_cb("edit", query, area)),
         InlineKeyboardButton("🗑 Удалить", callback_data=_card_cb("del", query, area))],
    ])


def _confirm_delete_kb(query, area):
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🗑 Да, удалить", callback_data=_card_cb("delok", query, area)),
         InlineKeyboardButton("Отмена", callback_data=_card_cb("show", query, area))],
    ])


LEGACY_FILTER_CALLBACKS = ("track", "delete_filter", "edit_area")
LEGACY_FILTER_PREFIXES = ("saved:", "move:", "area:", "period:", "topn:", "text:")


def new_filter_kb():
    return InlineKeyboardMarkup([[InlineKeyboardButton("➕ Новый запрос", callback_data="text:custom")]])


def _automatic_collect_mode():
    return "llm" if llm.available() else "basic"


def _rename_saved_filter(context, chat_id, old_query, old_area, new_query, new_area):
    status = jobs.rename_filter_and_enqueue(
        _conn(context), chat_id, old_query, old_area, new_query, new_area,
        ANALYZE_TOP_N, _automatic_collect_mode(),
        global_limit=LLM_QUOTA_GLOBAL,
    )
    if status == "renamed":
        _wake_workers(context)
    return status


def _change_selected_area(context, chat_id, new_area):
    conn = _conn(context)
    st = _state(context, chat_id)
    query, old_area = st["query_text"], str(st["area"])
    if old_area == new_area:
        return "unchanged"
    saved = storage.user_saved_filters(conn, chat_id)
    if (query, old_area) in saved:
        if (query, new_area) in saved:
            storage.set_chat_state(conn, chat_id, area=new_area)
            return "selected"
        return _rename_saved_filter(context, chat_id, query, old_area, query, new_area)
    storage.set_chat_state(conn, chat_id, area=new_area, query_text="")
    return "selected"


def _select_python_filter(context, chat_id):
    conn = _conn(context)
    current_area = str(_state(context, chat_id)["area"])
    saved = storage.user_saved_filters(conn, chat_id)
    python_areas = [area for query, area in saved if query == "python"]
    selected_area = (current_area if current_area in python_areas else
                     python_areas[0] if python_areas else current_area)
    storage.set_chat_state(conn, chat_id, query_text="python", area=selected_area)
    if not python_areas:
        storage.save_filter(conn, chat_id, "python", selected_area)


def _select_remaining_filter(context, chat_id):
    conn = _conn(context)
    saved = storage.user_saved_filters(conn, chat_id)
    if saved:
        query, area = next(((query, area) for query, area in saved if query == "python"),
                           saved[0])
    else:
        query, area = "", DEFAULT_AREA
    storage.set_chat_state(conn, chat_id, query_text=query, area=area)


NO_FILTERS_TEXT = "Фильтров пока нет. Создайте первый запрос:"
ADD_FILTER_TEXT = "Добавить ещё один фильтр:"
FIRST_FILTER_PROMPT = ("Давайте настроим новый фильтр для поиска вакансий. "
                       "Напишите следующим сообщением ключевые слова для поиска вакансий")


# --- доступ к соединению -----------------------------------------------------
def _conn(context):
    return context.application.bot_data["conn"]


def _state(context, chat_id):
    return storage.get_chat_state(_conn(context), chat_id, STATE_DEFAULTS)


async def _save_and_collect_filter(context, chat_id, query_text):
    area = str(_state(context, chat_id)["area"])
    queued = jobs.save_filter_and_enqueue(
        _conn(context), chat_id, query_text, area, _top_n_for(query_text, area),
        _automatic_collect_mode(), global_limit=LLM_QUOTA_GLOBAL,
    )
    label = f"«{query_text}» / {_area_label(area)}"
    if queued is None:
        await _send_with_reply_keyboard(context, chat_id, f"Выбран сохранённый фильтр {label}.")
        return
    try:
        await _send_with_reply_keyboard(
            context, chat_id, f"Фильтр {label} сохранён. Сбор вакансий и анализ требований "
                              "поставлены в очередь. Сообщу, когда результат будет готов.",
        )
    finally:
        _wake_workers(context)


# --- карточки фильтров -------------------------------------------------------
def _card_messages(context):
    return context.chat_data.setdefault(CARD_CHAT_KEY, {"cards": {}, "footer": None})


def _card_payload(context, query, area, state):
    conn = _conn(context)
    snapshot = storage.latest_ok_snapshot(conn, query, area)
    status = None if snapshot is not None else jobs.collect_status(conn, query, area)
    return {"text": filter_card_text(query, area, state, snapshot, status),
            "reply_markup": filter_card_kb(query, area, state)}


async def _delete_quietly(bot, chat_id, message_ids):
    ids = sorted({message_id for message_id in message_ids if message_id is not None})
    for start in range(0, len(ids), CARD_DELETE_BATCH):
        try:
            await bot.delete_messages(chat_id, ids[start:start + CARD_DELETE_BATCH])
        except TelegramError:
            pass  # старше 48 ч или уже удалены — останутся в истории, кнопки в них не сломаются


async def _send_filter_cards(context, chat_id, extra_message_ids=()):
    """Прислать по карточке на каждый фильтр; прошлый набор удалить, чтобы чат не засорялся."""
    tracked = _card_messages(context)
    await _delete_quietly(context.bot, chat_id,
                          [*tracked["cards"].values(), tracked["footer"], *extra_message_ids])
    tracked["cards"], tracked["footer"] = {}, None
    state = _state(context, chat_id)
    saved = storage.user_saved_filters(_conn(context), chat_id)
    for query, area in saved:
        message = await context.bot.send_message(
            chat_id, **_card_payload(context, query, area, state))
        tracked["cards"][_saved_filter_token(query, area)] = message.message_id
    footer = await context.bot.send_message(
        chat_id, ADD_FILTER_TEXT if saved else NO_FILTERS_TEXT, reply_markup=new_filter_kb())
    tracked["footer"] = footer.message_id


async def _edit_card(context, chat_id, message_id, query, area, state):
    try:
        await context.bot.edit_message_text(
            chat_id=chat_id, message_id=message_id, **_card_payload(context, query, area, state))
    except TelegramError:
        pass  # «message is not modified» или карточку уже удалили — обновлять нечего


async def _run_card_action(context, chat_id, action):
    if action == "top":
        await _do_top(context, chat_id)
    elif action == "vacs":
        await _do_vacancies(context, chat_id)
    elif action in ("trend", "diff"):
        await _do_trend(context, chat_id, kind=action)
    elif action == "collect":
        state = _state(context, chat_id)
        await _submit(context, chat_id, "collect", state["query_text"], state["area"])


def _choice(arg, choices):
    return int(arg) if arg is not None and arg.isdecimal() and int(arg) in choices else None


async def _on_card_callback(context, chat_id, callback_query):
    """Нажатие в карточке: сначала фильтр карточки становится активным, затем действие."""
    conn = _conn(context)
    pressed_id = callback_query.message.message_id
    parsed = _parse_card_cb(callback_query.data)
    saved = storage.user_saved_filters(conn, chat_id)
    pair = _filter_by_token(saved, parsed[1]) if parsed else None
    if pair is None:
        await context.bot.send_message(
            chat_id, "Этот фильтр уже удалён или изменён — вот актуальный список.")
        await _send_filter_cards(context, chat_id, [pressed_id])
        return
    action, _, arg = parsed
    query, area = pair
    if action == "del":
        await callback_query.edit_message_text(
            f"Удалить фильтр «{query}» · {_area_label(area)}? Сбор по нему прекратится.",
            reply_markup=_confirm_delete_kb(query, area))
        return
    before = _state(context, chat_id)
    if action == "delok":
        storage.delete_filter(conn, chat_id, query, area)
        if _is_active(before, query, area):
            _select_remaining_filter(context, chat_id)
        await _send_filter_cards(context, chat_id, [pressed_id])
        return
    if action == "show":
        await _edit_card(context, chat_id, pressed_id, query, area, before)
        return
    if action not in ("use", "area", "period", "topn", *CARD_ACTIONS):
        return
    if not _is_active(before, query, area):
        storage.set_chat_state(conn, chat_id, query_text=query, area=area)
    if action == "area":
        if arg in dict(AREA_CHOICES) and arg != str(area):
            _change_selected_area(context, chat_id, arg)
            # регион входит в сам фильтр: у пары новый токен, проще пересобрать набор
            await _send_filter_cards(context, chat_id, [pressed_id])
            return
    elif action == "period" and _choice(arg, PERIOD_CHOICES):
        storage.set_chat_state(conn, chat_id, period_days=_choice(arg, PERIOD_CHOICES))
    elif action == "topn" and _choice(arg, TOP_N_CHOICES):
        storage.set_chat_state(conn, chat_id, top_n=_choice(arg, TOP_N_CHOICES))
    after = _state(context, chat_id)
    if after != before or action == "use":
        await _edit_card(context, chat_id, pressed_id, query, area, after)
        previous = (before["query_text"], str(before["area"]))
        previous_id = _card_messages(context)["cards"].get(_saved_filter_token(*previous))
        if previous != pair and previous in saved and previous_id not in (None, pressed_id):
            await _edit_card(context, chat_id, previous_id, *previous, after)
    await _run_card_action(context, chat_id, action)


async def _send_messages(bot, chat_id, messages, keyboard=None):
    for i, m in enumerate(messages):
        await bot.send_message(chat_id, m, parse_mode="HTML",
                               disable_web_page_preview=True,
                               reply_markup=keyboard if i == len(messages) - 1 else None)


# --- команды -----------------------------------------------------------------
HELP = (
    "Бот анализирует требования вакансий hh.ru через LLM. Если модели недоступны, "
    "использует базовый словарный анализ.\n\n"
    "📊 Топ требований — самые частые технологии сейчас\n"
    "📋 Вакансии — список актуальных вакансий, по кнопке — подробности\n"
    "📈 Тренд за месяц — что выросло/упало/появилось/исчезло\n"
    "🔁 Что изменилось — дифф с прошлого сбора\n"
    "⚙️ Фильтры — карточка на каждый сохранённый запрос; в активной — действия, "
    "регион, период и размер топа\n"
    "⟳ Загрузить свежие (кнопка) или /refresh — скачать свежие вакансии и пересчитать\n"
    "🧠 Проанализировать заново (LLM) — пересчитать топ по уже загруженным, без hh\n"
    "/reanalyze_llm, /reanalyze_basic — то же командой (LLM или по словарю)\n"
    "По сохранённым фильтрам бот автоматически обновляет вакансии и сообщает об изменениях топа.\n\n"
    "Сборы идут через общую очередь: если запрос уже считается для кого-то другого, "
    "вы просто подпишетесь на его результат."
)


async def _send_with_reply_keyboard(context, chat_id, text):
    await context.bot.send_message(chat_id, text, reply_markup=reply_kb(chat_id))


async def cmd_help(update, context):
    if not await _pass(update, context):
        return
    await _send_with_reply_keyboard(context, update.effective_chat.id, HELP)


async def cmd_top(update, context):
    if not await _pass(update, context):
        return
    await _do_top(context, update.effective_chat.id)


async def cmd_vacancies(update, context):
    if not await _pass(update, context):
        return
    await _do_vacancies(context, update.effective_chat.id)


async def cmd_trend(update, context):
    if not await _pass(update, context):
        return
    await _do_trend(context, update.effective_chat.id, kind="trend")


async def cmd_diff(update, context):
    if not await _pass(update, context):
        return
    await _do_trend(context, update.effective_chat.id, kind="diff")


async def cmd_filters(update, context):
    if not await _pass(update, context):
        return
    await _send_filter_cards(context, update.effective_chat.id)


async def cmd_status(update, context):
    if not await _pass(update, context):
        return
    cid = update.effective_chat.id
    conn = _conn(context)
    st = _state(context, cid)
    L = storage.latest_ok_snapshot(conn, st["query_text"], st["area"])
    last = storage.last_snapshot(conn, st["query_text"], st["area"])
    queued, running = jobs.queue_depth(conn)
    user_limit = _llm_quota_for(cid)
    left_user, left_global = storage.llm_quota_left(conn, cid, user_limit, LLM_QUOTA_GLOBAL)
    tracked = jobs.user_tracked(conn, cid)
    selected_query = (f"{st['query_text']} / {_area_label(st['area'])}"
                      if st["query_text"] else "не выбран")
    lines = [f"Ваш активный запрос: {selected_query}"]
    if L:
        method = L["method"] if "method" in L.keys() and L["method"] else "?"
        lines.append(f"Последний сбор: {L['ts_msk']}; вакансий {L['vacancy_count']} "
                     f"(деталей {L['enriched_count']}); метод: {method}")
        if method == "llm":
            models = json.loads(L["models_used_json"]) if L["models_used_json"] else []
            lines.append("Модели анализа: " + (", ".join(models) if models else
                         "не записаны для этого сбора"))
        elif method.startswith("basic"):
            lines.append("Модели анализа: не использовались (базовый режим)")
    else:
        lines.append("По этому запросу сборов ещё не было.")
    if tracked:
        lines.append("Отслеживаемые фильтры:")
        for query, area in tracked:
            snapshot = storage.latest_ok_snapshot(conn, query, area)
            finished = jobs.last_collect_finished(conn, query, area)
            latest_times = ([datetime.fromisoformat(snapshot["ts_utc"])] if snapshot else [])
            if finished:
                latest_times.append(datetime.fromisoformat(finished))
            if jobs.collect_status(conn, query, area) in ("queued", "running"):
                schedule = "сбор в очереди или в работе"
            elif latest_times:
                due = (max(latest_times) + timedelta(seconds=TRACK_INTERVAL)).astimezone(
                    storage.MSK)
                schedule = f"следующий сбор около {due:%d.%m %H:%M} МСК"
            else:
                schedule = "первый сбор ожидается"
            lines.append(f"• {query} / {_area_label(area)} — {schedule}")
    else:
        lines.append("Сохранённых фильтров пока нет.")
    lines.append(f"Очередь: {queued} ждут, {running} в работе.")
    lines.append(f"Лимит ручных LLM-анализов на сегодня: осталось {left_user} из {user_limit}.")
    if last and last["status"] == "error":
        lines.append(f"⚠️ Последний сбор с ошибкой: {last['error']}")
    if left_global == 0:
        lines.append("Общий дневной лимит LLM исчерпан — считаем по словарю.")
    if _is_admin(cid):
        providers = []
        if llm.gemini_key():
            providers.append("Gemini API: " + ", ".join(llm.gemini_models()))
        if llm.api_key():
            providers.append("OpenRouter: " + ", ".join(llm.models()))
        lines.append(f"Режим ручного сбора: {os.environ.get('LLM_MODE', 'auto')}; "
                     + ("; ".join(providers) or "нет ключей (GEMINI/OPENROUTER)"))
    await _send_messages(context.bot, cid, _chunk(lines, ""), main_kb())


def _top_n_for(query_text, area):
    """Отслеживаемые запросы собираем глубже — по ним копится история."""
    is_default = query_text == DEFAULT_QUERY and str(area) == str(DEFAULT_AREA)
    return ANALYZE_TOP_N if is_default else ONDEMAND_TOP_N


def _fmt_eta(seconds):
    if not seconds:
        return ""
    return f", ~{max(1, round(seconds / 60))} мин" if seconds >= 60 else ", меньше минуты"


async def _submit(context, chat_id, kind, query_text, area, mode=None, announce=True):
    """Поставить задачу в очередь с учётом квоты. Возвращает True, если задача есть.

    Квота списывается только за НОВУЮ llm-задачу: подписка на чужую уже идущую
    работу расхода не создаёт, поэтому не тарифицируется.
    """
    if not query_text:
        await context.bot.send_message(chat_id, "Сначала создайте фильтр: ⚙️ Фильтры → ➕ Новый запрос.")
        return False
    conn = _conn(context)
    what = f"{query_text} / {_area_label(area)}"
    if kind == "collect" and jobs.join_active_collect(conn, query_text, area, chat_id):
        if announce:
            await context.bot.send_message(
                chat_id, f"Этот запрос уже считается ({what}) — пришлю результат, как будет готов.")
        return True
    effective = (mode or os.environ.get("LLM_MODE", "auto")).lower()
    wants_llm = effective in ("llm", "auto") and llm.available()
    limited_by_budget = False
    if wants_llm and not jobs.has_active(conn, kind, query_text, area, mode):
        user_limit = _llm_quota_for(chat_id)
        verdict = storage.try_spend_llm_quota(conn, chat_id, user_limit, LLM_QUOTA_GLOBAL)
        if verdict == "user_exceeded":
            await context.bot.send_message(
                chat_id, f"Дневной лимит анализов через LLM исчерпан "
                         f"({user_limit}/сутки). Данные, собранные ранее, доступны "
                         f"по кнопкам — новый анализ будет доступен завтра.")
            return False
        if verdict == "global_exceeded":
            mode = "basic"
            limited_by_budget = True
    top_n = _top_n_for(query_text, area)
    job_id, deduped, pos = jobs.enqueue(conn, kind, query_text, area, top_n, mode, chat_id)
    _wake_workers(context)
    if limited_by_budget:
        await context.bot.send_message(
            chat_id, "Общий дневной лимит LLM исчерпан — посчитаю по словарю "
                     "(быстрее, чуть грубее).")
    if not announce:
        return True
    if deduped:
        await context.bot.send_message(
            chat_id, f"Этот запрос уже считается ({what}) — пришлю результат, как будет готов.")
    else:
        eta = _fmt_eta(jobs.eta_seconds(conn, job_id))
        place = "начинаю" if pos == 0 else f"в очереди {pos + 1}-й"
        await context.bot.send_message(chat_id, f"Принял: {what} — {place}{eta}.")
    return True


async def cmd_refresh(update, context):
    """Принудительный сбор активного запроса (режим по умолчанию, LLM_MODE)."""
    if not await _pass(update, context):
        return
    cid = update.effective_chat.id
    st = _state(context, cid)
    await _submit(context, cid, "collect", st["query_text"], st["area"])


async def _reanalyze_active(context, chat_id, mode):
    """Пересчитать топ активного запроса по сохранённым вакансиям — без загрузки из hh."""
    st = _state(context, chat_id)
    if not st["query_text"]:
        await context.bot.send_message(chat_id, "Сначала создайте фильтр: ⚙️ Фильтры → ➕ Новый запрос.")
        return
    conn = _conn(context)
    if not storage.latest_ok_snapshot(conn, st["query_text"], st["area"]):
        await context.bot.send_message(
            chat_id, "Нет сохранённых данных для пересчёта. Сначала соберите: ⟳ или /refresh.")
        return
    await _submit(context, chat_id, "reanalyze", st["query_text"], st["area"], mode=mode)


async def cmd_reanalyze_llm(update, context):
    """Пересчёт топа через LLM по сохранённым вакансиям (без загрузки из hh)."""
    if not await _pass(update, context):
        return
    await _reanalyze_active(context, update.effective_chat.id, mode="llm")


async def cmd_reanalyze_basic(update, context):
    """Пересчёт топа базовым режимом (словарь) по сохранённым вакансиям (без загрузки)."""
    if not await _pass(update, context):
        return
    await _reanalyze_active(context, update.effective_chat.id, mode="basic")


async def cmd_collect(update, context):
    if not await _admin_only(update, context):
        return
    cid = update.effective_chat.id
    await _submit(context, cid, "collect", DEFAULT_QUERY, DEFAULT_AREA)


async def cmd_legacy_track(update, context):
    if not await _pass(update, context):
        return
    await _show_automatic_tracking(context, update.effective_chat.id)


async def _show_automatic_tracking(context, chat_id):
    await _send_with_reply_keyboard(context, chat_id, "Сохранённые фильтры отслеживаются автоматически.")


async def cmd_tracked(update, context):
    if not await _pass(update, context):
        return
    cid = update.effective_chat.id
    mine = jobs.user_tracked(_conn(context), cid)
    if not mine:
        await context.bot.send_message(cid, "Сохранённых фильтров пока нет.")
        return
    lines = [f"• {q} / {_area_label(a)}" for q, a in mine]
    await _send_messages(context.bot, cid, _chunk(lines, f"Сохранённые фильтры ({len(mine)})"))


async def cmd_dict(update, context):
    if not await _admin_only(update, context):
        return
    await _do_dict(context, update.effective_chat.id)


async def _do_dict(context, cid):
    pend = storage.pending_aliases(_conn(context), limit=30)
    if not pend:
        await context.bot.send_message(cid, "Кандидатов в словарь нет.")
        return
    lines = ["Кандидаты в словарь (навык × встреч):"]
    lines += [f"  {c:>4}  {a}" for a, c in pend]
    await _send_messages(context.bot, cid, _chunk(lines, "")[:1] or ["—"])


# --- логирование и заглушка на непонятный ввод -------------------------------
async def log_update(update, context):
    """Лог каждого входящего апдейта (группа -1, не блокирует обработку)."""
    cid = update.effective_chat.id if update.effective_chat else "?"
    if update.callback_query:
        print(f"[upd] chat={cid} callback={update.callback_query.data!r}", flush=True)
    elif update.effective_message and update.effective_message.text:
        print(f"[upd] chat={cid} text={update.effective_message.text!r}", flush=True)


async def unknown(update, context):
    """Ответ на текст, который не распознан (вне диалога и не кнопка)."""
    cid = update.effective_chat.id
    if _gate(context, cid) != "active":
        return
    await _send_with_reply_keyboard(context, cid, "Не понял. Пользуйтесь кнопками ниже или /help.")


async def on_reply_button(update, context):
    """Нажатие кнопки нижней клавиатуры — приходит обычным текстом."""
    if not await _pass(update, context):
        return
    cid = update.effective_chat.id
    button_text = (update.message.text or "").strip()
    if button_text == LEGACY_TRACK_BUTTON:
        await _show_automatic_tracking(context, cid)
        return
    action = REPLY_ACTIONS.get(button_text)
    if action == "top":
        await _do_top(context, cid)
    elif action == "vacs":
        await _do_vacancies(context, cid)
    elif action in ("trend", "diff"):
        await _do_trend(context, cid, kind=action)
    elif action == "collect":
        st = _state(context, cid)
        await _submit(context, cid, "collect", st["query_text"], st["area"])
    elif action == "status":
        await cmd_status(update, context)
    elif action == "flt":
        await _send_filter_cards(context, cid)
    elif action == "admin":
        if not await _admin_only(update, context):
            return ConversationHandler.END
        await context.bot.send_message(cid, ADMIN_TEXT, reply_markup=admin_kb())
    return ConversationHandler.END  # если нажали посреди диалога — выходим из него


# --- ядро действий -----------------------------------------------------------
def _snapshot_age(snapshot):
    return (datetime.now(timezone.utc) - datetime.fromisoformat(snapshot["ts_utc"])).total_seconds()


async def _ensure_snapshot(context, chat_id, st):
    """Вернуть снимок выбранного фильтра или объяснить, почему данных пока нет."""
    conn = _conn(context)
    query, area = st["query_text"], str(st["area"])
    if not query or (query, area) not in storage.user_saved_filters(conn, chat_id):
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("➕ Новый запрос", callback_data="text:custom")],
        ])
        await context.bot.send_message(chat_id, "Сначала создайте фильтр для поиска вакансий.",
                                       reply_markup=keyboard)
        return None
    snapshot = storage.latest_ok_snapshot(conn, query, area)
    if snapshot is None:
        status = jobs.collect_status(conn, query, area)
        if status == "done":
            # Воркер мог закончить сбор между чтением снимка и статуса задачи.
            snapshot = storage.latest_ok_snapshot(conn, query, area)
        if snapshot is None:
            if status in ("queued", "running"):
                message = "Первый сбор ещё не завершён, результаты появятся после анализа вакансий."
            elif status == "error":
                message = "Не удалось собрать вакансии по этому фильтру. Нажмите «⟳ Обновить», чтобы повторить."
            else:
                message = "По этому фильтру ещё нет данных. Нажмите «⟳ Обновить», чтобы запустить сбор."
            await context.bot.send_message(chat_id, message)
            return None
    if _snapshot_age(snapshot) >= CUSTOM_FRESH_SECONDS:
        if await _submit(context, chat_id, "collect", query, area, announce=False):
            await context.bot.send_message(
                chat_id, f"Показываю данные от {snapshot['ts_msk']}, свежие уже собираю — пришлю.")
    return snapshot


async def _do_top(context, chat_id):
    st = _state(context, chat_id)
    if await _ensure_snapshot(context, chat_id, st) is None:
        return
    res = analysis.current_top(_conn(context), st["query_text"], st["area"], st["top_n"])
    await _send_messages(context.bot, chat_id, render_top(res, st), main_kb())


async def _do_vacancies(context, chat_id):
    st = _state(context, chat_id)
    snapshot = await _ensure_snapshot(context, chat_id, st)
    if snapshot is None:
        return
    groups = storage.snapshot_vacancy_groups(_conn(context), snapshot["run_id"], VACS_LIST_N)
    msgs, kb = render_vacancies(groups, snapshot, st)
    await _send_messages(context.bot, chat_id, msgs, kb)


async def _do_vacancy_detail(context, chat_id, vac_id):
    row = storage.get_vacancy(_conn(context), vac_id)
    if not row:
        await context.bot.send_message(
            chat_id, "Вакансия не найдена (снимок мог обновиться).", reply_markup=main_kb())
        return
    msgs, kb = render_vacancy_detail(row)
    await _send_messages(context.bot, chat_id, msgs, kb)


async def _do_vacancy_group(context, chat_id, callback_query):
    group = []
    page = 0
    data = callback_query.data
    if len(data.encode()) <= InlineKeyboardButton.MAX_CALLBACK_DATA:
        try:
            action, run_id_text, vacancy_id, page_text = data.split(":")
            if (run_id_text.isascii() and run_id_text.isdecimal()
                    and page_text.isascii() and page_text.isdecimal() and vacancy_id):
                run_id, page = int(run_id_text), int(page_text)
                group = storage.snapshot_vacancy_group(_conn(context), run_id, vacancy_id)
        except (ValueError, OverflowError):
            pass
    if not group or page * VACS_GROUP_PAGE_SIZE >= len(group):
        await context.bot.send_message(
            chat_id, "Публикации недоступны. Откройте список вакансий заново.", reply_markup=main_kb())
        return
    if action == "vacgp":
        await callback_query.edit_message_reply_markup(
            reply_markup=_vacancy_group_keyboard(group, run_id, page))
        return
    if len(group) == 1:
        msgs, kb = render_vacancy_detail(group[0])
    else:
        msgs, kb = render_vacancy_group(group, run_id)
    await _send_messages(context.bot, chat_id, msgs, kb)


async def _do_trend(context, chat_id, kind):
    st = _state(context, chat_id)
    if not st["query_text"]:
        await context.bot.send_message(chat_id, "Сначала создайте фильтр: ⚙️ Фильтры → ➕ Новый запрос.")
        return
    conn = _conn(context)
    if kind == "diff":
        res = analysis.diff_since_last(conn, st["query_text"], st["area"], st["top_n"])
        msgs = render_trend(res, st, "Изменения с прошлого сбора")
    else:
        res = analysis.month_trend(conn, st["query_text"], st["area"],
                                   st["period_days"], st["top_n"])
        msgs = render_trend(res, st, f"Тренд за {st['period_days']}д")
    await _send_messages(context.bot, chat_id, msgs, main_kb())


# --- callbacks ---------------------------------------------------------------
async def on_callback(update, context):
    q = update.callback_query
    cid = q.message.chat.id
    if _gate(context, cid) != "active":
        await q.answer("Доступ по приглашению — отправьте /start.", show_alert=True)
        return
    await q.answer()
    _touch(context, cid, update.effective_user)
    data = q.data

    if data == "top":
        await _do_top(context, cid)
    elif data == "vacs":
        await _do_vacancies(context, cid)
    elif data.startswith("vac:"):
        await _do_vacancy_detail(context, cid, data.split(":", 1)[1])
    elif data.startswith(("vacg:", "vacgp:")):
        await _do_vacancy_group(context, cid, q)
    elif data == "trend":
        await _do_trend(context, cid, kind="trend")
    elif data == "diff":
        await _do_trend(context, cid, kind="diff")
    elif data == "collect":
        st = _state(context, cid)
        await _submit(context, cid, "collect", st["query_text"], st["area"])
    elif data == "re_llm":
        await _reanalyze_active(context, cid, mode="llm")
    elif data.startswith(f"{CARD_PREFIX}:"):
        await _on_card_callback(context, cid, q)
    elif data.startswith("adm:"):
        await _on_admin_callback(update, context, cid, data[len("adm:"):])
    elif data == "flt":
        await _send_filter_cards(context, cid)
    elif data == "home":
        st = _state(context, cid)
        query, area = st["query_text"], _area_label(st["area"])
        text = (f"Активный фильтр: «{query}» / {area}" if query
                else "Сначала заведите фильтр для вакансий.")
        await q.edit_message_text(text, reply_markup=main_kb())
    elif data in LEGACY_FILTER_CALLBACKS or data.startswith(LEGACY_FILTER_PREFIXES):
        # кнопки старого общего меню фильтров из истории чата
        await context.bot.send_message(cid, "Меню фильтров обновилось — вот актуальные карточки.")
        await _send_filter_cards(context, cid, [q.message.message_id])


# --- ConversationHandler: свой запрос ---------------------------------------
async def ask_custom(update, context):
    q = update.callback_query
    await q.answer()
    if not await _pass(update, context):
        return ConversationHandler.END
    context.user_data.pop("editing_filter", None)
    await q.message.reply_text("Отправьте поисковый запрос (например: golang backend). "
                               "/cancel — отмена.")
    return AWAIT_TEXT


async def ask_edit_filter(update, context):
    q = update.callback_query
    cid = q.message.chat.id
    if _gate(context, cid) != "active":
        await q.answer("Доступ по приглашению — отправьте /start.", show_alert=True)
        return ConversationHandler.END
    await q.answer()
    saved = storage.user_saved_filters(_conn(context), cid)
    parsed = _parse_card_cb(q.data)
    if parsed is None:  # старая кнопка «✏️» правила выбранный фильтр
        st = _state(context, cid)
        pair = (st["query_text"], str(st["area"]))
        pair = pair if pair in saved else None
    else:
        pair = _filter_by_token(saved, parsed[1])
    if pair is None:
        await q.message.reply_text("Фильтр уже удалён или изменён. Откройте ⚙️ Фильтры заново.")
        return ConversationHandler.END
    context.user_data["editing_filter"] = pair
    await q.message.reply_text(f"Отправьте исправленный запрос вместо «{pair[0]}». "
                               "Регион сохранится. /cancel — отмена.")
    return AWAIT_EDIT


async def save_custom(update, context):
    if not await _pass(update, context):
        return ConversationHandler.END
    cid = update.effective_chat.id
    text = norm_query(update.message.text)
    if not text:
        await update.message.reply_text("Напишите ключевые слова для поиска вакансий или /cancel.")
        return AWAIT_TEXT
    await _save_and_collect_filter(context, cid, text)
    await _send_filter_cards(context, cid)
    return ConversationHandler.END


async def save_edit_filter(update, context):
    if not await _pass(update, context):
        return ConversationHandler.END
    cid = update.effective_chat.id
    pair = context.user_data.get("editing_filter")
    if pair is None:
        await update.message.reply_text("Редактирование отменено. Откройте фильтры заново.")
        return ConversationHandler.END
    text = norm_query(update.message.text)
    if not text:
        await update.message.reply_text("Пустой запрос. Отправьте исправленный текст или /cancel.")
        return AWAIT_EDIT
    old_query, area = pair
    status = _rename_saved_filter(context, cid, old_query, area, text, area)
    if status == "exists":
        await update.message.reply_text("Такой фильтр уже есть. Пришлите другой запрос или /cancel.")
        return AWAIT_EDIT
    context.user_data.pop("editing_filter", None)
    if status == "missing":
        await update.message.reply_text("Фильтр уже удалён.")
    elif status == "renamed":
        await update.message.reply_text(
            f"Фильтр исправлен: «{text}» / {_area_label(area)}. "
            "Сбор вакансий по новому фильтру поставлен в очередь.")
    else:
        await update.message.reply_text("Ключевые слова остались прежними.")
    await _send_filter_cards(context, cid)
    return ConversationHandler.END


async def cancel_custom(update, context):
    context.user_data.pop("editing_filter", None)
    if await _pass(update, context):
        await _send_with_reply_keyboard(context, update.effective_chat.id, "Настройка фильтра отменена.")
    return ConversationHandler.END


# --- ConversationHandler: регистрация по инвайт-коду -------------------------
async def cmd_start(update, context):
    cid = update.effective_chat.id
    context.user_data.pop("editing_filter", None)
    status = _gate(context, cid)
    if status == "banned":
        await update.message.reply_text("Доступ закрыт.")
        return ConversationHandler.END
    if status == "active":
        saved = storage.user_saved_filters(_conn(context), cid)
        if not saved:
            await update.message.reply_text(FIRST_FILTER_PROMPT)
            return AWAIT_TEXT
        state = _state(context, cid)
        if (state["query_text"], str(state["area"])) not in saved:
            _select_remaining_filter(context, cid)
        await _send_with_reply_keyboard(context, cid, HELP)
        return ConversationHandler.END
    await update.message.reply_text(NEED_INVITE)
    return AWAIT_INVITE


async def save_invite(update, context):
    cid = update.effective_chat.id
    user = update.effective_user
    verdict = storage.redeem_invite(_conn(context), update.message.text,
                                    cid, user.username if user else None)
    if verdict == "banned":
        await update.message.reply_text("Доступ закрыт. Обратитесь к администратору.")
        return ConversationHandler.END
    if verdict == "unknown_code":
        await update.message.reply_text("Код не найден. Проверьте и пришлите ещё раз "
                                        "или /cancel.")
        return AWAIT_INVITE
    if verdict == "exhausted":
        await update.message.reply_text("Этот код уже использован. Нужен новый — "
                                        "попросите у того, кто вас пригласил.")
        return AWAIT_INVITE
    _drop_gate_cache(context, cid)
    await update.message.reply_text(FIRST_FILTER_PROMPT)
    return AWAIT_TEXT


async def cancel_invite(update, context):
    await update.message.reply_text("Отменено. /start — попробовать снова.")
    return ConversationHandler.END


# --- админские действия ------------------------------------------------------
def admin_kb():
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("🎟 Код на 1", callback_data="adm:invite:1"),
         InlineKeyboardButton("🎟 Код на 5", callback_data="adm:invite:5")],
        [InlineKeyboardButton("👥 Пользователи", callback_data="adm:users"),
         InlineKeyboardButton("📈 Статистика", callback_data="adm:stats")],
        [InlineKeyboardButton("🎫 Выданные коды", callback_data="adm:invites")],
        [InlineKeyboardButton("⟳ Форс-сбор python", callback_data="adm:collect"),
         InlineKeyboardButton("📖 Словарь", callback_data="adm:dict")],
        [InlineKeyboardButton("⬅️ Меню", callback_data="home")],
    ])


ADMIN_TEXT = ("Панель админа.\n"
              "Блокировка — командой: /ban <chat_id>, /unban <chat_id>.")


async def _on_admin_callback(update, context, cid, action):
    """Кнопки админ-панели. Проверяем права здесь же: клавиатура могла остаться
    у бывшего админа — Telegram её не отзывает."""
    if not await _admin_only(update, context):
        return
    if action.startswith("invite:"):
        await _do_invite(context, cid, max_uses=int(action.split(":")[1]))
    elif action == "invites":
        await _do_invites(context, cid)
    elif action == "users":
        await _do_users(context, cid)
    elif action == "stats":
        await _do_stats(context, cid)
    elif action == "dict":
        await _do_dict(context, cid)
    elif action == "collect":
        await _submit(context, cid, "collect", DEFAULT_QUERY, DEFAULT_AREA)


async def _do_invite(context, chat_id, max_uses=1, note=None):
    code = secrets.token_urlsafe(6)
    storage.create_invite(_conn(context), code, chat_id, max_uses, note)
    # код отдельным сообщением и моноширинно — чтобы удобно копировать и пересылать
    await context.bot.send_message(
        chat_id, f"Инвайт-код (использований: {max_uses})"
                 + (f", заметка: {_esc(note)}" if note else "") + f":\n<code>{code}</code>",
        parse_mode="HTML")


async def _do_users(context, chat_id):
    conn = _conn(context)
    total, active = storage.user_counts(conn)
    rows = storage.list_users(conn, limit=40)
    lines = [f"Пользователей: {total} (активных за 7 дней: {active})"]
    for u in rows:
        flag = "🚫" if u["status"] == "banned" else "  "
        name = u["username"] or "—"
        lines.append(f"{flag} {u['chat_id']}  @{name}  "
                     f"фильтров: {u['saved_filter_count']}  "
                     f"LLM сегодня: {u['llm_jobs_today']}")
    await _send_messages(context.bot, chat_id, _chunk(lines, ""))


async def _do_invites(context, chat_id):
    rows = storage.list_invites(_conn(context))
    if not rows:
        await context.bot.send_message(chat_id, "Кодов ещё не выдавали.")
        return
    lines = ["Выданные коды (использовано/всего):"]
    for r in rows:
        left = "исчерпан" if r["used_count"] >= r["max_uses"] else "активен"
        lines.append(f"  {r['code']}  {r['used_count']}/{r['max_uses']}  {left}"
                     + (f"  — {r['note']}" if r["note"] else ""))
    await _send_messages(context.bot, chat_id, _chunk(lines, ""))


async def cmd_invite(update, context):
    """/invite [использований] [заметка] — выдать код доступа."""
    if not await _admin_only(update, context):
        return
    args = context.args or []
    has_count = bool(args) and args[0].isdigit()
    max_uses = int(args[0]) if has_count else 1
    note = " ".join(args[1:] if has_count else args) or None
    await _do_invite(context, update.effective_chat.id, max_uses, note)


async def cmd_invites(update, context):
    if not await _admin_only(update, context):
        return
    await _do_invites(context, update.effective_chat.id)


async def cmd_users(update, context):
    if not await _admin_only(update, context):
        return
    await _do_users(context, update.effective_chat.id)


async def _set_status(update, context, status, done_text):
    if not await _admin_only(update, context):
        return
    cid = update.effective_chat.id
    if not context.args or not context.args[0].lstrip("-").isdigit():
        await context.bot.send_message(cid, "Укажите chat_id: /ban 12345")
        return
    target = int(context.args[0])
    if status == "banned" and _is_admin(target):
        await context.bot.send_message(cid, "Администратора нельзя заблокировать через /ban.")
        return
    ok = storage.set_user_status(_conn(context), target, status)
    _drop_gate_cache(context, target)
    await context.bot.send_message(cid, done_text.format(target) if ok
                                   else f"Пользователь {target} не найден.")


async def cmd_ban(update, context):
    await _set_status(update, context, "banned", "Пользователь {} заблокирован.")


async def cmd_unban(update, context):
    await _set_status(update, context, "active", "Пользователь {} разблокирован.")


async def cmd_stats(update, context):
    if not await _admin_only(update, context):
        return
    await _do_stats(context, update.effective_chat.id)


async def _do_stats(context, cid):
    conn = _conn(context)
    total, active = storage.user_counts(conn)
    queued, running = jobs.queue_depth(conn)
    done, failed = jobs.stats_24h(conn)
    avg = jobs.avg_duration(conn)
    _, left_global = storage.llm_quota_left(conn, cid, _llm_quota_for(cid), LLM_QUOTA_GLOBAL)
    db_mb = os.path.getsize(DB_PATH) / 2**20 if os.path.exists(DB_PATH) else 0
    lines = [
        f"Пользователи: {total} (активных за 7 дней: {active})",
        f"Очередь: {queued} ждут, {running} в работе",
        f"За сутки: успешно {done}, с ошибкой {failed}",
        f"Средняя длительность задачи: {avg/60:.1f} мин" if avg else "Статистики по времени нет",
        f"Общая LLM-квота: осталось {left_global} из {LLM_QUOTA_GLOBAL}",
        f"Отслеживаемых запросов: {jobs.tracked_count(conn)}",
        f"Размер БД: {db_mb:.1f} МБ",
    ]
    await context.bot.send_message(cid, "\n".join(lines), reply_markup=admin_kb())


# --- воркеры очереди ---------------------------------------------------------
def _wake_workers(context):
    """Разбудить воркеров сразу после постановки задачи (иначе ждали бы опроса)."""
    ev = context.application.bot_data.get("wake")
    if ev is not None:
        ev.set()


def _can_receive(conn, chat_id):
    if _is_admin(chat_id):
        return True
    user = storage.get_user(conn, chat_id)
    return user is not None and user["status"] == "active"


async def _notify(bot, conn, chat_ids, text, keyboard=None):
    for cid in chat_ids:
        if not _can_receive(conn, cid):
            continue
        try:
            await bot.send_message(cid, text, reply_markup=keyboard)
        except Exception as e:  # чат удалён/бот заблокирован — остальным доставить надо
            print(f"[notify] chat={cid} не доставлено: {type(e).__name__}", flush=True)


async def _announce_result(app, job, res):
    """Разослать подписчикам итог задачи и сразу готовый топ."""
    conn = app.bot_data["conn"]
    chat_ids = jobs.watchers(conn, job["job_id"])
    if not chat_ids:
        return
    what = f"{job['query_text']} / {_area_label(job['area'])}"
    if res.get("status") != "ok":
        await _notify(app.bot, conn, chat_ids,
                      f"Не получилось обновить {what}: {res.get('error')}")
        return
    if job["kind"] == "collect":
        method = res.get("method", "?")
        if method.startswith("basic"):
            method = method.replace("basic", "базовый анализ", 1)
        head = (f"Готово [{method}]: {what}. Вакансий: {res['n']} "
                f"(новых: {res['new']}, из кэша: {res['reused']}).")
    else:
        head = f"Пересчитано [{res.get('method', '?')}]: {what}, вакансий {res['n']}."
    await _notify(app.bot, conn, chat_ids, head)
    for cid in chat_ids:
        if not _can_receive(conn, cid):
            continue
        st = storage.get_chat_state(conn, cid, STATE_DEFAULTS)
        if st["query_text"] != job["query_text"] or str(st["area"]) != str(job["area"]):
            continue  # пользователь уже переключился на другой запрос — топ не навязываем
        top = analysis.current_top(conn, job["query_text"], job["area"], st["top_n"])
        await _send_messages(app.bot, cid, render_top(top, st), main_kb())


def _top_change_text(query, area, changes):
    if not any(changes.values()):
        return None
    rose, fell = [], []
    for name, old_rank, old_count, new_rank, new_count in changes["changed"]:
        line = (f"• {name[:65]}: #{old_rank} → #{new_rank}, "
                f"{old_count} → {new_count} вакансий")
        # выше место — рост; при том же месте решает число вакансий
        (rose if (new_rank, -new_count) < (old_rank, -old_count) else fell).append(line)
    sections = [
        ("➕ Новые в топе", [f"• {name[:65]}: #{rank}, {count} вакансий"
                            for name, rank, count in changes["entered"]]),
        ("➖ Выпали из топа", [f"• {name[:65]}: было #{rank}, {count} вакансий"
                              for name, rank, count in changes["exited"]]),
        ("📈 Заметно выросли", rose),
        ("📉 Заметно упали", fell),
    ]
    lines = [f"🔔 Изменился топ требований: {query} / {_area_label(area)}"]
    for title, section_lines in sections:
        if section_lines:
            lines += ["", title, *section_lines]
    return "\n".join(lines)[:TG_LIMIT]


async def _notify_top_change(app, job, res):
    if job["kind"] != "collect" or res.get("status") != "ok" or res.get("method") != "llm":
        return
    conn = app.bot_data["conn"]
    recipients = jobs.subscribers(conn, job["query_text"], job["area"])
    if not recipients:
        return
    previous = storage.previous_ok_snapshot(conn, job["query_text"], job["area"],
                                            res["run_id"])
    if previous is None or previous["method"] != "llm":
        return
    changes = analysis.top_change(conn, job["query_text"], job["area"], res["run_id"])
    if changes is None:
        return
    message = _top_change_text(job["query_text"], job["area"], changes)
    if message:
        await _notify(app.bot, conn, recipients, message)


async def _run_job(app, job):
    conn = app.bot_data["conn"]
    loop = asyncio.get_running_loop()

    def progress(msg):
        watchers = jobs.watchers(conn, job["job_id"])
        if not watchers:
            return
        coro = _notify(app.bot, conn, watchers, msg)
        try:
            asyncio.run_coroutine_threadsafe(coro, loop)
        except RuntimeError:
            coro.close()  # цикл уже остановлен — идёт выключение

    if job["kind"] == "reanalyze":
        res = await asyncio.to_thread(collector.reanalyze_once, conn, job["query_text"],
                                      job["area"], job["mode"], progress)
    else:
        res = await asyncio.to_thread(collector.collect_once, conn, job["query_text"],
                                      job["area"], job["top_n"], DETAIL_THROTTLE,
                                      progress, job["mode"])
    ok = res.get("status") == "ok"
    jobs.finish(conn, job["job_id"], "done" if ok else "error",
                run_id=res.get("run_id"), method=res.get("method"), n=res.get("n"),
                error=res.get("error") or res.get("status") if not ok else None)
    await _announce_result(app, job, res)
    await _notify_top_change(app, job, res)
    if not ok and ADMINS:
        await _notify(app.bot, conn, [int(a) for a in ADMINS],
                      f"⚠️ Задача {job['job_id']} ({job['query_text']}) упала: "
                      f"{res.get('error') or res.get('status')}")


async def worker_loop(app, worker_id):
    conn = app.bot_data["conn"]
    wake = app.bot_data["wake"]
    while True:
        try:
            job = await asyncio.to_thread(jobs.claim_next, conn)
            if job is None:
                wake.clear()
                try:
                    await asyncio.wait_for(wake.wait(), timeout=QUEUE_POLL_SEC)
                except asyncio.TimeoutError:
                    pass
                continue
            print(f"[worker {worker_id}] задача {job['job_id']}: {job['kind']} "
                  f"{job['query_text']}/{job['area']} mode={job['mode']}", flush=True)
            await _run_job(app, job)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # воркер не должен умирать из-за одной задачи
            print(f"[worker {worker_id}] сбой: {type(e).__name__}: {e}", flush=True)
            await asyncio.sleep(QUEUE_POLL_SEC)


# --- планировщик / старт -----------------------------------------------------
async def scheduled_default(context: ContextTypes.DEFAULT_TYPE):
    """Основной отслеживаемый запрос."""
    conn = context.application.bot_data["conn"]
    if jobs.collect_status(conn, DEFAULT_QUERY, DEFAULT_AREA) in ("queued", "running"):
        return
    jobs.enqueue_automatic_collect(conn, DEFAULT_QUERY, DEFAULT_AREA, ANALYZE_TOP_N,
                                   _automatic_collect_mode(), LLM_QUOTA_GLOBAL)
    _wake_workers(context)


async def scheduled_tracked(context: ContextTypes.DEFAULT_TYPE):
    """Обновлять фильтры, начиная с самых давно ожидающих сбор."""
    conn = context.application.bot_data["conn"]
    now = datetime.now(timezone.utc)
    due = []
    for query, area, _subs in jobs.tracked_pairs(conn):
        if query == DEFAULT_QUERY and str(area) == str(DEFAULT_AREA):
            continue
        if jobs.collect_status(conn, query, area) in ("queued", "running"):
            continue
        latest = storage.latest_ok_snapshot(conn, query, area)
        finished = jobs.last_collect_finished(conn, query, area)
        last_attempt = max(finished or "", latest["ts_utc"] if latest else "")
        if not last_attempt or (now - datetime.fromisoformat(last_attempt)).total_seconds() >= TRACK_INTERVAL:
            due.append((last_attempt, query, area))
    if not due:
        return
    mode = _automatic_collect_mode()
    for _, query, area in sorted(due)[:TRACK_SWEEP_BATCH]:
        jobs.enqueue_automatic_collect(conn, query, area, ANALYZE_TOP_N,
                                       mode, LLM_QUOTA_GLOBAL)
    _wake_workers(context)


async def scheduled_vacuum(context: ContextTypes.DEFAULT_TYPE):
    conn = context.application.bot_data["conn"]
    await asyncio.to_thread(collector.prune_expired, conn)
    await asyncio.to_thread(storage.vacuum, conn)
    await asyncio.to_thread(storage.prune_backups, DB_PATH, collector.history_retention_days())


def _first_delay(conn):
    """Задержка до первого сбора: пусто/устарело -> сразу, иначе остаток интервала."""
    L = storage.latest_ok_snapshot(conn, DEFAULT_QUERY, DEFAULT_AREA)
    if not L:
        return 5
    age = _snapshot_age(L)
    return 5 if age >= COLLECT_INTERVAL else max(5, COLLECT_INTERVAL - age)


def _seed_users(conn):
    """Перевести прежний env-whitelist в таблицу users — строго один раз.

    Повторять на каждом старте нельзя: тогда любой chat_id, побывавший в env,
    оседал бы в users навсегда, и правка переменной не убирала бы доступ.
    """
    # дефолтный запрос отслеживается системно (chat_id=0) — тогда sweep един для всех
    jobs.track(conn, DEFAULT_QUERY, DEFAULT_AREA, 0)
    if storage.meta_flag(conn, "users_seeded"):
        return
    for chat_id in SEED_CHATS | ADMINS:
        try:
            storage.register_user(conn, int(chat_id), invite_code="seed")
        except ValueError:
            print(f"Пропущен нечисловой chat_id в whitelist: {chat_id!r}", flush=True)
    print(f"Стартовый список пользователей перенесён в users: "
          f"{len(SEED_CHATS | ADMINS)} шт.", flush=True)


USER_COMMANDS = [
    BotCommand("top", "Топ требований"),
    BotCommand("vacancies", "Актуальные вакансии"),
    BotCommand("trend", "Тренд за месяц"),
    BotCommand("diff", "Что изменилось"),
    BotCommand("filters", "Фильтры"),
    BotCommand("refresh", "Обновить данные (сбор сейчас)"),
    BotCommand("reanalyze_llm", "Пересчитать топ через LLM (без загрузки)"),
    BotCommand("reanalyze_basic", "Пересчитать топ по словарю (без загрузки)"),
    BotCommand("tracked", "Сохранённые фильтры"),
    BotCommand("status", "Статус и лимиты"),
    BotCommand("help", "Справка"),
]

ADMIN_COMMANDS = [
    BotCommand("invite", "Выдать инвайт-код"),
    BotCommand("invites", "Выданные коды"),
    BotCommand("users", "Список пользователей"),
    BotCommand("ban", "Заблокировать пользователя"),
    BotCommand("unban", "Разблокировать пользователя"),
    BotCommand("stats", "Статистика очереди и лимитов"),
    BotCommand("collect", "Форс-сбор отслеживаемого запроса"),
    BotCommand("dict", "Кандидаты в словарь технологий"),
]


async def post_init(app):
    app.bot_data["wake"] = asyncio.Event()
    app.bot_data["workers"] = [
        asyncio.create_task(worker_loop(app, i + 1)) for i in range(WORKERS)]
    print(f"Воркеров очереди: {WORKERS}", flush=True)
    await app.bot.set_my_commands(USER_COMMANDS)
    # админам — расширенное меню в их личном чате (scope перекрывает общий список)
    for chat_id in ADMINS:
        try:
            await app.bot.set_my_commands(
                USER_COMMANDS + ADMIN_COMMANDS,
                scope=BotCommandScopeChat(chat_id=int(chat_id)))
        except Exception as e:
            # чат админа боту ещё неизвестен (не писал ему) — не повод падать на старте
            print(f"Меню админа {chat_id} не выставлено: {type(e).__name__}: {e}", flush=True)


async def post_shutdown(app):
    for task in app.bot_data.get("workers", []):
        task.cancel()


def main():
    conn = storage.connect(DB_PATH)
    storage.init_schema(conn)
    _seed_users(conn)
    stale = jobs.requeue_stale(conn)
    if stale:
        print(f"Возвращено в очередь после рестарта: {stale}", flush=True)

    # Диалог обрабатывает апдейты по порядку: ключевые слова могут прийти сразу за инвайтом.
    # Долгий сбор по-прежнему выполняется в воркерах.
    # AIORateLimiter: результат одной задачи рассылается всем подписчикам, без
    # троттлинга это упёрлось бы в лимиты Telegram.
    app = (Application.builder().token(get_token())
           .concurrent_updates(False).rate_limiter(AIORateLimiter())
           .post_init(post_init).post_shutdown(post_shutdown).build())
    app.bot_data["conn"] = conn

    # Нажатие нижней кнопки — обычный текст. Из состояний диалогов его надо исключить,
    # иначе «📊 Топ» уйдёт в поисковый запрос или в поле инвайт-кода; в fallbacks кнопка
    # выполняет действие и закрывает диалог.
    button_filter = filters.Text([*REPLY_ACTIONS, LEGACY_TRACK_BUTTON])
    dialog_text = filters.TEXT & ~filters.COMMAND & ~button_filter
    button_fallback = MessageHandler(filters.Text(list(REPLY_ACTIONS)), on_reply_button)

    user_dialogue = ConversationHandler(
        entry_points=[CommandHandler("start", cmd_start),
                      CallbackQueryHandler(ask_custom, pattern=r"^text:custom$"),
                      CallbackQueryHandler(ask_edit_filter, pattern=r"^(edit_filter|fc:edit:[0-9a-f]+)$")],
        states={AWAIT_INVITE: [MessageHandler(dialog_text, save_invite),
                               CommandHandler("cancel", cancel_invite)],
                AWAIT_TEXT: [MessageHandler(dialog_text, save_custom)],
                AWAIT_EDIT: [MessageHandler(dialog_text, save_edit_filter)]},
        fallbacks=[CommandHandler("cancel", cancel_custom), button_fallback],
        allow_reentry=True,
        per_message=False,
    )
    app.add_handler(user_dialogue)
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("top", cmd_top))
    app.add_handler(CommandHandler("vacancies", cmd_vacancies))
    app.add_handler(CommandHandler("trend", cmd_trend))
    app.add_handler(CommandHandler("diff", cmd_diff))
    app.add_handler(CommandHandler("filters", cmd_filters))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CommandHandler("refresh", cmd_refresh))
    app.add_handler(CommandHandler("reanalyze_llm", cmd_reanalyze_llm))
    app.add_handler(CommandHandler("reanalyze_basic", cmd_reanalyze_basic))
    app.add_handler(CommandHandler(["track", "untrack"], cmd_legacy_track))
    app.add_handler(CommandHandler("tracked", cmd_tracked))
    app.add_handler(CommandHandler("collect", cmd_collect))
    app.add_handler(CommandHandler("dict", cmd_dict))
    app.add_handler(CommandHandler("invite", cmd_invite))
    app.add_handler(CommandHandler("invites", cmd_invites))
    app.add_handler(CommandHandler("users", cmd_users))
    app.add_handler(CommandHandler("ban", cmd_ban))
    app.add_handler(CommandHandler("unban", cmd_unban))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CallbackQueryHandler(on_callback))
    # кнопки нижней клавиатуры — до заглушки unknown, иначе она перехватит их текст
    app.add_handler(MessageHandler(button_filter, on_reply_button))
    # лог всех апдейтов (группа -1: выполняется до основных хендлеров, не мешает им)
    app.add_handler(MessageHandler(filters.ALL, log_update), group=-1)
    app.add_handler(CallbackQueryHandler(log_update), group=-1)
    # заглушка на нераспознанный текст/команды — добавляется последней в группе 0
    app.add_handler(MessageHandler(filters.TEXT, unknown))

    delay = _first_delay(conn)
    L = storage.latest_ok_snapshot(conn, DEFAULT_QUERY, DEFAULT_AREA)
    if L and delay > 5:
        print(f"Кэш свежий ({L['ts_msk']}); первый сбор через {delay/60:.0f} мин", flush=True)
    else:
        print("Кэш пуст или устарел — сбор при старте", flush=True)
    app.job_queue.run_repeating(scheduled_default, interval=COLLECT_INTERVAL,
                                first=delay, name="collect")
    app.job_queue.run_repeating(scheduled_tracked, interval=TRACK_SWEEP_SECONDS,
                                first=60, name="tracked")
    app.job_queue.run_repeating(scheduled_vacuum, interval=86400, first=3600, name="vacuum")
    print(f"Бот запущен. Автосбор и подписки каждые {COLLECT_INTERVAL/3600:g} ч.",
          flush=True)
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
