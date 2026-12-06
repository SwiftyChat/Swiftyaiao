import asyncio
import logging
import os
import time
from datetime import date, datetime, timezone
from typing import Any, Awaitable, Callable, Optional

import aiohttp
import aiosqlite
from aiogram import BaseMiddleware, Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.filters import Command, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    BotCommand,
    CallbackQuery,
    ChatMemberUpdated,
    FSInputFile,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
    ReplyKeyboardMarkup,
    TelegramObject,
)
from dotenv import load_dotenv
from openai import AsyncOpenAI

load_dotenv()
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("bot")

# ----------------------------------------------------------------------------
# Настройки
# ----------------------------------------------------------------------------
BRAND = "Swifty Ai"

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
RUSAPIX_API_KEY = os.getenv("RUSAPIX_API_KEY", "")
CRYPTOBOT_TOKEN = os.getenv("CRYPTOBOT_TOKEN", "")
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if x.isdigit()}

OPENROUTER_BASE_URL = os.getenv("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1")
RUSAPIX_BASE_URL = os.getenv("RUSAPIX_BASE_URL", "https://rusapix.ru/v1")
CRYPTOBOT_API_URL = os.getenv("CRYPTOBOT_API_URL", "https://pay.crypt.bot/api")

DB_PATH = os.getenv("DB_PATH", "bot.db")

# GIF, который показывается вместе с сообщениями бота.
# Способы задать: 1) положить файл welcome.gif рядом с bot.py,
# 2) админом отправить GIF прямо в чат с ботом (сохранится сам),
# 3) указать WELCOME_GIF=путь_или_ссылка в .env
WELCOME_GIF = os.getenv("WELCOME_GIF", "welcome.gif")
# all — GIF в каждом «экране» (меню, профиль, подписка...), start — только в приветствии
GIF_MODE = os.getenv("GIF_MODE", "all").lower()

FREE_INTERVAL = 24 * 60 * 60  # 1 бесплатный запрос раз в 24 часа
PRO_DAILY_LIMIT = 40          # запросов в день к обычным PRO-моделям
VIP_DAILY_LIMIT = 5           # запросов в день суммарно ко всем VIP-моделям
HISTORY_LIMIT = 8
NEW_CHAT_TITLE = "Новый чат"

AUTO_FREE = "openrouter/free"
DEFAULT_MODEL = AUTO_FREE
MAX_FREE_MODELS = 4

# ----------------------------------------------------------------------------
# Обязательная подписка на каналы
# ----------------------------------------------------------------------------
# Бот должен быть АДМИНИСТРАТОРОМ в каждом канале — иначе Telegram не даст проверить подписку.
# chat_id:
#   • публичный канал — его @username;
#   • приватный канал (ссылка вида t.me/+...) — числовой ID вида -1001234567890.
#     Узнать его просто: сделайте бота админом канала — он сам пришлёт ID в личку админам из ADMIN_IDS.
REQUIRED_CHANNELS = [
    {
        "title": "SkySword SMP",
        "chat_id": "@SMPskysword",
        "url": "https://t.me/SMPskysword",
    },
    {
        "title": "Наш второй канал",
        "chat_id": None,  # ← сюда вставьте числовой ID приватного канала, например -1001234567890
        "url": "https://t.me/+mSk3OwX5Ih9kODI1",
    },
]
SUB_CHECK_CACHE_TTL = 120  # сек: после успешной проверки не дёргаем Telegram повторно

# ----------------------------------------------------------------------------
# Модели (tier: free / pro / vip)
# ----------------------------------------------------------------------------
MODELS = {
    "f0": {"name": "Авто-выбор", "id": AUTO_FREE, "provider": "openrouter", "tier": "free"},
    "f1": {"name": "NVIDIA Nemotron 3 Ultra", "id": "nvidia/nemotron-3-ultra:free", "provider": "openrouter", "tier": "free"},
    "f2": {"name": "Poolside Laguna S 2.1", "id": "poolside/laguna-s-2.1:free", "provider": "openrouter", "tier": "free"},
    "p1": {"name": "DeepSeek V4 Pro", "id": "deepseek/deepseek-v4-pro", "provider": "rusapix", "tier": "pro"},
    "p2": {"name": "Grok 4.7", "id": "x-ai/grok-4.7", "provider": "rusapix", "tier": "pro"},
    "p3": {"name": "Gemini 3.8 Flash", "id": "google/gemini-3.8-flash", "provider": "rusapix", "tier": "pro"},
    "p4": {"name": "Kimi K2.7 Code", "id": "moonshot/kimi-k2.7-code", "provider": "rusapix", "tier": "pro"},
    "v1": {"name": "Claude Fable 5.2", "id": "anthropic/claude-fable-5.2", "provider": "rusapix", "tier": "vip"},
    "v2": {"name": "ChatGPT 5.4", "id": "openai/gpt-5.4", "provider": "rusapix", "tier": "vip"},
    "v3": {"name": "Gemini 3.8 Pro", "id": "google/gemini-3.8-pro", "provider": "rusapix", "tier": "vip"},
}
MODEL_BY_ID: dict[str, dict] = {}


def rebuild_model_index() -> None:
    MODEL_BY_ID.clear()
    for m in MODELS.values():
        MODEL_BY_ID[m["id"]] = m


rebuild_model_index()

TARIFFS = {
    7: {"title": "Тест-драйв", "stars": 99, "usdt": 1.5, "badge": "🚀"},
    30: {"title": "Оптимальный", "stars": 249, "usdt": 3.5, "badge": "🔥"},
    90: {"title": "Выгодный", "stars": 599, "usdt": 8.5, "badge": "👑"},
}

# ----------------------------------------------------------------------------
# Клиенты API
# ----------------------------------------------------------------------------
openrouter_client = AsyncOpenAI(base_url=OPENROUTER_BASE_URL, api_key=OPENROUTER_API_KEY or "none")
rusapix_client = AsyncOpenAI(base_url=RUSAPIX_BASE_URL, api_key=RUSAPIX_API_KEY or "none")
CLIENTS = {"openrouter": openrouter_client, "rusapix": rusapix_client}

router = Router()
user_locks: dict[int, asyncio.Lock] = {}
GIF_STATE: dict[str, Optional[str]] = {"file_id": None}


def get_lock(user_id: int) -> asyncio.Lock:
    lock = user_locks.get(user_id)
    if lock is None:
        lock = asyncio.Lock()
        user_locks[user_id] = lock
    return lock


async def refresh_free_models() -> None:
    """Сверяет бесплатные модели со списком OpenRouter: убирает исчезнувшие и добавляет актуальные :free."""
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{OPENROUTER_BASE_URL}/models", timeout=aiohttp.ClientTimeout(total=25)
            ) as resp:
                data = await resp.json()
        items = data.get("data", [])
    except Exception:
        log.exception("Не удалось получить список моделей OpenRouter — оставляю модели как есть")
        return
    if not items:
        return

    available = {m.get("id") for m in items}
    for key, m in list(MODELS.items()):
        if m["tier"] == "free" and m["id"] != AUTO_FREE and m["id"] not in available:
            log.warning("Бесплатная модель недоступна и убрана из меню: %s", m["id"])
            del MODELS[key]

    def is_free(m: dict) -> bool:
        pricing = m.get("pricing") or {}
        try:
            return (
                str(m.get("id", "")).endswith(":free")
                and float(pricing.get("prompt", 1)) == 0
                and float(pricing.get("completion", 1)) == 0
            )
        except (TypeError, ValueError):
            return False

    free_candidates = [m for m in items if is_free(m)]
    free_candidates.sort(key=lambda m: m.get("context_length") or 0, reverse=True)
    present = {m["id"] for m in MODELS.values()}
    free_count = sum(1 for m in MODELS.values() if m["tier"] == "free")
    n = 1
    for m in free_candidates:
        if free_count >= MAX_FREE_MODELS:
            break
        if m["id"] in present:
            continue
        name = (m.get("name") or m["id"]).replace("(free)", "").strip()[:34]
        MODELS[f"a{n}"] = {"name": name, "id": m["id"], "provider": "openrouter", "tier": "free"}
        present.add(m["id"])
        free_count += 1
        n += 1
    rebuild_model_index()
    log.info("Бесплатные модели: %s", [m["id"] for m in MODELS.values() if m["tier"] == "free"])


# ----------------------------------------------------------------------------
# База данных
# ----------------------------------------------------------------------------
async def init_db() -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.executescript(
            f"""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                username TEXT,
                subscription_until INTEGER DEFAULT 0,
                current_model TEXT DEFAULT '{DEFAULT_MODEL}',
                last_free_request_ts INTEGER DEFAULT 0,
                pro_daily_requests INTEGER DEFAULT 0,
                last_pro_date TEXT DEFAULT '',
                active_chat_id INTEGER DEFAULT 0,
                vip_daily_requests INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS chats (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                title TEXT,
                created_at INTEGER
            );
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id INTEGER,
                role TEXT,
                content TEXT,
                created_at INTEGER
            );
            CREATE TABLE IF NOT EXISTS payments (
                invoice_id TEXT PRIMARY KEY,
                user_id INTEGER,
                provider TEXT,
                amount REAL,
                days INTEGER,
                status TEXT
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_chats_user ON chats(user_id);
            CREATE INDEX IF NOT EXISTS idx_messages_chat ON messages(chat_id);
            """
        )
        cur = await db.execute("PRAGMA table_info(users)")
        cols = {row[1] for row in await cur.fetchall()}
        if "vip_daily_requests" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN vip_daily_requests INTEGER DEFAULT 0")
        if "active_chat_id" not in cols:
            await db.execute("ALTER TABLE users ADD COLUMN active_chat_id INTEGER DEFAULT 0")
        await db.commit()


async def get_setting(key: str) -> Optional[str]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT value FROM settings WHERE key=?", (key,))
        row = await cur.fetchone()
        return row[0] if row else None


async def set_setting(key: str, value: Optional[str]) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        if value is None:
            await db.execute("DELETE FROM settings WHERE key=?", (key,))
        else:
            await db.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, value))
        await db.commit()


async def get_user(user_id: int, username: Optional[str] = None) -> dict:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        await db.execute(
            "INSERT OR IGNORE INTO users (user_id, username, current_model) VALUES (?, ?, ?)",
            (user_id, username, DEFAULT_MODEL),
        )
        if username:
            await db.execute("UPDATE users SET username=? WHERE user_id=?", (username, user_id))
        await db.commit()
        cur = await db.execute("SELECT * FROM users WHERE user_id=?", (user_id,))
        row = await cur.fetchone()
        return dict(row)


def is_active(user: dict) -> bool:
    return (user.get("subscription_until") or 0) > int(time.time())


async def grant_subscription(user_id: int, days: int) -> int:
    await get_user(user_id)
    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT subscription_until FROM users WHERE user_id=?", (user_id,))
        row = await cur.fetchone()
        current = (row[0] or 0) if row else 0
        new_until = max(now, current) + days * 86400
        await db.execute("UPDATE users SET subscription_until=? WHERE user_id=?", (new_until, user_id))
        await db.commit()
    return new_until


async def revoke_subscription(user_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("UPDATE users SET subscription_until=0 WHERE user_id=?", (user_id,))
        await db.commit()
        return cur.rowcount > 0


async def set_model(user_id: int, model_id: str) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET current_model=? WHERE user_id=?", (model_id, user_id))
        await db.commit()


async def create_chat(user_id: int, title: str = NEW_CHAT_TITLE) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO chats (user_id, title, created_at) VALUES (?, ?, ?)",
            (user_id, title, int(time.time())),
        )
        chat_id = cur.lastrowid
        await db.execute("UPDATE users SET active_chat_id=? WHERE user_id=?", (chat_id, user_id))
        await db.commit()
        return chat_id


async def get_active_chat(user: dict) -> Optional[dict]:
    chat_id = user.get("active_chat_id") or 0
    if not chat_id:
        return None
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM chats WHERE id=? AND user_id=?", (chat_id, user["user_id"]))
        row = await cur.fetchone()
        return dict(row) if row else None


async def list_chats(user_id: int, limit: int = 15) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM chats WHERE user_id=? ORDER BY id DESC LIMIT ?", (user_id, limit)
        )
        return [dict(r) for r in await cur.fetchall()]


async def chat_owned(user_id: int, chat_id: int) -> Optional[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM chats WHERE id=? AND user_id=?", (chat_id, user_id))
        row = await cur.fetchone()
        return dict(row) if row else None


async def set_active_chat(user_id: int, chat_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET active_chat_id=? WHERE user_id=?", (chat_id, user_id))
        await db.commit()


async def delete_chat(user_id: int, chat_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM messages WHERE chat_id=?", (chat_id,))
        await db.execute("DELETE FROM chats WHERE id=? AND user_id=?", (chat_id, user_id))
        await db.execute(
            "UPDATE users SET active_chat_id=0 WHERE user_id=? AND active_chat_id=?", (user_id, chat_id)
        )
        await db.commit()


async def get_history(chat_id: int) -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT role, content FROM messages WHERE chat_id=? ORDER BY id DESC LIMIT ?",
            (chat_id, HISTORY_LIMIT),
        )
        rows = await cur.fetchall()
    rows.reverse()
    return [{"role": r[0], "content": r[1]} for r in rows]


async def save_exchange(chat_id: int, user_text: str, answer: str) -> None:
    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO messages (chat_id, role, content, created_at) VALUES (?, 'user', ?, ?)",
            (chat_id, user_text, now),
        )
        await db.execute(
            "INSERT INTO messages (chat_id, role, content, created_at) VALUES (?, 'assistant', ?, ?)",
            (chat_id, answer, now),
        )
        await db.commit()


async def rename_chat(chat_id: int, title: str) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE chats SET title=? WHERE id=?", (title, chat_id))
        await db.commit()


async def mark_free_used(user_id: int) -> None:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET last_free_request_ts=? WHERE user_id=?", (int(time.time()), user_id))
        await db.commit()


async def _bump_daily(user_id: int, column: str) -> None:
    """Увеличивает суточный счётчик; при смене даты сбрасывает и PRO, и VIP счётчики."""
    today = date.today().isoformat()
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT pro_daily_requests, vip_daily_requests, last_pro_date FROM users WHERE user_id=?",
            (user_id,),
        )
        row = await cur.fetchone()
        pro, vip, last = (row[0] or 0, row[1] or 0, row[2]) if row else (0, 0, "")
        if last != today:
            pro, vip = 0, 0
        if column == "pro":
            pro += 1
        else:
            vip += 1
        await db.execute(
            "UPDATE users SET pro_daily_requests=?, vip_daily_requests=?, last_pro_date=? WHERE user_id=?",
            (pro, vip, today, user_id),
        )
        await db.commit()


async def mark_pro_used(user_id: int) -> None:
    await _bump_daily(user_id, "pro")


async def mark_vip_used(user_id: int) -> None:
    await _bump_daily(user_id, "vip")


def pro_used_today(user: dict) -> int:
    if user.get("last_pro_date") == date.today().isoformat():
        return user.get("pro_daily_requests") or 0
    return 0


def vip_used_today(user: dict) -> int:
    if user.get("last_pro_date") == date.today().isoformat():
        return user.get("vip_daily_requests") or 0
    return 0


# ----------------------------------------------------------------------------
# Оформление: GIF-карточки
# ----------------------------------------------------------------------------
def gif_source():
    """Возвращает источник GIF (file_id / ссылка / файл) или None."""
    if GIF_STATE["file_id"]:
        return GIF_STATE["file_id"]
    if WELCOME_GIF.startswith(("http://", "https://")):
        return WELCOME_GIF
    if os.path.isfile(WELCOME_GIF):
        return FSInputFile(WELCOME_GIF)
    return None


async def send_card(message: Message, text: str, reply_markup=None, gif: bool = False) -> Message:
    """Отправляет сообщение вместе с GIF (если он есть). gif=True — показывать всегда, иначе по GIF_MODE."""
    show = gif or GIF_MODE == "all"
    src = gif_source() if show and len(text) <= 1000 else None
    if src is not None:
        try:
            sent = await message.answer_animation(
                animation=src, caption=text, reply_markup=reply_markup, parse_mode=ParseMode.HTML
            )
            media = sent.animation or sent.document
            if media and not isinstance(src, str):
                GIF_STATE["file_id"] = media.file_id
                await set_setting("gif_file_id", media.file_id)
            return sent
        except TelegramBadRequest:
            log.exception("Не удалось отправить GIF — отправляю обычным сообщением")
            if isinstance(src, str) and src == GIF_STATE["file_id"]:
                GIF_STATE["file_id"] = None
                await set_setting("gif_file_id", None)
    return await message.answer(text, reply_markup=reply_markup)


async def edit_card(call: CallbackQuery, text: str, reply_markup=None) -> None:
    msg = call.message
    try:
        if msg.animation or msg.photo or msg.video or msg.document:
            await msg.edit_caption(caption=text, reply_markup=reply_markup)
        else:
            await msg.edit_text(text, reply_markup=reply_markup)
    except TelegramBadRequest:
        pass


def bar(used: int, total: int, width: int = 10) -> str:
    if total <= 0:
        return "▱" * width
    filled = min(width, round(width * used / total))
    return "▰" * filled + "▱" * (width - filled)


# ----------------------------------------------------------------------------
# Клавиатуры
# ----------------------------------------------------------------------------
BTN_NEW = "➕ Новый чат"
BTN_CHATS = "🗂 Мои чаты"
BTN_MODEL = "🧠 Выбрать модель"
BTN_SUB = "💎 Подписка PRO"
BTN_PROFILE = "👤 Профиль"
MENU_BUTTONS = {BTN_NEW, BTN_CHATS, BTN_MODEL, BTN_SUB, BTN_PROFILE}


def main_menu() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text=BTN_NEW), KeyboardButton(text=BTN_CHATS)],
            [KeyboardButton(text=BTN_MODEL), KeyboardButton(text=BTN_SUB)],
            [KeyboardButton(text=BTN_PROFILE)],
        ],
        resize_keyboard=True,
        input_field_placeholder=f"Спросите {BRAND}…",
    )


def sub_button() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="💎 Оформить подписку PRO", callback_data="sub:open")]]
    )


def choose_model_button() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="🧠 Выбрать модель", callback_data="menu:models")]]
    )


def tariffs_kb() -> InlineKeyboardMarkup:
    rows = []
    for days, t in TARIFFS.items():
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{t['badge']} {days} дней · {t['stars']}⭐ / {t['usdt']} USDT",
                    callback_data=f"buy:{days}",
                )
            ]
        )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def pay_method_kb(days: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="⭐ Telegram Stars", callback_data=f"pay:stars:{days}")],
            [InlineKeyboardButton(text="💰 CryptoBot (USDT)", callback_data=f"pay:crypto:{days}")],
            [InlineKeyboardButton(text="⬅️ Назад к тарифам", callback_data="sub:open")],
        ]
    )


MODELS_HEADER = (
    f"🧠 <b>Выбор модели · {BRAND}</b>\n\n"
    "🔒 — доступно только с подпиской PRO\n"
    "🔥 — флагманы (до 5 запросов/день на PRO)"
)


def models_kb(user: dict) -> InlineKeyboardMarkup:
    active = is_active(user)
    rows = []
    sections = [
        ("free", "━━━━  🆓 БЕСПЛАТНЫЕ  ━━━━"),
        ("pro", "━━━━  💎 PRO  ━━━━"),
        ("vip", "━━━━  🔥 VIP · ФЛАГМАНЫ  ━━━━"),
    ]
    for tier, title in sections:
        items = [(k, m) for k, m in MODELS.items() if m["tier"] == tier]
        if not items:
            continue
        rows.append([InlineKeyboardButton(text=title, callback_data="noop")])
        for key, m in items:
            mark = "✅ " if m["id"] == user["current_model"] else ""
            lock = "" if tier == "free" or active else "🔒 "
            fire = "🔥 " if tier == "vip" else ""
            rows.append(
                [InlineKeyboardButton(text=f"{mark}{lock}{fire}{m['name']}", callback_data=f"model:{key}")]
            )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def admin_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📊 Статистика", callback_data="adm:stats")],
            [InlineKeyboardButton(text="🎁 Выдать подписку", callback_data="adm:grant")],
            [InlineKeyboardButton(text="❌ Забрать подписку", callback_data="adm:revoke")],
            [InlineKeyboardButton(text="📢 Рассылка", callback_data="adm:broadcast")],
            [InlineKeyboardButton(text="🎞 Сменить GIF", callback_data="adm:gif")],
        ]
    )


# ----------------------------------------------------------------------------
# Утилиты
# ----------------------------------------------------------------------------
def fmt_dt(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%d.%m.%Y %H:%M UTC")


async def send_long(message: Message, text: str, footer: str = "") -> None:
    text = text.strip() or "Пустой ответ от модели."
    chunks = [text[i : i + 4000] for i in range(0, len(text), 4000)]
    if footer:
        if len(chunks[-1]) + len(footer) <= 4096:
            chunks[-1] += footer
        else:
            chunks.append(footer.strip())
    for c in chunks:
        await message.answer(c, parse_mode=None)


def free_wait_text(user: dict) -> Optional[str]:
    left = (user.get("last_free_request_ts") or 0) + FREE_INTERVAL - int(time.time())
    if left <= 0:
        return None
    hours, rem = divmod(left, 3600)
    minutes = rem // 60
    return (
        "⏳ <b>Бесплатный лимит (1 запрос в 24 часа) исчерпан.</b>\n\n"
        f"Следующий бесплатный запрос будет доступен через <b>{hours} ч. {minutes} мин.</b>\n\n"
        "Чтобы общаться без ограничений и открыть мощные модели — оформите подписку PRO"
    )


def resolve_model(user: dict) -> dict:
    return MODEL_BY_ID.get(user["current_model"]) or MODEL_BY_ID[AUTO_FREE]


# ----------------------------------------------------------------------------
# Проверка подписки на обязательные каналы
# ----------------------------------------------------------------------------
SUB_CACHE: dict[int, float] = {}
_warned_channels: set[str] = set()


async def get_missing_channels(bot: Bot, user_id: int, use_cache: bool = True) -> list[dict]:
    """Возвращает каналы, на которые пользователь НЕ подписан.
    Если канал проверить нельзя (не задан ID / бот не админ) — он пропускается, чтобы не заблокировать всех."""
    if use_cache and SUB_CACHE.get(user_id, 0) > time.time():
        return []
    missing: list[dict] = []
    for ch in REQUIRED_CHANNELS:
        chat_id = ch.get("chat_id")
        if not chat_id:
            if ch["url"] not in _warned_channels:
                _warned_channels.add(ch["url"])
                log.warning("Для канала %s не задан chat_id — подписка на него не проверяется", ch["url"])
            continue
        try:
            member = await bot.get_chat_member(chat_id, user_id)
        except (TelegramBadRequest, TelegramForbiddenError) as e:
            if str(chat_id) not in _warned_channels:
                _warned_channels.add(str(chat_id))
                log.warning("Не могу проверить подписку на %s (бот не админ канала / неверный ID?): %s", chat_id, e)
            continue
        except Exception:
            log.exception("Ошибка проверки подписки на %s", chat_id)
            continue
        status = str(getattr(member.status, "value", member.status))
        if status in ("left", "kicked") or (status == "restricted" and not getattr(member, "is_member", True)):
            missing.append(ch)
    if not missing:
        SUB_CACHE[user_id] = time.time() + SUB_CHECK_CACHE_TTL
    else:
        SUB_CACHE.pop(user_id, None)
    return missing


def subscribe_prompt(missing: list[dict]) -> tuple[str, InlineKeyboardMarkup]:
    text = (
        f"🔒 <b>Чтобы пользоваться {BRAND}, подпишитесь на наши каналы:</b>\n\n"
        + "\n".join(f"📢 {ch['title']}" for ch in missing)
        + "\n\nПосле подписки нажмите «✅ Я подписался»."
    )
    rows = [[InlineKeyboardButton(text=f"📢 {ch['title']}", url=ch["url"])] for ch in missing]
    rows.append([InlineKeyboardButton(text="✅ Я подписался", callback_data="chan:check")])
    return text, InlineKeyboardMarkup(inline_keyboard=rows)


class SubscriptionMiddleware(BaseMiddleware):
    """Не пускает к боту тех, кто не подписан на обязательные каналы. Админы бота проверку не проходят."""

    async def __call__(
        self,
        handler: Callable[[TelegramObject, dict[str, Any]], Awaitable[Any]],
        event: TelegramObject,
        data: dict[str, Any],
    ) -> Any:
        user = getattr(event, "from_user", None)
        if user is None or user.id in ADMIN_IDS:
            return await handler(event, data)
        if isinstance(event, Message):
            # оплата Stars не должна теряться, чат не в личке — не трогаем
            if event.successful_payment or event.chat.type != "private":
                return await handler(event, data)
        elif isinstance(event, CallbackQuery):
            if event.data == "chan:check":
                return await handler(event, data)
        missing = await get_missing_channels(data["bot"], user.id)
        if not missing:
            return await handler(event, data)
        text, kb = subscribe_prompt(missing)
        if isinstance(event, CallbackQuery):
            await event.answer("Сначала подпишитесь на каналы", show_alert=True)
            if event.message:
                await event.message.answer(text, reply_markup=kb)
        else:
            await event.answer(text, reply_markup=kb)
        return None


router.message.outer_middleware(SubscriptionMiddleware())
router.callback_query.outer_middleware(SubscriptionMiddleware())


@router.callback_query(F.data == "chan:check")
async def check_subscription(call: CallbackQuery, bot: Bot):
    missing = await get_missing_channels(bot, call.from_user.id, use_cache=False)
    if missing:
        names = ", ".join(ch["title"] for ch in missing)
        await call.answer(f"❌ Вы ещё не подписаны: {names}", show_alert=True)
        return
    await call.answer("✅ Подписка подтверждена!")
    await get_user(call.from_user.id, call.from_user.username)
    try:
        await call.message.delete()
    except TelegramBadRequest:
        pass
    await call.message.answer("🚀", reply_markup=main_menu())
    await send_card(call.message, WELCOME_TEXT, gif=True)


@router.my_chat_member()
async def on_bot_chat_status(event: ChatMemberUpdated, bot: Bot):
    """Когда бота делают админом канала — присылает админам ID этого канала (нужен для приватных каналов)."""
    if event.chat.type not in ("channel", "supergroup", "group"):
        return
    if str(getattr(event.new_chat_member.status, "value", event.new_chat_member.status)) != "administrator":
        return
    title = (event.chat.title or "").replace("<", "&lt;").replace(">", "&gt;")
    for admin_id in ADMIN_IDS:
        try:
            await bot.send_message(
                admin_id,
                f"✅ Бот стал админом: <b>{title}</b>\n"
                f"ID для REQUIRED_CHANNELS: <code>{event.chat.id}</code>",
            )
        except Exception:
            pass


# ----------------------------------------------------------------------------
# Пользовательские команды и меню
# ----------------------------------------------------------------------------
WELCOME_TEXT = (
    f"⚡ <b>{BRAND}</b> — все нейросети в одном боте\n\n"
    "🆓 <b>Free</b> — 1 запрос в 24 часа\n"
    f"💎 <b>PRO</b> — безлимит на Free + {PRO_DAILY_LIMIT} запросов/день на PRO-моделях\n"
    f"🔥 <b>VIP</b> — {VIP_DAILY_LIMIT} запросов/день: Claude, ChatGPT, Gemini Pro\n\n"
    "<i>Просто напишите сообщение — и я отвечу.</i>"
)


@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await get_user(message.from_user.id, message.from_user.username)
    await message.answer("🚀", reply_markup=main_menu())
    await send_card(message, WELCOME_TEXT, gif=True)


@router.message(Command("new"))
@router.message(F.text == BTN_NEW)
async def new_chat(message: Message, state: FSMContext):
    await state.clear()
    await get_user(message.from_user.id, message.from_user.username)
    await create_chat(message.from_user.id)
    await send_card(
        message,
        "✨ <b>Новый чат создан</b>\n<i>Напишите ваш вопрос — я готов.</i>",
        reply_markup=main_menu(),
    )


def chats_kb(chats: list[dict], active_id: int) -> InlineKeyboardMarkup:
    rows = []
    for c in chats:
        mark = "🟢 " if c["id"] == active_id else "💬 "
        rows.append(
            [
                InlineKeyboardButton(text=f"{mark}{c['title']}", callback_data=f"chat:open:{c['id']}"),
                InlineKeyboardButton(text="🗑", callback_data=f"chat:del:{c['id']}"),
            ]
        )
    return InlineKeyboardMarkup(inline_keyboard=rows)


@router.message(Command("chats"))
@router.message(F.text == BTN_CHATS)
async def my_chats(message: Message, state: FSMContext):
    await state.clear()
    user = await get_user(message.from_user.id, message.from_user.username)
    chats = await list_chats(user["user_id"])
    if not chats:
        await message.answer("🗂 У вас пока нет чатов. Напишите сообщение — чат создастся автоматически.")
        return
    await message.answer(
        "🗂 <b>Ваши чаты</b>\n🟢 — активный · 🗑 — удалить",
        reply_markup=chats_kb(chats, user["active_chat_id"]),
    )


@router.callback_query(F.data == "noop")
async def noop(call: CallbackQuery):
    await call.answer()


@router.callback_query(F.data.startswith("chat:open:"))
async def chat_open(call: CallbackQuery):
    chat_id = int(call.data.split(":")[2])
    chat = await chat_owned(call.from_user.id, chat_id)
    if not chat:
        await call.answer("Чат не найден", show_alert=True)
        return
    await set_active_chat(call.from_user.id, chat_id)
    await call.answer("Чат выбран")
    try:
        await call.message.edit_reply_markup(
            reply_markup=chats_kb(await list_chats(call.from_user.id), chat_id)
        )
    except TelegramBadRequest:
        pass
    await call.message.answer(
        f"✅ Активный чат: <b>{chat['title'].replace('<', '&lt;').replace('>', '&gt;')}</b>\nМожете продолжать диалог."
    )


@router.callback_query(F.data.startswith("chat:del:"))
async def chat_del(call: CallbackQuery):
    chat_id = int(call.data.split(":")[2])
    chat = await chat_owned(call.from_user.id, chat_id)
    if not chat:
        await call.answer("Чат не найден", show_alert=True)
        return
    await delete_chat(call.from_user.id, chat_id)
    await call.answer("Чат удалён")
    user = await get_user(call.from_user.id)
    chats = await list_chats(user["user_id"])
    if not chats:
        await call.message.edit_text("🗂 У вас больше нет чатов.")
        return
    await call.message.edit_text(
        "🗂 <b>Ваши чаты</b>\n🟢 — активный · 🗑 — удалить",
        reply_markup=chats_kb(chats, user["active_chat_id"]),
    )


@router.message(Command("models"))
@router.message(F.text == BTN_MODEL)
async def choose_model(message: Message, state: FSMContext):
    await state.clear()
    user = await get_user(message.from_user.id, message.from_user.username)
    await send_card(message, MODELS_HEADER, reply_markup=models_kb(user))


@router.callback_query(F.data == "menu:models")
async def menu_models(call: CallbackQuery):
    user = await get_user(call.from_user.id)
    await call.answer()
    await send_card(call.message, MODELS_HEADER, reply_markup=models_kb(user))


@router.callback_query(F.data.startswith("model:"))
async def model_selected(call: CallbackQuery):
    key = call.data.split(":")[1]
    model = MODELS.get(key)
    if not model:
        await call.answer("Список моделей обновился, откройте меню заново", show_alert=True)
        return
    user = await get_user(call.from_user.id)
    if model["tier"] in ("pro", "vip") and not is_active(user):
        await call.answer("Эта модель доступна только с подпиской PRO", show_alert=True)
        await call.message.answer("🔒 Эта модель доступна только по подписке PRO.", reply_markup=sub_button())
        return
    await set_model(call.from_user.id, model["id"])
    user["current_model"] = model["id"]
    await call.answer(f"Выбрана: {model['name']}")
    try:
        await call.message.edit_reply_markup(reply_markup=models_kb(user))
    except TelegramBadRequest:
        pass


@router.message(Command("profile"))
@router.message(F.text == BTN_PROFILE)
async def profile(message: Message, state: FSMContext):
    await state.clear()
    user = await get_user(message.from_user.id, message.from_user.username)
    active = is_active(user)
    model = resolve_model(user)
    tier_icon = {"free": "🆓", "pro": "💎", "vip": "🔥"}[model["tier"]]
    if active:
        pro_u, vip_u = pro_used_today(user), vip_used_today(user)
        text = (
            f"👤 <b>Профиль · {BRAND}</b>\n"
            "━━━━━━━━━━━━━━\n"
            f"🆔 ID: <code>{user['user_id']}</code>\n"
            f"💎 Статус: <b>PRO</b> до {fmt_dt(user['subscription_until'])}\n"
            f"{tier_icon} Модель: <b>{model['name']}</b>\n"
            "━━━━━━━━━━━━━━\n"
            "🆓 Free-модели: <b>безлимит</b>\n"
            f"💎 PRO-запросы сегодня: <b>{pro_u} / {PRO_DAILY_LIMIT}</b>\n"
            f"<code>{bar(pro_u, PRO_DAILY_LIMIT)}</code>\n"
            f"🔥 VIP-запросы сегодня: <b>{vip_u} / {VIP_DAILY_LIMIT}</b>\n"
            f"<code>{bar(vip_u, VIP_DAILY_LIMIT)}</code>"
        )
    else:
        left = (user["last_free_request_ts"] or 0) + FREE_INTERVAL - int(time.time())
        if left > 0:
            free_line = f"⏳ Следующий через <b>{left // 3600} ч. {(left % 3600) // 60} мин.</b>"
        else:
            free_line = "✅ Бесплатный запрос <b>доступен</b>"
        text = (
            f"👤 <b>Профиль · {BRAND}</b>\n"
            "━━━━━━━━━━━━━━\n"
            f"🆔 ID: <code>{user['user_id']}</code>\n"
            "🆓 Статус: <b>без подписки</b>\n"
            f"{tier_icon} Модель: <b>{model['name']}</b>\n"
            "━━━━━━━━━━━━━━\n"
            f"{free_line}\n"
            f"🔥 VIP-запросы сегодня: <b>0 / {VIP_DAILY_LIMIT}</b> <i>(нужна подписка PRO)</i>"
        )
    await send_card(message, text, reply_markup=None if active else sub_button())


# ----------------------------------------------------------------------------
# Подписка и оплата
# ----------------------------------------------------------------------------
SUB_TEXT = (
    f"💎 <b>Подписка PRO · {BRAND}</b>\n\n"
    "✔️ Безлимит на бесплатные модели\n"
    f"✔️ <b>{PRO_DAILY_LIMIT} запросов/день</b> к PRO: DeepSeek V4 Pro, Grok 4.7, Gemini 3.8 Flash, Kimi K2.7 Code\n"
    f"✔️ 🔥 <b>{VIP_DAILY_LIMIT} запросов/день</b> к флагманам: Claude Fable 5.2, ChatGPT 5.4, Gemini 3.8 Pro\n\n"
    "👇 Выберите тариф"
)


@router.message(Command("pro"))
@router.message(F.text == BTN_SUB)
async def sub_menu(message: Message, state: FSMContext):
    await state.clear()
    await get_user(message.from_user.id, message.from_user.username)
    await send_card(message, SUB_TEXT, reply_markup=tariffs_kb())


@router.callback_query(F.data == "sub:open")
async def sub_open(call: CallbackQuery):
    await call.answer()
    await edit_card(call, SUB_TEXT, tariffs_kb())


@router.callback_query(F.data.startswith("buy:"))
async def buy_tariff(call: CallbackQuery):
    days = int(call.data.split(":")[1])
    t = TARIFFS.get(days)
    if not t:
        await call.answer("Тариф не найден", show_alert=True)
        return
    await call.answer()
    await edit_card(
        call,
        f"{t['badge']} <b>Тариф «{t['title']}» — {days} дней</b>\n"
        f"Стоимость: <b>{t['stars']}⭐</b> или <b>{t['usdt']} USDT</b>\n\n"
        "Выберите способ оплаты:",
        pay_method_kb(days),
    )


@router.callback_query(F.data.startswith("pay:stars:"))
async def pay_stars(call: CallbackQuery, bot: Bot):
    days = int(call.data.split(":")[2])
    t = TARIFFS.get(days)
    if not t:
        await call.answer("Тариф не найден", show_alert=True)
        return
    await call.answer()
    await bot.send_invoice(
        chat_id=call.from_user.id,
        title=f"{BRAND} PRO · {days} дней",
        description=f"Доступ к PRO и VIP моделям нейросетей на {days} дн.",
        payload=f"sub:{days}",
        currency="XTR",
        prices=[LabeledPrice(label=f"PRO {days} дн.", amount=t["stars"])],
        provider_token="",
    )


@router.pre_checkout_query()
async def pre_checkout(query: PreCheckoutQuery):
    await query.answer(ok=True)


@router.message(F.successful_payment)
async def successful_payment(message: Message):
    sp = message.successful_payment
    try:
        days = int(sp.invoice_payload.split(":")[1])
    except (IndexError, ValueError):
        log.error("Bad payload: %s", sp.invoice_payload)
        return
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT OR IGNORE INTO payments (invoice_id, user_id, provider, amount, days, status) "
            "VALUES (?, ?, 'stars', ?, ?, 'paid')",
            (sp.telegram_payment_charge_id, message.from_user.id, sp.total_amount, days),
        )
        await db.commit()
        is_new = cur.rowcount == 1
    if is_new:
        until = await grant_subscription(message.from_user.id, days)
        await send_card(
            message,
            f"🎉 <b>Оплата получена!</b>\n💎 PRO активна до <b>{fmt_dt(until)}</b>",
            reply_markup=main_menu(),
            gif=True,
        )


async def cryptobot_request(method: str, params: dict) -> dict:
    headers = {"Crypto-Pay-API-Token": CRYPTOBOT_TOKEN}
    async with aiohttp.ClientSession() as session:
        async with session.post(
            f"{CRYPTOBOT_API_URL}/{method}",
            json=params,
            headers=headers,
            timeout=aiohttp.ClientTimeout(total=20),
        ) as resp:
            return await resp.json()


@router.callback_query(F.data.startswith("pay:crypto:"))
async def pay_crypto(call: CallbackQuery):
    days = int(call.data.split(":")[2])
    t = TARIFFS.get(days)
    if not t:
        await call.answer("Тариф не найден", show_alert=True)
        return
    if not CRYPTOBOT_TOKEN:
        await call.answer("Оплата через CryptoBot не настроена", show_alert=True)
        return
    await call.answer()
    try:
        data = await cryptobot_request(
            "createInvoice",
            {
                "currency_type": "crypto",
                "asset": "USDT",
                "amount": str(t["usdt"]),
                "description": f"{BRAND} PRO на {days} дней",
                "payload": f"{call.from_user.id}:{days}",
                "allow_comments": False,
            },
        )
        if not data.get("ok"):
            raise RuntimeError(str(data))
        inv = data["result"]
    except Exception as e:
        log.exception("CryptoBot createInvoice failed")
        await call.message.answer(
            f"⚠️ Не удалось создать счёт в CryptoBot. Попробуйте позже.\n{e}", parse_mode=None
        )
        return
    invoice_id = str(inv["invoice_id"])
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT OR IGNORE INTO payments (invoice_id, user_id, provider, amount, days, status) "
            "VALUES (?, ?, 'cryptobot', ?, ?, 'pending')",
            (invoice_id, call.from_user.id, t["usdt"], days),
        )
        await db.commit()
    kb = InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="💳 Оплатить в CryptoBot", url=inv["bot_invoice_url"])],
            [InlineKeyboardButton(text="🔄 Проверить оплату", callback_data=f"chk:{invoice_id}")],
        ]
    )
    await call.message.answer(
        f"💰 <b>Счёт на {t['usdt']} USDT создан</b>\nПосле оплаты нажмите «🔄 Проверить оплату».",
        reply_markup=kb,
    )


@router.callback_query(F.data.startswith("chk:"))
async def check_crypto(call: CallbackQuery):
    invoice_id = call.data.split(":")[1]
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "SELECT user_id, days, status FROM payments WHERE invoice_id=? AND provider='cryptobot'",
            (invoice_id,),
        )
        row = await cur.fetchone()
    if not row or row[0] != call.from_user.id:
        await call.answer("Счёт не найден", show_alert=True)
        return
    _, days, status = row
    if status == "paid":
        await call.answer("Этот счёт уже оплачен и начислен ✅", show_alert=True)
        return
    try:
        data = await cryptobot_request("getInvoices", {"invoice_ids": invoice_id})
        if not data.get("ok"):
            raise RuntimeError(str(data))
        items = data["result"].get("items", [])
        inv_status = items[0]["status"] if items else "unknown"
    except Exception:
        log.exception("CryptoBot getInvoices failed")
        await call.answer("Не удалось проверить оплату, попробуйте позже", show_alert=True)
        return
    if inv_status != "paid":
        await call.answer("Оплата пока не найдена. Попробуйте через минуту.", show_alert=True)
        return
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "UPDATE payments SET status='paid' WHERE invoice_id=? AND status='pending'", (invoice_id,)
        )
        await db.commit()
        first = cur.rowcount == 1
    if not first:
        await call.answer("Этот счёт уже начислен ✅", show_alert=True)
        return
    until = await grant_subscription(call.from_user.id, days)
    await call.answer("Оплата найдена!")
    await send_card(
        call.message,
        f"🎉 <b>Оплата получена!</b>\n💎 PRO активна до <b>{fmt_dt(until)}</b>",
        reply_markup=main_menu(),
        gif=True,
    )


# ----------------------------------------------------------------------------
# Админ-панель
# ----------------------------------------------------------------------------
class AdminStates(StatesGroup):
    grant = State()
    revoke = State()
    broadcast = State()


def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


@router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return
    await state.clear()
    await message.answer(f"🛠 <b>Админ-панель · {BRAND}</b>", reply_markup=admin_kb())


@router.callback_query(F.data.startswith("adm:"))
async def admin_actions(call: CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id):
        await call.answer("Нет доступа", show_alert=True)
        return
    action = call.data.split(":")[1]
    await call.answer()
    if action == "stats":
        now = int(time.time())
        async with aiosqlite.connect(DB_PATH) as db:
            total = (await (await db.execute("SELECT COUNT(*) FROM users")).fetchone())[0]
            active = (
                await (await db.execute("SELECT COUNT(*) FROM users WHERE subscription_until>?", (now,))).fetchone()
            )[0]
            paid = (await (await db.execute("SELECT COUNT(*) FROM payments WHERE status='paid'")).fetchone())[0]
            stars = (
                await (
                    await db.execute(
                        "SELECT COALESCE(SUM(amount),0) FROM payments WHERE status='paid' AND provider='stars'"
                    )
                ).fetchone()
            )[0]
            usdt = (
                await (
                    await db.execute(
                        "SELECT COALESCE(SUM(amount),0) FROM payments WHERE status='paid' AND provider='cryptobot'"
                    )
                ).fetchone()
            )[0]
        await call.message.answer(
            "📊 <b>Статистика</b>\n━━━━━━━━━━━━━━\n"
            f"👥 Пользователей: <b>{total}</b>\n"
            f"💎 Активных PRO: <b>{active}</b>\n"
            f"🧾 Оплаченных чеков: <b>{paid}</b>\n"
            f"💰 Выручка: <b>{int(stars)} ⭐</b> и <b>{usdt:.2f} USDT</b>"
        )
    elif action == "grant":
        await state.set_state(AdminStates.grant)
        await call.message.answer("Введите: user_id и количество дней (например, 123456789 30)\n/cancel — отмена")
    elif action == "revoke":
        await state.set_state(AdminStates.revoke)
        await call.message.answer("Введите user_id, у которого нужно забрать подписку\n/cancel — отмена")
    elif action == "broadcast":
        await state.set_state(AdminStates.broadcast)
        await call.message.answer(
            "Отправьте текст (или фото с подписью) для рассылки всем пользователям\n/cancel — отмена"
        )
    elif action == "gif":
        await state.clear()
        await call.message.answer(
            "🎞 Отправьте мне GIF-анимацию (как GIF, не как файл) — она будет показываться "
            "вместе с сообщениями бота."
        )


@router.message(Command("cancel"))
async def cmd_cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("Отменено.", reply_markup=main_menu())


@router.message(AdminStates.grant)
async def admin_grant(message: Message, state: FSMContext, bot: Bot):
    if not is_admin(message.from_user.id):
        return
    parts = (message.text or "").split()
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit() or int(parts[1]) <= 0:
        await message.answer("Неверный формат. Пример: 123456789 30")
        return
    uid, days = int(parts[0]), int(parts[1])
    until = await grant_subscription(uid, days)
    await state.clear()
    await message.answer(f"✅ Пользователю {uid} выдано {days} дн. PRO (до {fmt_dt(until)}).")
    try:
        await bot.send_message(
            uid, f"🎁 <b>Вам выдана PRO-подписка на {days} дн.!</b>\nАктивна до {fmt_dt(until)}."
        )
    except (TelegramForbiddenError, TelegramBadRequest):
        await message.answer("⚠️ Уведомление пользователю не доставлено (бот не запущен или заблокирован).")


@router.message(AdminStates.revoke)
async def admin_revoke(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return
    text = (message.text or "").strip()
    if not text.isdigit():
        await message.answer("Введите числовой user_id.")
        return
    ok = await revoke_subscription(int(text))
    await state.clear()
    await message.answer("✅ Подписка обнулена." if ok else "Пользователь не найден в базе.")


@router.message(AdminStates.broadcast)
async def admin_broadcast(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id):
        return
    await state.clear()
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT user_id FROM users")
        ids = [r[0] for r in await cur.fetchall()]
    await message.answer(f"📢 Рассылка запущена ({len(ids)} получателей)...")
    delivered = blocked = failed = 0
    for uid in ids:
        try:
            await message.copy_to(uid, parse_mode=None)
            delivered += 1
        except TelegramForbiddenError:
            blocked += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)
    await message.answer(
        f"📢 <b>Рассылка завершена</b>\n\nДоставлено: {delivered}\nЗаблокировали бота: {blocked}\nПрочие ошибки: {failed}"
    )


@router.message(StateFilter(None), F.animation)
async def admin_set_gif(message: Message):
    """Админ отправляет GIF боту — он сохраняется и показывается вместе с сообщениями."""
    if not is_admin(message.from_user.id):
        return
    GIF_STATE["file_id"] = message.animation.file_id
    await set_setting("gif_file_id", message.animation.file_id)
    await send_card(message, f"✅ <b>GIF сохранён.</b>\nТеперь он показывается вместе с сообщениями {BRAND}.", gif=True)


# ----------------------------------------------------------------------------
# Запрос к нейросети
# ----------------------------------------------------------------------------
async def ask_model(model: dict, messages: list[dict]) -> str:
    """Отправляет запрос. Если бесплатная модель недоступна — автоматически пробует авто-роутер OpenRouter."""
    try:
        resp = await CLIENTS[model["provider"]].chat.completions.create(
            model=model["id"], messages=messages, timeout=120
        )
        answer = (resp.choices[0].message.content or "").strip()
        if not answer:
            raise RuntimeError("Модель вернула пустой ответ")
        return answer
    except Exception:
        if model["tier"] == "free" and model["id"] != AUTO_FREE:
            log.warning("Free-модель %s не ответила, пробую %s", model["id"], AUTO_FREE)
            resp = await openrouter_client.chat.completions.create(
                model=AUTO_FREE, messages=messages, timeout=120
            )
            answer = (resp.choices[0].message.content or "").strip()
            if not answer:
                raise RuntimeError("Модель вернула пустой ответ")
            return answer
        raise


# ----------------------------------------------------------------------------
# Основной обработчик сообщений
# ----------------------------------------------------------------------------
@router.message(StateFilter(None), F.text, ~F.text.startswith("/"))
async def handle_text(message: Message, bot: Bot):
    if message.text in MENU_BUTTONS:
        return
    uid = message.from_user.id
    status_msg = None
    async with get_lock(uid):
        user = await get_user(uid, message.from_user.username)
        active = is_active(user)
        model = resolve_model(user)
        tier = model["tier"]

        # --- проверка лимитов (запись — только после успешного ответа) ---
        if tier in ("pro", "vip") and not active:
            await send_card(
                message,
                "🔒 <b>Эта модель доступна только по подписке PRO.</b>\n"
                "Оформите подписку или выберите бесплатную модель.",
                reply_markup=sub_button(),
            )
            return
        if tier == "vip" and vip_used_today(user) >= VIP_DAILY_LIMIT:
            await send_card(
                message,
                "⚠️ Дневной лимит на флагманские VIP-модели (5 запросов в день) исчерпан. "
                "Вы можете продолжить общение на стандартных PRO-моделях (Grok 4.7, DeepSeek V4 Pro) "
                "без ограничений до завтра!",
                reply_markup=choose_model_button(),
            )
            return
        if tier == "pro" and pro_used_today(user) >= PRO_DAILY_LIMIT:
            await send_card(
                message,
                f"⏳ <b>Суточный лимит PRO-моделей ({PRO_DAILY_LIMIT} запросов) исчерпан.</b>\n"
                "Вы можете продолжить общение на бесплатных моделях или вернуться завтра.",
                reply_markup=choose_model_button(),
            )
            return
        if tier == "free" and not active:
            wait = free_wait_text(user)
            if wait:
                await send_card(message, wait, reply_markup=sub_button())
                return

        # --- чат и контекст ---
        chat = await get_active_chat(user)
        if not chat:
            chat_id = await create_chat(uid)
            chat = {"id": chat_id, "title": NEW_CHAT_TITLE}
        history = await get_history(chat["id"])
        messages = history + [{"role": "user", "content": message.text}]

        try:
            await bot.send_chat_action(message.chat.id, "typing")
            status_msg = await message.answer(f"⚡ <b>{BRAND}</b> думает…")
        except Exception:
            pass

        # --- запрос к нейросети ---
        try:
            answer = await ask_model(model, messages)
        except Exception as e:
            log.exception("API error")
            if status_msg:
                try:
                    await status_msg.delete()
                except Exception:
                    pass
            await message.answer(
                "⚠️ Модель сейчас недоступна или вернула ошибку. Лимит запроса не потрачен — "
                "попробуйте ещё раз или выберите другую модель.\n\n"
                f"Детали: {str(e)[:200]}",
                reply_markup=choose_model_button(),
                parse_mode=None,
            )
            return

        # --- успех: сохраняем и списываем лимит ---
        await save_exchange(chat["id"], message.text, answer)
        if chat["title"] == NEW_CHAT_TITLE and not history:
            await rename_chat(chat["id"], message.text.strip().replace("\n", " ")[:30])
        if tier == "vip":
            await mark_vip_used(uid)
        elif tier == "pro":
            await mark_pro_used(uid)
        elif not active:
            await mark_free_used(uid)

    if status_msg:
        try:
            await status_msg.delete()
        except Exception:
            pass
    icon = {"free": "🆓", "pro": "💎", "vip": "🔥"}[tier]
    await send_long(message, answer, footer=f"\n\n{icon} {model['name']} · {BRAND}")
    if not active and tier == "free":
        await message.answer(
            "ℹ️ <i>Это был ваш бесплатный запрос на сегодня. Для безлимита — подписка PRO.</i>",
            reply_markup=sub_button(),
        )


# ----------------------------------------------------------------------------
# Запуск
# ----------------------------------------------------------------------------
async def setup_bot_profile(bot: Bot) -> None:
    try:
        await bot.set_my_commands(
            [
                BotCommand(command="start", description="⚡ Главное меню"),
                BotCommand(command="new", description="➕ Новый чат"),
                BotCommand(command="chats", description="🗂 Мои чаты"),
                BotCommand(command="models", description="🧠 Выбрать модель"),
                BotCommand(command="pro", description="💎 Подписка PRO"),
                BotCommand(command="profile", description="👤 Профиль"),
            ]
        )
        await bot.set_my_name(BRAND)
        await bot.set_my_short_description("⚡ Swifty Ai — Claude, ChatGPT, Gemini, Grok и другие нейросети в одном боте")
        await bot.set_my_description(
            "⚡ Swifty Ai — все нейросети в одном боте.\n\n"
            "🆓 Бесплатные модели\n💎 PRO: DeepSeek, Grok, Gemini, Kimi\n🔥 VIP: Claude, ChatGPT, Gemini Pro"
        )
    except Exception:
        log.exception("Не удалось обновить профиль бота (не критично)")


async def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("Не задан BOT_TOKEN в .env")
    await init_db()
    GIF_STATE["file_id"] = await get_setting("gif_file_id")
    await refresh_free_models()
    bot = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    await setup_bot_profile(bot)
    await bot.delete_webhook(drop_pending_updates=True)
    log.info("%s запущен", BRAND)
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
