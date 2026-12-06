import asyncio
import logging
import os
import time
from datetime import date, datetime, timezone
from typing import Optional

import aiohttp
import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.filters import Command, CommandStart, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    LabeledPrice,
    Message,
    PreCheckoutQuery,
    ReplyKeyboardMarkup,
)
from dotenv import load_dotenv
from openai import AsyncOpenAI

load_dotenv()
logging.basicConfig(level=logging.INFO)
log = logging.getLogger("bot")

# ----------------------------------------------------------------------------
# Настройки
# ----------------------------------------------------------------------------
BOT_TOKEN = os.getenv("BOT_TOKEN", "")
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
RUSAPIX_API_KEY = os.getenv("RUSAPIX_API_KEY", "")
CRYPTOBOT_TOKEN = os.getenv("CRYPTOBOT_TOKEN", "")
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", "").replace(" ", "").split(",") if x.isdigit()}

OPENROUTER_BASE_URL = os.getenv("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1")
RUSAPIX_BASE_URL = os.getenv("RUSAPIX_BASE_URL", "https://rusapix.ru/v1")
CRYPTOBOT_API_URL = os.getenv("CRYPTOBOT_API_URL", "https://pay.crypt.bot/api")

DB_PATH = os.getenv("DB_PATH", "bot.db")

FREE_INTERVAL = 24 * 60 * 60  # 1 бесплатный запрос раз в 24 часа
PRO_DAILY_LIMIT = 40
HISTORY_LIMIT = 8
DEFAULT_MODEL = "deepseek/deepseek-r1:free"
NEW_CHAT_TITLE = "Новый чат"

# ----------------------------------------------------------------------------
# Модели
# ----------------------------------------------------------------------------
MODELS = {
    "m1": {"name": "DeepSeek R1 Free", "id": "deepseek/deepseek-r1:free", "provider": "openrouter", "status": "free"},
    "m2": {"name": "Llama 3.3 70B Free", "id": "meta-llama/llama-3.3-70b-instruct:free", "provider": "openrouter", "status": "free"},
    "m3": {"name": "Qwen 2.5 72B Free", "id": "qwen/qwen-2.5-72b-instruct:free", "provider": "openrouter", "status": "free"},
    "m4": {"name": "DeepSeek V4 Pro", "id": "deepseek/deepseek-v4-pro", "provider": "rusapix", "status": "pro"},
    "m5": {"name": "Grok 4.7", "id": "x-ai/grok-4.7", "provider": "rusapix", "status": "pro"},
    "m6": {"name": "Gemini 3.8 Flash", "id": "google/gemini-3.8-flash", "provider": "rusapix", "status": "pro"},
    "m7": {"name": "Kimi K3.1 Pro", "id": "moonshot/kimi-k3.1-pro", "provider": "rusapix", "status": "pro"},
}
MODEL_BY_ID = {m["id"]: m for m in MODELS.values()}

TARIFFS = {
    7: {"title": "Тест-драйв", "stars": 99, "usdt": 1.5},
    30: {"title": "Оптимальный", "stars": 249, "usdt": 3.5},
    90: {"title": "Выгодный", "stars": 599, "usdt": 8.5},
}

# ----------------------------------------------------------------------------
# Клиенты API
# ----------------------------------------------------------------------------
openrouter_client = AsyncOpenAI(base_url=OPENROUTER_BASE_URL, api_key=OPENROUTER_API_KEY or "none")
rusapix_client = AsyncOpenAI(base_url=RUSAPIX_BASE_URL, api_key=RUSAPIX_API_KEY or "none")
CLIENTS = {"openrouter": openrouter_client, "rusapix": rusapix_client}

router = Router()
user_locks: dict[int, asyncio.Lock] = {}


def get_lock(user_id: int) -> asyncio.Lock:
    lock = user_locks.get(user_id)
    if lock is None:
        lock = asyncio.Lock()
        user_locks[user_id] = lock
    return lock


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
                active_chat_id INTEGER DEFAULT 0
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
            CREATE INDEX IF NOT EXISTS idx_chats_user ON chats(user_id);
            CREATE INDEX IF NOT EXISTS idx_messages_chat ON messages(chat_id);
            """
        )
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


async def user_exists(user_id: int) -> bool:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT 1 FROM users WHERE user_id=?", (user_id,))
        return await cur.fetchone() is not None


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


async def count_messages(chat_id: int) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT COUNT(*) FROM messages WHERE chat_id=?", (chat_id,))
        return (await cur.fetchone())[0]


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


async def mark_pro_used(user_id: int) -> None:
    today = date.today().isoformat()
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT pro_daily_requests, last_pro_date FROM users WHERE user_id=?", (user_id,))
        row = await cur.fetchone()
        count = (row[0] or 0) + 1 if row and row[1] == today else 1
        await db.execute(
            "UPDATE users SET pro_daily_requests=?, last_pro_date=? WHERE user_id=?", (count, today, user_id)
        )
        await db.commit()


def pro_used_today(user: dict) -> int:
    if user.get("last_pro_date") == date.today().isoformat():
        return user.get("pro_daily_requests") or 0
    return 0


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
    )


def sub_button() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[[InlineKeyboardButton(text="💎 Оформить подписку PRO", callback_data="sub:open")]]
    )


def tariffs_kb() -> InlineKeyboardMarkup:
    rows = []
    for days, t in TARIFFS.items():
        rows.append(
            [
                InlineKeyboardButton(
                    text=f"{days} дн. ({t['title']}) — {t['stars']}⭐ / {t['usdt']} USDT",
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
            [InlineKeyboardButton(text="⬅️ Назад", callback_data="sub:open")],
        ]
    )


def models_kb(user: dict) -> InlineKeyboardMarkup:
    active = is_active(user)
    rows = []
    for key, m in MODELS.items():
        mark = "✅ " if m["id"] == user["current_model"] else ""
        lock = "" if m["status"] == "free" or active else "🔒 "
        tag = "PRO" if m["status"] == "pro" else "Free"
        rows.append(
            [InlineKeyboardButton(text=f"{mark}{lock}{m['name']} · {tag}", callback_data=f"model:{key}")]
        )
    return InlineKeyboardMarkup(inline_keyboard=rows)


def admin_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        inline_keyboard=[
            [InlineKeyboardButton(text="📊 Статистика", callback_data="adm:stats")],
            [InlineKeyboardButton(text="🎁 Выдать подписку", callback_data="adm:grant")],
            [InlineKeyboardButton(text="❌ Забрать подписку", callback_data="adm:revoke")],
            [InlineKeyboardButton(text="📢 Рассылка", callback_data="adm:broadcast")],
        ]
    )


# ----------------------------------------------------------------------------
# Утилиты
# ----------------------------------------------------------------------------
def fmt_dt(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%d.%m.%Y %H:%M UTC")


async def send_long(message: Message, text: str) -> None:
    text = text.strip() or "Пустой ответ от модели."
    for i in range(0, len(text), 4000):
        await message.answer(text[i : i + 4000])


def free_wait_text(user: dict) -> Optional[str]:
    left = (user.get("last_free_request_ts") or 0) + FREE_INTERVAL - int(time.time())
    if left <= 0:
        return None
    hours, rem = divmod(left, 3600)
    minutes = rem // 60
    return (
        f"⏳ Бесплатный лимит (1 запрос в 24 часа) исчерпан. "
        f"Следующий бесплатный запрос будет доступен через {hours} ч. {minutes} мин. "
        f"Чтобы общаться без ограничений и открыть мощные модели — оформите подписку PRO"
    )


# ----------------------------------------------------------------------------
# Пользовательские команды и меню
# ----------------------------------------------------------------------------
@router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await get_user(message.from_user.id, message.from_user.username)
    await message.answer(
        "👋 Привет! Я даю доступ к нейросетям прямо в Telegram.\n\n"
        "🆓 Без подписки: 1 бесплатный запрос раз в 24 часа.\n"
        f"💎 С PRO: безлимит на бесплатные модели + {PRO_DAILY_LIMIT} запросов в день к мощным PRO-моделям.\n\n"
        "Просто напишите сообщение, чтобы начать.",
        reply_markup=main_menu(),
    )


@router.message(F.text == BTN_NEW)
async def new_chat(message: Message, state: FSMContext):
    await state.clear()
    await get_user(message.from_user.id, message.from_user.username)
    await create_chat(message.from_user.id)
    await message.answer("✅ Создан новый чат. Напишите ваш вопрос.")


@router.message(F.text == BTN_CHATS)
async def my_chats(message: Message, state: FSMContext):
    await state.clear()
    user = await get_user(message.from_user.id, message.from_user.username)
    chats = await list_chats(user["user_id"])
    if not chats:
        await message.answer("У вас пока нет чатов. Напишите сообщение — чат создастся автоматически.")
        return
    rows = []
    for c in chats:
        mark = "🟢 " if c["id"] == user["active_chat_id"] else "💬 "
        rows.append(
            [
                InlineKeyboardButton(text=f"{mark}{c['title']}", callback_data=f"chat:open:{c['id']}"),
                InlineKeyboardButton(text="🗑", callback_data=f"chat:del:{c['id']}"),
            ]
        )
    await message.answer("🗂 Ваши чаты (🟢 — активный):", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows))


@router.callback_query(F.data.startswith("chat:open:"))
async def chat_open(call: CallbackQuery):
    chat_id = int(call.data.split(":")[2])
    chat = await chat_owned(call.from_user.id, chat_id)
    if not chat:
        await call.answer("Чат не найден", show_alert=True)
        return
    await set_active_chat(call.from_user.id, chat_id)
    await call.answer("Чат выбран")
    await call.message.answer(f"✅ Активный чат: «{chat['title']}». Можете продолжать диалог.")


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
        await call.message.edit_text("У вас больше нет чатов.")
        return
    rows = []
    for c in chats:
        mark = "🟢 " if c["id"] == user["active_chat_id"] else "💬 "
        rows.append(
            [
                InlineKeyboardButton(text=f"{mark}{c['title']}", callback_data=f"chat:open:{c['id']}"),
                InlineKeyboardButton(text="🗑", callback_data=f"chat:del:{c['id']}"),
            ]
        )
    await call.message.edit_text(
        "🗂 Ваши чаты (🟢 — активный):", reply_markup=InlineKeyboardMarkup(inline_keyboard=rows)
    )


@router.message(F.text == BTN_MODEL)
async def choose_model(message: Message, state: FSMContext):
    await state.clear()
    user = await get_user(message.from_user.id, message.from_user.username)
    await message.answer(
        "🧠 Выберите модель.\n🔒 — доступно только с подпиской PRO.", reply_markup=models_kb(user)
    )


@router.callback_query(F.data.startswith("model:"))
async def model_selected(call: CallbackQuery):
    key = call.data.split(":")[1]
    model = MODELS.get(key)
    if not model:
        await call.answer("Модель не найдена", show_alert=True)
        return
    user = await get_user(call.from_user.id)
    if model["status"] == "pro" and not is_active(user):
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


@router.message(F.text == BTN_PROFILE)
async def profile(message: Message, state: FSMContext):
    await state.clear()
    user = await get_user(message.from_user.id, message.from_user.username)
    active = is_active(user)
    model = MODEL_BY_ID.get(user["current_model"])
    model_name = model["name"] if model else user["current_model"]
    if active:
        status = f"💎 PRO до {fmt_dt(user['subscription_until'])}"
        limit = f"Бесплатные модели: безлимит\nPRO-модели: {pro_used_today(user)}/{PRO_DAILY_LIMIT} запросов сегодня"
    else:
        status = "🆓 Без подписки"
        wait = free_wait_text(user)
        if wait:
            left = user["last_free_request_ts"] + FREE_INTERVAL - int(time.time())
            limit = f"Бесплатный запрос: следующий через {left // 3600} ч. {(left % 3600) // 60} мин."
        else:
            limit = "Бесплатный запрос: ✅ доступен"
    await message.answer(
        f"👤 Профиль\n\nID: {user['user_id']}\nСтатус: {status}\nМодель: {model_name}\n{limit}"
    )


# ----------------------------------------------------------------------------
# Подписка и оплата
# ----------------------------------------------------------------------------
SUB_TEXT = (
    "💎 Подписка PRO\n\n"
    "• Безлимит на бесплатные модели\n"
    f"• {PRO_DAILY_LIMIT} запросов в день к PRO-моделям (DeepSeek V4 Pro, Grok 4.7, Gemini 3.8 Flash, Kimi K3.1 Pro)\n\n"
    "Выберите тариф:"
)


@router.message(F.text == BTN_SUB)
async def sub_menu(message: Message, state: FSMContext):
    await state.clear()
    await get_user(message.from_user.id, message.from_user.username)
    await message.answer(SUB_TEXT, reply_markup=tariffs_kb())


@router.callback_query(F.data == "sub:open")
async def sub_open(call: CallbackQuery):
    await call.answer()
    try:
        await call.message.edit_text(SUB_TEXT, reply_markup=tariffs_kb())
    except TelegramBadRequest:
        await call.message.answer(SUB_TEXT, reply_markup=tariffs_kb())


@router.callback_query(F.data.startswith("buy:"))
async def buy_tariff(call: CallbackQuery):
    days = int(call.data.split(":")[1])
    t = TARIFFS.get(days)
    if not t:
        await call.answer("Тариф не найден", show_alert=True)
        return
    await call.answer()
    await call.message.edit_text(
        f"Тариф: {days} дн. ({t['title']})\nСтоимость: {t['stars']}⭐ или {t['usdt']} USDT\n\nВыберите способ оплаты:",
        reply_markup=pay_method_kb(days),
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
        title=f"PRO-подписка на {days} дней",
        description=f"Доступ к PRO-моделям нейросетей на {days} дн.",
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
        await message.answer(f"✅ Оплата получена! PRO активна до {fmt_dt(until)}.", reply_markup=main_menu())


async def cryptobot_request(method: str, params: dict) -> dict:
    headers = {"Crypto-Pay-API-Token": CRYPTOBOT_TOKEN}
    async with aiohttp.ClientSession() as session:
        async with session.post(f"{CRYPTOBOT_API_URL}/{method}", json=params, headers=headers, timeout=aiohttp.ClientTimeout(total=20)) as resp:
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
                "description": f"PRO-подписка на {days} дней",
                "payload": f"{call.from_user.id}:{days}",
                "allow_comments": False,
            },
        )
        if not data.get("ok"):
            raise RuntimeError(str(data))
        inv = data["result"]
    except Exception as e:
        log.exception("CryptoBot createInvoice failed")
        await call.message.answer(f"⚠️ Не удалось создать счёт в CryptoBot. Попробуйте позже.\n{e}")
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
        f"Счёт на {t['usdt']} USDT создан. После оплаты нажмите «🔄 Проверить оплату».", reply_markup=kb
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
    except Exception as e:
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
    await call.message.answer(f"✅ Оплата получена! PRO активна до {fmt_dt(until)}.", reply_markup=main_menu())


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
    await message.answer("🛠 Админ-панель", reply_markup=admin_kb())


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
            "📊 Статистика\n\n"
            f"Пользователей: {total}\n"
            f"Активных PRO: {active}\n"
            f"Оплаченных чеков: {paid}\n"
            f"Выручка: {int(stars)} ⭐ и {usdt:.2f} USDT"
        )
    elif action == "grant":
        await state.set_state(AdminStates.grant)
        await call.message.answer("Введите: user_id и количество дней (например, 123456789 30)\n/cancel — отмена")
    elif action == "revoke":
        await state.set_state(AdminStates.revoke)
        await call.message.answer("Введите user_id, у которого нужно забрать подписку\n/cancel — отмена")
    elif action == "broadcast":
        await state.set_state(AdminStates.broadcast)
        await call.message.answer("Отправьте текст (или фото с подписью) для рассылки всем пользователям\n/cancel — отмена")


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
        await bot.send_message(uid, f"🎁 Вам выдана PRO-подписка на {days} дн.! Активна до {fmt_dt(until)}.")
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
async def admin_broadcast(message: Message, state: FSMContext, bot: Bot):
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
            await message.copy_to(uid)
            delivered += 1
        except TelegramForbiddenError:
            blocked += 1
        except Exception:
            failed += 1
        await asyncio.sleep(0.05)
    await message.answer(
        f"📢 Рассылка завершена\n\nДоставлено: {delivered}\nЗаблокировали бота: {blocked}\nПрочие ошибки: {failed}"
    )


# ----------------------------------------------------------------------------
# Основной обработчик сообщений
# ----------------------------------------------------------------------------
@router.message(StateFilter(None), F.text, ~F.text.startswith("/"))
async def handle_text(message: Message, bot: Bot):
    if message.text in MENU_BUTTONS:
        return
    uid = message.from_user.id
    async with get_lock(uid):
        user = await get_user(uid, message.from_user.username)
        active = is_active(user)
        model = MODEL_BY_ID.get(user["current_model"]) or MODEL_BY_ID[DEFAULT_MODEL]

        # --- проверка лимитов (запись — только после успешного ответа) ---
        if model["status"] == "pro":
            if not active:
                await message.answer(
                    "🔒 Выбранная модель доступна только по подписке PRO. "
                    "Оформите подписку или выберите бесплатную модель.",
                    reply_markup=sub_button(),
                )
                return
            if pro_used_today(user) >= PRO_DAILY_LIMIT:
                await message.answer(
                    f"⏳ Суточный лимит PRO-моделей ({PRO_DAILY_LIMIT} запросов) исчерпан. "
                    "Вы можете продолжить общение на бесплатных моделях (🧠 Выбрать модель) или вернуться завтра."
                )
                return
        elif not active:
            wait = free_wait_text(user)
            if wait:
                await message.answer(wait, reply_markup=sub_button())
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
        except Exception:
            pass

        # --- запрос к нейросети ---
        try:
            client = CLIENTS[model["provider"]]
            resp = await client.chat.completions.create(
                model=model["id"], messages=messages, timeout=120
            )
            answer = (resp.choices[0].message.content or "").strip()
            if not answer:
                raise RuntimeError("Модель вернула пустой ответ")
        except Exception as e:
            log.exception("API error")
            await message.answer(
                "⚠️ Модель сейчас недоступна или вернула ошибку. Лимит запроса не потрачен — "
                "попробуйте ещё раз или выберите другую модель (🧠 Выбрать модель).\n\n"
                f"Детали: {str(e)[:200]}"
            )
            return

        # --- успех: сохраняем и списываем лимит ---
        await save_exchange(chat["id"], message.text, answer)
        if chat["title"] == NEW_CHAT_TITLE and not history:
            await rename_chat(chat["id"], message.text.strip().replace("\n", " ")[:30])
        if model["status"] == "pro":
            await mark_pro_used(uid)
        elif not active:
            await mark_free_used(uid)

    await send_long(message, answer)
    if not active and model["status"] == "free":
        await message.answer(
            "ℹ️ Это был ваш бесплатный запрос на сегодня. Для безлимита — подписка PRO.",
            reply_markup=sub_button(),
        )


# ----------------------------------------------------------------------------
# Запуск
# ----------------------------------------------------------------------------
async def main() -> None:
    if not BOT_TOKEN:
        raise SystemExit("Не задан BOT_TOKEN в .env")
    await init_db()
    bot = Bot(BOT_TOKEN, default=DefaultBotProperties())
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    await bot.delete_webhook(drop_pending_updates=True)
    log.info("Бот запущен")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
