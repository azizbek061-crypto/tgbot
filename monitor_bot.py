"""Telegram monitoring bot: Business (shaxsiy chatlar) + guruhlar. PostgreSQL + Render."""
import asyncio
import html
import logging
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import asyncpg
from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import CommandStart
from aiogram.types import BusinessConnection, BusinessMessagesDeleted, Message
from aiohttp import web

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("monitor")

TOKEN = os.environ["BOT_TOKEN"]
OWNER_ID = int(os.environ["OWNER_ID"])
DATABASE_URL = os.environ["DATABASE_URL"]
PORT = int(os.environ.get("PORT", "10000"))
TZ = ZoneInfo("Asia/Tashkent")
MEDIA = ("video", "voice", "video_note", "audio", "document", "sticker", "animation")

bot = Bot(TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()
pool: asyncpg.Pool = None  # type: ignore


def fmt(dt: datetime) -> str:
    return dt.astimezone(TZ).strftime("%Y-%m-%d %H:%M:%S")


def esc(s) -> str:
    return html.escape(str(s or ""))[:3000]


def extract(m: Message) -> dict:
    kind, file_id = "text", None
    if m.photo:
        kind, file_id = "photo", m.photo[-1].file_id
    else:
        for attr in MEDIA:
            obj = getattr(m, attr)
            if obj:
                kind, file_id = attr, obj.file_id
                break
    u = m.from_user
    return dict(
        chat_id=m.chat.id, message_id=m.message_id,
        chat_title=m.chat.title or m.chat.full_name or str(m.chat.id),
        user_id=u.id if u else None, user_name=u.full_name if u else "?",
        username=u.username if u else None, text=m.text or m.caption or "",
        kind=kind, file_id=file_id, sent_at=fmt(m.date),
    )


async def save(m: Message):
    d = extract(m)
    await pool.execute(
        """INSERT INTO msgs (chat_id,message_id,chat_title,user_id,user_name,username,
                             text,kind,file_id,sent_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
           ON CONFLICT (chat_id,message_id) DO UPDATE
           SET text=EXCLUDED.text, kind=EXCLUDED.kind, file_id=EXCLUDED.file_id""",
        d["chat_id"], d["message_id"], d["chat_title"], d["user_id"], d["user_name"],
        d["username"], d["text"], d["kind"], d["file_id"], d["sent_at"],
    )


async def get(chat_id: int, message_id: int):
    return await pool.fetchrow(
        "SELECT * FROM msgs WHERE chat_id=$1 AND message_id=$2", chat_id, message_id
    )


def header(icon, title, chat, uid, name, username, sent_at):
    uname = f"@{esc(username)}" if username else "yo'q"
    return (f"{icon} <b>{title}</b>\n👤 Kim: {esc(name)} ({uname}, ID: {uid})\n"
            f"💬 Chat: {esc(chat)}\n🕐 Yozilgan: {sent_at}\n")


async def notify_edit(m: Message):
    old = await get(m.chat.id, m.message_id)
    new = extract(m)
    old_text = old["text"] if old else "(bazada yo'q)"
    sent_at = old["sent_at"] if old else new["sent_at"]
    edited_at = fmt(m.edit_date) if m.edit_date else fmt(datetime.now(TZ))
    await bot.send_message(
        OWNER_ID,
        header("✏️", "Xabar tahrirlandi", new["chat_title"], new["user_id"],
               new["user_name"], new["username"], sent_at)
        + f"🕐 Tahrirlangan: {edited_at}\n\n<b>Eski:</b> {esc(old_text)}\n"
          f"<b>Yangi:</b> {esc(new['text'])}",
    )
    await save(m)


@dp.update.outer_middleware()
async def log_updates(handler, event, data):
    log.info("update received: %s", event.event_type)
    return await handler(event, data)


@dp.business_connection()
async def on_connection(c: BusinessConnection):
    log.info("business connection: user=%s enabled=%s", c.user.id, c.is_enabled)
    await bot.send_message(
        OWNER_ID,
        f"🔗 Business ulanish: {esc(c.user.full_name)} | "
        f"{'yoqildi ✅' if c.is_enabled else 'o`chirildi ❌'}",
    )


@dp.message(CommandStart())
async def on_start(m: Message):
    if m.chat.type == "private":
        await m.answer(
            "✅ Bot ishlayapti.\n"
            f"Sizning ID: <code>{m.from_user.id}</code>\n"
            f"OWNER_ID sozlangan: {'ha ✅' if m.from_user.id == OWNER_ID else 'yo`q ❌'}"
        )


@dp.business_message()
async def on_business_message(m: Message):
    await save(m)


@dp.edited_business_message()
async def on_business_edit(m: Message):
    await notify_edit(m)


@dp.deleted_business_messages()
async def on_business_delete(ev: BusinessMessagesDeleted):
    for mid in ev.message_ids:
        row = await get(ev.chat.id, mid)
        if not row:
            await bot.send_message(
                OWNER_ID,
                f"🗑 <b>Xabar o'chirildi</b>\n💬 Chat: {esc(ev.chat.full_name or ev.chat.title)}\n"
                f"(xabar bazada topilmadi, ID: {mid})")
            continue
        await bot.send_message(
            OWNER_ID,
            header("🗑", "Xabar o'chirildi", row["chat_title"], row["user_id"],
                   row["user_name"], row["username"], row["sent_at"])
            + f"🕐 O'chirilgan: {fmt(datetime.now(TZ))}\n\n"
              f"<b>Matn:</b> {esc(row['text']) or '(matnsiz)'}")
        if row["file_id"]:
            try:
                await getattr(bot, f"send_{row['kind']}")(OWNER_ID, row["file_id"])
            except Exception as e:
                await bot.send_message(OWNER_ID, f"Faylni qayta yuborib bo'lmadi: {esc(e)}")


@dp.message()
async def on_group_message(m: Message):
    if m.chat.type in ("group", "supergroup"):
        await save(m)


@dp.edited_message()
async def on_group_edit(m: Message):
    if m.chat.type in ("group", "supergroup"):
        await notify_edit(m)


async def start_health_server():
    app = web.Application()
    app.router.add_get("/healthz", lambda r: web.Response(text="ok"))
    app.router.add_get("/", lambda r: web.Response(text="bot is running"))
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()


async def main():
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    await pool.execute(
        """CREATE TABLE IF NOT EXISTS msgs (
            chat_id BIGINT, message_id BIGINT, chat_title TEXT,
            user_id BIGINT, user_name TEXT, username TEXT,
            text TEXT, kind TEXT, file_id TEXT, sent_at TEXT,
            PRIMARY KEY (chat_id, message_id))""")
    await start_health_server()
    me = await bot.get_me()
    log.info("Bot started as @%s (id=%s)", me.username, me.id)
    try:
        await bot.send_message(OWNER_ID, f"✅ Bot ishga tushdi: @{me.username}")
    except Exception as e:
        log.error("Owner'ga xabar yuborib bo'lmadi: %s", e)
    await bot.delete_webhook(drop_pending_updates=False)
    await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())


if __name__ == "__main__":
    asyncio.run(main())
