import asyncio
import hashlib
import json
import os
import sqlite3
import time
from datetime import datetime, timezone, timedelta
from io import BytesIO
from pathlib import Path
from typing import Optional

import aiohttp
from aiohttp import web
from PIL import Image, ImageDraw, ImageFont

BASE_DIR = Path(__file__).resolve().parent
ASSETS_DIR = BASE_DIR / "assets"
DB_PATH = Path(os.getenv("DB_PATH", str(BASE_DIR / "worker.db")))

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
CHANNEL_ID = os.getenv("CHANNEL_ID", "@blockchainmessage").strip()
TARGET_WALLET = os.getenv("TARGET_WALLET", "").strip()
TONCENTER_API_KEY = os.getenv("TONCENTER_API_KEY", "").strip()
TONAPI_KEY = os.getenv("TONAPI_KEY", "").strip()
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "").strip()

MIN_TON = float(os.getenv("MIN_TON", "0.05"))
MAX_AGE_SECONDS = int(os.getenv("MAX_AGE_SECONDS", "3600"))
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "45"))
PORT = int(os.getenv("PORT", "10000"))

MSK_TZ = timezone(timedelta(hours=3))

DARK_INK = (243, 229, 171)
DARK_MUTED = (195, 185, 155)
LIGHT_INK = (30, 42, 58)
LIGHT_MUTED = (75, 90, 110)

FONT_CANDIDATES = [
    BASE_DIR / "assets" / "DejaVuSans.ttf",
    Path("/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf"),
    Path("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"),
]


def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS processed_tx (
                tx_key TEXT PRIMARY KEY,
                created_at INTEGER NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS address_labels (
                address TEXT PRIMARY KEY,
                label TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            )
            """
        )
        conn.commit()


def is_tx_processed(tx_key: str) -> bool:
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT 1 FROM processed_tx WHERE tx_key = ?",
            (tx_key,),
        ).fetchone()
        return row is not None


def mark_tx_processed(tx_key: str) -> None:
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            "INSERT OR IGNORE INTO processed_tx (tx_key, created_at) VALUES (?, ?)",
            (tx_key, int(time.time())),
        )
        conn.commit()


def short_addr(addr: str) -> str:
    if not addr or len(addr) <= 12:
        return addr or "unknown"
    return f"{addr[:6]}...{addr[-4:]}"


def pick_template(amount_ton: float) -> tuple[Path, tuple[int, int, int], tuple[int, int, int]]:
    if amount_ton >= 100.0:
        return ASSETS_DIR / "bg_obsidian.png", DARK_INK, DARK_MUTED
    if amount_ton >= 50.0:
        return ASSETS_DIR / "bg_sapphire.png", DARK_INK, DARK_MUTED
    if amount_ton >= 10.0:
        return ASSETS_DIR / "bg_emerald.png", DARK_INK, DARK_MUTED
    if amount_ton >= 5.0:
        return ASSETS_DIR / "bg_gold.png", LIGHT_INK, LIGHT_MUTED
    if amount_ton >= 0.5:
        return ASSETS_DIR / "bg_premium.png", LIGHT_INK, LIGHT_MUTED
    return ASSETS_DIR / "bg_standard.png", LIGHT_INK, LIGHT_MUTED


def load_font(size: int) -> ImageFont.ImageFont:
    for path in FONT_CANDIDATES:
        if path.exists():
            return ImageFont.truetype(str(path), size=size)
    return ImageFont.load_default()


async def resolve_sender_label(session: aiohttp.ClientSession, address: str) -> str:
    if not address:
        return "anonymous"

    now = int(time.time())
    with sqlite3.connect(DB_PATH) as conn:
        row = conn.execute(
            "SELECT label, updated_at FROM address_labels WHERE address = ?",
            (address,),
        ).fetchone()
        if row:
            cached_label, updated_at = row
            # Не держим пустые/ошибочные ответы кэшем дольше 5 минут
            if cached_label or (now - updated_at < 300):
                return cached_label or short_addr(address)

    headers = {"Accept": "application/json"}
    if TONAPI_KEY:
        headers["Authorization"] = f"Bearer {TONAPI_KEY}"

    label = ""
    try:
        url = f"https://tonapi.io/v2/accounts/{address}"
        async with session.get(url, headers=headers, timeout=aiohttp.ClientTimeout(total=8)) as resp:
            if resp.status == 200:
                data = await resp.json()
                name = (data.get("name") or "").strip()
                if name:
                    label = name
            else:
                print(f"[worker] dns resolve warning: status={resp.status} addr={address}")
    except Exception as exc:
        print(f"[worker] dns resolve warning: addr={address} err={exc}")

    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
            INSERT INTO address_labels (address, label, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(address) DO UPDATE SET
                label = excluded.label,
                updated_at = excluded.updated_at
            """,
            (address, label, now),
        )
        conn.commit()

    return label or short_addr(address)


def wrap_text(draw: ImageDraw.ImageDraw, text: str, font: ImageFont.ImageFont, max_width: int) -> list[str]:
    words = text.split()
    if not words:
        return [""]
    lines: list[str] = []
    current = words[0]
    for word in words[1:]:
        candidate = f"{current} {word}"
        bbox = draw.textbbox((0, 0), candidate, font=font)
        if bbox[2] - bbox[0] <= max_width:
            current = candidate
        else:
            lines.append(current)
            current = word
    lines.append(current)
    return lines


def render_letter_card(
    amount_ton: float,
    message: str,
    sender_label: str,
    tx_hash: str,
    timestamp_sec: int,
) -> bytes:
    template_path, ink, muted = pick_template(amount_ton)
    if not template_path.exists():
        template_path = ASSETS_DIR / "bg_standard.png"

    img = Image.open(template_path).convert("RGB")
    w, h = img.size
    draw = ImageDraw.Draw(img)

    font_amount = load_font(max(36, int(h * 0.065)))
    font_body = load_font(max(28, int(h * 0.044)))
    font_meta = load_font(max(22, int(h * 0.032)))

    amount_text = f"+ {amount_ton:.2f} TON"
    amt_box = draw.textbbox((0, 0), amount_text, font=font_amount)
    amt_w = amt_box[2] - amt_box[0]
    draw.text((w - int(w * 0.07) - amt_w, int(h * 0.16)), amount_text, font=font_amount, fill=ink)

    body_max_w = int(w * 0.78)
    lines = wrap_text(draw, message.strip(), font_body, body_max_w)[:6]
    line_h = int(h * 0.062)
    start_y = int(h * 0.36)
    for idx, line in enumerate(lines):
        bbox = draw.textbbox((0, 0), line, font=font_body)
        lw = bbox[2] - bbox[0]
        draw.text(((w - lw) // 2, start_y + idx * line_h), line, font=font_body, fill=ink)

    dt_msk = datetime.fromtimestamp(timestamp_sec, tz=MSK_TZ).strftime("%d.%m.%Y %H:%M")
    short_hash = short_addr(tx_hash)
    meta_y = int(h * 0.875)

    draw.text((int(w * 0.07), meta_y), f"ОТ: {sender_label}", font=font_meta, fill=muted)
    date_str = f"ДАТА: {dt_msk}"
    date_box = draw.textbbox((0, 0), date_str, font=font_meta)
    draw.text(((w - (date_box[2] - date_box[0])) // 2, meta_y), date_str, font=font_meta, fill=muted)
    tx_str = f"ТХ / ХЭШ: {short_hash}"
    tx_box = draw.textbbox((0, 0), tx_str, font=font_meta)
    draw.text((w - int(w * 0.07) - (tx_box[2] - tx_box[0]), meta_y), tx_str, font=font_meta, fill=muted)

    out = BytesIO()
    img.save(out, format="PNG", optimize=True)
    return out.getvalue()


async def send_to_channel(
    session: aiohttp.ClientSession,
    card_png: bytes,
    amount_ton: float,
    sender_label: str,
    tx_hash: str,
) -> None:
    if not BOT_TOKEN or not CHANNEL_ID:
        raise RuntimeError("BOT_TOKEN or CHANNEL_ID is not set")

    caption = (
        f"Новое письмо в блокчейне\n"
        f"Сумма: {amount_ton:.4f} TON\n"
        f"От: {sender_label}\n"
        f"TX: `{tx_hash}`"
    )
    form = aiohttp.FormData()
    form.add_field("chat_id", CHANNEL_ID)
    form.add_field("caption", caption)
    form.add_field("parse_mode", "Markdown")
    form.add_field("photo", card_png, filename="letter.png", content_type="image/png")

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto"
    async with session.post(url, data=form, timeout=aiohttp.ClientTimeout(total=25)) as resp:
        body = await resp.text()
        if resp.status != 200:
            raise RuntimeError(f"Telegram sendPhoto failed: status={resp.status} body={body}")


def extract_tx_fields(tx: dict) -> Optional[tuple[str, str, float, str, int]]:
    tx_id = tx.get("transaction_id") or {}
    tx_hash = (tx_id.get("hash") or tx.get("hash") or "").strip()
    lt = str(tx_id.get("lt") or tx.get("lt") or "")
    tx_key = f"{lt}:{tx_hash}" if (lt or tx_hash) else ""
    if not tx_key:
        return None

    utime = int(tx.get("utime") or 0)
    in_msg = tx.get("in_msg") or {}
    source = (in_msg.get("source") or "").strip()
    value_nano = int(in_msg.get("value") or 0)
    amount_ton = value_nano / 1e9

    msg_text = (in_msg.get("message") or "").strip()
    if not msg_text:
        msg_data = in_msg.get("msg_data") or {}
        if msg_data.get("@type") == "msg.dataText":
            msg_text = (msg_data.get("text") or "").strip()

    if not source or amount_ton < MIN_TON or not msg_text:
        return None

    return tx_key, source, amount_ton, msg_text, utime or int(time.time())


async def process_transactions(session: aiohttp.ClientSession, txs: list[dict]) -> int:
    published = 0
    now = int(time.time())

    for tx in txs:
        parsed = extract_tx_fields(tx)
        if not parsed:
            continue
        tx_key, source, amount_ton, msg_text, utime = parsed

        if now - utime > MAX_AGE_SECONDS:
            continue
        if is_tx_processed(tx_key):
            continue

        tx_hash = tx_key.split(":", 1)[-1]
        sender_label = await resolve_sender_label(session, source)
        card_png = render_letter_card(
            amount_ton=amount_ton,
            message=msg_text,
            sender_label=sender_label,
            tx_hash=tx_hash,
            timestamp_sec=utime,
        )
        await send_to_channel(session, card_png, amount_ton, sender_label, tx_hash)
        mark_tx_processed(tx_key)
        published += 1
        print(f"[worker] published tx={tx_key} amount={amount_ton:.4f} sender={sender_label}")

    return published


async def poll_toncenter(session: aiohttp.ClientSession) -> None:
    if not TARGET_WALLET:
        return
    params = {"address": TARGET_WALLET, "limit": "20", "archival": "true"}
    if TONCENTER_API_KEY:
        params["api_key"] = TONCENTER_API_KEY

    url = "https://toncenter.com/api/v2/getTransactions"
    async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=15)) as resp:
        if resp.status != 200:
            raise RuntimeError(f"Toncenter status={resp.status}")
        data = await resp.json()
        if not data.get("ok"):
            raise RuntimeError(f"Toncenter payload not ok: {data}")
        txs = data.get("result") or []
        await process_transactions(session, txs)


async def background_poll_loop(app: web.Application) -> None:
    session: aiohttp.ClientSession = app["session"]
    while True:
        try:
            await poll_toncenter(session)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            print(f"[worker] error: {exc}")
        await asyncio.sleep(POLL_INTERVAL_SECONDS)


async def health_handler(request: web.Request) -> web.Response:
    return web.Response(text="OK")


async def webhook_handler(request: web.Request) -> web.Response:
    if WEBHOOK_SECRET:
        provided = request.headers.get("X-Webhook-Secret", "")
        if provided != WEBHOOK_SECRET:
            return web.Response(status=401, text="unauthorized")

    try:
        payload = await request.json()
    except Exception:
        return web.Response(status=400, text="invalid json")

    txs: list[dict] = []
    if isinstance(payload, list):
        txs = payload
    elif isinstance(payload, dict):
        if isinstance(payload.get("transactions"), list):
            txs = payload["transactions"]
        elif isinstance(payload.get("result"), list):
            txs = payload["result"]
        elif payload.get("in_msg") or payload.get("transaction_id"):
            txs = [payload]

    session: aiohttp.ClientSession = request.app["session"]
    try:
        count = await process_transactions(session, txs)
    except Exception as exc:
        print(f"[worker] error in webhook: {exc}")
        return web.Response(status=500, text="error")

    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()[:12]
    return web.json_response({"ok": True, "published": count, "digest": digest})


async def on_startup(app: web.Application) -> None:
    init_db()
    app["session"] = aiohttp.ClientSession()
    app["poll_task"] = asyncio.create_task(background_poll_loop(app))


async def on_cleanup(app: web.Application) -> None:
    poll_task = app.get("poll_task")
    if poll_task:
        poll_task.cancel()
        await asyncio.gather(poll_task, return_exceptions=True)
    session = app.get("session")
    if session:
        await session.close()


def create_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", health_handler)
    app.router.add_post("/webhook", webhook_handler)
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    return app


if __name__ == "__main__":
    web.run_app(create_app(), host="0.0.0.0", port=PORT)
