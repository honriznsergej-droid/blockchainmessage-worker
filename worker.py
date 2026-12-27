import asyncio
import datetime as dt
import html
import io
import os
import sqlite3
from pathlib import Path

import aiohttp
from dotenv import load_dotenv

try:
    from PIL import Image, ImageDraw, ImageFont
    PIL_AVAILABLE = True
except ImportError:
    PIL_AVAILABLE = False

load_dotenv()

BOT_TOKEN = os.environ["BOT_TOKEN"].strip()
TARGET_WALLET = os.environ["TARGET_WALLET"].strip()
CHANNEL_ID = os.environ.get("CHANNEL_ID", "@blockchainmessage").strip()
TONCENTER_API_KEY = os.environ.get("TONCENTER_API_KEY", "").strip()

MIN_TON = float(os.environ.get("MIN_TON", "0.05"))
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "10"))
SYNC_ONLY = os.environ.get("SYNC_ONLY", "0") == "1"
DB_PATH = os.environ.get("DB_PATH", "letters.db").strip()

BASE_DIR = Path(__file__).resolve().parent
ASSETS_DIR = BASE_DIR / "assets"
FONT_PATH = ASSETS_DIR / "font.ttf"

TONCENTER_URL = "https://toncenter.com/api/v2/getTransactions"


def init_db(path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE IF NOT EXISTS processed_txs ("
        "tx_hash TEXT PRIMARY KEY, "
        "created_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
    )
    conn.commit()
    return conn


def extract_comment(tx: dict) -> str:
    in_msg = tx.get("in_msg") or {}
    msg_data = in_msg.get("msg_data") or {}
    if msg_data.get("@type") == "msg.dataText":
        return (in_msg.get("message") or "").strip()
    return ""


def short_addr(addr: str) -> str:
    addr = (addr or "").strip()
    if len(addr) <= 12:
        return addr or "unknown"
    return f"{addr[:5]}...{addr[-4:]}"


def pick_template(amount_ton: float) -> Path:
    if amount_ton < 0.5:
        name = "bg_standard.png"
    elif amount_ton < 5.0:
        name = "bg_premium.png"
    else:
        name = "bg_gold.png"
    return ASSETS_DIR / name


def load_font(size: int):
    if FONT_PATH.exists():
        return ImageFont.truetype(str(FONT_PATH), size=size)
    return ImageFont.load_default()


def wrap_text(draw, text: str, font, max_width: int) -> list[str]:
    paragraphs = text.splitlines() or [text]
    lines: list[str] = []

    for para in paragraphs:
        words = para.split()
        if not words:
            lines.append("")
            continue

        current = words[0]
        for word in words[1:]:
            test = f"{current} {word}"
            bbox = draw.textbbox((0, 0), test, font=font)
            if (bbox[2] - bbox[0]) <= max_width:
                current = test
            else:
                lines.append(current)
                current = word
        lines.append(current)

    return lines


def render_letter_card(
    comment: str,
    sender: str,
    amount_ton: float,
    tx_hash: str,
    utime: int,
) -> bytes | None:
    if not PIL_AVAILABLE:
        return None

    template_path = pick_template(amount_ton)
    if not template_path.exists():
        return None

    img = Image.open(template_path).convert("RGB")
    w, h = img.size
    draw = ImageDraw.Draw(img)

    ink = (30, 42, 58)
    muted = (75, 90, 110)

    # Сумма в рамке марки в правом верхнем углу (подгоняется под шаблон)
    amount_text = f"+ {amount_ton:.2f} TON"
    amount_font = load_font(int(h * 0.052))
    ab = draw.textbbox((0, 0), amount_text, font=amount_font)
    aw, ah = ab[2] - ab[0], ab[3] - ab[1]
    ax = int(w * 0.855 - aw / 2)
    ay = int(h * 0.215 - ah / 2)
    draw.text((ax, ay), amount_text, font=amount_font, fill=ink)

    # Тело письма по центру
    body_text = comment[:650]
    body_font = load_font(int(h * 0.044))
    max_text_w = int(w * 0.78)
    lines = wrap_text(draw, body_text, body_font, max_text_w)[:10]

    line_h = int(h * 0.062)
    start_y = int(h * 0.34)
    left_x = int(w * 0.11)

    for i, line in enumerate(lines):
        draw.text((left_x, start_y + i * line_h), line, font=body_font, fill=ink)

    # Нижняя строка метаданных
    meta_font = load_font(int(h * 0.032))
    meta_y = int(h * 0.875)
    date_str = dt.datetime.fromtimestamp(utime or 0).strftime("%d.%m.%Y %H:%M")

    draw.text((int(w * 0.14), meta_y), short_addr(sender), font=meta_font, fill=muted)
    draw.text((int(w * 0.49), meta_y), date_str, font=meta_font, fill=muted)
    draw.text((int(w * 0.77), meta_y), short_addr(tx_hash), font=meta_font, fill=muted)

    buf = io.BytesIO()
    img.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


async def send_text_post(session: aiohttp.ClientSession, text: str) -> None:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": CHANNEL_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    async with session.post(url, json=payload) as resp:
        resp.raise_for_status()


async def send_photo_post(
    session: aiohttp.ClientSession, image_bytes: bytes, caption: str
) -> None:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto"
    form = aiohttp.FormData()
    form.add_field("chat_id", CHANNEL_ID)
    form.add_field("caption", caption)
    form.add_field("parse_mode", "HTML")
    form.add_field(
        "photo",
        image_bytes,
        filename="letter.png",
        content_type="image/png",
    )
    async with session.post(url, data=form) as resp:
        resp.raise_for_status()


async def run_worker() -> None:
    conn = init_db()
    headers = {"X-API-Key": TONCENTER_API_KEY} if TONCENTER_API_KEY else {}

    async with aiohttp.ClientSession(headers=headers) as session:
        while True:
            try:
                params = {
                    "address": TARGET_WALLET,
                    "limit": 30,
                    "archival": "false",
                }
                async with session.get(TONCENTER_URL, params=params) as resp:
                    resp.raise_for_status()
                    data = await resp.json()

                if not data.get("ok"):
                    raise RuntimeError(f"Toncenter response not ok: {data}")

                txs = data.get("result") or []
                for tx in reversed(txs):
                    tx_id = tx.get("transaction_id") or {}
                    tx_hash = tx_id.get("hash")
                    if not tx_hash:
                        continue

                    if conn.execute(
                        "SELECT 1 FROM processed_txs WHERE tx_hash = ?", (tx_hash,)
                    ).fetchone():
                        continue

                    in_msg = tx.get("in_msg") or {}
                    amount_ton = int(in_msg.get("value") or 0) / 1e9
                    sender = in_msg.get("source") or "unknown"
                    utime = int(tx.get("utime") or 0)
                    comment = extract_comment(tx)

                    conn.execute(
                        "INSERT OR IGNORE INTO processed_txs (tx_hash) VALUES (?)",
                        (tx_hash,),
                    )
                    conn.commit()

                    if SYNC_ONLY:
                        continue

                    if amount_ton < MIN_TON or not comment:
                        continue

                    clipped = comment[:1500]
                    caption = (
                        f"<b>Новое письмо в блокчейне</b>\n"
                        f"От: <code>{html.escape(short_addr(sender))}</code> · "
                        f"<b>{amount_ton:.4f} TON</b>\n"
                        f"TX: <code>{html.escape(tx_hash[:16])}...</code>"
                    )

                    card = render_letter_card(clipped, sender, amount_ton, tx_hash, utime)
                    if card:
                        await send_photo_post(session, card, caption)
                    else:
                        text_post = (
                            f"{caption}\n\n"
                            f"{html.escape(clipped)}"
                        )
                        await send_text_post(session, text_post)

                    await asyncio.sleep(0.4)

            except Exception as exc:
                print(f"[worker] error: {exc}")

            if SYNC_ONLY:
                print("[worker] sync complete, exiting.")
                break

            await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    asyncio.run(run_worker())