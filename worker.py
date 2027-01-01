import asyncio
import base64
import datetime as dt
import html
import io
import os
import sqlite3
import threading
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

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
TONAPI_KEY = os.environ.get("TONAPI_KEY", "").strip()

MIN_TON = float(os.environ.get("MIN_TON", "0.05"))
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "60"))
SYNC_ONLY = os.environ.get("SYNC_ONLY", "0") == "1"
RUN_ONCE = os.environ.get("RUN_ONCE", "0") == "1"
# Окно свежести в часах (0 = без ограничения)
MAX_AGE_HOURS = int(os.environ.get("MAX_AGE_HOURS", "1"))
DB_PATH = os.environ.get("DB_PATH", "/tmp/letters.db").strip()
WEB_PORT = int(os.environ.get("PORT", "10000"))
QUIET_FIRST_BOOT = os.environ.get("QUIET_FIRST_BOOT", "0") == "1"
TZ_NAME = os.environ.get("TZ_NAME", "Europe/Moscow").strip()


def load_timezone(tz_name: str) -> dt.tzinfo:
    try:
        return ZoneInfo(tz_name or "Europe/Moscow")
    except ZoneInfoNotFoundError:
        return dt.timezone(dt.timedelta(hours=3))


DISPLAY_TZ = load_timezone(TZ_NAME)

BASE_DIR = Path(__file__).resolve().parent
ASSETS_DIR = BASE_DIR / "assets"
FONT_PATH = ASSETS_DIR / "font.ttf"

TONCENTER_URL = "https://toncenter.com/api/v2/getTransactions"
TONAPI_ACCOUNT_URL = "https://tonapi.io/v2/accounts"
TONAPI_DNS_BACKRESOLVE_URL = "https://tonapi.io/v2/accounts"

SEEN_TXS: set[str] = set()
USERNAME_CACHE: dict[str, str | None] = {}

LOOP: asyncio.AbstractEventLoop | None = None
ASYNC_WAKE_EVENT: asyncio.Event | None = None


class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        self.wfile.write(b"OK")

    def do_POST(self):
        content_length = int(self.headers.get("Content-Length", "0") or 0)
        if content_length > 0:
            self.rfile.read(content_length)

        if LOOP is not None and ASYNC_WAKE_EVENT is not None:
            LOOP.call_soon_threadsafe(ASYNC_WAKE_EVENT.set)

        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.end_headers()
        self.wfile.write(b'{"ok": true}')

    def log_message(self, format, *args):
        return


def start_health_server() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", WEB_PORT), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()


def init_db(path: str = DB_PATH) -> sqlite3.Connection:
    db_file = Path(path)
    if db_file.parent and str(db_file.parent) not in ("", "."):
        db_file.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_file))
    conn.execute(
        "CREATE TABLE IF NOT EXISTS processed_txs ("
        "tx_hash TEXT PRIMARY KEY, "
        "created_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
    )
    conn.execute(
        "CREATE TABLE IF NOT EXISTS address_labels ("
        "address TEXT PRIMARY KEY, "
        "label TEXT, "
        "updated_at DATETIME DEFAULT CURRENT_TIMESTAMP)"
    )
    conn.commit()
    return conn


def mark_processed(conn: sqlite3.Connection, tx_hash: str) -> None:
    conn.execute(
        "INSERT OR IGNORE INTO processed_txs (tx_hash) VALUES (?)",
        (tx_hash,),
    )
    conn.commit()
    SEEN_TXS.add(tx_hash)


def extract_comment(tx: dict) -> str:
    in_msg = tx.get("in_msg") or {}
    msg_data = in_msg.get("msg_data") or {}
    if msg_data.get("@type") == "msg.dataText":
        return (in_msg.get("message") or "").strip()
    return ""


def to_non_bounceable(addr: str) -> str:
    raw = (addr or "").strip()
    if not raw or not raw.startswith("EQ"):
        return raw
    try:
        padded = raw + "=" * (-len(raw) % 4)
        decoded = base64.urlsafe_b64decode(padded)
        if len(decoded) != 36:
            return raw
        payload = bytearray(decoded[:34])
        payload[0] = (payload[0] & 0x7F) | 0x40 if (payload[0] & 0x1F) == 0x11 else 0x51
        crc = zlib.crc32(bytes(payload)) & 0xFFFF
        full = bytes(payload) + crc.to_bytes(2, "big")
        return base64.urlsafe_b64encode(full).decode("ascii").rstrip("=")
    except Exception:
        return raw


def short_addr(addr: str) -> str:
    addr = to_non_bounceable(addr)
    if len(addr) <= 12:
        return addr or "unknown"
    return f"{addr[:5]}...{addr[-4:]}"


def to_tonviewer_tx_url(tx_hash: str) -> str:
    raw = (tx_hash or "").strip()
    if not raw:
        return f"https://tonviewer.com/{TARGET_WALLET}"
    try:
        padded = raw + "=" * (-len(raw) % 4)
        decoded = base64.b64decode(padded, altchars=b"-_")
        if len(decoded) == 32:
            return f"https://tonviewer.com/transaction/{decoded.hex()}"
    except Exception:
        pass
    if len(raw) == 64 and all(c in "0123456789abcdefABCDEF" for c in raw):
        return f"https://tonviewer.com/transaction/{raw.lower()}"
    return f"https://tonviewer.com/transaction/{quote(raw, safe='')}"


async def resolve_sender_label(
    session: aiohttp.ClientSession, conn: sqlite3.Connection, sender: str
) -> tuple[str, str | None]:
    addr = (sender or "").strip()
    if not addr or addr == "unknown":
        return "unknown", None

    if addr in USERNAME_CACHE:
        cached = USERNAME_CACHE[addr]
        return (cached, cached) if cached else (short_addr(addr), None)

    row = conn.execute(
        "SELECT label FROM address_labels WHERE address = ?", (addr,)
    ).fetchone()
    if row is not None:
        cached = (row[0] or "").strip() or None
        USERNAME_CACHE[addr] = cached
        return (cached, cached) if cached else (short_addr(addr), None)

    domain: str | None = None
    headers = {"Authorization": f"Bearer {TONAPI_KEY}"} if TONAPI_KEY else {}

    try:
        url = f"{TONAPI_ACCOUNT_URL}/{quote(addr, safe='')}"
        async with session.get(
            url, headers=headers, timeout=aiohttp.ClientTimeout(total=8)
        ) as resp:
            if resp.status == 200:
                data = await resp.json()
                raw_name = (data.get("name") or "").strip()
                if raw_name:
                    domain = raw_name.lstrip("@")
    except Exception as exc:
        print(f"[worker] dns resolve warning for {short_addr(addr)}: {exc}", flush=True)

    if not domain:
        try:
            dns_url = (
                f"{TONAPI_DNS_BACKRESOLVE_URL}/{quote(addr, safe='')}/dns/backresolve"
            )
            async with session.get(
                dns_url, headers=headers, timeout=aiohttp.ClientTimeout(total=8)
            ) as resp:
                if resp.status == 200:
                    dns_data = await resp.json()
                    domains = [
                        (item.get("name") or "").strip().lstrip("@")
                        for item in (dns_data.get("domains") or [])
                        if (item.get("name") or "").strip()
                    ]
                    ton_domains = [d for d in domains if d.endswith(".ton")]
                    domain = (ton_domains or domains or [None])[0]
        except Exception as exc:
            print(f"[worker] dns backresolve warning for {short_addr(addr)}: {exc}", flush=True)

    USERNAME_CACHE[addr] = domain
    conn.execute(
        "INSERT OR REPLACE INTO address_labels (address, label, updated_at) "
        "VALUES (?, ?, CURRENT_TIMESTAMP)",
        (addr, domain or ""),
    )
    conn.commit()

    return (domain, domain) if domain else (short_addr(addr), None)


def pick_template(
    amount_ton: float,
) -> tuple[Path, tuple[int, int, int], tuple[int, int, int]]:
    light_ink = (30, 42, 58)
    light_muted = (75, 90, 110)
    dark_ink = (243, 229, 171)
    dark_muted = (195, 185, 155)

    if amount_ton >= 100.0:
        return ASSETS_DIR / "bg_obsidian.png", dark_ink, dark_muted
    if amount_ton >= 50.0:
        return ASSETS_DIR / "bg_sapphire.png", dark_ink, dark_muted
    if amount_ton >= 10.0:
        return ASSETS_DIR / "bg_emerald.png", dark_ink, dark_muted
    if amount_ton < 0.5:
        return ASSETS_DIR / "bg_standard.png", light_ink, light_muted
    if amount_ton < 5.0:
        return ASSETS_DIR / "bg_premium.png", light_ink, light_muted
    return ASSETS_DIR / "bg_gold.png", light_ink, light_muted


def load_font(size: int):
    if FONT_PATH.exists():
        return ImageFont.truetype(str(FONT_PATH), size=size)
    return ImageFont.load_default()


def fit_font(draw, text: str, max_width: int, start_size: int, min_size: int = 14):
    size = start_size
    while size > min_size:
        font = load_font(size)
        bbox = draw.textbbox((0, 0), text, font=font)
        if (bbox[2] - bbox[0]) <= max_width:
            return font
        size -= 1
    return load_font(min_size)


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


def fit_body_layout(
    draw,
    text: str,
    box_w: int,
    box_h: int,
    max_size: int,
    min_size: int,
):
    for size in range(max_size, min_size - 1, -2):
        font = load_font(size)
        lines = wrap_text(draw, text, font, box_w)
        line_h = int(size * 1.38)
        total_h = len(lines) * line_h
        if total_h <= box_h:
            return font, lines, line_h, total_h

    font = load_font(min_size)
    line_h = int(min_size * 1.32)
    max_lines = max(1, box_h // line_h)
    lines = wrap_text(draw, text, font, box_w)[:max_lines]
    if lines and len(lines) == max_lines:
        if len(lines[-1]) > 3:
            lines[-1] = lines[-1][:-1].rstrip() + "…"
    total_h = len(lines) * line_h
    return font, lines, line_h, total_h


def render_letter_card(
    comment: str,
    sender_label: str,
    amount_ton: float,
    tx_hash: str,
    utime: int,
) -> bytes | None:
    if not PIL_AVAILABLE:
        return None
    template_path, ink, muted = pick_template(amount_ton)
    if not template_path.exists():
        return None

    img = Image.open(template_path).convert("RGB")
    w, h = img.size
    draw = ImageDraw.Draw(img)

    amount_text = f"+ {amount_ton:.2f} TON"
    amount_font = fit_font(draw, amount_text, int(w * 0.22), int(h * 0.052))
    ab = draw.textbbox((0, 0), amount_text, font=amount_font)
    aw, ah = ab[2] - ab[0], ab[3] - ab[1]
    draw.text(
        (int(w * 0.855 - aw / 2), int(h * 0.215 - ah / 2)),
        amount_text,
        font=amount_font,
        fill=ink,
    )

    box_left = int(w * 0.11)
    box_right = int(w * 0.89)
    box_top = int(h * 0.34)
    box_bottom = int(h * 0.80)
    box_w = box_right - box_left
    box_h = box_bottom - box_top

    text_clean = comment[:900].strip()
    max_font = int(h * 0.082) if len(text_clean) <= 40 else int(h * 0.058)
    min_font = int(h * 0.026)

    body_font, lines, line_h, total_h = fit_body_layout(
        draw, text_clean, box_w, box_h, max_size=max_font, min_size=min_font
    )

    start_y = box_top + (box_h - total_h) // 2
    center_x = w // 2
    align_center = len(lines) <= 4

    for i, line in enumerate(lines):
        y = start_y + i * line_h
        if align_center:
            lb = draw.textbbox((0, 0), line, font=body_font)
            lw = lb[2] - lb[0]
            draw.text((int(center_x - lw / 2), y), line, font=body_font, fill=ink)
        else:
            draw.text((box_left, y), line, font=body_font, fill=ink)

    meta_y = int(h * 0.872)
    date_str = dt.datetime.fromtimestamp(utime or 0, tz=DISPLAY_TZ).strftime(
        "%d.%m.%Y %H:%M"
    )
    hash_txt = short_addr(tx_hash)

    sender_font = fit_font(draw, sender_label, int(w * 0.22), int(h * 0.030))
    date_font = fit_font(draw, date_str, int(w * 0.18), int(h * 0.025))
    hash_font = fit_font(draw, hash_txt, int(w * 0.18), int(h * 0.030))

    def draw_centered(txt: str, cx: float, font):
        b = draw.textbbox((0, 0), txt, font=font)
        tw = b[2] - b[0]
        draw.text((int(cx - tw / 2), meta_y), txt, font=font, fill=muted)

    draw_centered(sender_label, w * 0.21, sender_font)
    draw_centered(date_str, w * 0.525, date_font)
    draw_centered(hash_txt, w * 0.85, hash_font)

    buf = io.BytesIO()
    img.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


async def collect_channel_tail_hashes(session: aiohttp.ClientSession) -> set[str]:
    found: set[str] = set()
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates"
    try:
        async with session.get(
            url,
            params={"limit": 100, "timeout": 0},
            timeout=aiohttp.ClientTimeout(total=12),
        ) as resp:
            if resp.status != 200:
                return found
            data = await resp.json()
        for item in data.get("result") or []:
            msg = item.get("channel_post") or item.get("edited_channel_post") or {}
            chat = msg.get("chat") or {}
            username = (chat.get("username") or "").lower()
            if CHANNEL_ID.lstrip("@").lower() == username or str(chat.get("id")) == CHANNEL_ID:
                blob = " ".join(
                    filter(
                        None,
                        [
                            msg.get("caption") or "",
                            msg.get("text") or "",
                        ],
                    )
                )
                for token in blob.replace("/", " ").replace("=", " ").split():
                    cleaned = token.strip(".,()[]\"'<>")
                    if len(cleaned) >= 32 and all(c.isalnum() or c in "+/_-" for c in cleaned):
                        found.add(cleaned)
    except Exception as exc:
        print(f"[worker] tail check warning: {exc}", flush=True)
    return found


async def fetch_transactions_with_fallback(session: aiohttp.ClientSession) -> list[dict]:
    attempts = [
        ("false", 1.5),
        ("false", 3.5),
        ("true", 2.0),
    ]
    last_exc: Exception | None = None

    for archival, delay in attempts:
        params = {
            "address": TARGET_WALLET,
            "limit": 30,
            "archival": archival,
        }
        try:
            async with session.get(
                TONCENTER_URL,
                params=params,
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                if resp.status in (429, 500, 502, 503, 504):
                    body = await resp.text()
                    raise aiohttp.ClientResponseError(
                        resp.request_info,
                        resp.history,
                        status=resp.status,
                        message=body[:200],
                    )
                resp.raise_for_status()
                data = await resp.json()
            if not data.get("ok"):
                raise RuntimeError(f"Toncenter response not ok: {data}")
            if archival == "true":
                print("[worker] toncenter recovered via archival=true", flush=True)
            return data.get("result") or []
        except Exception as exc:
            last_exc = exc
            print(
                f"[worker] toncenter attempt archival={archival} failed: {exc}",
                flush=True,
            )
            await asyncio.sleep(delay)

    assert last_exc is not None
    raise last_exc


async def send_text_post(session: aiohttp.ClientSession, text: str) -> None:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": CHANNEL_ID,
        "text": text[:4000],
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    async with session.post(
        url, json=payload, timeout=aiohttp.ClientTimeout(total=20)
    ) as resp:
        if resp.status >= 400:
            detail = await resp.text()
            raise RuntimeError(f"sendMessage {resp.status}: {detail[:300]}")


async def send_photo_post(
    session: aiohttp.ClientSession, image_bytes: bytes, caption: str
) -> None:
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto"
    form = aiohttp.FormData()
    form.add_field("chat_id", CHANNEL_ID)
    form.add_field("caption", caption[:1020])
    form.add_field("parse_mode", "HTML")
    form.add_field(
        "photo", image_bytes, filename="letter.png", content_type="image/png"
    )
    async with session.post(
        url, data=form, timeout=aiohttp.ClientTimeout(total=25)
    ) as resp:
        if resp.status >= 400:
            detail = await resp.text()
            raise RuntimeError(f"sendPhoto {resp.status}: {detail[:300]}")


async def run_worker() -> None:
    global LOOP, ASYNC_WAKE_EVENT
    LOOP = asyncio.get_running_loop()
    ASYNC_WAKE_EVENT = asyncio.Event()

    start_health_server()
    conn = init_db()
    headers = {"X-API-Key": TONCENTER_API_KEY} if TONCENTER_API_KEY else {}
    first_cycle = True

    print(
        f"[worker] started wallet={short_addr(TARGET_WALLET)} channel={CHANNEL_ID} "
        f"min_ton={MIN_TON} max_age_h={MAX_AGE_HOURS} poll={POLL_INTERVAL}s "
        f"toncenter_key={'yes' if TONCENTER_API_KEY else 'no'} "
        f"tonapi_key={'yes' if TONAPI_KEY else 'no'}",
        flush=True,
    )

    async with aiohttp.ClientSession(headers=headers) as session:
        while True:
            ASYNC_WAKE_EVENT.clear()
            try:
                tail_hashes = await collect_channel_tail_hashes(session)
                for h in tail_hashes:
                    mark_processed(conn, h)

                txs = await fetch_transactions_with_fallback(session)
                now_ts = int(dt.datetime.now(dt.timezone.utc).timestamp())
                posted_count = 0

                for tx in reversed(txs):
                    tx_id = tx.get("transaction_id") or {}
                    tx_hash = tx_id.get("hash")
                    if not tx_hash:
                        continue

                    in_msg = tx.get("in_msg") or {}
                    amount_ton = int(in_msg.get("value") or 0) / 1e9
                    sender = in_msg.get("source") or "unknown"
                    utime = int(tx.get("utime") or 0)
                    comment = extract_comment(tx)

                    already_seen = tx_hash in SEEN_TXS or bool(
                        conn.execute(
                            "SELECT 1 FROM processed_txs WHERE tx_hash = ?",
                            (tx_hash,),
                        ).fetchone()
                    )
                    if already_seen:
                        continue

                    if SYNC_ONLY or (first_cycle and QUIET_FIRST_BOOT):
                        mark_processed(conn, tx_hash)
                        continue

                    if (
                        MAX_AGE_HOURS > 0
                        and utime
                        and (now_ts - utime) > MAX_AGE_HOURS * 3600
                    ):
                        print(
                            f"[worker] skip old tx={short_addr(tx_hash)} age_h={(now_ts - utime)/3600:.2f}",
                            flush=True,
                        )
                        continue

                    if amount_ton < MIN_TON or not comment:
                        print(
                            f"[worker] skip filtered tx={short_addr(tx_hash)} amount={amount_ton:.4f} has_comment={bool(comment)}",
                            flush=True,
                        )
                        continue

                    sender_label, resolved_domain = await resolve_sender_label(
                        session, conn, sender
                    )
                    clipped = comment[:1500]
                    tx_url = to_tonviewer_tx_url(tx_hash)
                    display_sender = to_non_bounceable(sender)
                    sender_html = (
                        f"<code>{html.escape(resolved_domain)}</code> "
                        f"(<code>{html.escape(short_addr(display_sender))}</code>)"
                        if resolved_domain
                        else f"<code>{html.escape(short_addr(display_sender))}</code>"
                    )
                    caption = (
                        f"✉️ <b>Письмо в блокчейне</b> · <b>{amount_ton:.2f} TON</b>\n"
                        f"От: {sender_html} · "
                        f"<a href=\"{tx_url}\">Проверить в Tonviewer</a>"
                    )

                    card = render_letter_card(
                        clipped, sender_label, amount_ton, tx_hash, utime
                    )
                    if card:
                        await send_photo_post(session, card, caption)
                    else:
                        await send_text_post(
                            session,
                            f"{caption}\n\n{html.escape(clipped)}",
                        )

                    mark_processed(conn, tx_hash)
                    posted_count += 1
                    print(
                        f"[worker] posted tx={short_addr(tx_hash)} amount={amount_ton:.2f} TON",
                        flush=True,
                    )
                    await asyncio.sleep(0.4)

                print(
                    f"[worker] cycle ok txs={len(txs)} posted={posted_count}",
                    flush=True,
                )
                first_cycle = False

            except Exception as exc:
                print(f"[worker] error: {exc}", flush=True)

            if SYNC_ONLY or RUN_ONCE:
                print("[worker] run complete, exiting.", flush=True)
                break

            try:
                await asyncio.wait_for(ASYNC_WAKE_EVENT.wait(), timeout=POLL_INTERVAL)
            except asyncio.TimeoutError:
                pass


if __name__ == "__main__":
    asyncio.run(run_worker())
