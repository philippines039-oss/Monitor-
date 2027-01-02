import asyncio
from collections import defaultdict, deque
import os
import re
from threading import Thread
import traceback
from flask import Flask
import httpx
from telethon import TelegramClient, events
from telethon.sessions import StringSession

# --- 1. DUMMY WEB SERVER TO KEEP RENDER AWAKE ---
app = Flask(__name__)


@app.route("/")
def home():
    return "Bot is alive and running!", 200


def run_flask():
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, use_reloader=False)


Thread(target=run_flask, daemon=True).start()

# --- 2. CONFIGURATION & CREDENTIALS ---
API_ID = int(os.environ.get("API_ID", "36958065"))
API_HASH = os.environ.get("API_HASH", "5fa9f963c45b1bd24f1944f83ed70a1f")

SESSION_STRING = os.environ.get(
    "SESSION_STRING",
    "1BJWap1sBu1oyVbTvfrZTk6rO03ZRbQQ7KJe7r2I8BkQZpIDwEsONncy0a-6YdeASwooXqbvaS7wF_5PPkOaCHekUBaiK-uYf1GXIzT8q4QpCs9HOJH2Yc_ZAEcAlJ1B_1nS0c5EFYHFfuNwdaTHEEzA4JUZEFGdJZe6N4I8riaYFnF1AZBshS1tZcYlEMv3EwgEKZzLtJxbOEAhAopXUNjzUC5EXDAzWpE3GgavmxaPZrtkQJOSxqd_y_wIprr0605skY1jLuPMkeqB11rYZKwSSrNDjj9mr9jJws3cwbhILUhVeFSDijoDwvKtevNwX8rgnTkV_CPeH7PmZH7iJlRSaZBHbVJo=",
)

BOT_TOKEN = os.environ.get("BOT_TOKEN", "5821223676:AAFNcEr4xSk6Iv1TPFfPcqOUfFsYKhB8-NA")

_raw_alert_chat_id = os.environ.get("ALERT_CHAT_ID", "6677697222").strip()
ALERT_CHAT_ID = int(_raw_alert_chat_id) if _raw_alert_chat_id else 6677697222

# Where alerts go: "dest_channel" (each mapped destination), "alert_chat", or "both"
REPORT_TARGET = os.environ.get("REPORT_TARGET", "dest_channel").strip().lower()

HISTORY_SCAN_LIMIT = int(os.environ.get("HISTORY_SCAN_LIMIT", "1000"))
MAX_HISTORY_WINDOW = int(os.environ.get("MAX_HISTORY_WINDOW", "1000"))

# Source = signal monitor output channel; Destination = alert reporting channel
CHANNEL_MAP = {
    -1003955016580: -1004317753374,  # astronaut
    -1004323860533: -1004495186035,  # crime-empire
    -1003749032282: -1004303677627,  # fortune-crash
    -1003984618284: -1003921471236,  # metacrash-1win
    -1004429521400: -1004380446358,  # star-x
    -1004473788210: -1004450370683,  # tropicana
    -1003511130962: -1004343879029,  # air-jet
    -1004430225885: -1004474148064,  # lucky-jet
    -1003980795890: -1004337452147,  # rocket-queen
    -1003840464649: -1003924342182,  # rocket-x
}

PROFILE_LABELS = {
    -1003955016580: "ASTRONAUT",
    -1004323860533: "CRIME-EMPIRE",
    -1003749032282: "FORTUNE-CRASH",
    -1003984618284: "METACRASH-1WIN",
    -1004429521400: "STAR-X",
    -1004473788210: "TROPICANA",
    -1003511130962: "AIR-JET",
    -1004430225885: "LUCKY-JET",
    -1003980795890: "ROCKET-QUEEN",
    -1003840464649: "ROCKET-X",
}


def get_active_source_channels() -> list[int]:
    raw_filter = os.environ.get("MONITOR_SOURCE_CHANNELS", "").strip()
    if not raw_filter:
        return list(CHANNEL_MAP.keys())
    selected: list[int] = []
    for part in raw_filter.split(","):
        part = part.strip()
        if not part:
            continue
        chat_id = int(part)
        if chat_id in CHANNEL_MAP and chat_id not in selected:
            selected.append(chat_id)
    return selected or list(CHANNEL_MAP.keys())


SOURCE_CHANNELS = get_active_source_channels()

# Each entry is (outcome, trigger_band)
channel_history: dict[int, deque[tuple[str, str]]] = defaultdict(
    lambda: deque(maxlen=MAX_HISTORY_WINDOW)
)
channel_loss_count: dict[int, int] = defaultdict(int)
pending_trigger: dict[int, float] = {}

chat_title_cache: dict[int, str] = {}
chat_username_cache: dict[int, str | None] = {}

client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
http_client = httpx.AsyncClient(timeout=10.0)


def extract_confirmed_trigger(text: str) -> float | None:
    if not text or "SIGNAL CONFIRMED" not in text:
        return None
    match = re.search(
        r"Triggered\s+after:\s*([0-9]+(?:\.[0-9]+)?)\s*x",
        text,
        flags=re.IGNORECASE,
    )
    if not match:
        return None
    try:
        return float(match.group(1))
    except ValueError:
        return None


def parse_outcome(text: str) -> str | None:
    if not text:
        return None

    lines = [line.strip() for line in text.splitlines() if line.strip()]
    first_line = lines[0] if lines else ""

    if "❌ LOSS" in first_line or (
        "LOSS" in text and "after Direct, M1, M2" in text
    ):
        return "LOSS"

    if "YOU WON!" not in text and "MEGA WIN!" not in text:
        return None

    if re.search(r"\(WIN\s*\(DIRECT\b[^)]*\)", text):
        return "DIRECT"

    match = re.search(r"\(WIN\s*\(MARTINGALE\s+([12])\b[^)]*\)", text)
    if match:
        return f"M{match.group(1)}"

    return None


def is_win(outcome: str) -> bool:
    return outcome in ("DIRECT", "M1", "M2")


def extract_fallback_multiplier(text: str) -> float | None:
    if not text:
        return None
    match = re.search(r"Result:\s*([0-9]+(?:\.[0-9]+)?)\s*x", text, flags=re.IGNORECASE)
    if not match:
        return None
    try:
        return float(match.group(1))
    except ValueError:
        return None


def bucket_trigger_multiplier(mult: float | None) -> str:
    if mult is None:
        return "UNK"
    if mult < 2.0:
        return "LT2"
    if mult < 3.0:
        return "T2_3"
    return "GE3"


def build_message_link(chat_id: int, username: str | None, message_id: int) -> str:
    if username:
        return f"https://t.me/{username}/{message_id}"
    clean_id = str(chat_id).replace("-100", "")
    return f"https://t.me/c/{clean_id}/{message_id}"


async def send_as_bot(target_chat_id: int, text: str, label: str = "pattern alert"):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": target_chat_id,
        "text": text,
        "disable_web_page_preview": True,
    }
    try:
        resp = await http_client.post(url, json=payload)
        if resp.status_code != 200:
            print(
                f"Bot API rejected {label} to {target_chat_id} ({resp.status_code}): {resp.text}",
                flush=True,
            )
        else:
            print(f"Bot sent {label} to {target_chat_id}", flush=True)
    except Exception as e:
        print(f"Failed bot {label} to {target_chat_id}: {e}", flush=True)


async def preload_channel_histories():
    print(
        f"Scanning up to {HISTORY_SCAN_LIMIT} past messages per source channel...",
        flush=True,
    )
    for chat_id in SOURCE_CHANNELS:
        profile_label = PROFILE_LABELS.get(chat_id, str(chat_id))
        messages: list[str] = []
        try:
            entity = await client.get_entity(chat_id)
            title = getattr(entity, "title", None) or profile_label
            chat_title_cache[chat_id] = title
            chat_username_cache[chat_id] = getattr(entity, "username", None)
            async for msg in client.iter_messages(entity, limit=HISTORY_SCAN_LIMIT):
                messages.append(msg.raw_text or "")
            messages.reverse()

            trig: float | None = None
            loaded = 0
            losses = 0
            for raw in messages:
                found_trig = extract_confirmed_trigger(raw)
                if found_trig is not None:
                    trig = found_trig
                    continue
                outcome = parse_outcome(raw)
                if outcome:
                    mult = trig if trig is not None else extract_fallback_multiplier(raw)
                    band = bucket_trigger_multiplier(mult)
                    channel_history[chat_id].append((outcome, band))
                    if outcome == "LOSS":
                        losses += 1
                    trig = None
                    loaded += 1

            if trig is not None:
                pending_trigger[chat_id] = trig
            channel_loss_count[chat_id] = losses

            print(
                f"Preloaded {loaded} results ({losses} losses) for "
                f"[{profile_label} | {title} | {chat_id}]",
                flush=True,
            )
        except Exception as e:
            chat_title_cache.setdefault(chat_id, profile_label)
            chat_username_cache.setdefault(chat_id, None)
            print(
                f"Could not preload history for [{profile_label}] {chat_id}: {e}",
                flush=True,
            )
        await asyncio.sleep(0.15)


@client.on(events.NewMessage(chats=SOURCE_CHANNELS, incoming=None))
async def handle_message(event):
    try:
        message_text = (event.raw_text or "").strip()
        chat_id = event.chat_id

        trig = extract_confirmed_trigger(message_text)
        if trig is not None:
            pending_trigger[chat_id] = trig
            return

        outcome = parse_outcome(message_text)
        if outcome is None:
            return

        mult = pending_trigger.pop(chat_id, None)
        if mult is None:
            mult = extract_fallback_multiplier(message_text)
        band = bucket_trigger_multiplier(mult)
        history = channel_history[chat_id]
        history.append((outcome, band))

        if outcome == "LOSS":
            channel_loss_count[chat_id] += 1

        # Need at least 3 results to check LOSS -> WIN -> LOSS
        if len(history) < 3:
            return

        prev_2, prev_1, curr = history[-3][0], history[-2][0], history[-1][0]
        if not (prev_2 == "LOSS" and is_win(prev_1) and curr == "LOSS"):
            return

        dest_chat_id = CHANNEL_MAP.get(chat_id)
        profile_label = PROFILE_LABELS.get(chat_id, str(chat_id))
        chat_title = chat_title_cache.get(chat_id) or profile_label
        username = chat_username_cache.get(chat_id)
        msg_link = build_message_link(chat_id, username, event.id)
        mult_str = f"{mult:.2f}x" if mult is not None else "N/A"

        alert_text = (
            f"🚨 LOSS → WIN ({prev_1}) → LOSS DETECTED\n"
            f"📌 Channel: {chat_title} ({profile_label})\n"
            f"💰 Trigger: {mult_str} [{band}]\n"
            f"🔗 Source Link: {msg_link}"
        )

        print(
            f"[{profile_label} | {chat_title}] Pattern LOSS -> {prev_1} -> LOSS ({mult_str})",
            flush=True,
        )

        tasks = []
        if REPORT_TARGET in ("dest_channel", "both") and dest_chat_id:
            tasks.append(send_as_bot(dest_chat_id, alert_text, label="pattern alert"))
        if REPORT_TARGET in ("alert_chat", "both"):
            tasks.append(send_as_bot(ALERT_CHAT_ID, alert_text, label="pattern alert"))

        if tasks:
            await asyncio.gather(*tasks)
    except Exception:
        print("Error handling incoming message:", flush=True)
        traceback.print_exc()


async def main():
    print("Starting Telegram userbot...", flush=True)
    await client.connect()
    if not await client.is_user_authorized():
        raise RuntimeError(
            "SESSION_STRING is invalid or expired. Generate a new StringSession and redeploy."
        )
    print("Userbot authorized. Loading dialogs...", flush=True)
    await client.get_dialogs(limit=100)
    await preload_channel_histories()
    print(
        f"Userbot ready (sources={len(SOURCE_CHANNELS)}, target={REPORT_TARGET}, "
        f"alert_chat={ALERT_CHAT_ID}, pattern=LOSS-WIN-LOSS)...",
        flush=True,
    )
    await client.run_until_disconnected()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"Fatal startup error: {exc}", flush=True)
        traceback.print_exc()
        raise
