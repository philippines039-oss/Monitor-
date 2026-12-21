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
    "1BJWap1wBuwjO-duJEjdfkErqjFyHk3ux6oU6gTd8ygOD7Qav6me5u24Ec4fFVRpX2UvruEKKyLaU5a19p8l0cfDxrEz58htmoQPhwIyw2h9-OorAJfUNB0HJVyudulbscxUXWeU45rv6LICYzibtqnUQ27uzcx79McB3OYE0-vYKnK3pU9RBJQ6UHczYPljlmj4kcKwfCkIwbmBmWMQiuBelIdfgdBtL7JwTSqkfOpV-uxAtTOoh9-FaY2IizkjT_ETEQlcU1D4TQFSg-bj0D2vDIDlVq_U1dAO4Iji4YjZ9XcApoiOrbIjMIvAceLbs2BTmI0Bv1y_8szKRthqyk5L1RmMX7Tg=",
)

BOT_TOKEN = os.environ.get("BOT_TOKEN", "5821223676:AAFNcEr4xSk6Iv1TPFfPcqOUfFsYKhB8-NA")

_raw_alert_chat_id = os.environ.get("ALERT_CHAT_ID", "6677697222").strip()
ALERT_CHAT_ID = int(_raw_alert_chat_id) if _raw_alert_chat_id else 6677697222

# Where alerts go: "dest_channel" (each mapped destination), "alert_chat", or "both"
REPORT_TARGET = os.environ.get("REPORT_TARGET", "dest_channel").strip().lower()

LOSS_STREAK_TARGET = int(os.environ.get("LOSS_STREAK_TARGET", "2"))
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

channel_history: dict[int, deque[str]] = defaultdict(
    lambda: deque(maxlen=MAX_HISTORY_WINDOW)
)
channel_loss_streak: dict[int, int] = defaultdict(int)
channel_loss_count: dict[int, int] = defaultdict(int)

chat_title_cache: dict[int, str] = {}
chat_username_cache: dict[int, str | None] = {}

client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
http_client = httpx.AsyncClient(timeout=10.0)


def parse_outcome(text: str) -> str | None:
    """
    Extracts ONLY final result messages:
    - 'DIRECT' for direct wins
    - 'M1' or 'M2' for Martingale 1 / Martingale 2 wins
    - 'LOSS' for loss results
    Ignores every other message.
    """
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


def record_outcome(chat_id: int, outcome: str) -> tuple[bool, int]:
    """
    Updates history and consecutive LOSS streak.
    - Non-LOSS resets the streak to 0.
    - LOSS increments the streak; triggers once at LOSS_STREAK_TARGET, then resets to 0.
    Returns: (triggered_alert, streak_count)
    """
    channel_history[chat_id].append(outcome)

    if outcome != "LOSS":
        channel_loss_streak[chat_id] = 0
        return False, 0

    channel_loss_count[chat_id] += 1
    channel_loss_streak[chat_id] += 1
    streak = channel_loss_streak[chat_id]

    if streak >= LOSS_STREAK_TARGET:
        channel_loss_streak[chat_id] = 0
        return True, streak

    return False, streak


def build_message_link(chat_id: int, username: str | None, message_id: int) -> str:
    if username:
        return f"https://t.me/{username}/{message_id}"
    clean_id = str(chat_id).replace("-100", "")
    return f"https://t.me/c/{clean_id}/{message_id}"


async def send_as_bot(target_chat_id: int, text: str, label: str = "loss alert"):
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
        outcomes: list[str] = []
        try:
            entity = await client.get_entity(chat_id)
            title = getattr(entity, "title", None) or profile_label
            chat_title_cache[chat_id] = title
            chat_username_cache[chat_id] = getattr(entity, "username", None)
            async for msg in client.iter_messages(entity, limit=HISTORY_SCAN_LIMIT):
                outcome = parse_outcome(msg.raw_text or "")
                if outcome:
                    outcomes.append(outcome)
            outcomes.reverse()
            for outcome in outcomes:
                record_outcome(chat_id, outcome)
            print(
                f"Preloaded {len(outcomes)} results ({channel_loss_count[chat_id]} losses, "
                f"streak={channel_loss_streak[chat_id]}) for [{profile_label} | {title} | {chat_id}]",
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
        outcome = parse_outcome(message_text)

        # Ignore non-result messages
        if outcome is None:
            return

        chat_id = event.chat_id
        triggered, streak = record_outcome(chat_id, outcome)

        # Only alert when LOSS_STREAK_TARGET (2) consecutive losses are reached
        if not triggered:
            return

        dest_chat_id = CHANNEL_MAP.get(chat_id)
        profile_label = PROFILE_LABELS.get(chat_id, str(chat_id))
        chat_title = chat_title_cache.get(chat_id) or profile_label
        username = chat_username_cache.get(chat_id)
        msg_link = build_message_link(chat_id, username, event.id)

        alert_text = (
            f"🚨 {streak} LOSSES IN A ROW\n"
            f"📌 Channel: {chat_title} ({profile_label})\n"
            f"🔗 Source Link: {msg_link}"
        )

        print(
            f"[{profile_label} | {chat_title}] {streak} losses in a row",
            flush=True,
        )

        tasks = []
        if REPORT_TARGET in ("dest_channel", "both") and dest_chat_id:
            tasks.append(send_as_bot(dest_chat_id, alert_text, label="loss alert"))
        if REPORT_TARGET in ("alert_chat", "both"):
            tasks.append(send_as_bot(ALERT_CHAT_ID, alert_text, label="loss alert"))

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
        f"loss_streak_target={LOSS_STREAK_TARGET}, alert_chat={ALERT_CHAT_ID})...",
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
