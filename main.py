import asyncio
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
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
    "1BJWap1sBu7MKQhGvQwBCmKa1kxo1eJCPr8dfVzqMbywgJOoHKIv_dxBePCC8XLeiduVwqTLOXaXD6Vfmj3ex3g5VKhpZallCIG9t3-6pFUHlNGg4QfkYBry4dd0LYzR_3SRAkCnaBhOKjAXp5zeQPuz3z5pDbE1hFwUA6k4lNo2ETXWtFHgoRs3gN-cXduQK-RHhts52VS34Asq49bubULULuIHKcrSX20X9z9SBUT_HXQh5eRC4JBIZuc6Q7bSm6n9he7FuVAlouWY4AJK9pLfhsRs5xSTo8pDEUnUSsUziFoh4YigPYdnQZtfLiCELCWdge5AC68PW7bZhOBmmvQJ6-Z9123g=",
)

BOT_TOKEN = os.environ.get("BOT_TOKEN", "5821223676:AAFNcEr4xSk6Iv1TPFfPcqOUfFsYKhB8-NA")

_raw_alert_chat_id = os.environ.get("ALERT_CHAT_ID", "6677697222").strip()
ALERT_CHAT_ID = int(_raw_alert_chat_id) if _raw_alert_chat_id else 6677697222

# Where alerts go: "dest_channel" (each mapped destination), "alert_chat", or "both"
REPORT_TARGET = os.environ.get("REPORT_TARGET", "dest_channel").strip().lower()

HISTORY_SCAN_LIMIT = int(os.environ.get("HISTORY_SCAN_LIMIT", "1000"))
MAX_HISTORY_WINDOW = int(os.environ.get("MAX_HISTORY_WINDOW", "1000"))

# Loss cooldown & pre-play signal warning window in whole minutes (WAT = UTC+1)
LOSS_COOLDOWN_MINUTES = int(float(os.environ.get("LOSS_COOLDOWN_MINUTES", "10")))
SIGNAL_WARN_MINUTES = int(float(os.environ.get("SIGNAL_WARN_MINUTES", "1")))
WARNING_CLEANUP_POLL_SECONDS = int(float(os.environ.get("WARNING_CLEANUP_POLL_SECONDS", "5")))
WAT_TZ = timezone(timedelta(hours=int(os.environ.get("TZ_OFFSET_HOURS", "1"))))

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

# Per-channel post-loss lockout & tracked play result stats
loss_resume_at: dict[int, datetime] = {}
loss_warned_for_window: dict[int, datetime | None] = {}
waiting_for_play_result: dict[int, datetime | None] = {}
warning_msg_refs: dict[int, list[tuple[int, int]]] = defaultdict(list)
play_wins: dict[int, int] = defaultdict(int)
play_losses: dict[int, int] = defaultdict(int)

chat_title_cache: dict[int, str] = {}
chat_username_cache: dict[int, str | None] = {}

client = TelegramClient(StringSession(SESSION_STRING), API_ID, API_HASH)
http_client = httpx.AsyncClient(timeout=10.0)


def normalize_event_minute(event_date: datetime | None) -> datetime:
    if event_date is None:
        dt = datetime.now(WAT_TZ)
    elif event_date.tzinfo is None:
        dt = event_date.replace(tzinfo=timezone.utc).astimezone(WAT_TZ)
    else:
        dt = event_date.astimezone(WAT_TZ)
    return dt.replace(second=0, microsecond=0)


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


def format_stats_block(chat_id: int) -> str:
    wins = play_wins[chat_id]
    losses = play_losses[chat_id]
    total = wins + losses
    rate = (wins / total * 100.0) if total > 0 else 0.0
    return (
        f"📊 STATS (Tracked Plays):\n"
        f"✅ Wins: {wins}\n"
        f"❌ Losses: {losses}\n"
        f"📈 Success Rate: {rate:.2f}%"
    )


async def send_as_bot(target_chat_id: int, text: str, label: str = "loss alert") -> int | None:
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
            return None
        print(f"Bot sent {label} to {target_chat_id}", flush=True)
        data = resp.json()
        result = data.get("result") if isinstance(data, dict) else None
        msg_id = result.get("message_id") if isinstance(result, dict) else None
        return int(msg_id) if isinstance(msg_id, int) else None
    except Exception as e:
        print(f"Failed bot {label} to {target_chat_id}: {e}", flush=True)
        return None


async def delete_as_bot(target_chat_id: int, message_id: int, label: str = "signal warning"):
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/deleteMessage"
    payload = {
        "chat_id": target_chat_id,
        "message_id": message_id,
    }
    try:
        resp = await http_client.post(url, json=payload)
        if resp.status_code != 200:
            print(
                f"Bot API could not delete {label} {message_id} in {target_chat_id} "
                f"({resp.status_code}): {resp.text}",
                flush=True,
            )
        else:
            print(f"Bot deleted {label} {message_id} in {target_chat_id}", flush=True)
    except Exception as e:
        print(f"Failed deleting {label} {message_id} in {target_chat_id}: {e}", flush=True)


async def dispatch_alert(chat_id: int, text: str, label: str) -> list[tuple[int, int]]:
    dest_chat_id = CHANNEL_MAP.get(chat_id)
    targets: list[int] = []
    if REPORT_TARGET in ("dest_channel", "both") and dest_chat_id:
        targets.append(dest_chat_id)
    if REPORT_TARGET in ("alert_chat", "both") and ALERT_CHAT_ID not in targets:
        targets.append(ALERT_CHAT_ID)
    if not targets:
        return []

    msg_ids = await asyncio.gather(
        *(send_as_bot(target_id, text, label=label) for target_id in targets)
    )
    return [
        (target_id, msg_id)
        for target_id, msg_id in zip(targets, msg_ids)
        if msg_id is not None
    ]


async def clear_channel_warnings(chat_id: int, reason: str):
    refs = warning_msg_refs.pop(chat_id, [])
    if not refs:
        return
    print(f"[{PROFILE_LABELS.get(chat_id, chat_id)}] Auto-deleting {len(refs)} warning(s) ({reason}).", flush=True)
    await asyncio.gather(
        *(delete_as_bot(target_id, msg_id) for target_id, msg_id in refs)
    )


async def expired_warning_watcher_loop():
    while True:
        try:
            now_minute = normalize_event_minute(datetime.now(WAT_TZ))
            for chat_id, target_minute in list(waiting_for_play_result.items()):
                if target_minute is not None and now_minute > target_minute:
                    waiting_for_play_result[chat_id] = None
                    await clear_channel_warnings(
                        chat_id,
                        f"no result during {target_minute.strftime('%H:%M')}",
                    )
        except Exception as exc:
            print(f"Warning cleanup loop error: {exc}", flush=True)
        await asyncio.sleep(WARNING_CLEANUP_POLL_SECONDS)


async def preload_channel_histories():
    print(
        f"Scanning up to {HISTORY_SCAN_LIMIT} past messages per source channel...",
        flush=True,
    )
    for chat_id in SOURCE_CHANNELS:
        profile_label = PROFILE_LABELS.get(chat_id, str(chat_id))
        messages: list[tuple[str, datetime]] = []
        try:
            entity = await client.get_entity(chat_id)
            title = getattr(entity, "title", None) or profile_label
            chat_title_cache[chat_id] = title
            chat_username_cache[chat_id] = getattr(entity, "username", None)
            async for msg in client.iter_messages(entity, limit=HISTORY_SCAN_LIMIT):
                messages.append((msg.raw_text or "", normalize_event_minute(msg.date)))
            messages.reverse()

            trig: float | None = None
            loaded = 0
            losses = 0
            last_loss_minute: datetime | None = None
            for raw, msg_minute in messages:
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
                        last_loss_minute = msg_minute
                    trig = None
                    loaded += 1

            if trig is not None:
                pending_trigger[chat_id] = trig
            channel_loss_count[chat_id] = losses

            if last_loss_minute is not None:
                resume_at = last_loss_minute + timedelta(minutes=LOSS_COOLDOWN_MINUTES)
                now_minute = normalize_event_minute(datetime.now(WAT_TZ))
                if now_minute < resume_at:
                    loss_resume_at[chat_id] = resume_at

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
        event_minute = normalize_event_minute(event.date)

        profile_label = PROFILE_LABELS.get(chat_id, str(chat_id))
        chat_title = chat_title_cache.get(chat_id) or profile_label
        username = chat_username_cache.get(chat_id)
        msg_link = build_message_link(chat_id, username, event.id)

        # Clean up any expired tracked warning before processing a new message
        target_play_minute = waiting_for_play_result.get(chat_id)
        if target_play_minute is not None and event_minute > target_play_minute:
            waiting_for_play_result[chat_id] = None
            await clear_channel_warnings(
                chat_id,
                f"no result during {target_play_minute.strftime('%H:%M')}",
            )
            target_play_minute = None

        trig = extract_confirmed_trigger(message_text)
        if trig is not None:
            pending_trigger[chat_id] = trig

            resume_at = loss_resume_at.get(chat_id)
            if resume_at and event_minute < resume_at:
                mins_left = int((resume_at - event_minute).total_seconds() // 60)
                warn_window_start = resume_at - timedelta(minutes=SIGNAL_WARN_MINUTES)
                already_warned = loss_warned_for_window.get(chat_id) == resume_at

                if warn_window_start <= event_minute and not already_warned:
                    loss_warned_for_window[chat_id] = resume_at
                    waiting_for_play_result[chat_id] = resume_at
                    warning_msg_refs[chat_id].clear()
                    warn_text = (
                        f"⏳ PRE-PLAY SIGNAL WARNING\n"
                        f"📌 Channel: {chat_title} ({profile_label})\n"
                        f"💰 Signal Trigger: {trig:.2f}x at {event_minute.strftime('%H:%M')}\n"
                        f"🕒 Play Resumes: {resume_at.strftime('%H:%M')} ({mins_left} min left)\n"
                        f"🔗 Source Link: {msg_link}"
                    )
                    print(
                        f"[{profile_label}] Signal {trig:.2f}x at {event_minute.strftime('%H:%M')} "
                        f"inside {SIGNAL_WARN_MINUTES}m window before {resume_at.strftime('%H:%M')}",
                        flush=True,
                    )
                    sent_refs = await dispatch_alert(chat_id, warn_text, label="pre-play warning")
                    warning_msg_refs[chat_id].extend(sent_refs)
            return

        outcome = parse_outcome(message_text)
        if outcome is None:
            return

        mult = pending_trigger.pop(chat_id, None)
        if mult is None:
            mult = extract_fallback_multiplier(message_text)
        band = bucket_trigger_multiplier(mult)
        channel_history[chat_id].append((outcome, band))
        mult_str = f"{mult:.2f}x" if mult is not None else "N/A"

        # Strictly match inside the exact target minute (e.g. 10:45 gan gan)
        if target_play_minute is not None and event_minute == target_play_minute:
            waiting_for_play_result[chat_id] = None
            warning_msg_refs.pop(chat_id, None)
            if outcome in ("DIRECT", "M1", "M2"):
                play_wins[chat_id] += 1
                outcome_label = f"✅ WIN ({outcome})"
            else:
                play_losses[chat_id] += 1
                outcome_label = "❌ LOSS"

            result_text = (
                f"{outcome_label}\n"
                f"📌 Channel: {chat_title} ({profile_label})\n"
                f"💰 Trigger: {mult_str} [{band}]\n"
                f"🕒 Result Time: {event_minute.strftime('%H:%M')} (Play Target: {target_play_minute.strftime('%H:%M')})\n"
                f"🔗 Source Link: {msg_link}\n\n"
                f"{format_stats_block(chat_id)}"
            )
            print(
                f"[{profile_label}] Tracked result at {event_minute.strftime('%H:%M')}: {outcome_label}",
                flush=True,
            )
            await dispatch_alert(chat_id, result_text, label="tracked result")

            if outcome == "LOSS":
                channel_loss_count[chat_id] += 1
                resume_at = event_minute + timedelta(minutes=LOSS_COOLDOWN_MINUTES)
                loss_resume_at[chat_id] = resume_at
                loss_warned_for_window[chat_id] = None
            return

        # Standard LOSS alert outside a tracked play result
        if outcome != "LOSS":
            return

        channel_loss_count[chat_id] += 1
        resume_at = event_minute + timedelta(minutes=LOSS_COOLDOWN_MINUTES)
        loss_resume_at[chat_id] = resume_at
        loss_warned_for_window[chat_id] = None

        alert_text = (
            f"🚨 LOSS DETECTED\n"
            f"📌 Channel: {chat_title} ({profile_label})\n"
            f"💰 Trigger: {mult_str} [{band}]\n"
            f"🕒 Loss Time: {event_minute.strftime('%H:%M')} | Play At: {resume_at.strftime('%H:%M')} "
            f"(+{LOSS_COOLDOWN_MINUTES}m)\n"
            f"🔗 Source Link: {msg_link}"
        )

        print(
            f"[{profile_label} | {chat_title}] LOSS ({mult_str}) at {event_minute.strftime('%H:%M')} "
            f"-> play at {resume_at.strftime('%H:%M')}",
            flush=True,
        )
        await dispatch_alert(chat_id, alert_text, label="loss alert")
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
    cleanup_task = asyncio.create_task(expired_warning_watcher_loop())
    print(
        f"Userbot ready (sources={len(SOURCE_CHANNELS)}, target={REPORT_TARGET}, "
        f"alert_chat={ALERT_CHAT_ID}, cooldown={LOSS_COOLDOWN_MINUTES}m, "
        f"warn_before={SIGNAL_WARN_MINUTES}m)...",
        flush=True,
    )
    try:
        await client.run_until_disconnected()
    finally:
        cleanup_task.cancel()
        await asyncio.gather(cleanup_task, return_exceptions=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        print(f"Fatal startup error: {exc}", flush=True)
        traceback.print_exc()
        raise
