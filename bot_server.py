import os
import re
import threading
import time
import urllib.parse
from flask import Flask
import requests
from supabase import create_client
from tts_engine import split_text_into_chunks

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_ROLE_KEY"]
TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
ALLOWED_USER_IDS = {
    uid.strip()
    for uid in os.getenv("ALLOWED_USER_IDS", "").split(",")
    if uid.strip()
}

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
app = Flask(__name__)

# User-wise temporary staging for uploaded .txt files before voice selection
PENDING_UPLOADS: dict[str, list[dict]] = {}


def tg_api(method: str, payload: dict):
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/{method}"
    return requests.post(url, json=payload, timeout=30).json()


def get_voices() -> list[dict]:
    res = supabase.table("tts_voices").select("id, label, voice_id").order("label").execute()
    return res.data or []


def make_output_filename(source_filename: str, voice_label: str) -> str:
    base = os.path.splitext(source_filename)[0]
    safe_voice = re.sub(r"[^a-zA-Z0-9_-]+", "_", voice_label).strip("_")
    return f"{base}_{safe_voice}.mp3"


def enqueue_script_to_supabase(
    owner_uid: str,
    source_filename: str,
    output_filename: str,
    voice_label: str,
    voice_id: str,
    script_text: str,
    notify_chat_id: str,
) -> tuple[str, int]:
    chunks = split_text_into_chunks(script_text)
    if not chunks:
        raise ValueError("Script me koi speakable text nahi hai.")

    job_res = (
        supabase.table("tts_jobs")
        .insert(
            {
                "owner_uid": str(owner_uid),
                "source_filename": source_filename,
                "output_filename": output_filename,
                "voice_label": voice_label,
                "voice_id": voice_id,
                "script_text": script_text,
                "notify_chat_id": str(notify_chat_id),
                "status": "pending",
                "total_chunks": len(chunks),
                "completed_chunks": 0,
            }
        )
        .execute()
    )
    job_row = job_res.data[0]
    job_id = job_row["id"]
    job_order = job_row["order_num"]

    chunk_rows = [
        {
            "job_id": job_id,
            "job_order": job_order,
            "chunk_index": idx,
            "chunk_text": chunk_text,
            "voice_id": voice_id,
            "status": "pending",
        }
        for idx, chunk_text in enumerate(chunks)
    ]
    supabase.table("tts_chunks").insert(chunk_rows).execute()
    return job_id, len(chunks)


def build_voice_keyboard(prefix: str = "queue_all"):
    voices = get_voices()
    rows = []
    row = []
    for v in voices:
        encoded = urllib.parse.quote(f"{v['label']}|{v['voice_id']}", safe="")
        row.append({"text": v["label"], "callback_data": f"{prefix}:{encoded}"})
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    return {"inline_keyboard": rows}


def handle_text_command(chat_id: str, user_id: str, text: str):
    parts = text.strip().split()
    cmd = parts[0].lower()

    if cmd == "/start" or cmd == "/help":
        tg_api(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": (
                    "🚀 **Ultra-Fast Distributed TTS Bot Active**\n\n"
                    "**Workflow:**\n"
                    "• `.txt` script files bhejein aur voice select karein\n"
                    "• `/workers <1-15>` — per-VPS chunk concurrency set karein\n"
                    "• `/status` — active queue aur chunks progress dekhein\n"
                    "• `/clear` — staged files clear karein\n\n"
                    "**Voices & Keys Management:**\n"
                    "• `/addvoice <Label> <voice_id>`\n"
                    "• `/delvoice <Label>`\n"
                    "• `/voices`\n"
                    "• `/addkey <api_key1> <api_key2>...`\n"
                    "• `/keys` — total saved API keys dekhein\n"
                    "• `/delkey <api_key>`"
                ),
                "parse_mode": "Markdown",
            },
        )

    elif cmd == "/workers":
        if len(parts) < 2 or not parts[1].isdigit():
            cur = (
                supabase.table("bot_settings")
                .select("value")
                .eq("key", "chunk_workers")
                .execute()
            )
            val = cur.data[0]["value"] if cur.data else "6"
            tg_api(
                "sendMessage",
                {
                    "chat_id": chat_id,
                    "text": f"⚙️ Current per-VPS chunk workers: **{val}**\nChange karne ke liye: `/workers 6` (1 se 15 ke beech)",
                    "parse_mode": "Markdown",
                },
            )
            return

        new_val = max(1, min(15, int(parts[1])))
        supabase.table("bot_settings").upsert(
            {"key": "chunk_workers", "value": str(new_val)}
        ).execute()
        tg_api(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": f"✅ Per-VPS chunk workers limit updated to **{new_val}**.",
                "parse_mode": "Markdown",
            },
        )

    elif cmd == "/status":
        jobs = (
            supabase.table("tts_jobs")
            .select("source_filename, total_chunks, completed_chunks, status")
            .order("order_num", desc=False)
            .execute()
            .data
            or []
        )
        if not jobs:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "✅ Queue abhi khaali hai."})
            return
        lines = [f"📊 **Active Queue ({len(jobs)} jobs):**\n"]
        for j in jobs[:20]:
            lines.append(
                f"• `{j['source_filename']}` — {j['completed_chunks']}/{j['total_chunks']} chunks ({j['status']})"
            )
        tg_api("sendMessage", {"chat_id": chat_id, "text": "\n".join(lines), "parse_mode": "Markdown"})

    elif cmd == "/clear":
        PENDING_UPLOADS.pop(user_id, None)
        tg_api
