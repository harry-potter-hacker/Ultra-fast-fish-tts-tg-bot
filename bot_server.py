from contextlib import asynccontextmanager
import os
import re
import threading
import time
import urllib.parse
from fastapi import FastAPI
import requests
from supabase import create_client
from tts_engine import split_text_into_chunks

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_ROLE_KEY"]
TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)
PENDING_UPLOADS: dict[str, list[dict]] = {}


def _get_owner_id() -> str:
    return (os.getenv("OWNER_ID") or "").strip()


def _is_owner(uid: str) -> bool:
    owner_id = _get_owner_id()
    return bool(owner_id and owner_id == str(uid).strip())


def _get_allowed_users() -> set[str]:
    try:
        res = supabase.table("allowed_users").select("user_id").execute()
        db_users = {str(r["user_id"]).strip() for r in (res.data or []) if r.get("user_id")}
    except Exception:
        db_users = set()
    env_users = {
        u.strip()
        for u in os.getenv("ALLOWED_USER_IDS", "").split(",")
        if u.strip()
    }
    owner_id = _get_owner_id()
    if owner_id:
        db_users.add(owner_id)
    return db_users.union(env_users)


def _is_authorized(uid: str) -> bool:
    uid_str = str(uid).strip()
    if _is_owner(uid_str):
        return True
    allowed = _get_allowed_users()
    if not _get_owner_id() and not allowed:
        return True
    return uid_str in allowed


def tg_api(method: str, payload: dict):
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/{method}"
    return requests.post(url, json=payload, timeout=30).json()


def get_voices() -> list[dict]:
    res = supabase.table("tts_voices").select("*").execute()
    rows = res.data or []
    voices = []
    for r in rows:
        label = r.get("label") or r.get("name") or r.get("voice_name")
        vid = r.get("voice_id") or r.get("reference_id")
        if label and vid:
            voices.append({"label": label, "voice_id": vid})
    return sorted(voices, key=lambda x: x["label"].lower())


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
    is_owner = _is_owner(user_id)

    if cmd in ["/start", "/help"]:
        msg_text = (
            "🚀 **Ultra-Fast Distributed TTS Bot Active**\n\n"
            "**User Commands:**\n"
            "• Koi bhi `.txt` script file bhejein (bina `.txt` extension ke bhi chalegi)\n"
            "• `/voices` — available voices dekhein\n"
            "• `/status` — active queue progress dekhein\n"
            "• `/clear` — apni staged files clear karein"
        )
        if is_owner:
            msg_text += (
                "\n\n**Owner Admin Commands:**\n"
                "• `/workers <1-15>` — per-VPS concurrency set karein\n"
                "• `/clearall` — database ki saari queue jobs clear karein\n"
                "• `/addvoice <Label> <voice_id>` | `/delvoice <Label>`\n"
                "• `/addkey <k1> <k2>...` | `/delkey <key>` | `/keys`\n"
                "• `/adduser <id1,id2>` | `/removeuser <id>` | `/users`"
            )
        tg_api("sendMessage", {"chat_id": chat_id, "text": msg_text, "parse_mode": "Markdown"})
        return

    elif cmd == "/voices":
        voices = get_voices()
        if not voices:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "⚠️ Abhi koi voice available nahi hai."})
            return
        lines = ["🎙️ **Available Voices:**\n"] + [f"• **{v['label']}**" for v in voices]
        tg_api("sendMessage", {"chat_id": chat_id, "text": "\n".join(lines), "parse_mode": "Markdown"})
        return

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
        return

    elif cmd == "/clear":
        PENDING_UPLOADS.pop(user_id, None)
        tg_api("sendMessage", {"chat_id": chat_id, "text": "🗑️ Aapki pending staged files clear kar di gayi hain."})
        return

    owner_only_cmds = {
        "/workers",
        "/clearall",
        "/addvoice",
        "/delvoice",
        "/addkey",
        "/delkey",
        "/keys",
        "/adduser",
        "/allowuser",
        "/addusers",
        "/removeuser",
        "/removeusers",
        "/deluser",
        "/users",
    }

    if cmd in owner_only_cmds and not is_owner:
        tg_api(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": "🚫 Permission Denied: Ye command sirf Owner ke liye hai. Aap sirf script file bhej kar voice bana sakte hain.",
                "parse_mode": "Markdown",
            },
        )
        return

    if cmd == "/workers":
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

    elif cmd == "/clearall":
        supabase.table("tts_chunks").delete().neq("status", "none").execute()
        supabase.table("tts_jobs").delete().neq("status", "none").execute()
        PENDING_UPLOADS.clear()
        tg_api("sendMessage", {"chat_id": chat_id, "text": "🧹 Database ki saari purani aur active jobs clear kar di gayi hain!"})

    elif cmd == "/addvoice":
        if len(parts) < 3:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "Usage: `/addvoice <Label> <voice_id>`", "parse_mode": "Markdown"})
            return
        voice_id = parts[-1].strip()
        label = " ".join(parts[1:-1]).strip()
        supabase.table("tts_voices").upsert(
            {"label": label, "voice_id": voice_id}, on_conflict="label"
        ).execute()
        tg_api("sendMessage", {"chat_id": chat_id, "text": f"✅ Voice saved: **{label}** (`{voice_id}`)", "parse_mode": "Markdown"})

    elif cmd == "/delvoice":
        if len(parts) < 2:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "Usage: `/delvoice <Label>`", "parse_mode": "Markdown"})
            return
        label = " ".join(parts[1:]).strip()
        supabase.table("tts_voices").delete().eq("label", label).execute()
        tg_api("sendMessage", {"chat_id": chat_id, "text": f"🗑️ Voice deleted: **{label}**", "parse_mode": "Markdown"})

    elif cmd == "/addkey":
        keys = [k.strip() for k in parts[1:] if k.strip()]
        if not keys:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "Usage: `/addkey <key1> <key2> ...`", "parse_mode": "Markdown"})
            return
        rows = [{"api_key": k} for k in keys]
        supabase.table("fish_api_keys").upsert(rows, on_conflict="api_key").execute()
        tg_api("sendMessage", {"chat_id": chat_id, "text": f"✅ {len(keys)} API key(s) added/updated."})

    elif cmd == "/delkey":
        if len(parts) < 2:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "Usage: `/delkey <api_key>`", "parse_mode": "Markdown"})
            return
        key = parts[1].strip()
        supabase.table("fish_api_keys").delete().eq("api_key", key).execute()
        tg_api("sendMessage", {"chat_id": chat_id, "text": "🗑️ API key deleted."})

    elif cmd == "/keys":
        res = supabase.table("fish_api_keys").select("api_key").execute()
        keys = [r["api_key"] for r in (res.data or [])]
        masked = [f"`{k[:6]}...{k[-4:]}`" if len(k) > 10 else "`***`" for k in keys]
        tg_api(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": f"🔑 Total Saved API Keys: **{len(keys)}**\n" + ("\n".join(masked) if masked else ""),
                "parse_mode": "Markdown",
            },
        )

    elif cmd in ["/adduser", "/allowuser", "/addusers"]:
        if len(parts) < 2:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "Usage: `/adduser <id1,id2>` ya `/adduser <id>`", "parse_mode": "Markdown"})
            return
        raw_ids = " ".join(parts[1:]).replace(",", " ").split()
        new_ids = [i.strip() for i in raw_ids if i.strip().isdigit()]
        if not new_ids:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "⚠️ Valid numeric Telegram User ID daalein."})
            return
        rows = [{"user_id": i, "added_by": user_id} for i in new_ids]
        supabase.table("allowed_users").upsert(rows, on_conflict="user_id").execute()
        allowed = _get_allowed_users()
        tg_api(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": f"✅ {len(new_ids)} user(s) add ho gaye.\nTotal allowed users: **{len(allowed)}**",
                "parse_mode": "Markdown",
            },
        )

    elif cmd in ["/removeuser", "/removeusers", "/deluser"]:
        if len(parts) < 2:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "Usage: `/removeuser <id1,id2>` ya `/removeuser <id>`", "parse_mode": "Markdown"})
            return
        raw_ids = " ".join(parts[1:]).replace(",", " ").split()
        target_ids = [i.strip() for i in raw_ids if i.strip().isdigit()]
        removed = 0
        for target in target_ids:
            if _is_owner(target):
                tg_api("sendMessage", {"chat_id": chat_id, "text": f"❌ Owner ID (`{target}`) ko remove nahi kiya ja sakta.", "parse_mode": "Markdown"})
                continue
            supabase.table("allowed_users").delete().eq("user_id", target).execute()
            removed += 1
        allowed = _get_allowed_users()
        tg_api(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": f"🗑️ {removed} user(s) remove kar diye gaye.\nTotal allowed users: **{len(allowed)}**",
                "parse_mode": "Markdown",
            },
        )

    elif cmd == "/users":
        owner_id = _get_owner_id()
        allowed = sorted(_get_allowed_users())
        lines = ["👥 **Allowed Users:**\n"]
        for u in allowed:
            tag = " 👑 (Owner)" if u == owner_id else ""
            lines.append(f"• `{u}`{tag}")
        tg_api("sendMessage", {"chat_id": chat_id, "text": "\n".join(lines), "parse_mode": "Markdown"})


def handle_document(chat_id: str, user_id: str, doc: dict):
    try:
        file_name = doc.get("file_name") or "script.txt"
        lower_name = file_name.lower()

        # Block obvious binary media files, allow .txt or extensionless text documents
        blocked_exts = (".mp3", ".mp4", ".wav", ".ogg", ".jpg", ".jpeg", ".png", ".pdf", ".zip", ".exe", ".apk")
        if lower_name.endswith(blocked_exts):
            tg_api("sendMessage", {"chat_id": chat_id, "text": f"⚠️ `{file_name}` text script nahi hai."})
            return

        if not lower_name.endswith(".txt"):
            file_name = f"{file_name}.txt"

        file_id = doc["file_id"]
        file_info = tg_api("getFile", {"file_id": file_id})
        if not file_info.get("ok"):
            tg_api("sendMessage", {"chat_id": chat_id, "text": f"❌ Telegram file download error: `{file_info}`"})
            return

        file_path = file_info["result"]["file_path"]
        dl_url = f"https://api.telegram.org/file/bot{TELEGRAM_BOT_TOKEN}/{file_path}"
        raw_bytes = requests.get(dl_url, timeout=30).content
        script_text = raw_bytes.decode("utf-8", errors="ignore").strip()

        if not script_text:
            tg_api("sendMessage", {"chat_id": chat_id, "text": f"⚠️ `{file_name}` khaali hai."})
            return

        PENDING_UPLOADS.setdefault(user_id, []).append(
            {"source_filename": file_name, "script_text": script_text}
        )
        count = len(PENDING_UPLOADS[user_id])
        kb = build_voice_keyboard(prefix="queue_all")

        if not kb["inline_keyboard"]:
            tg_api(
                "sendMessage",
                {
                    "chat_id": chat_id,
                    "text": f"📄 `{file_name}` staged, lekin abhi koi voice available nahi hai. Pehle `/addvoice <Label> <voice_id>` se voice add karein.",
                    "parse_mode": "Markdown",
                },
            )
            return

        tg_api(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": f"📄 `{file_name}` staged (**{count}** file(s) ready).\nSabhi ko ek saath queue karne ke liye voice chunein:",
                "parse_mode": "Markdown",
                "reply_markup": kb,
            },
        )
    except Exception as exc:
        tg_api("sendMessage", {"chat_id": chat_id, "text": f"❌ Document Error: `{exc}`", "parse_mode": "Markdown"})


def handle_callback(callback_query: dict):
    cb_id = callback_query["id"]
    user_id = str(callback_query["from"]["id"])
    chat_id = str(callback_query["message"]["chat"]["id"])
    data = callback_query.get("data", "")

    tg_api("answerCallbackQuery", {"callback_query_id": cb_id})

    if data.startswith("queue_all:"):
        raw = urllib.parse.unquote(data.split(":", 1)[1])
        voice_label, voice_id = raw.split("|", 1)
        staged = PENDING_UPLOADS.pop(user_id, [])
        if not staged:
            tg_api("sendMessage", {"chat_id": chat_id, "text": "⚠️ Koi pending file nahi bachi hai."})
            return

        total_chunks_all = 0
        for item in staged:
            out_name = make_output_filename(item["source_filename"], voice_label)
            _, n_chunks = enqueue_script_to_supabase(
                owner_uid=user_id,
                source_filename=item["source_filename"],
                output_filename=out_name,
                voice_label=voice_label,
                voice_id=voice_id,
                script_text=item["script_text"],
                notify_chat_id=chat_id,
            )
            total_chunks_all += n_chunks

        tg_api(
            "sendMessage",
            {
                "chat_id": chat_id,
                "text": (
                    f"⚡ **{len(staged)} Script(s) Queued!**\n"
                    f"• Voice: **{voice_label}**\n"
                    f"• Total Chunks: **{total_chunks_all}**\n"
                    "Workers ne parallel processing shuru kar di hai."
                ),
                "parse_mode": "Markdown",
            },
        )


def polling_loop():
    tg_api("deleteWebhook", {"drop_pending_updates": False})
    offset = 0
    while True:
        try:
            url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
            res = requests.get(url, params={"timeout": 25, "offset": offset}, timeout=35).json()
            for upd in res.get("result", []):
                offset = upd["update_id"] + 1
                if "message" in upd:
                    msg = upd["message"]
                    uid = str(msg["from"]["id"])
                    cid = str(msg["chat"]["id"])

                    if not _is_authorized(uid):
                        tg_api(
                            "sendMessage",
                            {
                                "chat_id": cid,
                                "text": f"🚫 Unauthorized user (`{uid}`). Access ke liye Owner se sampark karein.",
                                "parse_mode": "Markdown",
                            },
                        )
                        continue

                    if "document" in msg:
                        handle_document(cid, uid, msg["document"])
                    elif "text" in msg:
                        handle_text_command(cid, uid, msg["text"])
                elif "callback_query" in upd:
                    uid = str(upd["callback_query"]["from"]["id"])
                    if not _is_authorized(uid):
                        continue
                    handle_callback(upd["callback_query"])
        except Exception as exc:
            print(f"[bot_server] Polling error: {exc}", flush=True)
            time.sleep(2)


@asynccontextmanager
async def lifespan(app: FastAPI):
    threading.Thread(target=polling_loop, daemon=True).start()
    yield


app = FastAPI(lifespan=lifespan)


@app.get("/")
def health():
    return {"status": "master_bot_ok"}
