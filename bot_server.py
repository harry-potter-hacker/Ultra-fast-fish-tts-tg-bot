import os
import re
import threading
import time
import uuid
from typing import Dict, List, Optional, Set
from fastapi import FastAPI
import requests
from tts_engine import get_api_keys, mask_key, set_runtime_api_keys

app = FastAPI(title="Telegram TTS Master Bot")

VOICES = {
    "tiger": {"label": "Tiger", "id": os.getenv("TIGER_VOICE_ID", "1810198292874f7692000ddd3c27b9c5").strip()},
    "super_yoddha": {"label": "Super Yoddha", "id": os.getenv("SUPER_YODDHA_VOICE_ID", "cc206a530ca14a33a185af9e44332853").strip()},
    "tiger_2": {"label": "Tiger 2", "id": os.getenv("TIGER_2_VOICE_ID", "66103274ee4f4a03820dd86b1d536be1").strip()},
    "pankaj_jeena": {"label": "Pankaj Jeena", "id": os.getenv("PANKAJ_JEENA_VOICE_ID", "c84ee5f12da745588e25f37db58c4d14").strip()},
    "arpit": {"label": "Arpit", "id": os.getenv("ARPIT_VOICE_ID", "66103274ee4f4a03820dd86b1d536be1").strip()},
}

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
PENDING_UPLOADS: Dict[str, dict] = {}
PENDING_LOCK = threading.Lock()
PENDING_TTL_SECONDS = 1800

USER_VOICE_PREFS: Dict[str, str] = {}
PREFS_LOCK = threading.Lock()

_RUNTIME_ALLOWED_USERS: Set[str] = set()
_ALLOWED_USERS_LOCK = threading.Lock()
BOT_POLLER_STARTED = False
STARTED_LOCK = threading.Lock()


def _get_owner_id() -> str:
    return (os.getenv("OWNER_ID") or "").strip()


def _supabase_config() -> tuple[str, str]:
    url = (os.getenv("SUPABASE_URL") or "").strip().rstrip("/")
    key = (
        os.getenv("SUPABASE_SERVICE_ROLE_KEY")
        or os.getenv("SUPABASE_KEY")
        or os.getenv("SUPABASE_ANON_KEY")
        or ""
    ).strip()
    return url, key


def _supabase_headers(key: str, prefer: str = "resolution=merge-duplicates") -> dict:
    return {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
        "Prefer": prefer,
    }


def _get_global_chunk_workers() -> int:
    default_val = int(os.getenv("CHUNK_WORKERS", "6"))
    url, key = _supabase_config()
    if not url or not key:
        return default_val
    try:
        resp = requests.get(
            f"{url}/rest/v1/bot_settings",
            params={"select": "value", "key": "eq.chunk_workers"},
            headers=_supabase_headers(key),
            timeout=10,
        )
        if resp.status_code == 200 and resp.json():
            return max(1, min(15, int(resp.json()[0]["value"])))
    except Exception:
        pass
    return default_val


def _set_global_chunk_workers(val: int) -> int:
    clamped = max(1, min(15, int(val)))
    url, key = _supabase_config()
    if url and key:
        try:
            requests.post(
                f"{url}/rest/v1/bot_settings",
                params={"on_conflict": "key"},
                headers=_supabase_headers(key),
                json=[{"key": "chunk_workers", "value": str(clamped)}],
                timeout=10,
            )
        except Exception:
            pass
    return clamped


def _enqueue_job_supabase(owner_uid: str, text: str, filename: str, voice_key: str, notify_chat_id: str) -> dict:
    url, key = _supabase_config()
    if not url or not key:
        raise RuntimeError("SUPABASE_URL or KEY missing!")

    cleaned_text = (text or "").strip()
    if not cleaned_text:
        raise ValueError("Script text is empty.")

    voice_cfg = VOICES.get(voice_key)
    if not voice_cfg or not voice_cfg["id"]:
        raise ValueError("Invalid voice selected.")

    raw_name = os.path.basename((filename or "episode.txt").strip())
    base_name = os.path.splitext(raw_name)[0] or "episode"
    output_filename = f"{base_name}_{voice_key}.mp3"

    payload = {
        "owner_uid": owner_uid,
        "source_filename": raw_name,
        "output_filename": output_filename,
        "voice_label": voice_cfg["label"],
        "voice_id": voice_cfg["id"],
        "script_text": cleaned_text,
        "notify_chat_id": notify_chat_id,
        "status": "pending",
    }

    resp = requests.post(
        f"{url}/rest/v1/tts_jobs",
        headers=_supabase_headers(key, prefer="return=representation"),
        json=payload,
        timeout=20,
    )
    if resp.status_code not in (200, 201):
        raise RuntimeError(f"Supabase insert failed: {resp.text[:200]}")

    row = resp.json()[0]
    return {
        "order": row["order_num"],
        "source_filename": raw_name,
        "filename": output_filename,
        "characters": len(cleaned_text),
    }


def _get_queue_stats() -> dict:
    url, key = _supabase_config()
    if not url or not key:
        return {"pending": 0, "processing": 0}
    try:
        p_resp = requests.get(f"{url}/rest/v1/tts_jobs", params={"select": "id", "status": "eq.pending"}, headers=_supabase_headers(key), timeout=10)
        pr_resp = requests.get(f"{url}/rest/v1/tts_jobs", params={"select": "id", "status": "eq.processing"}, headers=_supabase_headers(key), timeout=10)
        return {
            "pending": len(p_resp.json()) if p_resp.status_code == 200 else 0,
            "processing": len(pr_resp.json()) if pr_resp.status_code == 200 else 0,
        }
    except Exception:
        return {"pending": 0, "processing": 0}


def _fetch_supabase_users() -> Optional[Set[str]]:
    url, key = _supabase_config()
    if not url or not key:
        return None
    try:
        resp = requests.get(f"{url}/rest/v1/allowed_users", params={"select": "user_id"}, headers=_supabase_headers(key), timeout=15)
        if resp.status_code == 200:
            return {str(r.get("user_id", "")).strip() for r in resp.json() if r.get("user_id")}
    except Exception:
        pass
    return None


def _upsert_supabase_users(user_ids: List[str], added_by: str) -> bool:
    url, key = _supabase_config()
    if not url or not key or not user_ids:
        return False
    payload = [{"user_id": uid, "added_by": added_by} for uid in user_ids]
    try:
        resp = requests.post(f"{url}/rest/v1/allowed_users", params={"on_conflict": "user_id"}, headers=_supabase_headers(key), json=payload, timeout=15)
        return resp.status_code in (200, 201, 204)
    except Exception:
        return False


def _delete_supabase_user(user_id: str) -> bool:
    url, key = _supabase_config()
    if not url or not key or not user_id:
        return False
    try:
        resp = requests.delete(f"{url}/rest/v1/allowed_users", params={"user_id": f"eq.{user_id}"}, headers=_supabase_headers(key), timeout=15)
        return resp.status_code in (200, 204)
    except Exception:
        return False


def _env_allowed_user_ids() -> Set[str]:
    allowed: Set[str] = set()
    for env_name in ("ALLOWED_USER_IDS", "OWNER_ID"):
        for part in re.split(r"[,\n;]+", os.getenv(env_name, "")):
            if part.strip():
                allowed.add(part.strip())
    return allowed


def _parse_user_ids(raw_text: str) -> List[str]:
    ids: List[str] = []
    for part in re.split(r"[,\s;]+", (raw_text or "").strip()):
        uid = part.strip()
        if uid and uid.isdigit() and uid not in ids:
            ids.append(uid)
    return ids


def _get_allowed_user_ids() -> Set[str]:
    users = _env_allowed_user_ids()
    sb_users = _fetch_supabase_users()
    with _ALLOWED_USERS_LOCK:
        if sb_users is not None:
            _RUNTIME_ALLOWED_USERS.clear()
            _RUNTIME_ALLOWED_USERS.update(sb_users)
        users.update(_RUNTIME_ALLOWED_USERS)
    if _get_owner_id():
        users.add(_get_owner_id())
    return users


def _is_user_allowed(uid: Optional[str]) -> bool:
    clean_uid = (uid or "").strip()
    return bool(clean_uid and clean_uid in _get_allowed_user_ids())


def _is_owner(uid: Optional[str]) -> bool:
    owner_id = _get_owner_id()
    return bool(owner_id and (uid or "").strip() == owner_id)


def _get_user_voice(uid: str) -> str:
    with PREFS_LOCK:
        v = USER_VOICE_PREFS.get(uid, "tiger")
    return v if v in VOICES else "tiger"


def _set_user_voice(uid: str, voice_key: str) -> str:
    clean = (voice_key or "").strip().lower()
    if clean not in VOICES:
        raise ValueError("Choose: tiger, super_yoddha, tiger_2, pankaj_jeena, arpit")
    with PREFS_LOCK:
        USER_VOICE_PREFS[uid] = clean
    return clean


def _send_telegram_message(chat_id: str, text: str):
    if BOT_TOKEN and chat_id:
        try:
            requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json={"chat_id": chat_id, "text": text[:4000]}, timeout=20)
        except Exception:
            pass


def _send_voice_choice_prompt(chat_id: str, token: str, filename: str, char_count: int):
    if not BOT_TOKEN or not chat_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={
                "chat_id": chat_id,
                "text": f"File: {filename} ({char_count} chars)\nIs episode ke liye kaun si voice chahiye?",
                "reply_markup": {
                    "inline_keyboard": [
                        [
                            {"text": "Tiger", "callback_data": f"pickvoice|{token}|tiger"},
                            {"text": "Super Yoddha", "callback_data": f"pickvoice|{token}|super_yoddha"},
                        ],
                        [
                            {"text": "Tiger 2", "callback_data": f"pickvoice|{token}|tiger_2"},
                            {"text": "Pankaj Jeena", "callback_data": f"pickvoice|{token}|pankaj_jeena"},
                        ],
                        [{"text": "Arpit", "callback_data": f"pickvoice|{token}|arpit"}],
                        [{"text": "Queue All Pending (Current Voice)", "callback_data": f"queueall|{token}"}],
                    ]
                },
            },
            timeout=20,
        )
    except Exception:
        pass


def _answer_callback(cb_id: str, text: str):
    if BOT_TOKEN and cb_id:
        try:
            requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery", json={"callback_query_id": cb_id, "text": text[:200]}, timeout=15)
        except Exception:
            pass


def _edit_message_text(chat_id: str, message_id: int, text: str):
    if BOT_TOKEN and chat_id and message_id:
        try:
            requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText", json={"chat_id": chat_id, "message_id": message_id, "text": text[:4000]}, timeout=20)
        except Exception:
            pass


def _handle_telegram_update(update: dict):
    now = time.time()
    with PENDING_LOCK:
        expired = [k for k, v in PENDING_UPLOADS.items() if now - v["created_at"] > PENDING_TTL_SECONDS]
        for k in expired:
            del PENDING_UPLOADS[k]

    callback = update.get("callback_query")
    if callback:
        cb_id = str(callback.get("id", ""))
        uid = str(callback.get("from", {}).get("id", ""))
        cb_msg = callback.get("message") or {}
        chat_id = str(cb_msg.get("chat", {}).get("id", ""))
        message_id = cb_msg.get("message_id")
        data = (callback.get("data") or "").strip()

        if not _is_user_allowed(uid):
            _answer_callback(cb_id, "Unauthorized user.")
            return

        parts = data.split("|")
        if len(parts) == 3 and parts[0] == "pickvoice":
            _, token, chosen_voice = parts
            with PENDING_LOCK:
                pending = PENDING_UPLOADS.pop(token, None)
            if not pending:
                _answer_callback(cb_id, "Prompt expire ya pehle hi queue ho chuka hai.")
                return
            try:
                _set_user_voice(uid, chosen_voice)
                job = _enqueue_job_supabase(uid, pending["text"], pending["filename"], chosen_voice, chat_id)
                _answer_callback(cb_id, f"Sent to Workers ({VOICES[chosen_voice]['label']})")
                _edit_message_text(chat_id, message_id, f"Dispatched #{job['order']}: {job['source_filename']}\nVoice: {VOICES[chosen_voice]['label']} | Chars: {job['characters']}")
            except Exception as exc:
                _answer_callback(cb_id, "Queue error")
                _edit_message_text(chat_id, message_id, f"Queue error: {exc}")
            return

        if len(parts) == 2 and parts[0] == "queueall":
            _, token = parts
            chosen_voice = _get_user_voice(uid)
            queued_jobs = []
            with PENDING_LOCK:
                if token not in PENDING_UPLOADS:
                    _answer_callback(cb_id, "Prompt expire ya pehle hi queue ho chuka hai.")
                    return
                user_tokens = [k for k, v in PENDING_UPLOADS.items() if v.get("owner_uid") == uid]
                for t in user_tokens:
                    item = PENDING_UPLOADS.pop(t)
                    try:
                        job = _enqueue_job_supabase(uid, item["text"], item["filename"], chosen_voice, chat_id)
                        queued_jobs.append(job)
                    except Exception:
                        pass

            if queued_jobs:
                _answer_callback(cb_id, f"{len(queued_jobs)} files dispatched to Render workers!")
                lines = [f"- #{j['order']}: {j['source_filename']}" for j in queued_jobs[:15]]
                _edit_message_text(chat_id, message_id, f"Dispatched {len(queued_jobs)} file(s) to Workers ({VOICES[chosen_voice]['label']}):\n" + "\n".join(lines))
            return

    msg = update.get("message") or update.get("edited_message")
    if not msg:
        return

    chat_id = str(msg.get("chat", {}).get("id", ""))
    uid = str(msg.get("from", {}).get("id", ""))
    if not _is_user_allowed(uid):
        _send_telegram_message(chat_id, "Unauthorized: Your User ID is not allowed.")
        return

    text = (msg.get("text") or "").strip()
    doc = msg.get("document")

    if text.startswith("/start") or text.startswith("/status"):
        stats = _get_queue_stats()
        threads_now = _get_global_chunk_workers()
        _send_telegram_message(
            chat_id,
            f"Master Bot Ready (Distributed Mode)!\n"
            f"Default Voice: {_get_user_voice(uid)} | Chunk Threads/VPS: {threads_now} | Keys: {len(get_api_keys())}\n"
            f"Queue Pending: {stats['pending']} | Active Workers Processing: {stats['processing']}\n\n"
            "Commands:\n/voice <name>\n/status\n/workers <1-15>\n/allowuser <ids>\n/removeuser <id>\n/users\n/addkeys <k1,k2>\n/replacekeys <k1,k2>\n/keys",
        )
        return

    if text.startswith("/voice"):
        parts = text.split(maxsplit=1)
        if len(parts) < 2:
            _send_telegram_message(chat_id, f"Current voice: {_get_user_voice(uid)}")
            return
        try:
            chosen = _set_user_voice(uid, parts[1])
            _send_telegram_message(chat_id, f"Voice set to: {chosen}")
        except ValueError as exc:
            _send_telegram_message(chat_id, str(exc))
        return

    if text.startswith("/workers"):
        if not _is_owner(uid):
            _send_telegram_message(chat_id, "Only Owner ID can change worker threads.")
            return
        parts = text.split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip().isdigit():
            _send_telegram_message(chat_id, f"Current threads per VPS: {_get_global_chunk_workers()}\nUsage: /workers <1-15>")
            return
        updated = _set_global_chunk_workers(int(parts[1].strip()))
        _send_telegram_message(chat_id, f"All Render workers updated to {updated} parallel chunks each!")
        return

    if text.startswith("/allowuser"):
        if not _is_owner(uid):
            return
        _, _, raw_ids = text.partition(" ")
        new_ids = _parse_user_ids(raw_ids)
        if new_ids:
            _upsert_supabase_users(new_ids, added_by=uid)
            with _ALLOWED_USERS_LOCK:
                _RUNTIME_ALLOWED_USERS.update(new_ids)
            _send_telegram_message(chat_id, f"Allowed {len(new_ids)} user(s). Total: {len(_get_allowed_user_ids())}")
        return

    if text.startswith("/removeuser"):
        if not _is_owner(uid):
            return
        parts = text.split(maxsplit=1)
        if len(parts) >= 2 and parts[1].strip().isdigit():
            target_uid = parts[1].strip()
            if target_uid != _get_owner_id():
                _delete_supabase_user(target_uid)
                with _ALLOWED_USERS_LOCK:
                    _RUNTIME_ALLOWED_USERS.discard(target_uid)
                _send_telegram_message(chat_id, f"Removed {target_uid}.")
        return

    if text.startswith("/users"):
        if not _is_owner(uid):
            return
        users_list = sorted(_get_allowed_user_ids())
        _send_telegram_message(chat_id, f"Allowed Users ({len(users_list)}):\n" + "\n".join(f"- {u}" for u in users_list))
        return

    if text.startswith("/addkeys") or text.startswith("/replacekeys"):
        if not _is_owner(uid):
            return
        cmd, _, raw_keys = text.partition(" ")
        if raw_keys.strip():
            mode = "replace" if cmd.startswith("/replacekeys") else "add"
            keys_now = set_runtime_api_keys(raw_keys, mode=mode, added_by=uid)
            _send_telegram_message(chat_id, f"Keys {mode}d. Active keys: {len(keys_now)}")
        return

    if text.startswith("/keys"):
        if not _is_owner(uid):
            return
        keys_now = get_api_keys()
        _send_telegram_message(chat_id, f"Total active keys: {len(keys_now)}\n" + ", ".join(mask_key(k) for k in keys_now[:15]))
        return

    if doc:
        file_name = doc.get("file_name") or "episode.txt"
        if not file_name.lower().endswith(".txt"):
            _send_telegram_message(chat_id, "Please send a .txt file.")
            return
        try:
            file_id = doc["file_id"]
            info_resp = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getFile", params={"file_id": file_id}, timeout=20).json()
            file_path = info_resp["result"]["file_path"]
            content_resp = requests.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{file_path}", timeout=30)
            script_text = content_resp.content.decode("utf-8", errors="replace").strip()
            if not script_text:
                _send_telegram_message(chat_id, f"{file_name} is empty.")
                return

            token = uuid.uuid4().hex[:12]
            with PENDING_LOCK:
                PENDING_UPLOADS[token] = {
                    "owner_uid": uid,
                    "filename": file_name,
                    "text": script_text,
                    "created_at": time.time(),
                }
            _send_voice_choice_prompt(chat_id, token, file_name, len(script_text))
        except Exception as exc:
            _send_telegram_message(chat_id, f"File error: {exc}")


def _telegram_poller_loop():
    if not BOT_TOKEN:
        return
    requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/deleteWebhook", params={"drop_pending_updates": False}, timeout=15)
    offset = 0
    while True:
        try:
            resp = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates", params={"offset": offset, "timeout": 25}, timeout=35)
            if resp.status_code == 200 and resp.json().get("ok"):
                for upd in resp.json().get("result", []):
                    offset = upd["update_id"] + 1
                    _handle_telegram_update(upd)
            else:
                time.sleep(3)
        except Exception:
            time.sleep(3)


@app.on_event("startup")
def on_startup():
    global BOT_POLLER_STARTED
    with STARTED_LOCK:
        if BOT_TOKEN and not BOT_POLLER_STARTED:
            threading.Thread(target=_telegram_poller_loop, daemon=True).start()
            BOT_POLLER_STARTED = True


@app.get("/")
def health():
    stats = _get_queue_stats()
    return {
        "status": "master_ok",
        "queue": stats,
        "chunk_workers": _get_global_chunk_workers(),
        "active_keys": len(get_api_keys()),
    }
