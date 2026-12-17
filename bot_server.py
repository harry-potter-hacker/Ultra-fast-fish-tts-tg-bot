import os
import re
import threading
import time
import uuid
from typing import Dict, List, Optional, Set
from fastapi import FastAPI, Header, HTTPException
import requests
from tts_engine import mask_key, split_text_into_chunks

app = FastAPI(title="Telegram TTS Multi-Queue Master Bot")

VOICES = {
    "tiger": {"label": "Tiger", "id": os.getenv("TIGER_VOICE_ID", "1810198292874f7692000ddd3c27b9c5").strip()},
    "super_yoddha": {"label": "Super Yoddha", "id": os.getenv("SUPER_YODDHA_VOICE_ID", "cc206a530ca14a33a185af9e44332853").strip()},
    "tiger_2": {"label": "Tiger 2", "id": os.getenv("TIGER_2_VOICE_ID", "66103274ee4f4a03820dd86b1d536be1").strip()},
    "pankaj_jeena": {"label": "Pankaj Jeena", "id": os.getenv("PANKAJ_JEENA_VOICE_ID", "c84ee5f12da745588e25f37db58c4d14").strip()},
    "arpit": {"label": "Arpit", "id": os.getenv("ARPIT_VOICE_ID", "66103274ee4f4a03820dd86b1d536be1").strip()},
}

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()
CONFIG_SECRET = (os.getenv("CONFIG_SECRET") or "").strip()
QUEUE_SECRET = (os.getenv("QUEUE_SECRET") or "").strip()

MIN_WORKERS = 1
MAX_WORKERS = 15
DEFAULT_WORKERS = int(os.getenv("DEFAULT_MAX_WORKERS", "4"))

STATE_LOCK = threading.Lock()
CURRENT_MAX_WORKERS = max(MIN_WORKERS, min(MAX_WORKERS, DEFAULT_WORKERS))
RUNTIME_API_KEYS: List[str] = []
RUNTIME_ALLOWED_USERS: Set[str] = set()

# Dynamic Queue VPS Registry (auto-populated via /register_queue heartbeat)
REGISTERED_QUEUES: Dict[str, dict] = {}
QUEUE_REGISTRY_LOCK = threading.Lock()
QUEUE_TTL_SECONDS = 90

USER_VOICE_PREFS: Dict[str, str] = {}
PREFS_LOCK = threading.Lock()

PENDING_UPLOADS: Dict[str, dict] = {}
PENDING_LOCK = threading.Lock()
PENDING_TTL_SECONDS = 1800

STARTED_LOCK = threading.Lock()
BOT_POLLER_STARTED = False


def _get_owner_id() -> str:
    return (os.getenv("OWNER_ID") or "").strip()


def _q_headers() -> dict:
    return {"X-Queue-Secret": QUEUE_SECRET, "Content-Type": "application/json"}


def _get_live_queue_urls() -> List[str]:
    now = time.time()
    with QUEUE_REGISTRY_LOCK:
        expired = [u for u, info in REGISTERED_QUEUES.items() if (now - info["last_seen"]) > QUEUE_TTL_SECONDS]
        for u in expired:
            del REGISTERED_QUEUES[u]
        return list(REGISTERED_QUEUES.keys())


def _active_primary_queue() -> str:
    live = _get_live_queue_urls()
    if not live:
        raise RuntimeError("No Queue VPS registered yet. Wait ~30s for Queue VPS heartbeat.")
    for q_url in live:
        try:
            resp = requests.get(f"{q_url}/", timeout=3)
            if resp.status_code == 200:
                return q_url
        except Exception:
            continue
    return live[0]


def _sync_settings_to_all_queues():
    with STATE_LOCK:
        payload = {
            "api_keys": list(RUNTIME_API_KEYS),
            "allowed_users": sorted(RUNTIME_ALLOWED_USERS),
            "chunk_workers": CURRENT_MAX_WORKERS,
        }
    for q_url in _get_live_queue_urls():
        try:
            requests.post(f"{q_url}/settings", headers=_q_headers(), json=payload, timeout=8)
        except Exception as exc:
            print(f"[Master] Failed syncing settings to {q_url}: {exc}", flush=True)


def _pull_settings_from_queues():
    global CURRENT_MAX_WORKERS
    for q_url in _get_live_queue_urls():
        try:
            resp = requests.get(f"{q_url}/settings", headers=_q_headers(), timeout=8)
            if resp.status_code == 200:
                data = resp.json()
                with STATE_LOCK:
                    if data.get("api_keys") and not RUNTIME_API_KEYS:
                        RUNTIME_API_KEYS.extend(data["api_keys"])
                    if data.get("allowed_users"):
                        RUNTIME_ALLOWED_USERS.update(data["allowed_users"])
                    if data.get("chunk_workers"):
                        CURRENT_MAX_WORKERS = max(MIN_WORKERS, min(MAX_WORKERS, int(data["chunk_workers"])))
                if RUNTIME_API_KEYS:
                    break
        except Exception:
            pass


def _env_allowed_user_ids() -> Set[str]:
    allowed: Set[str] = set()
    for env_name in ("ALLOWED_USER_IDS", "OWNER_ID"):
        raw = os.getenv(env_name, "")
        for part in re.split(r"[,\n;]+", raw):
            uid = part.strip()
            if uid:
                allowed.add(uid)
    return allowed


def _parse_user_ids(raw_text: str) -> List[str]:
    ids: List[str] = []
    for part in re.split(r"[,\s;]+", (raw_text or "").strip()):
        uid = part.strip()
        if uid and uid.isdigit() and uid not in ids:
            ids.append(uid)
    return ids


def _parse_keys_raw(raw_text: str) -> List[str]:
    parsed: List[str] = []
    for part in re.split(r"[,\n;]+", (raw_text or "").strip()):
        cleaned = part.strip()
        if cleaned and cleaned not in parsed:
            parsed.append(cleaned)
    return parsed


def _get_allowed_user_ids() -> Set[str]:
    owner_id = _get_owner_id()
    users = _env_allowed_user_ids()
    with STATE_LOCK:
        users.update(RUNTIME_ALLOWED_USERS)
    if owner_id:
        users.add(owner_id)
    return users


def _is_user_allowed(uid: Optional[str]) -> bool:
    clean_uid = (uid or "").strip()
    return bool(clean_uid and clean_uid in _get_allowed_user_ids())


def _is_owner(uid: Optional[str]) -> bool:
    owner_id = _get_owner_id()
    clean_uid = (uid or "").strip()
    return bool(owner_id and clean_uid and clean_uid == owner_id)


def _get_aggregated_stats() -> dict:
    totals = {"active_vps": 0, "active_jobs": 0, "pending_chunks": 0, "healthy_queues": 0}
    for q_url in _get_live_queue_urls():
        try:
            resp = requests.get(f"{q_url}/", timeout=6)
            if resp.status_code == 200:
                data = resp.json()
                totals["healthy_queues"] += 1
                totals["active_vps"] += int(data.get("active_vps", 0))
                totals["active_jobs"] += int(data.get("active_jobs", 0))
                totals["pending_chunks"] += int(data.get("pending_chunks", 0))
        except Exception:
            pass
    return totals


def _clear_all_queues():
    for q_url in _get_live_queue_urls():
        try:
            requests.post(f"{q_url}/clear", headers=_q_headers(), timeout=10)
        except Exception:
            pass


def _get_user_voice(uid: str) -> str:
    with PREFS_LOCK:
        voice_key = USER_VOICE_PREFS.get(uid, "tiger")
    return voice_key if voice_key in VOICES else "tiger"


def _set_user_voice(uid: str, voice_key: str) -> str:
    clean = (voice_key or "").strip().lower()
    if clean not in VOICES:
        raise ValueError("Choose 'tiger', 'super_yoddha', 'tiger_2', 'pankaj_jeena', or 'arpit'.")
    with PREFS_LOCK:
        USER_VOICE_PREFS[uid] = clean
    return clean


def _cleanup_pending_uploads():
    now = time.time()
    with PENDING_LOCK:
        expired = [t for t, item in PENDING_UPLOADS.items() if now - item.get("created_at", now) > PENDING_TTL_SECONDS]
        for t in expired:
            del PENDING_UPLOADS[t]


def _send_telegram_message(chat_id: str, text: str):
    if not BOT_TOKEN or not chat_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": chat_id, "text": text[:4000]},
            timeout=15,
        )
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
            timeout=15,
        )
    except Exception:
        pass


def _answer_callback(callback_query_id: str, text: str):
    if not BOT_TOKEN or not callback_query_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": callback_query_id, "text": text[:200]},
            timeout=10,
        )
    except Exception:
        pass


def _edit_message_text(chat_id: str, message_id: int, text: str):
    if not BOT_TOKEN or not chat_id or not message_id:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
            json={"chat_id": chat_id, "message_id": message_id, "text": text[:4000]},
            timeout=15,
        )
    except Exception:
        pass


def _enqueue_to_queue_vps(text: str, filename: str, voice_key: str, notify_chat_id: str) -> dict:
    cleaned_text = (text or "").strip()
    if not cleaned_text:
        raise ValueError("Script text is empty.")

    voice_cfg = VOICES.get(voice_key)
    if not voice_cfg or not voice_cfg["id"]:
        raise ValueError("Invalid voice selected.")

    chunks = split_text_into_chunks(cleaned_text)
    if not chunks:
        raise ValueError("No speakable text found.")

    raw_name = os.path.basename((filename or "episode.txt").strip())
    if not raw_name.lower().endswith(".txt"):
        raw_name = f"{raw_name}.txt"
    base_name = os.path.splitext(raw_name)[0] or "episode"
    output_filename = f"{base_name}_{voice_key}.mp3"

    order_num = int(time.time() * 1000) % 10000000
    live = _get_live_queue_urls()
    target_q = _active_primary_queue()
    q_idx = (live.index(target_q) + 1) if target_q in live else 1

    resp = requests.post(
        f"{target_q}/enqueue",
        headers=_q_headers(),
        json={
            "order_num": order_num,
            "source_filename": raw_name,
            "output_filename": output_filename,
            "voice_label": voice_cfg["label"],
            "voice_id": voice_cfg["id"],
            "script_text": cleaned_text,
            "notify_chat_id": str(notify_chat_id),
            "bot_token": BOT_TOKEN,
            "channel_id": CHANNEL_ID,
            "chunks": chunks,
        },
        timeout=20,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"Queue-{q_idx} error ({resp.status_code}): {resp.text[:150]}")

    return {
        "order": order_num,
        "queue_label": f"Queue-{q_idx}",
        "source_filename": raw_name,
        "chunks": len(chunks),
    }


def _handle_telegram_update(update: dict):
    global CURRENT_MAX_WORKERS
    _cleanup_pending_uploads()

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
            if pending.get("owner_uid") != uid:
                with PENDING_LOCK:
                    PENDING_UPLOADS[token] = pending
                _answer_callback(cb_id, "Sirf file bhejne wala user voice choose kar sakta hai.")
                return
            try:
                _set_user_voice(uid, chosen_voice)
                job = _enqueue_to_queue_vps(pending["text"], pending["filename"], chosen_voice, chat_id)
                _answer_callback(cb_id, f"Routed to {job['queue_label']}")
                _edit_message_text(
                    chat_id,
                    message_id,
                    f"Queued #{job['order']} ({job['queue_label']}): {job['source_filename']}\n"
                    f"Voice: {VOICES[chosen_voice]['label']} | Chunks: {job['chunks']}",
                )
            except Exception as exc:
                _answer_callback(cb_id, "Queue error")
                _edit_message_text(chat_id, message_id, f"Queue error: {exc}")
            return

        if len(parts) == 2 and parts[0] == "queueall":
            _, token = parts
            chosen_voice = _get_user_voice(uid)
            with PENDING_LOCK:
                if token not in PENDING_UPLOADS or PENDING_UPLOADS[token].get("owner_uid") != uid:
                    _answer_callback(cb_id, "Prompt invalid ya expire ho chuka hai.")
                    return
                user_tokens = [k for k, v in PENDING_UPLOADS.items() if v.get("owner_uid") == uid]
                items = [PENDING_UPLOADS.pop(t) for t in user_tokens]

            _answer_callback(cb_id, f"Routing {len(items)} files...")
            queued_jobs = []
            for item in items:
                try:
                    queued_jobs.append(_enqueue_to_queue_vps(item["text"], item["filename"], chosen_voice, chat_id))
                except Exception:
                    pass

            summary_lines = [
                f"- #{j['order']} [{j['queue_label']}]: {j['source_filename']} ({j['chunks']} chunks)"
                for j in queued_jobs[:12]
            ]
            if len(queued_jobs) > 12:
                summary_lines.append(f"...aur {len(queued_jobs) - 12} files")
            _edit_message_text(
                chat_id,
                message_id,
                f"Queued {len(queued_jobs)} file(s) with {VOICES[chosen_voice]['label']}:\n" + "\n".join(summary_lines),
            )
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
        st = _get_aggregated_stats()
        live_count = len(_get_live_queue_urls())
        with STATE_LOCK:
            keys_cnt = len(RUNTIME_API_KEYS)
            workers_per_vps = CURRENT_MAX_WORKERS
        header = (
            f"Bot Ready (Self-Registered VPS RAM Queue Cluster)!\n"
            f"Queue VPS Online: {st['healthy_queues']}/{live_count} | Active Worker VPS: {st['active_vps']}\n"
            f"Per-VPS Threads: {workers_per_vps} | Active Jobs: {st['active_jobs']} | Pending Chunks: {st['pending_chunks']}\n"
            f"Active API Keys: {keys_cnt} | Default Voice: {_get_user_voice(uid)}\n\n"
            "Commands: /voice <name> | /status"
        )
        if _is_owner(uid):
            header += "\nOwner: /allowuser | /removeuser | /users | /workers <1-15> | /addkeys | /replacekeys | /keys | /clearqueue"
        _send_telegram_message(chat_id, header)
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

    if text.startswith("/allowuser") and _is_owner(uid):
        _, _, raw_ids = text.partition(" ")
        new_ids = _parse_user_ids(raw_ids)
        if not new_ids:
            _send_telegram_message(chat_id, "Usage: /allowuser 123456789")
            return
        with STATE_LOCK:
            RUNTIME_ALLOWED_USERS.update(new_ids)
        _sync_settings_to_all_queues()
        _send_telegram_message(chat_id, f"Allowed {len(new_ids)} user(s). Total: {len(_get_allowed_user_ids())}")
        return

    if text.startswith("/removeuser") and _is_owner(uid):
        parts = text.split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip().isdigit():
            _send_telegram_message(chat_id, "Usage: /removeuser 123456789")
            return
        target_uid = parts[1].strip()
        if target_uid == _get_owner_id():
            _send_telegram_message(chat_id, "Cannot remove Owner ID.")
            return
        with STATE_LOCK:
            RUNTIME_ALLOWED_USERS.discard(target_uid)
        _sync_settings_to_all_queues()
        _send_telegram_message(chat_id, f"Removed {target_uid}. Total allowed: {len(_get_allowed_user_ids())}")
        return

    if text.startswith("/users") and _is_owner(uid):
        users_list = sorted(_get_allowed_user_ids())
        _send_telegram_message(chat_id, f"Allowed Users ({len(users_list)}):\n" + "\n".join(f"- {u}" for u in users_list))
        return

    if text.startswith("/workers") and _is_owner(uid):
        parts = text.split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip().isdigit():
            st = _get_aggregated_stats()
            with STATE_LOCK:
                w_val = CURRENT_MAX_WORKERS
            _send_telegram_message(
                chat_id,
                f"Active Worker VPS: {st['active_vps']} | Per-VPS Threads: {w_val} | Pending Chunks: {st['pending_chunks']}",
            )
            return
        clamped = max(MIN_WORKERS, min(MAX_WORKERS, int(parts[1].strip())))
        with STATE_LOCK:
            CURRENT_MAX_WORKERS = clamped
        _sync_settings_to_all_queues()
        _send_telegram_message(chat_id, f"Per-VPS thread concurrency updated to {clamped} across all queues.")
        return

    if (text.startswith("/addkeys") or text.startswith("/replacekeys")) and _is_owner(uid):
        cmd, _, raw_keys = text.partition(" ")
        incoming = _parse_keys_raw(raw_keys)
        if not incoming:
            _send_telegram_message(chat_id, "Provide API keys after command.")
            return
        with STATE_LOCK:
            if cmd.startswith("/replacekeys"):
                RUNTIME_API_KEYS.clear()
            for k in incoming:
                if k not in RUNTIME_API_KEYS:
                    RUNTIME_API_KEYS.append(k)
            total_k = len(RUNTIME_API_KEYS)
        _sync_settings_to_all_queues()
        live_count = len(_get_live_queue_urls())
        _send_telegram_message(chat_id, f"Keys updated & synced to {live_count} Queue VPS(s). Total active keys: {total_k}")
        return

    if text.startswith("/keys") and _is_owner(uid):
        with STATE_LOCK:
            keys_copy = list(RUNTIME_API_KEYS)
        _send_telegram_message(
            chat_id,
            f"Total active keys: {len(keys_copy)}\n" + (", ".join(mask_key(k) for k in keys_copy[:20]) or "None"),
        )
        return

    if text.startswith("/clearqueue") and _is_owner(uid):
        _clear_all_queues()
        with PENDING_LOCK:
            PENDING_UPLOADS.clear()
        _send_telegram_message(chat_id, "All Queue VPS memory cleared.")
        return

    if doc:
        file_name = doc.get("file_name") or "episode.txt"
        if not file_name.lower().endswith(".txt"):
            file_name = f"{file_name}.txt"
        try:
            info_resp = requests.get(
                f"https://api.telegram.org/bot{BOT_TOKEN}/getFile",
                params={"file_id": doc["file_id"]},
                timeout=15,
            ).json()
            file_path = info_resp["result"]["file_path"]
            content_resp = requests.get(f"https://api.telegram.org/file/bot{BOT_TOKEN}/{file_path}", timeout=25)
            script_text = content_resp.content.decode("utf-8", errors="replace").strip()
            if not script_text:
                _send_telegram_message(chat_id, f"{file_name} is empty.")
                return
            token = uuid.uuid4().hex[:12]
            with PENDING_LOCK:
                PENDING_UPLOADS[token] = {"owner_uid": uid, "filename": file_name, "text": script_text, "created_at": time.time()}
            _send_voice_choice_prompt(chat_id, token, file_name, len(script_text))
        except Exception as exc:
            _send_telegram_message(chat_id, f"Error for {file_name}: {exc}")


def _telegram_poller_loop():
    if not BOT_TOKEN:
        return
    try:
        requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/deleteWebhook", params={"drop_pending_updates": False}, timeout=10)
    except Exception:
        pass
    offset = 0
    while True:
        try:
            resp = requests.get(
                f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates",
                params={"offset": offset, "timeout": 25},
                timeout=35,
            )
            if resp.status_code == 200 and resp.json().get("ok"):
                for upd in resp.json().get("result", []):
                    offset = upd["update_id"] + 1
                    threading.Thread(target=_handle_telegram_update, args=(upd,), daemon=True).start()
            else:
                time.sleep(2)
        except Exception:
            time.sleep(2)


def _ensure_background_services():
    global BOT_POLLER_STARTED
    with STARTED_LOCK:
        if BOT_TOKEN and not BOT_POLLER_STARTED:
            _pull_settings_from_queues()
            threading.Thread(target=_telegram_poller_loop, daemon=True).start()
            BOT_POLLER_STARTED = True


@app.on_event("startup")
def on_startup():
    _ensure_background_services()


@app.get("/")
def health():
    _ensure_background_services()
    st = _get_aggregated_stats()
    live_count = len(_get_live_queue_urls())
    return {
        "status": "ok",
        "mode": "self_registered_queue_master",
        "queues_online": f"{st['healthy_queues']}/{live_count}",
        "active_workers": st["active_vps"],
    }


@app.post("/register_queue")
def register_queue(payload: dict, x_config_secret: str = Header(default="")):
    if not CONFIG_SECRET or x_config_secret != CONFIG_SECRET:
        raise HTTPException(status_code=401, detail="Unauthorized")
    q_url = (payload.get("queue_url") or "").strip().rstrip("/")
    if not q_url:
        raise HTTPException(status_code=400, detail="queue_url required")

    with QUEUE_REGISTRY_LOCK:
        is_new = q_url not in REGISTERED_QUEUES
        REGISTERED_QUEUES[q_url] = {"last_seen": time.time()}

    if is_new:
        threading.Thread(target=_sync_settings_to_all_queues, daemon=True).start()

    return {"ok": True, "registered_queues": len(REGISTERED_QUEUES)}


@app.get("/config")
def get_worker_config(x_config_secret: str = Header(default=""), worker_id: str = ""):
    if not CONFIG_SECRET or x_config_secret != CONFIG_SECRET:
        raise HTTPException(status_code=401, detail="Unauthorized")
    live = _get_live_queue_urls()
    if not live:
        raise HTTPException(status_code=503, detail="No Queue VPS registered yet")

    return {
        "queue_url": _active_primary_queue(),
        "queue_secret": QUEUE_SECRET,
    }
