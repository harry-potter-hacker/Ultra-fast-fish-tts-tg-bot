import io
import os
import random
import socket
import threading
import time
import uuid
from typing import Optional
from fastapi import FastAPI
import requests
from tts_engine import generate_stitched_audio, get_api_keys

app = FastAPI(title="Telegram TTS Render Worker")

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()
DEFAULT_CHUNK_WORKERS = int(os.getenv("CHUNK_WORKERS", "6"))
WORKER_ID = f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"

WORKER_STARTED = False
START_LOCK = threading.Lock()
JOBS_PROCESSED = 0


def _supabase_config() -> tuple[str, str]:
    url = (os.getenv("SUPABASE_URL") or "").strip().rstrip("/")
    key = (
        os.getenv("SUPABASE_SERVICE_ROLE_KEY")
        or os.getenv("SUPABASE_KEY")
        or os.getenv("SUPABASE_ANON_KEY")
        or ""
    ).strip()
    return url, key


def _supabase_headers(key: str) -> dict:
    return {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
    }


def _get_live_chunk_workers() -> int:
    url, key = _supabase_config()
    if not url or not key:
        return DEFAULT_CHUNK_WORKERS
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
    return DEFAULT_CHUNK_WORKERS


def _claim_next_job() -> Optional[dict]:
    url, key = _supabase_config()
    if not url or not key:
        return None
    try:
        resp = requests.post(
            f"{url}/rest/v1/rpc/claim_next_tts_job",
            headers=_supabase_headers(key),
            json={"p_worker_id": WORKER_ID},
            timeout=15,
        )
        if resp.status_code == 200:
            rows = resp.json()
            if rows and isinstance(rows, list):
                return rows[0]
    except Exception:
        pass
    return None


def _update_job_status(job_id: str, status: str, error_msg: Optional[str] = None):
    url, key = _supabase_config()
    if not url or not key:
        return
    payload = {"status": status, "updated_at": "now()"}
    if status == "completed":
        payload["script_text"] = ""  # DB space free rakhega
    if error_msg:
        payload["error_msg"] = error_msg[:500]
    try:
        requests.patch(
            f"{url}/rest/v1/tts_jobs",
            params={"id": f"eq.{job_id}"},
            headers=_supabase_headers(key),
            json=payload,
            timeout=15,
        )
    except Exception:
        pass


def _send_telegram_message(chat_id: str, text: str):
    if BOT_TOKEN and chat_id:
        try:
            requests.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                json={"chat_id": chat_id, "text": text[:4000]},
                timeout=20,
            )
        except Exception:
            pass


def _send_audio_to_target(
    target_chat_id: str,
    audio_bytes: bytes,
    filename: str,
    title: str,
    caption: str,
) -> tuple[bool, Optional[str]]:
    if not BOT_TOKEN or not target_chat_id:
        return False, "BOT_TOKEN or chat_id missing."
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio",
            data={"chat_id": target_chat_id, "title": title[:64], "caption": caption[:1024]},
            files={"audio": (filename, audio_bytes, "audio/mpeg")},
            timeout=180,
        )
        if resp.status_code == 200 and resp.json().get("ok"):
            return True, None
        return False, f"sendAudio failed ({resp.status_code}): {resp.text[:200]}"
    except Exception as exc:
        return False, f"Upload error: {exc}"


def _send_txt_to_target(
    target_chat_id: str,
    script_text: str,
    source_filename: str,
    caption: str,
) -> tuple[bool, Optional[str]]:
    if not BOT_TOKEN or not target_chat_id:
        return False, "BOT_TOKEN or chat_id missing."
    clean_name = os.path.basename((source_filename or "script.txt").strip())
    if not clean_name.lower().endswith(".txt"):
        clean_name = f"{os.path.splitext(clean_name)[0]}.txt"
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
            data={"chat_id": target_chat_id, "caption": caption[:1024]},
            files={"document": (clean_name, io.BytesIO(script_text.encode("utf-8")), "text/plain")},
            timeout=60,
        )
        if resp.status_code == 200 and resp.json().get("ok"):
            return True, None
        return False, f"sendDocument failed: {resp.text[:200]}"
    except Exception as exc:
        return False, f"TXT error: {exc}"


def _worker_loop():
    global JOBS_PROCESSED
    while True:
        job = _claim_next_job()
        if not job:
            time.sleep(random.uniform(3.0, 5.5))
            continue

        job_id = job["id"]
        order_num = job["order_num"]
        source_name = job["source_filename"]
        out_name = job["output_filename"]
        voice_label = job["voice_label"]
        voice_id = job["voice_id"]
        script_text = job["script_text"]
        notify_chat_id = job["notify_chat_id"]

        try:
            threads_now = _get_live_chunk_workers()
            audio_io = generate_stitched_audio(
                script_text=script_text,
                voice_id=voice_id,
                max_workers=threads_now,
            )
            audio_bytes = audio_io.getvalue()
            base_title = os.path.splitext(out_name)[0]

            caption = (
                f"Episode #{order_num}: {source_name}\n"
                f"Voice: {voice_label}\n"
                f"File: {out_name}"
            )
            txt_caption = f"Script #{order_num}: {source_name}\nVoice: {voice_label}"

            bot_ok, bot_err = _send_audio_to_target(
                notify_chat_id, audio_bytes, out_name, base_title, caption
            )

            channel_note = ""
            if CHANNEL_ID:
                ch_ok, ch_err = _send_audio_to_target(
                    CHANNEL_ID, audio_bytes, out_name, base_title, caption
                )
                txt_ok, txt_err = _send_txt_to_target(
                    CHANNEL_ID, script_text, source_name, txt_caption
                )
                channel_note = (
                    f" | Channel audio: {'ok' if ch_ok else ch_err}"
                    f" | Channel .txt: {'ok' if txt_ok else txt_err}"
                )

            if not bot_ok:
                _send_telegram_message(
                    notify_chat_id,
                    f"Completed #{order_num} ({out_name}), par audio send error: {bot_err}{channel_note}",
                )
            elif channel_note:
                _send_telegram_message(
                    notify_chat_id,
                    f"Completed #{order_num} ({out_name}){channel_note}",
                )

            _update_job_status(job_id, "completed")
            JOBS_PROCESSED += 1

        except Exception as exc:
            _update_job_status(job_id, "failed", str(exc))
            _send_telegram_message(notify_chat_id, f"Failed #{order_num} ({source_name}): {exc}")


@app.on_event("startup")
def on_startup():
    global WORKER_STARTED
    with START_LOCK:
        if not WORKER_STARTED:
            threading.Thread(target=_worker_loop, daemon=True).start()
            WORKER_STARTED = True


@app.get("/")
def health():
    return {
        "status": "worker_ok",
        "worker_id": WORKER_ID,
        "jobs_processed": JOBS_PROCESSED,
        "live_chunk_workers": _get_live_chunk_workers(),
        "active_keys": len(get_api_keys()),
    }
