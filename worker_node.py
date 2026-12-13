import base64
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import io
import os
import random
import threading
import time
from typing import Optional
import uuid
from fastapi import FastAPI
import requests
from tts_engine import get_api_keys, stitch_mp3_chunks, synthesize_single_chunk

app = FastAPI(title="Telegram TTS Distributed Worker Node")

BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()
WORKER_CONCURRENCY = max(1, min(15, int(os.getenv("DEFAULT_MAX_WORKERS", "4"))))
WORKER_ID = f"vps-{uuid.uuid4().hex[:8]}"

STARTED_LOCK = threading.Lock()
WORKER_STARTED = False
KEY_OFFSET = random.randint(0, 999)


def _supabase_config() -> tuple[str, str]:
    url = (os.getenv("SUPABASE_URL") or "").strip().rstrip("/")
    key = (
        os.getenv("SUPABASE_SERVICE_ROLE_KEY")
        or os.getenv("SUPABASE_KEY")
        or os.getenv("SUPABASE_ANON_KEY")
        or ""
    ).strip()
    return url, key


def _supabase_headers(key: str, prefer: str = "return=representation") -> dict:
    return {
        "apikey": key,
        "Authorization": f"Bearer {key}",
        "Content-Type": "application/json",
        "Prefer": prefer,
    }


def _get_dynamic_concurrency() -> int:
    url, key = _supabase_config()
    if url and key:
        try:
            resp = requests.get(
                f"{url}/rest/v1/bot_settings",
                params={"key": "eq.chunk_workers", "select": "value"},
                headers=_supabase_headers(key),
                timeout=10,
            )
            if resp.status_code == 200 and resp.json():
                return max(1, min(15, int(resp.json()[0]["value"])))
        except Exception:
            pass
    return WORKER_CONCURRENCY


def _send_telegram_message(chat_id: str, text: str):
    if not BOT_TOKEN or not chat_id:
        return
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
        return False, "BOT_TOKEN or target chat_id missing."

    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendAudio"
    try:
        resp = requests.post(
            url,
            data={
                "chat_id": target_chat_id,
                "title": title[:64],
                "caption": caption[:1024],
            },
            files={
                "audio": (filename, audio_bytes, "audio/mpeg"),
            },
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
        return False, "BOT_TOKEN or target chat_id missing."

    clean_name = os.path.basename((source_filename or "script.txt").strip())
    if not clean_name.lower().endswith(".txt"):
        base = os.path.splitext(clean_name)[0] or "script"
        clean_name = f"{base}.txt"

    txt_stream = io.BytesIO(script_text.encode("utf-8"))
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument"
    try:
        resp = requests.post(
            url,
            data={
                "chat_id": target_chat_id,
                "caption": caption[:1024],
            },
            files={
                "document": (clean_name, txt_stream, "text/plain"),
            },
            timeout=60,
        )
        if resp.status_code == 200 and resp.json().get("ok"):
            return True, None
        return False, f"sendDocument failed ({resp.status_code}): {resp.text[:200]}"
    except Exception as exc:
        return False, f"TXT upload error: {exc}"


def _stitch_and_deliver_job(job_id: str):
    try:
        url, key = _supabase_config()
        if not url or not key:
            return

        job_resp = requests.get(
            f"{url}/rest/v1/tts_jobs",
            params={"id": f"eq.{job_id}", "select": "*"},
            headers=_supabase_headers(key),
            timeout=20,
        )
        if job_resp.status_code != 200 or not job_resp.json():
            return
        job = job_resp.json()[0]

        chunks_resp = requests.get(
            f"{url}/rest/v1/tts_chunks",
            params={
                "job_id": f"eq.{job_id}",
                "select": "chunk_index,audio_b64",
                "order": "chunk_index.asc",
            },
            headers=_supabase_headers(key),
            timeout=30,
        )
        if chunks_resp.status_code != 200:
            return

        chunk_rows = chunks_resp.json()
        if not chunk_rows:
            return

        mp3_parts = [base64.b64decode(r["audio_b64"]) for r in chunk_rows if r.get("audio_b64")]
        audio_io = stitch_mp3_chunks(mp3_parts)
        audio_bytes = audio_io.getvalue()

        order_num = job["order_num"]
        source_name = job["source_filename"]
        out_name = job["output_filename"]
        voice_label = job["voice_label"]
        script_text = job["script_text"]
        notify_chat_id = job.get("notify_chat_id")

        base_title = os.path.splitext(out_name)[0]
        caption = (
            f"Episode #{order_num}: {source_name}\n"
            f"Voice: {voice_label}\n"
            f"File: {out_name}"
        )
        txt_caption = (
            f"Script #{order_num}: {source_name}\n"
            f"Voice: {voice_label}"
        )

        bot_chat_ok = False
        bot_chat_err = None
        if notify_chat_id:
            bot_chat_ok, bot_chat_err = _send_audio_to_target(
                target_chat_id=notify_chat_id,
                audio_bytes=audio_bytes,
                filename=out_name,
                title=base_title,
                caption=caption,
            )

        channel_note = ""
        if CHANNEL_ID:
            ch_ok, ch_err = _send_audio_to_target(
                target_chat_id=CHANNEL_ID,
                audio_bytes=audio_bytes,
                filename=out_name,
                title=base_title,
                caption=caption,
            )
            txt_ok, txt_err = _send_txt_to_target(
                target_chat_id=CHANNEL_ID,
                script_text=script_text,
                source_filename=source_name,
                caption=txt_caption,
            )
            parts_note = [
                "Channel audio: ok" if ch_ok else f"Channel audio err: {ch_err}",
                "Channel .txt: ok" if txt_ok else f"Channel .txt err: {txt_err}",
            ]
            channel_note = " | " + " | ".join(parts_note)

        if notify_chat_id and not bot_chat_ok:
            _send_telegram_message(
                notify_chat_id,
                f"Completed #{order_num} ({out_name}), par audio send error: {bot_chat_err}{channel_note}",
            )
        elif notify_chat_id and channel_note:
            _send_telegram_message(
                notify_chat_id,
                f"Completed #{order_num} ({out_name}){channel_note}",
            )

        requests.delete(
            f"{url}/rest/v1/tts_chunks",
            params={"job_id": f"eq.{job_id}"},
            headers=_supabase_headers(key),
            timeout=20,
        )
        requests.delete(
            f"{url}/rest/v1/tts_jobs",
            params={"id": f"eq.{job_id}"},
            headers=_supabase_headers(key),
            timeout=20,
        )
    except Exception as exc:
        print(f"[{WORKER_ID}] Stitch/Deliver error for {job_id}: {exc}", flush=True)


def _process_single_chunk(c: dict, api_keys: list):
    url, key = _supabase_config()
    start_idx = KEY_OFFSET + int(c.get("chunk_index", 0))
    audio_bytes = synthesize_single_chunk(
        chunk_text=c["chunk_text"],
        voice_id=c["voice_id"],
        start_key_index=start_idx,
        api_keys=api_keys,
    )
    audio_b64 = base64.b64encode(audio_bytes).decode("ascii")
    done_resp = requests.post(
        f"{url}/rest/v1/rpc/complete_tts_chunk",
        headers=_supabase_headers(key),
        json={"p_chunk_id": c["id"], "p_audio_b64": audio_b64},
        timeout=30,
    )
    if done_resp.status_code == 200:
        for r in (done_resp.json() or []):
            if r.get("is_job_complete"):
                threading.Thread(
                    target=_stitch_and_deliver_job,
                    args=(r["job_id"],),
                    daemon=True,
                ).start()


def _distributed_worker_loop():
    active_futures = set()
    with ThreadPoolExecutor(max_workers=15) as pool:
        while True:
            try:
                if active_futures:
                    done, active_futures = wait(active_futures, timeout=0.15, return_when=FIRST_COMPLETED)
                    for fut in done:
                        try:
                            fut.result()
                        except Exception as exc:
                            print(f"[{WORKER_ID}] Chunk error: {exc}", flush=True)

                url, key = _supabase_config()
                api_keys = get_api_keys()
                if not url or not key or not api_keys:
                    time.sleep(2)
                    continue

                limit_now = _get_dynamic_concurrency()
                free_slots = limit_now - len(active_futures)
                if free_slots <= 0:
                    continue

                claim_resp = requests.post(
                    f"{url}/rest/v1/rpc/claim_next_tts_chunks",
                    headers=_supabase_headers(key),
                    json={"p_worker_id": WORKER_ID, "p_limit": free_slots},
                    timeout=20,
                )
                if claim_resp.status_code != 200:
                    time.sleep(1.5)
                    continue

                chunks = claim_resp.json() or []
                if not chunks:
                    if not active_futures:
                        time.sleep(0.6)
                    continue

                for c in chunks:
                    active_futures.add(pool.submit(_process_single_chunk, c, api_keys))

            except Exception as exc:
                print(f"[{WORKER_ID}] Worker loop error: {exc}", flush=True)
                time.sleep(2)


def _ensure_worker_started():
    global WORKER_STARTED
    with STARTED_LOCK:
        if not WORKER_STARTED:
            threading.Thread(target=_distributed_worker_loop, daemon=True).start()
            WORKER_STARTED = True


@app.on_event("startup")
def on_startup():
    _ensure_worker_started()


@app.get("/")
def health():
    _ensure_worker_started()
    return {
        "status": "ok",
        "mode": "distributed_worker",
        "worker_id": WORKER_ID,
        "concurrency": _get_dynamic_concurrency(),
        "active_keys": len(get_api_keys()),
    }
