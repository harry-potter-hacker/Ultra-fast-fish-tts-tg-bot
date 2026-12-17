import io
import json
import os
import threading
import time
import uuid
from typing import Dict, List
from fastapi import FastAPI, File, Form, Header, HTTPException, UploadFile
from pydantic import BaseModel
import requests
from tts_engine import stitch_mp3_chunks

app = FastAPI(title="Dedicated TTS RAM Queue & Stitch Hub")

QUEUE_SECRET = (os.getenv("QUEUE_SECRET") or "").strip()
CONFIG_SECRET = (os.getenv("CONFIG_SECRET") or "").strip()
MASTER_URL = (os.getenv("MASTER_URL") or "").strip().rstrip("/")
QUEUE_PUBLIC_URL = (
    os.getenv("QUEUE_PUBLIC_URL")
    or os.getenv("RENDER_EXTERNAL_URL")
    or ""
).strip().rstrip("/")

STATE_FILE = "queue_state.json"
STATE_LOCK = threading.Lock()
_HEARTBEAT_STARTED = False

# In-memory active processing stores (cleared immediately after delivery)
JOBS: Dict[str, dict] = {}
CHUNKS: List[dict] = []
AUDIO_STORE: Dict[str, Dict[int, bytes]] = {}
WORKERS: Dict[str, dict] = {}

# Persistent lightweight settings (saved to disk)
PERSISTENT = {
    "api_keys": [],
    "allowed_users": [],
    "chunk_workers": int(os.getenv("DEFAULT_MAX_WORKERS", "4")),
}


def _load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                PERSISTENT["api_keys"] = data.get("api_keys", [])
                PERSISTENT["allowed_users"] = data.get("allowed_users", [])
                PERSISTENT["chunk_workers"] = max(1, min(15, int(data.get("chunk_workers", 4))))
        except Exception:
            pass


def _save_state():
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(PERSISTENT, f)
    except Exception:
        pass


_load_state()


def _verify_secret(secret: str):
    if QUEUE_SECRET and secret != QUEUE_SECRET:
        raise HTTPException(status_code=401, detail="Invalid Queue Secret")


def _send_telegram_audio(
    bot_token: str,
    chat_id: str,
    audio_bytes: bytes,
    filename: str,
    title: str,
    caption: str,
) -> tuple[bool, str]:
    if not bot_token or not chat_id:
        return False, "Missing token or chat_id"
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{bot_token}/sendAudio",
            data={"chat_id": chat_id, "title": title[:64], "caption": caption[:1024]},
            files={"audio": (filename, audio_bytes, "audio/mpeg")},
            timeout=180,
        )
        if resp.status_code == 200 and resp.json().get("ok"):
            return True, "ok"
        return False, f"HTTP {resp.status_code}: {resp.text[:150]}"
    except Exception as exc:
        return False, str(exc)


def _send_telegram_txt(
    bot_token: str,
    chat_id: str,
    script_text: str,
    source_filename: str,
    caption: str,
) -> tuple[bool, str]:
    if not bot_token or not chat_id:
        return False, "Missing token or chat_id"
    clean_name = os.path.basename((source_filename or "script.txt").strip())
    if not clean_name.lower().endswith(".txt"):
        clean_name = f"{os.path.splitext(clean_name)[0] or 'script'}.txt"
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{bot_token}/sendDocument",
            data={"chat_id": chat_id, "caption": caption[:1024]},
            files={"document": (clean_name, io.BytesIO(script_text.encode("utf-8")), "text/plain")},
            timeout=60,
        )
        if resp.status_code == 200 and resp.json().get("ok"):
            return True, "ok"
        return False, f"HTTP {resp.status_code}"
    except Exception as exc:
        return False, str(exc)


def _stitch_and_deliver(job_id: str):
    with STATE_LOCK:
        job = JOBS.get(job_id)
        chunks_map = AUDIO_STORE.get(job_id)
        if not job or not chunks_map or len(chunks_map) < job["total_chunks"]:
            return
        ordered_parts = [chunks_map[i] for i in range(job["total_chunks"])]

    try:
        audio_io = stitch_mp3_chunks(ordered_parts)
        audio_bytes = audio_io.getvalue()
        duration_sec = max(0.1, time.time() - job["created_at"])

        bot_token = job["bot_token"]
        channel_id = job.get("channel_id", "")
        notify_chat_id = job.get("notify_chat_id", "")
        out_name = job["output_filename"]
        base_title = os.path.splitext(out_name)[0]

        caption = (
            f"Episode #{job['order_num']}: {job['source_filename']}\n"
            f"Voice: {job['voice_label']} | Time: {duration_sec:.1f}s (VPS Queue)\n"
            f"File: {out_name}"
        )
        txt_caption = f"Script #{job['order_num']}: {job['source_filename']}\nVoice: {job['voice_label']}"

        if notify_chat_id:
            _send_telegram_audio(bot_token, notify_chat_id, audio_bytes, out_name, base_title, caption)
        if channel_id:
            _send_telegram_audio(bot_token, channel_id, audio_bytes, out_name, base_title, caption)
            _send_telegram_txt(bot_token, channel_id, job["script_text"], job["source_filename"], txt_caption)
    except Exception as exc:
        print(f"[QueueHub] Stitch error for {job_id}: {exc}", flush=True)
    finally:
        with STATE_LOCK:
            JOBS.pop(job_id, None)
            AUDIO_STORE.pop(job_id, None)


class EnqueueRequest(BaseModel):
    order_num: int
    source_filename: str
    output_filename: str
    voice_label: str
    voice_id: str
    script_text: str
    notify_chat_id: str
    bot_token: str
    channel_id: str = ""
    chunks: List[str]


class ClaimRequest(BaseModel):
    worker_id: str
    limit: int = 4
    concurrency: int = 4


def _register_with_master_loop():
    if not MASTER_URL or not QUEUE_PUBLIC_URL:
        print("[QueueHub] MASTER_URL or RENDER_EXTERNAL_URL missing; skipping self-registration.", flush=True)
        return
    while True:
        try:
            requests.post(
                f"{MASTER_URL}/register_queue",
                headers={"X-Config-Secret": CONFIG_SECRET},
                json={
                    "queue_url": QUEUE_PUBLIC_URL,
                    "queue_secret": QUEUE_SECRET,
                },
                timeout=8,
            )
        except Exception as exc:
            print(f"[QueueHub] Master heartbeat failed: {exc}", flush=True)
        time.sleep(30)


@app.on_event("startup")
def on_startup():
    global _HEARTBEAT_STARTED
    if not _HEARTBEAT_STARTED:
        threading.Thread(target=_register_with_master_loop, daemon=True).start()
        _HEARTBEAT_STARTED = True


@app.get("/")
def health():
    now = time.time()
    with STATE_LOCK:
        active_vps = sum(1 for w in WORKERS.values() if (now - w["last_seen"]) <= 90)
        pending_chunks = sum(1 for c in CHUNKS if c["status"] == "pending")
        return {
            "status": "ok",
            "mode": "vps_ram_queue",
            "active_vps": active_vps,
            "active_jobs": len(JOBS),
            "pending_chunks": pending_chunks,
            "keys_count": len(PERSISTENT["api_keys"]),
        }


@app.post("/enqueue")
def enqueue_job(req: EnqueueRequest, x_queue_secret: str = Header(default="")):
    _verify_secret(x_queue_secret)
    job_id = f"job_{req.order_num}_{uuid.uuid4().hex[:6]}"
    with STATE_LOCK:
        JOBS[job_id] = {
            "id": job_id,
            "order_num": req.order_num,
            "source_filename": req.source_filename,
            "output_filename": req.output_filename,
            "voice_label": req.voice_label,
            "script_text": req.script_text,
            "notify_chat_id": req.notify_chat_id,
            "bot_token": req.bot_token,
            "channel_id": req.channel_id,
            "total_chunks": len(req.chunks),
            "created_at": time.time(),
            "stitching": False,
        }
        AUDIO_STORE[job_id] = {}
        for idx, txt in enumerate(req.chunks):
            CHUNKS.append({
                "id": f"{job_id}_c{idx:04d}",
                "job_id": job_id,
                "job_order": req.order_num,
                "chunk_index": idx,
                "chunk_text": txt,
                "voice_id": req.voice_id,
                "status": "pending",
                "worker_id": "",
                "claimed_at": 0.0,
            })
    return {"ok": True, "job_id": job_id, "chunks": len(req.chunks)}


@app.post("/claim")
def claim_chunks(req: ClaimRequest, x_queue_secret: str = Header(default="")):
    _verify_secret(x_queue_secret)
    now = time.time()
    claimed = []
    with STATE_LOCK:
        WORKERS[req.worker_id] = {"last_seen": now, "concurrency": req.concurrency}

        eligible = [
            c for c in CHUNKS
            if c["status"] == "pending" or (c["status"] == "processing" and (now - c["claimed_at"]) > 60)
        ]
        # Strict episode-first FIFO priority: finish lowest order_num completely first
        eligible.sort(key=lambda x: (x["job_order"], x["chunk_index"]))

        for c in eligible:
            if len(claimed) >= req.limit:
                break
            c["status"] = "processing"
            c["worker_id"] = req.worker_id
            c["claimed_at"] = now
            claimed.append(dict(c))

        api_keys = list(PERSISTENT["api_keys"])
        max_workers = PERSISTENT["chunk_workers"]

    return {"chunks": claimed, "api_keys": api_keys, "chunk_workers": max_workers}


@app.post("/complete_chunk")
async def complete_chunk(
    chunk_id: str = Form(...),
    job_id: str = Form(...),
    chunk_index: int = Form(...),
    audio: UploadFile = File(...),
    x_queue_secret: str = Header(default=""),
):
    _verify_secret(x_queue_secret)
    audio_bytes = await audio.read()
    should_stitch = False

    with STATE_LOCK:
        for i, c in enumerate(CHUNKS):
            if c["id"] == chunk_id:
                CHUNKS.pop(i)
                break

        job = JOBS.get(job_id)
        if job and job_id in AUDIO_STORE:
            AUDIO_STORE[job_id][chunk_index] = audio_bytes
            if len(AUDIO_STORE[job_id]) >= job["total_chunks"] and not job["stitching"]:
                job["stitching"] = True
                should_stitch = True

    if should_stitch:
        threading.Thread(target=_stitch_and_deliver, args=(job_id,), daemon=True).start()

    return {"ok": True, "stitching": should_stitch}


@app.post("/clear")
def clear_queue(x_queue_secret: str = Header(default="")):
    _verify_secret(x_queue_secret)
    with STATE_LOCK:
        JOBS.clear()
        CHUNKS.clear()
        AUDIO_STORE.clear()
    return {"ok": True}


@app.get("/settings")
def get_settings(x_queue_secret: str = Header(default="")):
    _verify_secret(x_queue_secret)
    with STATE_LOCK:
        return dict(PERSISTENT)


@app.post("/settings")
def update_settings(payload: dict, x_queue_secret: str = Header(default="")):
    _verify_secret(x_queue_secret)
    with STATE_LOCK:
        if "api_keys" in payload:
            PERSISTENT["api_keys"] = payload["api_keys"]
        if "allowed_users" in payload:
            PERSISTENT["allowed_users"] = payload["allowed_users"]
        if "chunk_workers" in payload:
            PERSISTENT["chunk_workers"] = max(1, min(15, int(payload["chunk_workers"])))
        _save_state()
        return dict(PERSISTENT)
