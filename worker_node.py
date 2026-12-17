from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import os
import random
import threading
import time
import uuid
from fastapi import FastAPI
import requests
from tts_engine import synthesize_single_chunk

app = FastAPI(title="Telegram TTS HTTP Queue Worker")

WORKER_ID = f"vps-{uuid.uuid4().hex[:8]}"
STARTED_LOCK = threading.Lock()
WORKER_STARTED = False
KEY_OFFSET = random.randint(0, 999)
COMPLETED_COUNT = 0

_CFG_CACHE = {"queue_url": "", "queue_secret": "", "fetched_at": 0.0}
_CONCURRENCY = max(1, min(15, int(os.getenv("DEFAULT_MAX_WORKERS", "4"))))


def _get_queue_target() -> tuple[str, str]:
    local_q = (os.getenv("QUEUE_URL") or "").strip().rstrip("/")
    local_sec = (os.getenv("QUEUE_SECRET") or "").strip()
    if local_q:
        return local_q, local_sec

    master_url = (os.getenv("MASTER_URL") or "").strip().rstrip("/")
    config_secret = (os.getenv("CONFIG_SECRET") or "").strip()
    if not master_url or not config_secret:
        return "", ""

    now = time.time()
    if _CFG_CACHE["queue_url"] and (now - _CFG_CACHE["fetched_at"]) < 30.0:
        return _CFG_CACHE["queue_url"], _CFG_CACHE["queue_secret"]

    try:
        resp = requests.get(
            f"{master_url}/config",
            params={"worker_id": WORKER_ID},
            headers={"X-Config-Secret": config_secret},
            timeout=6,
        )
        if resp.status_code == 200:
            data = resp.json()
            _CFG_CACHE["queue_url"] = (data.get("queue_url") or "").strip().rstrip("/")
            _CFG_CACHE["queue_secret"] = (data.get("queue_secret") or "").strip()
            _CFG_CACHE["fetched_at"] = now
    except Exception:
        pass

    return _CFG_CACHE["queue_url"], _CFG_CACHE["queue_secret"]


def _process_chunk(c: dict, api_keys: list):
    global COMPLETED_COUNT
    q_url, q_sec = _get_queue_target()
    start_idx = KEY_OFFSET + int(c.get("chunk_index", 0))

    audio_bytes = synthesize_single_chunk(
        chunk_text=c["chunk_text"],
        voice_id=c["voice_id"],
        start_key_index=start_idx,
        api_keys=api_keys,
    )

    requests.post(
        f"{q_url}/complete_chunk",
        headers={"X-Queue-Secret": q_sec},
        data={
            "chunk_id": c["id"],
            "job_id": c["job_id"],
            "chunk_index": str(c["chunk_index"]),
        },
        files={"audio": ("chunk.mp3", audio_bytes, "audio/mpeg")},
        timeout=30,
    )
    COMPLETED_COUNT += 1


def _worker_loop():
    global _CONCURRENCY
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

                q_url, q_sec = _get_queue_target()
                if not q_url:
                    time.sleep(2)
                    continue

                free_slots = _CONCURRENCY - len(active_futures)
                if free_slots <= 0:
                    continue

                resp = requests.post(
                    f"{q_url}/claim",
                    headers={"X-Queue-Secret": q_sec},
                    json={"worker_id": WORKER_ID, "limit": free_slots, "concurrency": _CONCURRENCY},
                    timeout=10,
                )
                if resp.status_code != 200:
                    time.sleep(1.5)
                    continue

                payload = resp.json()
                _CONCURRENCY = max(1, min(15, int(payload.get("chunk_workers", _CONCURRENCY))))
                api_keys = payload.get("api_keys") or []
                chunks = payload.get("chunks") or []

                if not chunks or not api_keys:
                    if not active_futures:
                        time.sleep(0.8)
                    continue

                for c in chunks:
                    active_futures.add(pool.submit(_process_chunk, c, api_keys))

            except Exception as exc:
                print(f"[{WORKER_ID}] Loop error: {exc}", flush=True)
                time.sleep(1.5)


def _ensure_started():
    global WORKER_STARTED
    with STARTED_LOCK:
        if not WORKER_STARTED:
            threading.Thread(target=_worker_loop, daemon=True).start()
            WORKER_STARTED = True


@app.on_event("startup")
def on_startup():
    _ensure_started()


@app.get("/")
def health():
    _ensure_started()
    return {
        "status": "ok",
        "mode": "http_queue_worker",
        "worker_id": WORKER_ID,
        "completed": COMPLETED_COUNT,
    }
