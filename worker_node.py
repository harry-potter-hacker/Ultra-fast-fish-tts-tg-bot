import base64
from contextlib import asynccontextmanager
import io
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from fastapi import FastAPI
from pydub import AudioSegment
import requests
from supabase import create_client

SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_SERVICE_ROLE_KEY"]
TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"]
TELEGRAM_CHANNEL_ID = os.getenv("TELEGRAM_CHANNEL_ID", "").strip()
WORKER_ID = f"worker-{uuid.uuid4().hex[:8]}"
SILENCE_PAUSE_MS = 250

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)


def get_runtime_config():
    keys_res = supabase.table("fish_api_keys").select("api_key").execute()
    api_keys = [r["api_key"] for r in (keys_res.data or []) if r.get("api_key")]

    settings_res = (
        supabase.table("bot_settings")
        .select("value")
        .eq("key", "chunk_workers")
        .execute()
    )
    chunk_workers = 6
    if settings_res.data:
        try:
            chunk_workers = max(1, min(15, int(settings_res.data[0]["value"])))
        except ValueError:
            pass
    return api_keys, chunk_workers


def synthesize_single_chunk(text: str, voice_id: str, api_keys: list[str], start_idx: int) -> bytes:
    if not api_keys:
        raise RuntimeError("Supabase me koi Fish Audio API key nahi mili.")

    total_keys = len(api_keys)
    last_err = None

    for attempt in range(total_keys):
        key = api_keys[(start_idx + attempt) % total_keys]
        try:
            resp = requests.post(
                "https://api.fish.audio/v1/tts",
                headers={
                    "Authorization": f"Bearer {key}",
                    "Content-Type": "application/json",
                },
                json={
                    "text": text,
                    "reference_id": voice_id,
                    "format": "mp3",
                    "mp3_bitrate": 128,
                    "latency": "balanced",
                },
                timeout=45,
            )
            if resp.status_code == 200 and resp.content:
                return resp.content
            last_err = f"HTTP {resp.status_code}: {resp.text[:120]}"
        except Exception as exc:
            last_err = str(exc)

    raise RuntimeError(f"Saari API keys fail ho gayin: {last_err}")


def stitch_and_send_job(job_id: str):
    job_res = supabase.table("tts_jobs").select("*").eq("id", job_id).single().execute()
    job = job_res.data
    if not job:
        return

    chunks_res = (
        supabase.table("tts_chunks")
        .select("chunk_index, audio_b64")
        .eq("job_id", job_id)
        .order("chunk_index", desc=False)
        .execute()
    )
    rows = chunks_res.data or []
    if not rows:
        return

    combined = AudioSegment.empty()
    silence = AudioSegment.silent(duration=SILENCE_PAUSE_MS)

    for idx, row in enumerate(rows):
        mp3_bytes = base64.b64decode(row["audio_b64"])
        seg = AudioSegment.from_file(io.BytesIO(mp3_bytes), format="mp3")
        combined += seg
        if idx < len(rows) - 1:
            combined += silence

    out_buf = io.BytesIO()
    combined.export(out_buf, format="mp3", bitrate="128k")
    out_buf.seek(0)
    final_mp3 = out_buf.read()

    output_filename = job["output_filename"]
    source_filename = job["source_filename"]
    voice_label = job["voice_label"]
    chat_id = job["notify_chat_id"]
    caption = f"✅ {output_filename} ({voice_label})"

    tg_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendAudio"
    requests.post(
        tg_url,
        data={"chat_id": chat_id, "caption": caption},
        files={"audio": (output_filename, final_mp3, "audio/mpeg")},
        timeout=60,
    )

    if TELEGRAM_CHANNEL_ID:
        requests.post(
            tg_url,
            data={"chat_id": TELEGRAM_CHANNEL_ID, "caption": caption},
            files={"audio": (output_filename, final_mp3, "audio/mpeg")},
            timeout=60,
        )
        doc_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendDocument"
        requests.post(
            doc_url,
            data={"chat_id": TELEGRAM_CHANNEL_ID},
            files={
                "document": (
                    source_filename,
                    job["script_text"].encode("utf-8"),
                    "text/plain",
                )
            },
            timeout=60,
        )

    supabase.table("tts_chunks").delete().eq("job_id", job_id).execute()
    supabase.table("tts_jobs").delete().eq("id", job_id).execute()


def worker_loop():
    while True:
        try:
            api_keys, chunk_workers = get_runtime_config()
            if not api_keys:
                time.sleep(3)
                continue

            claim_res = supabase.rpc(
                "claim_next_tts_chunks",
                {
                    "p_worker_id": WORKER_ID,
                    "p_limit": chunk_workers,
                },
            ).execute()

            chunks = claim_res.data or []
            if not chunks:
                time.sleep(1.0)
                continue

            def process_one(c):
                audio_bytes = synthesize_single_chunk(
                    text=c["chunk_text"],
                    voice_id=c["voice_id"],
                    api_keys=api_keys,
                    start_idx=c["chunk_index"],
                )
                audio_b64 = base64.b64encode(audio_bytes).decode("ascii")
                done_res = supabase.rpc(
                    "complete_tts_chunk",
                    {"p_chunk_id": c["id"], "p_audio_b64": audio_b64},
                ).execute()
                return done_res.data or []

            completed_job_ids = set()
            with ThreadPoolExecutor(max_workers=len(chunks)) as pool:
                futures = [pool.submit(process_one, c) for c in chunks]
                for fut in as_completed(futures):
                    res_rows = fut.result()
                    for r in res_rows:
                        if r.get("is_job_complete"):
                            completed_job_ids.add(r["job_id"])

            for jid in completed_job_ids:
                stitch_and_send_job(jid)

        except Exception as exc:
            print(f"[{WORKER_ID}] Error: {exc}", flush=True)
            time.sleep(2.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    threading.Thread(target=worker_loop, daemon=True).start()
    yield


app = FastAPI(lifespan=lifespan)


@app.get("/")
def health():
    return {"status": "worker_ok", "worker_id": WORKER_ID}
