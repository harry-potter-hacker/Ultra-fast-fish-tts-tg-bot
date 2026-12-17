import io
import os
import random
import re
import tempfile
import time
from typing import List, Optional
from dotenv import load_dotenv
from pydub import AudioSegment
import requests

load_dotenv()

FISH_TTS_URL = "https://api.fish.audio/v1/tts"
FISH_MODEL = "s3-pro-free"
DEFAULT_MAX_CHARS = 480
SILENCE_PAUSE_MS = 250
TRANSIENT_STATUS_CODES = {429, 500, 502, 503, 504}


def mask_key(key: str) -> str:
    k = (key or "").strip()
    if len(k) <= 8:
        return "***"
    return f"{k[:4]}...{k[-4:]}"


def _clean_error_detail(raw_text: str) -> str:
    no_html = re.sub(r"<[^>]+>", " ", raw_text or "")
    compact = re.sub(r"\s+", " ", no_html).strip()
    return compact[:220] if compact else "empty response body"


def split_text_into_chunks(text: str, max_chars: int = DEFAULT_MAX_CHARS) -> List[str]:
    """Split text along sentence/purnaram boundaries within max_chars."""
    normalized = re.sub(r"\s+", " ", (text or "").strip())
    if not normalized:
        return []

    sentences = re.split(r"(?<=[.!?।])\s+", normalized)
    chunks: List[str] = []
    current = ""

    for sentence in sentences:
        sentence = sentence.strip()
        if not sentence:
            continue

        if len(sentence) > max_chars:
            if current:
                chunks.append(current)
                current = ""

            words = sentence.split(" ")
            word_buf = ""
            for word in words:
                candidate = f"{word_buf} {word}".strip() if word_buf else word
                if len(candidate) <= max_chars:
                    word_buf = candidate
                else:
                    if word_buf:
                        chunks.append(word_buf)
                    if len(word) > max_chars:
                        for i in range(0, len(word), max_chars):
                            chunks.append(word[i : i + max_chars])
                        word_buf = ""
                    else:
                        word_buf = word
            if word_buf:
                current = word_buf
            continue

        candidate = f"{current} {sentence}".strip() if current else sentence
        if len(candidate) <= max_chars:
            current = candidate
        else:
            if current:
                chunks.append(current)
            current = sentence

    if current:
        chunks.append(current)

    return chunks


def _synthesize_chunk_with_retry(
    chunk_text: str,
    voice_id: str,
    api_keys: List[str],
    start_key_index: int = 0,
    max_rounds: int = 2,
    timeout_sec: int = 18,
) -> tuple[bytes, int]:
    """Fast-failover rotation across API keys so one slow key never stalls a batch."""
    valid_keys = [k.strip() for k in api_keys if k and k.strip()]
    if not valid_keys:
        raise RuntimeError("No valid Fish Audio API keys found.")

    num_keys = len(valid_keys)
    key_cursor = start_key_index % num_keys
    last_error = "unknown error"

    for round_idx in range(max_rounds):
        for offset in range(num_keys):
            idx = (key_cursor + offset) % num_keys
            api_key = valid_keys[idx]

            try:
                resp = requests.post(
                    FISH_TTS_URL,
                    headers={
                        "Authorization": f"Bearer {api_key}",
                        "Content-Type": "application/json",
                        "model": FISH_MODEL,
                    },
                    json={
                        "text": chunk_text,
                        "reference_id": voice_id,
                        "format": "mp3",
                        "mp3_bitrate": 128,
                        "latency": "balanced",
                    },
                    timeout=timeout_sec,
                )

                if resp.status_code == 200 and resp.content:
                    next_idx = (idx + 1) % num_keys
                    return resp.content, next_idx

                detail = _clean_error_detail(resp.text)
                last_error = (
                    f"[round {round_idx + 1}/{max_rounds}, key #{idx + 1}/{num_keys}] "
                    f"HTTP {resp.status_code}: {detail}"
                )

                if resp.status_code not in TRANSIENT_STATUS_CODES:
                    continue

            except requests.RequestException as exc:
                last_error = (
                    f"[round {round_idx + 1}/{max_rounds}, key #{idx + 1}/{num_keys}] "
                    f"Network error: {_clean_error_detail(str(exc))}"
                )

        key_cursor = (key_cursor + 1) % num_keys

        if round_idx < max_rounds - 1:
            sleep_time = 1.0 + random.uniform(0.1, 0.5)
            time.sleep(sleep_time)

    raise RuntimeError(f"All API keys failed for chunk. Last error: {last_error}")


def synthesize_single_chunk(
    chunk_text: str,
    voice_id: str,
    start_key_index: int = 0,
    api_keys: Optional[List[str]] = None,
) -> bytes:
    """Synthesize one chunk using the API keys supplied by the Queue VPS."""
    if not api_keys:
        raise RuntimeError("No API keys passed to synthesize_single_chunk.")
    audio_bytes, _ = _synthesize_chunk_with_retry(
        chunk_text=chunk_text,
        voice_id=voice_id.strip(),
        api_keys=api_keys,
        start_key_index=start_key_index,
        max_rounds=2,
        timeout_sec=18,
    )
    return audio_bytes


def stitch_mp3_chunks(mp3_chunks: List[bytes], pause_ms: int = SILENCE_PAUSE_MS) -> io.BytesIO:
    """Stitch MP3 chunks in exact order with silence pauses using pydub/ffmpeg."""
    if not mp3_chunks:
        raise RuntimeError("No audio chunks generated to stitch.")

    combined = AudioSegment.empty()
    silence = AudioSegment.silent(duration=pause_ms) if pause_ms > 0 else None

    with tempfile.TemporaryDirectory() as tmp_dir:
        for idx, chunk_bytes in enumerate(mp3_chunks):
            part_path = os.path.join(tmp_dir, f"part_{idx:04d}.mp3")
            with open(part_path, "wb") as f:
                f.write(chunk_bytes)

            segment = AudioSegment.from_mp3(part_path)
            if idx == 0:
                combined = segment
            else:
                if silence is not None:
                    combined += silence
                combined += segment

    output_io = io.BytesIO()
    combined.export(output_io, format="mp3", bitrate="128k")
    output_io.seek(0)
    return output_io
