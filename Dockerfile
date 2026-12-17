FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY tts_engine.py bot_server.py worker_node.py queue_server.py ./

CMD ["sh", "-c", "if [ \"$APP_ROLE\" = \"queue\" ]; then uvicorn queue_server:app --host 0.0.0.0 --port ${PORT:-10000}; elif [ \"$APP_ROLE\" = \"master\" ]; then uvicorn bot_server:app --host 0.0.0.0 --port ${PORT:-10000}; else uvicorn worker_node:app --host 0.0.0.0 --port ${PORT:-10000}; fi"]
