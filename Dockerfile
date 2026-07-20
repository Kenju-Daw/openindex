# OpenIndex / OpenWiki ops dashboard — pure-stdlib Python server + graphify CLI.
# Build:  docker build -t openwiki-dash .
# Run:    docker compose up -d   (see docker-compose.yml — host network + bind mounts)
FROM python:3.12-slim

# graphify is the only runtime dependency the server shells out to (semantic +
# AST extraction). The server itself is stdlib-only.
RUN pip install --no-cache-dir graphifyy && \
    apt-get update && apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY server.py start.sh README.md ./
COPY static/ static/

# Same defaults as start.sh; overridden via compose environment.
ENV KB_ROOT=/home/kenju/kb_data \
    KB_DASH_PORT=3090

# /api/status answers without touching the GPU or corpus.
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s \
    CMD curl -fsS http://127.0.0.1:${KB_DASH_PORT}/api/status > /dev/null || exit 1

CMD ["python3", "/app/server.py"]
