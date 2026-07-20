# OpenIndex — governed local ingestion dashboard

Build a searchable knowledge graph from a raw corpus of repositories/folders — entirely on your own machine. A single-file, **stdlib-only** Python server drives deterministic [graphify](https://pypi.org/project/graphifyy/) workers and streams live progress to a zero-dependency web console.

> Point it at a folder of repos → two parallel workers index them (AST, no LLM) → optional semantic pass enriches docs through your local Ollama model. Nothing leaves your machine.

## Features

- **Live console** (`:3090`) — per-file progress metrics, execution-flow diagram, resource lanes (CPU/GPU/disk), streaming activity log, pause/resume/stop.
- **Two-lane parallel ingestion** — worker threads index two repositories at once; a GPU semaphore serializes semantic (LLM) extractions so a 16 GB card never gets double-booked.
- **Deterministic first, LLM optional** — `code` mode is pure AST (fast, free); `semantic` mode adds document understanding via a local Ollama model (default `gemma4:12b-it-qat`).
- **Hash watcher** — re-scans the corpus every 30 s by metadata/hash; only changed files are re-processed. Source files are never modified.
- **Governance built in** — local-only endpoints, per-repo output isolation, cached-file skipping, energy/latency telemetry, cloud-cost-equivalent tracking.

## Quickstart (Docker)

```bash
docker compose up -d          # dashboard on http://127.0.0.1:3090
```

Edit `docker-compose.yml` volume paths to your corpus first — defaults are machine-specific:
- `KB_ROOT` (state + outputs), default `/home/kenju/kb_data`
- raw corpus mount (read-only)

## Quickstart (bare)

```bash
KB_ROOT=~/kb_data KB_DASH_PORT=3090 ./start.sh
```

Requires Python 3.10+ and `pip install graphifyy` on PATH. Semantic mode needs [Ollama](https://ollama.com) at `127.0.0.1:11434` with your chosen model pulled.

## Layout

| Path | Role |
|------|------|
| `server.py` | Everything: HTTP server, coordinator, workers, watcher, telemetry |
| `static/` | Console UI (vanilla HTML/CSS/JS, no build step) |
| `$KB_ROOT/raw` | Watched corpus (symlink or folder; each top-level dir = one repository) |
| `$KB_ROOT/graphify-out` | Per-repository `graph.json` outputs |
| `$KB_ROOT/wiki` | Aggregated wiki output |

## API

- `GET /api/status` — stack health, stages, watcher state
- `GET /api/ingest` · `POST /api/ingest` — corpus info / start a job (`{"mode": "code"|"semantic", "limit": 0}`)
- `POST /api/ingest/job` — `{"action": "pause"|"resume"|"stop"}`
- `GET /api/ingest/events?after=<seq>` — incremental event stream for the console

## Safety notes

- The raw corpus is mounted/opened **read-only by design** — ingestion never writes to source files.
- All network calls are localhost (Ollama, sibling lab UIs). No cloud APIs.
- Don't run a 100-repo corpus in one shot on a 16 GB GPU in semantic mode — batch it; `code` mode is safe at any size.
