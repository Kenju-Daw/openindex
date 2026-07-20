#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
export KB_ROOT="${KB_ROOT:-$HOME/kb_data}"
export KB_DASH_PORT="${KB_DASH_PORT:-3090}"
cd "$ROOT"
exec python3 "$ROOT/server.py"
