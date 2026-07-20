#!/usr/bin/env python3
"""OpenHarness ops dashboard — oh readiness, Gemma QAT, ingest, telemetry."""
from __future__ import annotations

import json
import hashlib
import os
import queue
import re
import signal
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

ROOT = Path(__file__).resolve().parent
KB = Path(os.environ.get("KB_ROOT", str(Path.home() / "kb_data")))
DATA = ROOT / "data"
STATIC = ROOT / "static"
TELEMETRY = DATA / "telemetry.jsonl"
STATE = DATA / "state.json"
DRYRUN_CACHE = DATA / "oh_dryrun_cache.json"
ACTIVITY = DATA / "activity.jsonl"
INGEST_LOG = DATA / "ingest.log"
INGEST_STATE = DATA / "ingest_state.json"
INGEST_EVENTS = DATA / "ingest_events.jsonl"
INGEST_TIMINGS = DATA / "ingest_timings.json"
WATCH_STATE = DATA / "watch_state.json"
PORT = int(os.environ.get("KB_DASH_PORT", "3090"))
HARNESS_CONTENT = Path(
    os.environ.get("KB_HARNESS_CONTENT", str(Path.home() / "Downloads" / "harness" / "content"))
)
OPENHARNESS_ROOT = Path(
    os.environ.get("KB_OPENHARNESS_ROOT", str(HARNESS_CONTENT / "OpenHarness-main"))
)
# Default OpenWiki/Graphify ingest root (symlink → harness corpus). Override via UI / state.raw_path / KB_RAW_ROOT.
DEFAULT_RAW_ROOT = KB / "raw"
OH_SETTINGS = Path.home() / ".openharness" / "settings.json"
OH_SESSIONS = Path.home() / ".openharness" / "data" / "sessions"
OH_SKILLS_BUNDLED = OPENHARNESS_ROOT / "src" / "openharness" / "skills" / "bundled" / "content"
SKILLS_NEEDED = ("plan", "debug", "diagnose", "test", "review", "harness-eval")
OH_BIN_CANDIDATES = [
    Path.home() / ".local" / "bin" / "oh",
    OPENHARNESS_ROOT / ".venv" / "bin" / "oh",
]
EXPECTED_MODEL = "gemma4:12b-it-qat"
DRYRUN_TTL_S = 60

CLOUD_IN_PER_M = 2.50
CLOUD_OUT_PER_M = 10.00

# Warn before accepting a raw root with this many top-level entries (needs confirm=true).
HUGE_TOP_LEVEL_WARN = 10_000
BROWSE_PAGE_DEFAULT = 400
BROWSE_PAGE_MAX = 1000

# Legacy alias — prefer get_raw_root()
RAW_ROOT = DEFAULT_RAW_ROOT

FIXED_SOURCES = {
    "openharness": OPENHARNESS_ROOT,
    "harness_content": HARNESS_CONTENT,
    "wiki_out": KB / "wiki",
    "graphify_out": KB / "graphify-out",
    "digit_aice_live": KB / "sources" / "digit_aice_live",
    "digit_aice_raw": KB / "sources" / "digit_aice_raw",
}

# Always shallow-scan these known large / corpus mounts (identity via resolve, not name).
ALWAYS_SHALLOW_PATHS = (
    DEFAULT_RAW_ROOT,
    HARNESS_CONTENT,
    OPENHARNESS_ROOT,
)

_JOB_LOCK = threading.Lock()
_PROC: subprocess.Popen | None = None
_JOB: dict = {
    "id": None,
    "status": "idle",
    "phase": "idle",
    "prompt": "",
    "skill": "",
    "max_turns": 3,
    "text": "",
    "stderr_tail": "",
    "started_at": None,
    "finished_at": None,
    "latency_ms": None,
    "tokens_in_est": 0,
    "tokens_out_est": 0,
    "pid": None,
    "ok": None,
    "error": None,
    "model": EXPECTED_MODEL,
}

_INGEST_LOCK = threading.RLock()
_INGEST_PROCS: dict[str, subprocess.Popen] = {}
_INGEST_QUEUE: queue.Queue = queue.Queue()
_INGEST_QUEUED: set[str] = set()
_INGEST_STOP = threading.Event()
_INGEST_RESUME = threading.Event()
_INGEST_RESUME.set()
_GPU_SEMAPHORE = threading.Semaphore(1)
_EVENT_SEQ = 0
_INGEST_JOB: dict = {
    "id": None,
    "status": "idle",
    "phase": "idle",
    "mode": "code",
    "raw": "",
    "output": str(KB / "graphify-out"),
    "total": 0,
    "done": 0,
    "failed": 0,
    "current": "",
    "current_index": 0,
    "started_at": None,
    "finished_at": None,
    "pid": None,
    "error": None,
    "log_tail": [],
    "eta_seconds": None,
    "eta_calibrating": True,
    "timing_samples": 0,
    "trigger": "manual",
    "workers": [
        {"id": "worker-a", "status": "idle", "repo": "", "stage": "idle", "eta_seconds": None},
        {"id": "worker-b", "status": "idle", "repo": "", "stage": "idle", "eta_seconds": None},
    ],
    "gpu": {"status": "idle", "repo": "", "queue_depth": 0},
    "approvals": [],
    "queue_depth": 0,
    "event_seq": 0,
    "outputs": {
        "repositories": 0,
        "graph_nodes": 0,
        "graph_edges": 0,
        "articles_written": 0,
        "cached_files": 0,
        "article_cache_hits": 0,
        "article_failures": 0,
    },
    "files": {
        "total_discovered": 0,
        "processed": 0,
        "cached_skipped": 0,
        "changed": 0,
        "remaining": 0,
    },
    "resources": {
        "cpu_lanes": 2,
        "parsers_per_lane": 4,
        "cpu_load_percent": 0,
        "dashboard_memory_mb": 0,
        "gpu_util_percent": 0,
        "gpu_memory_mb": 0,
        "gpu_power_w": 0,
        "gpu_energy_wh": 0,
        "cpu_energy_wh": None,
    },
}

_WATCH_LOCK = threading.Lock()
_WATCHER: dict = {
    "status": "starting",
    "interval_s": 30,
    "debounce_s": 5,
    "last_scan_at": None,
    "next_scan_at": None,
    "repos_checked": 0,
    "changed_repos": 0,
    "pending_code": 0,
    "pending_semantic": 0,
    "approvals": [],
    "error": None,
}


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ensure_state() -> dict:
    DATA.mkdir(parents=True, exist_ok=True)
    default = {
        "updated_at": utc_now(),
        "raw_path": str(DEFAULT_RAW_ROOT),
        "stages": [
            {"id": "openharness", "label": "OpenHarness harden (oh + Gemma QAT)", "status": "ready"},
            {"id": "provider", "label": "oh → Ollama gemma4:12b-it-qat", "status": "ready"},
            {"id": "permissions", "label": "Permission mode default (harden next)", "status": "ready"},
            {"id": "wiki_later", "label": "OpenWiki/Graphify (later, one repo)", "status": "pending"},
        ],
        "notes": "OpenHarness control surface. Binary: ~/.local/bin/oh · provider ollama.",
    }
    if not STATE.exists():
        STATE.write_text(json.dumps(default, indent=2) + "\n")
        return default
    data = json.loads(STATE.read_text())
    if "raw_path" not in data:
        data["raw_path"] = str(DEFAULT_RAW_ROOT)
    return data


def save_state(state: dict) -> None:
    DATA.mkdir(parents=True, exist_ok=True)
    state["updated_at"] = utc_now()
    STATE.write_text(json.dumps(state, indent=2) + "\n")


def normalize_fs_path(path_like: str | Path) -> Path:
    """Unify trailing slashes / relative ~ / symlinks into one resolved Path identity."""
    p = Path(str(path_like).strip()).expanduser()
    s = str(p)
    while len(s) > 1 and s.endswith(("/", "\\")):
        s = s[:-1]
    p = Path(s)
    if not p.is_absolute():
        raise ValueError("path must be absolute (or start with ~)")
    try:
        return p.resolve()
    except OSError:
        return Path(os.path.normpath(str(p)))


def same_path(a: str | Path, b: str | Path) -> bool:
    try:
        return normalize_fs_path(a) == normalize_fs_path(b)
    except (OSError, ValueError, RuntimeError):
        return os.path.normpath(str(a)).rstrip("/\\") == os.path.normpath(str(b)).rstrip("/\\")


def get_raw_root() -> Path:
    """Active raw corpus folder — always a normalized Path (trailing slash irrelevant)."""
    env = (os.environ.get("KB_RAW_ROOT") or "").strip()
    if env:
        try:
            return normalize_fs_path(env)
        except (OSError, ValueError, RuntimeError):
            return Path(env).expanduser()
    state = ensure_state()
    configured = (state.get("raw_path") or "").strip()
    if configured:
        try:
            return normalize_fs_path(configured)
        except (OSError, ValueError, RuntimeError):
            return Path(configured).expanduser()
    try:
        return normalize_fs_path(DEFAULT_RAW_ROOT)
    except (OSError, ValueError, RuntimeError):
        return DEFAULT_RAW_ROOT


def is_active_raw_root(path: str | Path) -> bool:
    """Identity check: is this path the configured raw root? (not name heuristics)."""
    return same_path(path, get_raw_root())


def should_shallow_scan(path: str | Path, force_shallow: bool = False) -> bool:
    """Shallow if forced, if identity matches active raw, or known huge corpus mounts."""
    if force_shallow:
        return True
    if is_active_raw_root(path):
        return True
    for fixed in ALWAYS_SHALLOW_PATHS:
        if same_path(path, fixed):
            return True
    return False


def source_map() -> dict[str, Path]:
    return {"raw": get_raw_root(), **FIXED_SOURCES}


def path_relation(new_path: Path, old_path: Path | None) -> str:
    """How new_path relates to previous raw root: same|nested|parent|sibling|new."""
    if old_path is None:
        return "new"
    try:
        new_r = normalize_fs_path(new_path)
        old_r = normalize_fs_path(old_path)
    except (OSError, ValueError, RuntimeError):
        return "new"
    if new_r == old_r:
        return "same"
    try:
        new_r.relative_to(old_r)
        return "nested"
    except ValueError:
        pass
    try:
        old_r.relative_to(new_r)
        return "parent"
    except ValueError:
        pass
    if new_r.parent == old_r.parent:
        return "sibling"
    return "new"


def count_top_level(path: Path, cap: int = HUGE_TOP_LEVEL_WARN + 1) -> dict:
    """Fast top-level count only — never recurses."""
    dirs = 0
    files = 0
    truncated = False
    try:
        for child in path.iterdir():
            if child.name.startswith("."):
                continue
            try:
                if child.is_dir():
                    dirs += 1
                elif child.is_file():
                    files += 1
            except OSError:
                continue
            if dirs + files >= cap:
                truncated = True
                break
    except OSError as e:
        return {"dirs": 0, "files": 0, "total": 0, "error": str(e), "truncated": False}
    return {"dirs": dirs, "files": files, "total": dirs + files, "truncated": truncated}


def validate_raw_path(path_str: str) -> tuple[Path | None, str | None]:
    """Accept absolute (or ~) directories under $HOME. Huge trees OK — shallow only."""
    raw = (path_str or "").strip()
    if not raw:
        return None, "path required"
    try:
        path = normalize_fs_path(raw)
    except (OSError, ValueError, RuntimeError) as e:
        return None, f"invalid path: {e}"

    home = Path.home().resolve()
    if path != home and not str(path).startswith(str(home) + os.sep):
        return None, f"path must be under {home} (safety)"

    if not path.exists():
        return None, f"does not exist: {path}"
    if not path.is_dir():
        return None, f"not a directory: {path}"
    return path, None


def _under_home(path: Path) -> bool:
    home = Path.home().resolve()
    try:
        resolved = normalize_fs_path(path)
    except (OSError, ValueError, RuntimeError):
        return False
    return resolved == home or str(resolved).startswith(str(home) + os.sep)


def browse_fs(
    path_str: str | None = None,
    show_files: bool = True,
    limit: int = BROWSE_PAGE_DEFAULT,
    offset: int = 0,
) -> dict:
    """List folder contents for the picker popup. Shallow + paginated — safe for huge trees."""
    home = Path.home().resolve()
    limit = max(50, min(int(limit or BROWSE_PAGE_DEFAULT), BROWSE_PAGE_MAX))
    offset = max(0, int(offset or 0))

    if path_str and str(path_str).strip():
        try:
            cur = normalize_fs_path(str(path_str).strip())
        except (OSError, ValueError, RuntimeError) as e:
            return {"ok": False, "error": f"invalid path: {e}"}
    else:
        try:
            cur = get_raw_root()
            if not cur.exists():
                cur = home
        except OSError:
            cur = home

    if not _under_home(cur):
        return {"ok": False, "error": f"path must be under {home}"}
    if not cur.exists():
        return {"ok": False, "error": f"does not exist: {cur}", "path": str(cur)}

    selected_file = None
    if not cur.is_dir():
        if cur.is_file():
            selected_file = str(cur)
            cur = cur.parent
        else:
            return {"ok": False, "error": f"not a directory: {cur}"}

    parent = cur.parent if cur != home else None
    if parent is not None and not _under_home(parent):
        parent = None

    is_raw = is_active_raw_root(cur)
    all_dirs: list[dict] = []
    all_files: list[dict] = []
    try:
        children = sorted(cur.iterdir(), key=lambda p: (not p.is_dir(), p.name.lower()))
    except OSError as e:
        return {"ok": False, "error": str(e), "path": str(cur)}

    for child in children:
        if child.name.startswith("."):
            continue
        try:
            is_dir = child.is_dir()
            is_file = child.is_file()
        except OSError:
            continue
        if is_dir:
            all_dirs.append({"name": child.name, "path": str(child), "type": "dir"})
        elif show_files and is_file:
            try:
                size = child.stat().st_size
            except OSError:
                size = 0
            all_files.append({"name": child.name, "path": str(child), "type": "file", "bytes": size})

    combined = all_dirs + all_files
    total_items = len(combined)
    page = combined[offset : offset + limit]
    dirs = [x for x in page if x["type"] == "dir"]
    files = [x for x in page if x["type"] == "file"]
    has_more = offset + limit < total_items
    next_offset = offset + limit if has_more else None

    try:
        default_raw = str(normalize_fs_path(DEFAULT_RAW_ROOT)) if DEFAULT_RAW_ROOT.exists() else str(DEFAULT_RAW_ROOT)
    except (OSError, ValueError, RuntimeError):
        default_raw = str(DEFAULT_RAW_ROOT)

    shortcuts = [
        {"name": "Home", "path": str(home)},
        {"name": "kb_data", "path": str(KB)},
        {"name": "raw (default)", "path": default_raw},
        {"name": "Downloads", "path": str(home / "Downloads")},
        {"name": "harness/content", "path": str(HARNESS_CONTENT)},
        {"name": "Documents", "path": str(home / "Documents")},
        {"name": "Active raw", "path": str(get_raw_root())},
    ]
    shortcuts = [s for s in shortcuts if Path(s["path"]).exists()]

    return {
        "ok": True,
        "path": str(cur),
        "parent": str(parent) if parent else None,
        "home": str(home),
        "dirs": dirs,
        "files": files if show_files else [],
        "dir_count": len(all_dirs),
        "file_count": len(all_files),
        "total_items": total_items,
        "offset": offset,
        "limit": limit,
        "has_more": has_more,
        "next_offset": next_offset,
        "truncated": has_more,
        "shallow_scan_active": is_raw or should_shallow_scan(cur),
        "is_active_raw": is_raw,
        "shortcuts": shortcuts,
        "selected_file": selected_file,
    }


def _corpus_from_scan(scan: dict) -> dict:
    return {
        "repos": scan.get("dirs") or 0,
        "top_level_files": scan.get("files") or 0,
        "bytes_top_level_files": scan.get("bytes") or 0,
        "mode": scan.get("mode") or "unknown",
        "shallow": bool(scan.get("shallow") or scan.get("mode") == "top_level_dirs"),
        "sample": (scan.get("sample") or [])[:12],
        "resolved": scan.get("resolved") or scan.get("path"),
    }


def set_raw_root(path_str: str | None, reset: bool = False, confirm: bool = False) -> dict:
    if reset:
        try:
            stored = str(normalize_fs_path(DEFAULT_RAW_ROOT)) if DEFAULT_RAW_ROOT.exists() else str(DEFAULT_RAW_ROOT)
        except (OSError, ValueError, RuntimeError):
            stored = str(DEFAULT_RAW_ROOT)
        state = ensure_state()
        prev = state.get("raw_path")
        state["raw_path"] = stored
        save_state(state)
        scan = scan_tree(get_raw_root(), force_shallow=True)
        append_activity(
            {
                "ts": utc_now(),
                "kind": "raw_set",
                "status": "ok",
                "prompt": f"reset raw → {stored}",
                "ok": True,
            }
        )
        return {
            "ok": True,
            "raw": str(get_raw_root()),
            "raw_resolved": str(get_raw_root()),
            "reset": True,
            "relation": path_relation(get_raw_root(), Path(prev)) if prev else "new",
            "shallow": True,
            "scan": scan,
            "corpus": _corpus_from_scan(scan),
        }

    raw = (path_str or "").strip()
    try:
        candidate = normalize_fs_path(raw)
        if candidate.is_file() and _under_home(candidate):
            raw = str(candidate.parent)
    except (OSError, ValueError, RuntimeError):
        pass

    path, err = validate_raw_path(raw)
    if err or path is None:
        return {"ok": False, "error": err or "invalid path"}

    state = ensure_state()
    prev_raw = (state.get("raw_path") or "").strip() or None
    relation = path_relation(path, Path(prev_raw) if prev_raw else None)

    counts = count_top_level(path)
    if counts.get("total", 0) >= HUGE_TOP_LEVEL_WARN and not confirm:
        return {
            "ok": False,
            "needs_confirm": True,
            "error": (
                f"Folder has {counts['total']}+ top-level items "
                f"(≥{HUGE_TOP_LEVEL_WARN}). Confirm to set as raw "
                f"(shallow scan only — will not recurse)."
            ),
            "top_level_count": counts["total"],
            "top_level_dirs": counts["dirs"],
            "top_level_files": counts["files"],
            "path": str(path),
            "relation": relation,
            "shallow": True,
        }

    warnings: list[str] = []
    if relation == "nested":
        warnings.append("New raw is nested inside the previous raw root — previous root replaced.")
    elif relation == "parent":
        warnings.append("New raw is a parent of the previous raw root — previous root replaced.")

    state["raw_path"] = str(path)
    save_state(state)
    scan = scan_tree(path, force_shallow=True)
    append_activity(
        {
            "ts": utc_now(),
            "kind": "raw_set",
            "status": "ok",
            "prompt": f"raw → {path} ({relation})",
            "ok": True,
        }
    )
    return {
        "ok": True,
        "raw": str(path),
        "raw_resolved": str(path),
        "reset": False,
        "relation": relation,
        "warnings": warnings,
        "shallow": True,
        "scan": scan,
        "dirs": scan.get("dirs") or 0,
        "top_level_count": counts["total"],
        "corpus": _corpus_from_scan(scan),
    }


def ingest_info() -> dict:
    raw = get_raw_root()
    scan = scan_tree(raw, force_shallow=True)
    resolved = str(raw)
    try:
        if raw.exists():
            resolved = str(normalize_fs_path(raw))
    except (OSError, ValueError, RuntimeError):
        pass
    corpus = _corpus_from_scan(scan)
    watcher_files = (
        watcher_snapshot().get("files", {})
        if "watcher_snapshot" in globals()
        else {}
    )
    corpus["files"] = watcher_files
    output_root = KB / "graphify-out"
    checkpoint_repos = 0
    cache_manifest_repos = 0
    article_files = 0
    if output_root.is_dir():
        for repo_out in output_root.iterdir():
            graph_dir = repo_out / "graphify-out"
            if (graph_dir / "graph.json").is_file():
                checkpoint_repos += 1
            if (graph_dir / "manifest.json").is_file():
                cache_manifest_repos += 1
            wiki_dir = graph_dir / "wiki"
            if wiki_dir.is_dir():
                article_files += sum(
                    1 for p in wiki_dir.glob("*.md") if p.name != "index.md"
                )
    return {
        "raw": str(raw),
        "raw_resolved": resolved,
        "raw_default": str(DEFAULT_RAW_ROOT),
        "raw_repos": corpus["repos"],
        "raw_exists": bool(scan.get("exists")),
        "shallow_scan_active": True,
        "scan": {**scan, "shallow": True},
        "corpus": corpus,
        "wiki_out": str(KB / "wiki"),
        "graphify_out": str(KB / "graphify-out"),
        "graphify_ready": bool(shutil.which("graphify")),
        "checkpoint_repos": checkpoint_repos,
        "cache_manifest_repos": cache_manifest_repos,
        "article_files": article_files,
        "cache_enabled": True,
        "layout_note": str(KB / "RAW.md"),
        "hint": (
            "Active raw is identity-matched (not by folder name). "
            "Any path set as raw is always shallow-scanned."
        ),
    }


def scan_tree(path: Path, limit: int = 80, force_shallow: bool = False) -> dict:
    """Walk a tree. Active raw root (and known corpora) are ALWAYS shallow — never rglob."""
    exists = Path(path).exists()
    if not exists:
        return {
            "exists": False,
            "path": str(path),
            "files": 0,
            "bytes": 0,
            "sample": [],
            "dirs": 0,
            "shallow": False,
            "mode": "missing",
        }

    try:
        real = normalize_fs_path(path)
    except (OSError, ValueError, RuntimeError):
        real = Path(path).resolve() if Path(path).exists() else Path(path)

    shallow = should_shallow_scan(real, force_shallow=force_shallow)

    files = 0
    total = 0
    sample: list[str] = []
    top_dirs: list[str] = []

    try:
        if shallow and real.is_dir():
            for child in sorted(real.iterdir(), key=lambda p: p.name.lower()):
                if child.name.startswith("."):
                    continue
                try:
                    if child.is_dir():
                        top_dirs.append(child.name)
                    elif child.is_file():
                        files += 1
                        try:
                            total += child.stat().st_size
                        except OSError:
                            pass
                except OSError:
                    continue
            return {
                "exists": True,
                "path": str(path),
                "resolved": str(real),
                "is_symlink": Path(path).is_symlink(),
                "files": files,
                "dirs": len(top_dirs),
                "bytes": total,
                "sample": top_dirs[:60],
                "mode": "top_level_dirs",
                "shallow": True,
                "is_active_raw": is_active_raw_root(real),
            }

        for p in real.rglob("*"):
            if not p.is_file():
                continue
            if any(part in {".git", "node_modules", "dist", ".next", ".venv"} for part in p.parts):
                continue
            files += 1
            try:
                total += p.stat().st_size
            except OSError:
                pass
            if len(sample) < limit:
                sample.append(str(p.relative_to(real)))
    except OSError as e:
        return {
            "exists": True,
            "path": str(path),
            "error": str(e),
            "files": 0,
            "bytes": 0,
            "sample": [],
            "dirs": 0,
            "shallow": shallow,
            "mode": "error",
        }
    return {
        "exists": True,
        "path": str(path),
        "resolved": str(real),
        "is_symlink": Path(path).is_symlink(),
        "files": files,
        "dirs": 0,
        "bytes": total,
        "sample": sample[:40],
        "mode": "files",
        "shallow": False,
        "is_active_raw": is_active_raw_root(real),
    }


def read_telemetry(limit: int = 200) -> list[dict]:
    if not TELEMETRY.exists():
        return []
    rows = []
    for line in TELEMETRY.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows[-limit:]


def telemetry_summary(rows: list[dict]) -> dict:
    tin = sum(int(r.get("tokens_in") or 0) for r in rows)
    tout = sum(int(r.get("tokens_out") or 0) for r in rows)
    lat = [float(r["latency_ms"]) for r in rows if r.get("latency_ms") is not None]
    cloud = (tin / 1e6) * CLOUD_IN_PER_M + (tout / 1e6) * CLOUD_OUT_PER_M
    return {
        "events": len(rows),
        "tokens_in": tin,
        "tokens_out": tout,
        "tokens_total": tin + tout,
        "latency_ms_avg": round(sum(lat) / len(lat), 1) if lat else 0,
        "latency_ms_p95": round(sorted(lat)[int(len(lat) * 0.95)] if lat else 0, 1) if lat else 0,
        "est_cloud_usd": round(cloud, 4),
        "est_local_usd": 0.0,
        "savings_usd": round(cloud, 4),
    }


def ollama_ps() -> dict:
    try:
        with urllib.request.urlopen("http://127.0.0.1:11434/api/ps", timeout=2) as resp:
            data = json.loads(resp.read().decode())
        models = data.get("models") or []
        if not models:
            return {"hot": None}
        m = models[0]
        return {
            "hot": m.get("name"),
            "size_vram": m.get("size_vram") or m.get("size"),
            "context_length": m.get("context_length"),
        }
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return {"hot": None, "error": "ollama unreachable"}


def resolve_oh_bin() -> Path | None:
    for p in OH_BIN_CANDIDATES:
        if p.is_file() or p.is_symlink():
            try:
                if p.resolve().is_file():
                    return p.resolve()
            except OSError:
                continue
    return None


def openharness_status() -> dict:
    oh_bin = resolve_oh_bin()
    settings: dict = {}
    if OH_SETTINGS.is_file():
        try:
            settings = json.loads(OH_SETTINGS.read_text())
        except json.JSONDecodeError:
            settings = {"error": "settings.json unreadable"}

    active = settings.get("active_profile") or ""
    model = settings.get("model") or ""
    base_url = settings.get("base_url") or ""
    ctx = settings.get("context_window_tokens")
    auto_compact = settings.get("auto_compact_threshold_tokens")
    perm = settings.get("permission") or {}
    if isinstance(perm, dict):
        perm_mode = perm.get("mode") or perm.get("default_mode") or "default"
    else:
        perm_mode = str(perm) if perm else "default"

    gpu = ollama_ps()
    hot = (gpu.get("hot") or "") or ""
    hot_bare = hot.replace(":latest", "")
    model_match = bool(hot) and (
        EXPECTED_MODEL in hot_bare or hot_bare.startswith(EXPECTED_MODEL.split(":")[0])
    )
    # Prefer exact tag match
    if hot_bare and EXPECTED_MODEL not in hot_bare and hot_bare != EXPECTED_MODEL:
        model_match = hot_bare == EXPECTED_MODEL or hot.startswith(EXPECTED_MODEL)

    base_ok = "11434" in str(base_url)
    profile_ok = active == "ollama"
    bin_ok = oh_bin is not None

    warnings = []
    if not bin_ok:
        warnings.append("oh binary missing (~/.local/bin/oh)")
    if not profile_ok:
        warnings.append(f"active_profile={active!r} (want ollama)")
    if not base_ok:
        warnings.append(f"base_url={base_url!r} (want :11434)")
    if not hot:
        warnings.append("no Ollama model in VRAM")
    elif EXPECTED_MODEL not in hot and hot_bare != EXPECTED_MODEL:
        warnings.append(f"hot model {hot!r} != {EXPECTED_MODEL}")

    if bin_ok and profile_ok and base_ok and (EXPECTED_MODEL in hot or hot_bare == EXPECTED_MODEL):
        readiness = "ready"
    elif bin_ok and profile_ok and base_ok:
        readiness = "warn"
    else:
        readiness = "not_ready"

    version = None
    if oh_bin:
        try:
            r = subprocess.run(
                [str(oh_bin), "--version"],
                capture_output=True,
                text=True,
                timeout=5,
            )
            version = (r.stdout or r.stderr or "").strip().splitlines()[:1]
            version = version[0] if version else None
        except (OSError, subprocess.TimeoutExpired):
            version = None

    return {
        "readiness": readiness,
        "warnings": warnings,
        "oh_bin": str(oh_bin) if oh_bin else None,
        "oh_version": version,
        "settings_path": str(OH_SETTINGS),
        "active_profile": active,
        "model": model,
        "base_url": base_url,
        "context_window_tokens": ctx,
        "auto_compact_threshold_tokens": auto_compact,
        "permission_mode": perm_mode,
        "expected_model": EXPECTED_MODEL,
        "openharness_root": str(OPENHARNESS_ROOT),
        "openharness_exists": OPENHARNESS_ROOT.is_dir(),
        "gpu": gpu,
        "model_match": EXPECTED_MODEL in hot or hot_bare == EXPECTED_MODEL,
    }


def _parse_dryrun(text: str) -> dict:
    level = None
    m = re.search(r"level:\s*(\w+)", text, re.I)
    if m:
        level = m.group(1)
    tools = None
    mt = re.search(r"built-in tools:\s*(\d+)", text, re.I)
    if mt:
        tools = int(mt.group(1))
    skills = None
    ms = re.search(r"skills:\s*(\d+)", text, re.I)
    if ms:
        skills = int(ms.group(1))
    model = None
    mm = re.search(r"model:\s*(\S+)", text, re.I)
    if mm:
        model = mm.group(1)
    profile = None
    mp = re.search(r"profile:\s*(\S+)", text, re.I)
    if mp:
        profile = mp.group(1)
    next_actions = []
    if "next actions:" in text.lower():
        for line in text.splitlines():
            s = line.strip()
            if s.startswith("- ") and ("oh " in s or "run" in s.lower() or "You can" in s):
                next_actions.append(s[2:])
    return {
        "level": level,
        "tools": tools,
        "skills": skills,
        "model": model,
        "profile": profile,
        "next_actions": next_actions[:5],
    }


def run_oh_dryrun(force: bool = False) -> dict:
    DATA.mkdir(parents=True, exist_ok=True)
    if not force and DRYRUN_CACHE.is_file():
        try:
            cached = json.loads(DRYRUN_CACHE.read_text())
            age = time.time() - float(cached.get("ts_epoch") or 0)
            if age < DRYRUN_TTL_S and cached.get("ok") is not None:
                cached["cached"] = True
                cached["age_s"] = round(age, 1)
                return cached
        except (json.JSONDecodeError, OSError, TypeError, ValueError):
            pass

    oh_bin = resolve_oh_bin()
    if not oh_bin:
        out = {
            "ok": False,
            "error": "oh binary not found",
            "ts": utc_now(),
            "ts_epoch": time.time(),
            "cached": False,
        }
        DRYRUN_CACHE.write_text(json.dumps(out, indent=2) + "\n")
        return out

    try:
        proc = subprocess.run(
            [str(oh_bin), "--dry-run", "-p", "ping"],
            capture_output=True,
            text=True,
            timeout=25,
            cwd=str(OPENHARNESS_ROOT) if OPENHARNESS_ROOT.is_dir() else None,
        )
        text = (proc.stdout or "") + (proc.stderr or "")
        parsed = _parse_dryrun(text)
        out = {
            "ok": proc.returncode == 0,
            "returncode": proc.returncode,
            "ts": utc_now(),
            "ts_epoch": time.time(),
            "cached": False,
            "parsed": parsed,
            "snippet": "\n".join(text.splitlines()[:40]),
        }
    except subprocess.TimeoutExpired:
        out = {
            "ok": False,
            "error": "dry-run timeout",
            "ts": utc_now(),
            "ts_epoch": time.time(),
            "cached": False,
        }
    except OSError as e:
        out = {
            "ok": False,
            "error": str(e),
            "ts": utc_now(),
            "ts_epoch": time.time(),
            "cached": False,
        }
    DRYRUN_CACHE.write_text(json.dumps(out, indent=2) + "\n")
    return out


def _est_tokens(text: str) -> int:
    return max(1, len(text or "") // 4) if text else 0


def append_activity(event: dict) -> None:
    DATA.mkdir(parents=True, exist_ok=True)
    with ACTIVITY.open("a") as f:
        f.write(json.dumps(event) + "\n")


def append_telemetry(event: dict) -> None:
    DATA.mkdir(parents=True, exist_ok=True)
    with TELEMETRY.open("a") as f:
        f.write(json.dumps(event) + "\n")


def read_activity(limit: int = 40) -> list[dict]:
    if not ACTIVITY.exists():
        return []
    rows = []
    for line in ACTIVITY.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows[-limit:]


def list_oh_skills() -> dict:
    skills = []
    # Bundled markdown skills
    if OH_SKILLS_BUNDLED.is_dir():
        for p in sorted(OH_SKILLS_BUNDLED.glob("*.md")):
            name = p.stem
            desc = ""
            try:
                for line in p.read_text(errors="ignore").splitlines()[:30]:
                    if line.startswith("#"):
                        continue
                    if line.strip():
                        desc = line.strip()[:160]
                        break
            except OSError:
                pass
            skills.append(
                {
                    "name": name,
                    "source": "bundled",
                    "needed": name in SKILLS_NEEDED,
                    "path": str(p),
                    "description": desc,
                }
            )
    # .claude skills (harness-eval, pr-merge)
    claude_skills = OPENHARNESS_ROOT / ".claude" / "skills"
    if claude_skills.is_dir():
        for d in sorted(claude_skills.iterdir()):
            skill_md = d / "SKILL.md"
            if not skill_md.is_file():
                continue
            desc = ""
            try:
                text = skill_md.read_text(errors="ignore")
                for line in text.splitlines():
                    if line.strip() and not line.startswith("#") and not line.startswith("---"):
                        desc = line.strip()[:160]
                        break
            except OSError:
                pass
            skills.append(
                {
                    "name": d.name,
                    "source": "claude",
                    "needed": d.name in SKILLS_NEEDED,
                    "path": str(skill_md),
                    "description": desc,
                }
            )
    needed = [s for s in skills if s["needed"]]
    return {
        "skills": skills,
        "needed": needed,
        "needed_names": list(SKILLS_NEEDED),
        "count": len(skills),
    }


def list_recent_sessions(limit: int = 12) -> list[dict]:
    if not OH_SESSIONS.is_dir():
        return []
    rows = []
    for latest in OH_SESSIONS.rglob("latest.json"):
        try:
            d = json.loads(latest.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        usage = d.get("usage") or {}
        rows.append(
            {
                "session_id": d.get("session_id"),
                "cwd": d.get("cwd"),
                "model": d.get("model"),
                "summary": (d.get("summary") or "")[:200],
                "message_count": d.get("message_count"),
                "created_at": d.get("created_at"),
                "input_tokens": usage.get("input_tokens"),
                "output_tokens": usage.get("output_tokens"),
                "path": str(latest),
            }
        )
    rows.sort(key=lambda r: float(r.get("created_at") or 0), reverse=True)
    return rows[:limit]


def job_snapshot() -> dict:
    with _JOB_LOCK:
        return dict(_JOB)


def _set_job(**kwargs) -> None:
    with _JOB_LOCK:
        _JOB.update(kwargs)


def _parse_oh_stdout(raw_out: str, err: str) -> str:
    text = ""
    try:
        parsed = json.loads(raw_out) if raw_out else None
        if isinstance(parsed, dict):
            text = parsed.get("text") or parsed.get("result") or raw_out
        else:
            text = raw_out
    except json.JSONDecodeError:
        text = raw_out or err
    return text if isinstance(text, str) else str(text)


def _job_worker(prompt: str, max_turns: int, skill: str | None, job_id: str) -> None:
    global _PROC
    oh_bin = resolve_oh_bin()
    if not oh_bin:
        _set_job(status="error", phase="error", error="oh binary not found", ok=False, finished_at=utc_now())
        return

    full_prompt = prompt
    if skill:
        full_prompt = f"Use skill `{skill}` if relevant. {prompt}"

    started = time.time()
    _set_job(phase="starting", status="running", error=None)
    append_activity(
        {
            "ts": utc_now(),
            "kind": "run",
            "status": "running",
            "job_id": job_id,
            "prompt": full_prompt[:300],
            "skill": skill or "",
            "max_turns": max_turns,
            "model": EXPECTED_MODEL,
        }
    )

    try:
        proc = subprocess.Popen(
            [
                str(oh_bin),
                "-p",
                full_prompt,
                "--max-turns",
                str(max_turns),
                "--output-format",
                "json",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            cwd=str(OPENHARNESS_ROOT) if OPENHARNESS_ROOT.is_dir() else None,
            start_new_session=True,
        )
        with _JOB_LOCK:
            _PROC = proc
            _JOB["pid"] = proc.pid
            _JOB["phase"] = "inferencing"
            _JOB["status"] = "running"

        try:
            raw_out, err = proc.communicate(timeout=180)
        except subprocess.TimeoutExpired:
            proc.kill()
            raw_out, err = proc.communicate()
            elapsed_ms = round((time.time() - started) * 1000, 1)
            _set_job(
                status="error",
                phase="timeout",
                ok=False,
                error="oh run timed out (180s)",
                latency_ms=elapsed_ms,
                finished_at=utc_now(),
                stderr_tail=(err or "")[-800:],
            )
            append_activity(
                {
                    "ts": utc_now(),
                    "kind": "run_done",
                    "status": "timeout",
                    "job_id": job_id,
                    "prompt": prompt[:200],
                    "ok": False,
                }
            )
            return

        elapsed_ms = round((time.time() - started) * 1000, 1)
        text = _parse_oh_stdout((raw_out or "").strip(), (err or "").strip())
        tin = _est_tokens(full_prompt)
        tout = _est_tokens(text)
        ok = proc.returncode == 0
        # If user stopped/paused-to-kill, returncode may be negative
        with _JOB_LOCK:
            was_stopped = _JOB.get("status") == "stopped"
        status = "stopped" if was_stopped else ("done" if ok else "error")
        _set_job(
            status=status,
            phase="done" if status == "done" else status,
            ok=ok and not was_stopped,
            text=text[:4000],
            stderr_tail=(err or "")[-800:],
            latency_ms=elapsed_ms,
            tokens_in_est=tin,
            tokens_out_est=tout,
            finished_at=utc_now(),
            error=None if ok else (err or "oh failed")[:400],
            pid=None,
        )
        append_activity(
            {
                "ts": utc_now(),
                "kind": "run_done",
                "status": "ok" if ok and not was_stopped else status,
                "job_id": job_id,
                "prompt": prompt[:200],
                "skill": skill or "",
                "latency_ms": elapsed_ms,
                "tokens_in": tin,
                "tokens_out": tout,
                "preview": text[:240],
                "ok": ok and not was_stopped,
            }
        )
        if ok and not was_stopped:
            append_telemetry(
                {
                    "ts": utc_now(),
                    "agent": "oh",
                    "model": EXPECTED_MODEL,
                    "task": (skill or "run")[:80],
                    "tokens_in": tin,
                    "tokens_out": tout,
                    "latency_ms": elapsed_ms,
                    "local": True,
                }
            )
    except OSError as e:
        _set_job(status="error", phase="error", ok=False, error=str(e), finished_at=utc_now())
    finally:
        with _JOB_LOCK:
            _PROC = None


def start_oh_job(prompt: str, max_turns: int = 3, skill: str | None = None) -> dict:
    prompt = (prompt or "").strip()
    if not prompt:
        return {"ok": False, "error": "prompt required", "job": job_snapshot()}
    if not resolve_oh_bin():
        return {"ok": False, "error": "oh binary not found", "job": job_snapshot()}
    max_turns = max(1, min(int(max_turns or 3), 12))
    skill_s = (skill or "").strip() or None

    with _JOB_LOCK:
        if _JOB["status"] in ("running", "paused"):
            return {"ok": False, "error": "job already active — pause/stop first", "job": dict(_JOB)}
        job_id = f"job-{int(time.time())}"
        _JOB.update(
            {
                "id": job_id,
                "status": "running",
                "phase": "starting",
                "prompt": prompt[:500],
                "skill": skill_s or "",
                "max_turns": max_turns,
                "text": "",
                "stderr_tail": "",
                "started_at": utc_now(),
                "finished_at": None,
                "latency_ms": None,
                "tokens_in_est": _est_tokens(prompt),
                "tokens_out_est": 0,
                "pid": None,
                "ok": None,
                "error": None,
                "model": EXPECTED_MODEL,
            }
        )

    t = threading.Thread(
        target=_job_worker,
        args=(prompt, max_turns, skill_s, job_id),
        daemon=True,
    )
    t.start()
    return {"ok": True, "job": job_snapshot()}


def pause_oh_job() -> dict:
    global _PROC
    with _JOB_LOCK:
        proc = _PROC
        if _JOB["status"] != "running" or proc is None or proc.poll() is not None:
            return {"ok": False, "error": "no running job to pause", "job": dict(_JOB)}
        try:
            os.kill(proc.pid, signal.SIGSTOP)
            _JOB["status"] = "paused"
            _JOB["phase"] = "paused"
        except OSError as e:
            return {"ok": False, "error": str(e), "job": dict(_JOB)}
    append_activity({"ts": utc_now(), "kind": "pause", "status": "paused", "job_id": _JOB.get("id")})
    return {"ok": True, "job": job_snapshot()}


def resume_oh_job() -> dict:
    global _PROC
    with _JOB_LOCK:
        proc = _PROC
        if _JOB["status"] != "paused" or proc is None:
            return {"ok": False, "error": "no paused job to resume", "job": dict(_JOB)}
        try:
            os.kill(proc.pid, signal.SIGCONT)
            _JOB["status"] = "running"
            _JOB["phase"] = "inferencing"
        except OSError as e:
            return {"ok": False, "error": str(e), "job": dict(_JOB)}
    append_activity({"ts": utc_now(), "kind": "resume", "status": "running", "job_id": _JOB.get("id")})
    return {"ok": True, "job": job_snapshot()}


def stop_oh_job() -> dict:
    global _PROC
    with _JOB_LOCK:
        proc = _PROC
        if proc is None or _JOB["status"] not in ("running", "paused"):
            return {"ok": False, "error": "no active job to stop", "job": dict(_JOB)}
        was_paused = _JOB["status"] == "paused"
        _JOB["status"] = "stopped"
        _JOB["phase"] = "stopped"
        try:
            if was_paused:
                try:
                    os.kill(proc.pid, signal.SIGCONT)
                except OSError:
                    pass
            proc.terminate()
        except OSError as e:
            return {"ok": False, "error": str(e), "job": dict(_JOB)}
    append_activity({"ts": utc_now(), "kind": "stop", "status": "stopped", "job_id": job_snapshot().get("id")})
    return {"ok": True, "job": job_snapshot()}


def run_oh_task(prompt: str, max_turns: int = 3, skill: str | None = None) -> dict:
    """Sync convenience wrapper — prefer start_oh_job for the UI."""
    started = start_oh_job(prompt, max_turns=max_turns, skill=skill)
    if not started.get("ok"):
        return started
    # Wait until job settles
    deadline = time.time() + 185
    while time.time() < deadline:
        snap = job_snapshot()
        if snap.get("status") not in ("running", "paused", "starting"):
            return {
                "ok": bool(snap.get("ok")),
                "returncode": 0 if snap.get("ok") else 1,
                "ts": snap.get("finished_at") or utc_now(),
                "latency_ms": snap.get("latency_ms"),
                "prompt": snap.get("prompt"),
                "skill": snap.get("skill"),
                "max_turns": snap.get("max_turns"),
                "text": snap.get("text") or "",
                "tokens_in_est": snap.get("tokens_in_est") or 0,
                "tokens_out_est": snap.get("tokens_out_est") or 0,
                "stderr_tail": snap.get("stderr_tail") or "",
                "model": EXPECTED_MODEL,
                "error": snap.get("error"),
                "job": snap,
            }
        time.sleep(0.25)
    return {"ok": False, "error": "timed out waiting for job", "job": job_snapshot()}


def ingest_job_snapshot() -> dict:
    with _INGEST_LOCK:
        snap = dict(_INGEST_JOB)
        snap["log_tail"] = list(_INGEST_JOB.get("log_tail") or [])
        return snap


def _set_ingest_job(**kwargs) -> None:
    with _INGEST_LOCK:
        _INGEST_JOB.update(kwargs)


def _ingest_log(message: str) -> None:
    line = f"{utc_now()}  {message}"
    DATA.mkdir(parents=True, exist_ok=True)
    with INGEST_LOG.open("a") as f:
        f.write(line + "\n")
    with _INGEST_LOCK:
        tail = list(_INGEST_JOB.get("log_tail") or [])
        tail.append(line)
        _INGEST_JOB["log_tail"] = tail[-120:]


def _safe_repo_name(name: str) -> str:
    clean = re.sub(r"[^A-Za-z0-9._-]+", "-", name).strip(".-")
    return clean or "repo"


def _ingest_worker(
    repos: list[Path],
    mode: str,
    max_workers: int,
    job_id: str,
) -> None:
    global _INGEST_PROC
    graphify_bin = shutil.which("graphify")
    if not graphify_bin:
        _set_ingest_job(
            status="error",
            phase="error",
            error="graphify binary not found",
            finished_at=utc_now(),
        )
        return

    output_root = KB / "graphify-out"
    output_root.mkdir(parents=True, exist_ok=True)
    _ingest_log(
        f"START {job_id} · mode={mode} · repos={len(repos)} · raw={get_raw_root()}"
    )

    for index, repo in enumerate(repos, start=1):
        with _INGEST_LOCK:
            if _INGEST_JOB["status"] == "stopped":
                break
            _INGEST_JOB.update(
                {
                    "phase": "indexing",
                    "current": repo.name,
                    "current_index": index,
                    "pid": None,
                }
            )

        repo_out = output_root / _safe_repo_name(repo.name)
        repo_out.mkdir(parents=True, exist_ok=True)
        cmd = [
            graphify_bin,
            "extract",
            str(repo),
            "--out",
            str(repo_out),
            "--max-workers",
            str(max_workers),
        ]
        if mode == "semantic":
            cmd.extend(
                [
                    "--backend",
                    "ollama",
                    "--model",
                    EXPECTED_MODEL,
                    "--max-concurrency",
                    "1",
                    "--token-budget",
                    "4000",
                ]
            )
        else:
            cmd.extend(["--code-only", "--no-cluster"])

        _ingest_log(f"[{index}/{len(repos)}] {repo.name} · starting")
        try:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                start_new_session=True,
            )
            with _INGEST_LOCK:
                _INGEST_PROC = proc
                _INGEST_JOB["pid"] = proc.pid
            output, _ = proc.communicate()
            for line in (output or "").splitlines()[-30:]:
                if line.strip():
                    _ingest_log(f"{repo.name} · {line.strip()[:500]}")

            with _INGEST_LOCK:
                stopped = _INGEST_JOB["status"] == "stopped"
            if stopped:
                _ingest_log(f"[{index}/{len(repos)}] {repo.name} · stopped")
                break
            if proc.returncode == 0:
                with _INGEST_LOCK:
                    _INGEST_JOB["done"] += 1
                _ingest_log(f"[{index}/{len(repos)}] {repo.name} · complete")
            else:
                with _INGEST_LOCK:
                    _INGEST_JOB["failed"] += 1
                _ingest_log(
                    f"[{index}/{len(repos)}] {repo.name} · failed ({proc.returncode})"
                )
        except OSError as e:
            with _INGEST_LOCK:
                _INGEST_JOB["failed"] += 1
            _ingest_log(f"[{index}/{len(repos)}] {repo.name} · error: {e}")
        finally:
            with _INGEST_LOCK:
                _INGEST_PROC = None
                _INGEST_JOB["pid"] = None

    with _INGEST_LOCK:
        stopped = _INGEST_JOB["status"] == "stopped"
        if not stopped:
            _INGEST_JOB["status"] = "done"
            _INGEST_JOB["phase"] = "complete"
        _INGEST_JOB["current"] = ""
        _INGEST_JOB["pid"] = None
        _INGEST_JOB["finished_at"] = utc_now()
        done = _INGEST_JOB["done"]
        failed = _INGEST_JOB["failed"]
    _ingest_log(f"FINISH {job_id} · done={done} · failed={failed}")
    append_activity(
        {
            "ts": utc_now(),
            "kind": "ingest_done",
            "status": "stopped" if stopped else "ok",
            "prompt": f"Graphify indexed {done}/{len(repos)} repos; {failed} failed",
            "ok": not stopped and failed == 0,
        }
    )


def start_ingest_job(
    mode: str = "code",
    max_workers: int = 4,
    max_repos: int = 0,
) -> dict:
    mode = "semantic" if mode == "semantic" else "code"
    max_workers = max(1, min(int(max_workers or 4), 16))
    max_repos = max(0, int(max_repos or 0))
    raw = get_raw_root()
    if not raw.is_dir():
        return {"ok": False, "error": f"raw folder missing: {raw}"}
    if not shutil.which("graphify"):
        return {"ok": False, "error": "graphify is not installed"}

    repos = sorted(
        [p for p in raw.iterdir() if p.is_dir() and not p.name.startswith(".")],
        key=lambda p: p.name.lower(),
    )
    if max_repos:
        repos = repos[:max_repos]
    if not repos:
        return {"ok": False, "error": "raw folder has no top-level repository folders"}

    with _INGEST_LOCK:
        if _INGEST_JOB["status"] in ("running", "paused"):
            return {
                "ok": False,
                "error": "ingestion already active",
                "job": dict(_INGEST_JOB),
            }
        job_id = f"ingest-{int(time.time())}"
        _INGEST_JOB.update(
            {
                "id": job_id,
                "status": "running",
                "phase": "preparing",
                "mode": mode,
                "raw": str(raw),
                "output": str(KB / "graphify-out"),
                "total": len(repos),
                "done": 0,
                "failed": 0,
                "current": "",
                "current_index": 0,
                "started_at": utc_now(),
                "finished_at": None,
                "pid": None,
                "error": None,
                "log_tail": [],
            }
        )

    append_activity(
        {
            "ts": utc_now(),
            "kind": "ingest",
            "status": "running",
            "prompt": f"Graphify {mode} index · {len(repos)} repos · {raw}",
            "ok": True,
        }
    )
    thread = threading.Thread(
        target=_ingest_worker,
        args=(repos, mode, max_workers, job_id),
        daemon=True,
    )
    thread.start()
    return {"ok": True, "job": ingest_job_snapshot()}


def pause_ingest_job() -> dict:
    global _INGEST_PROC
    with _INGEST_LOCK:
        proc = _INGEST_PROC
        if _INGEST_JOB["status"] != "running":
            return {"ok": False, "error": "no running ingestion", "job": dict(_INGEST_JOB)}
        if proc is not None and proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGSTOP)
            except OSError as e:
                return {"ok": False, "error": str(e), "job": dict(_INGEST_JOB)}
        _INGEST_JOB["status"] = "paused"
        _INGEST_JOB["phase"] = "paused"
    _ingest_log("PAUSE requested")
    return {"ok": True, "job": ingest_job_snapshot()}


def resume_ingest_job() -> dict:
    global _INGEST_PROC
    with _INGEST_LOCK:
        proc = _INGEST_PROC
        if _INGEST_JOB["status"] != "paused":
            return {"ok": False, "error": "no paused ingestion", "job": dict(_INGEST_JOB)}
        if proc is not None and proc.poll() is None:
            try:
                os.killpg(proc.pid, signal.SIGCONT)
            except OSError as e:
                return {"ok": False, "error": str(e), "job": dict(_INGEST_JOB)}
        _INGEST_JOB["status"] = "running"
        _INGEST_JOB["phase"] = "indexing"
    _ingest_log("RESUME requested")
    return {"ok": True, "job": ingest_job_snapshot()}


def stop_ingest_job() -> dict:
    global _INGEST_PROC
    with _INGEST_LOCK:
        proc = _INGEST_PROC
        if _INGEST_JOB["status"] not in ("running", "paused"):
            return {"ok": False, "error": "no active ingestion", "job": dict(_INGEST_JOB)}
        was_paused = _INGEST_JOB["status"] == "paused"
        _INGEST_JOB["status"] = "stopped"
        _INGEST_JOB["phase"] = "stopped"
        if proc is not None and proc.poll() is None:
            try:
                if was_paused:
                    os.killpg(proc.pid, signal.SIGCONT)
                os.killpg(proc.pid, signal.SIGTERM)
            except OSError as e:
                return {"ok": False, "error": str(e), "job": dict(_INGEST_JOB)}
    _ingest_log("STOP requested")
    return {"ok": True, "job": ingest_job_snapshot()}


# ---------------------------------------------------------------------------
# Continuous ingestion coordinator (overrides the original sequential helpers)
# ---------------------------------------------------------------------------

CODE_EXTENSIONS = {
    ".py", ".pyi", ".js", ".jsx", ".ts", ".tsx", ".mjs", ".cjs", ".go",
    ".rs", ".java", ".kt", ".kts", ".rb", ".php", ".swift", ".c", ".h",
    ".cc", ".cpp", ".cxx", ".hpp", ".cs", ".scala", ".sh", ".bash", ".zsh",
    ".fish", ".lua", ".r", ".dart", ".ex", ".exs", ".erl", ".hrl", ".fs",
    ".fsx", ".vue", ".svelte", ".sol", ".sql",
}
SEMANTIC_EXTENSIONS = {
    ".md", ".mdx", ".txt", ".rst", ".adoc", ".pdf", ".doc", ".docx",
    ".ppt", ".pptx", ".xls", ".xlsx", ".csv", ".ipynb", ".png", ".jpg",
    ".jpeg", ".webp", ".gif", ".svg", ".mp3", ".wav", ".mp4", ".mov",
}
WATCH_SKIP_DIRS = {
    ".git", ".venv", "node_modules", "dist", "build", ".next",
    "graphify-out", "__pycache__", ".cache", "target",
}
_WATCH_PENDING_CODE: set[str] = set()


def _atomic_json_write(path: Path, payload: object) -> None:
    DATA.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    tmp.replace(path)


def _worker_template(worker_id: str) -> dict:
    return {
        "id": worker_id,
        "status": "idle",
        "repo": "",
        "stage": "idle",
        "mode": "",
        "started_at": None,
        "elapsed_s": 0,
        "eta_seconds": None,
        "files": {"total": 0, "code": 0, "semantic": 0, "other": 0},
        "file_progress": {"current": 0, "total": 0, "cache_hits": 0, "changed": 0},
        "last_message": "",
    }


def _persist_ingest_locked() -> None:
    payload = dict(_INGEST_JOB)
    payload["workers"] = [dict(w) for w in _INGEST_JOB.get("workers") or []]
    payload["gpu"] = dict(_INGEST_JOB.get("gpu") or {})
    payload["log_tail"] = list(_INGEST_JOB.get("log_tail") or [])
    payload["queue_items"] = sorted(_INGEST_QUEUED)
    _atomic_json_write(INGEST_STATE, payload)


def _load_ingest_state() -> None:
    global _EVENT_SEQ
    DATA.mkdir(parents=True, exist_ok=True)
    if INGEST_STATE.exists():
        try:
            saved = json.loads(INGEST_STATE.read_text())
        except (OSError, json.JSONDecodeError):
            saved = {}
        if isinstance(saved, dict):
            with _INGEST_LOCK:
                for key in (
                    "id", "mode", "raw", "output", "total", "done", "failed",
                    "started_at", "finished_at", "trigger", "event_seq",
                ):
                    if key in saved:
                        _INGEST_JOB[key] = saved[key]
                for key in ("outputs", "files", "resources"):
                    if isinstance(saved.get(key), dict):
                        _INGEST_JOB[key] = dict(saved[key])
                if saved.get("status") in ("running", "paused"):
                    _INGEST_JOB["status"] = "interrupted"
                    _INGEST_JOB["phase"] = "recoverable"
                    _INGEST_JOB["error"] = (
                        "Dashboard restarted during ingestion. Start again to resume "
                        "incrementally from Graphify manifests."
                    )
                else:
                    _INGEST_JOB["status"] = saved.get("status") or "idle"
                    _INGEST_JOB["phase"] = saved.get("phase") or "idle"
                _INGEST_JOB["workers"] = [
                    _worker_template("worker-a"),
                    _worker_template("worker-b"),
                ]
                _INGEST_JOB["gpu"] = {"status": "idle", "repo": "", "queue_depth": 0}
                _INGEST_JOB["log_tail"] = list(saved.get("log_tail") or [])[-120:]
                _EVENT_SEQ = int(saved.get("event_seq") or 0)
    if INGEST_EVENTS.exists() and not _EVENT_SEQ:
        for line in INGEST_EVENTS.read_text(errors="ignore").splitlines()[-20:]:
            try:
                _EVENT_SEQ = max(_EVENT_SEQ, int(json.loads(line).get("seq") or 0))
            except (json.JSONDecodeError, ValueError):
                continue


def _emit_ingest_event(
    kind: str,
    message: str,
    *,
    worker: str = "",
    repo: str = "",
    stage: str = "",
    resource: str = "",
    level: str = "info",
    data: dict | None = None,
) -> dict:
    global _EVENT_SEQ
    with _INGEST_LOCK:
        _EVENT_SEQ += 1
        event = {
            "seq": _EVENT_SEQ,
            "ts": utc_now(),
            "kind": kind,
            "level": level,
            "message": message[:1000],
            "worker": worker,
            "repo": repo,
            "stage": stage,
            "resource": resource,
            "data": data or {},
        }
        DATA.mkdir(parents=True, exist_ok=True)
        if INGEST_EVENTS.exists() and INGEST_EVENTS.stat().st_size > 4 * 1024 * 1024:
            retained = INGEST_EVENTS.read_text(errors="ignore").splitlines()[-2000:]
            INGEST_EVENTS.write_text("\n".join(retained) + "\n")
        with INGEST_EVENTS.open("a") as f:
            f.write(json.dumps(event) + "\n")
        with INGEST_LOG.open("a") as f:
            f.write(f"{event['ts']}  {message}\n")
        tail = list(_INGEST_JOB.get("log_tail") or [])
        tail.append(f"{event['ts']}  {message}")
        _INGEST_JOB["log_tail"] = tail[-120:]
        _INGEST_JOB["event_seq"] = _EVENT_SEQ
        _persist_ingest_locked()
    return event


def read_ingest_events(after: int = 0, limit: int = 250) -> list[dict]:
    if not INGEST_EVENTS.exists():
        return []
    rows: list[dict] = []
    for line in INGEST_EVENTS.read_text(errors="ignore").splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if int(event.get("seq") or 0) > after:
            rows.append(event)
    return rows[-max(1, min(limit, 500)):]


def watcher_snapshot() -> dict:
    with _WATCH_LOCK:
        snap = dict(_WATCHER)
        snap["approvals"] = [dict(a) for a in _WATCHER.get("approvals") or []]
        aggregate = {"total": 0, "code": 0, "semantic": 0, "other": 0}
        for repo in _WATCH_FINGERPRINTS.values():
            counts = repo.get("counts") or {}
            for key in aggregate:
                aggregate[key] += int(counts.get(key) or 0)
        snap["files"] = aggregate
        snap["repositories_in_baseline"] = len(_WATCH_FINGERPRINTS)
        return snap


def _set_worker(worker_id: str, **updates) -> None:
    with _INGEST_LOCK:
        workers = _INGEST_JOB.setdefault(
            "workers", [_worker_template("worker-a"), _worker_template("worker-b")]
        )
        worker = next((w for w in workers if w["id"] == worker_id), None)
        if worker is None:
            worker = _worker_template(worker_id)
            workers.append(worker)
        worker.update(updates)
        active = [w for w in workers if w.get("repo")]
        _INGEST_JOB["current"] = active[0]["repo"] if active else ""
        _INGEST_JOB["current_index"] = (
            int(_INGEST_JOB.get("done") or 0)
            + int(_INGEST_JOB.get("failed") or 0)
            + (1 if active else 0)
        )
        _persist_ingest_locked()


def _repo_inventory(repo: Path, include_hashes: bool = True) -> dict:
    counts = {"total": 0, "code": 0, "semantic": 0, "other": 0}
    hashes = {
        "code": hashlib.blake2b(digest_size=16),
        "semantic": hashlib.blake2b(digest_size=16),
        "other": hashlib.blake2b(digest_size=16),
    }
    for root, dirnames, filenames in os.walk(repo):
        dirnames[:] = [d for d in dirnames if d not in WATCH_SKIP_DIRS and not d.startswith(".")]
        root_path = Path(root)
        for name in filenames:
            if name.startswith("."):
                continue
            path = root_path / name
            suffix = path.suffix.lower()
            bucket = (
                "code" if suffix in CODE_EXTENSIONS
                else "semantic" if suffix in SEMANTIC_EXTENSIONS
                else "other"
            )
            try:
                st = path.stat()
                rel = str(path.relative_to(repo)).replace(os.sep, "/")
            except OSError:
                continue
            counts["total"] += 1
            counts[bucket] += 1
            if include_hashes:
                hashes[bucket].update(
                    f"{rel}\0{st.st_size}\0{st.st_mtime_ns}\n".encode(
                        "utf-8", errors="surrogateescape"
                    )
                )
    return {
        "counts": counts,
        "fingerprints": {k: v.hexdigest() for k, v in hashes.items()},
    }


def _size_bucket(file_count: int) -> str:
    if file_count < 500:
        return "small"
    if file_count < 5000:
        return "medium"
    return "large"


def _load_timing_history() -> dict:
    if not INGEST_TIMINGS.exists():
        return {}
    try:
        data = json.loads(INGEST_TIMINGS.read_text())
        return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def _estimate_repo_seconds(mode: str, file_count: int) -> float:
    history = _load_timing_history()
    key = f"{mode}:{_size_bucket(file_count)}"
    row = history.get(key) or {}
    if row.get("ema_s"):
        return float(row["ema_s"])
    defaults = {
        "code:small": 20, "code:medium": 90, "code:large": 300,
        "semantic:small": 120, "semantic:medium": 600, "semantic:large": 1800,
    }
    return float(defaults.get(key, 120))


def _record_repo_timing(mode: str, file_count: int, elapsed_s: float) -> None:
    history = _load_timing_history()
    key = f"{mode}:{_size_bucket(file_count)}"
    row = history.get(key) or {"samples": 0, "ema_s": elapsed_s}
    samples = int(row.get("samples") or 0) + 1
    prior = float(row.get("ema_s") or elapsed_s)
    row.update(
        {
            "samples": samples,
            "ema_s": round((0.35 * elapsed_s) + (0.65 * prior), 2),
            "last_s": round(elapsed_s, 2),
            "updated_at": utc_now(),
        }
    )
    history[key] = row
    _atomic_json_write(INGEST_TIMINGS, history)


def _refresh_job_eta() -> None:
    with _INGEST_LOCK:
        remaining = max(
            0,
            int(_INGEST_JOB.get("total") or 0)
            - int(_INGEST_JOB.get("done") or 0)
            - int(_INGEST_JOB.get("failed") or 0),
        )
        mode = str(_INGEST_JOB.get("mode") or "code")
        history = _load_timing_history()
        samples = [
            float(v.get("ema_s") or 0)
            for k, v in history.items()
            if k.startswith(mode + ":") and v.get("ema_s")
        ]
        average = (sum(samples) / len(samples)) if samples else (120 if mode == "semantic" else 45)
        parallelism = 1 if mode == "semantic" else 2
        _INGEST_JOB["eta_seconds"] = round((remaining * average) / parallelism)
        sample_count = sum(
            int(v.get("samples") or 0)
            for key, v in history.items()
            if key.startswith(mode + ":")
        )
        _INGEST_JOB["timing_samples"] = sample_count
        _INGEST_JOB["eta_calibrating"] = sample_count < 3
        _INGEST_JOB["queue_depth"] = _INGEST_QUEUE.qsize()
        _persist_ingest_locked()


def _wait_for_resume() -> bool:
    while not _INGEST_STOP.is_set():
        if _INGEST_RESUME.wait(timeout=0.5):
            return True
    return False


def _classify_graphify_line(line: str) -> tuple[str, str]:
    lower = line.lower()
    if "timing" in lower:
        return "timing", "cpu"
    if "--code-only" in lower or "no llm" in lower:
        return "extract", "cpu"
    if any(word in lower for word in ("ollama", "semantic", "llm", "chunk")):
        return "semantic", "gpu"
    if any(word in lower for word in ("wrote", "graph.json", "manifest")):
        return "checkpoint", "disk"
    if any(word in lower for word in ("error", "failed", "traceback")):
        return "error", ""
    if any(word in lower for word in ("found", "scanning", "extract")):
        return "extract", "cpu"
    return "tool", ""


def _update_worker_file_progress(worker_id: str, line: str) -> None:
    with _INGEST_LOCK:
        worker = next(
            (w for w in _INGEST_JOB.get("workers") or [] if w.get("id") == worker_id),
            None,
        )
        if worker is None:
            return
        progress = worker.setdefault(
            "file_progress",
            {"current": 0, "total": 0, "cache_hits": 0, "changed": 0},
        )
        found = re.search(r"found\s+([\d,]+)\s+code", line, re.IGNORECASE)
        if found:
            progress["detected_code"] = int(found.group(1).replace(",", ""))
        ast_progress = re.search(
            r"AST extraction:\s*([\d,]+)/([\d,]+)\s+uncached files",
            line,
            re.IGNORECASE,
        )
        if ast_progress:
            progress["current"] = int(ast_progress.group(1).replace(",", ""))
            progress["total"] = int(ast_progress.group(2).replace(",", ""))
            progress["uncached_total"] = progress["total"]
        ast_total = re.search(
            r"AST extraction on\s+([\d,]+)\s+code files",
            line,
            re.IGNORECASE,
        )
        if ast_total and not progress.get("total"):
            progress["total"] = int(ast_total.group(1).replace(",", ""))
        incremental = re.search(
            r"([\d,]+)\s+code,\s*([\d,]+)\s+docs,\s*([\d,]+)\s+papers,\s*"
            r"([\d,]+)\s+images changed;\s*([\d,]+)\s+unchanged",
            line,
            re.IGNORECASE,
        )
        if incremental:
            progress["changed"] = sum(
                int(incremental.group(i).replace(",", "")) for i in range(1, 5)
            )
            progress["cache_hits"] = int(incremental.group(5).replace(",", ""))
        detected = int(progress.get("detected_code") or 0)
        uncached = int(progress.get("uncached_total") or 0)
        if detected and uncached:
            progress["cache_hits"] = max(
                int(progress.get("cache_hits") or 0),
                max(0, detected - uncached),
            )


def _run_graphify_stream(
    cmd: list[str],
    worker_id: str,
    repo: Path,
    stage: str,
    env: dict[str, str] | None = None,
) -> int:
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        start_new_session=True,
        env=env,
    )
    with _INGEST_LOCK:
        _INGEST_PROCS[worker_id] = proc
    _set_worker(worker_id, status="running", stage=stage, last_message="Process started")
    assert proc.stdout is not None
    try:
        for raw_line in iter(proc.stdout.readline, ""):
            line = raw_line.strip()
            if not line:
                continue
            _update_worker_file_progress(worker_id, line)
            event_kind, resource = _classify_graphify_line(line)
            _set_worker(worker_id, last_message=line[:300], stage=event_kind if event_kind != "tool" else stage)
            _emit_ingest_event(
                event_kind,
                f"{worker_id}: {repo.name} · {line[:700]}",
                worker=worker_id,
                repo=repo.name,
                stage=event_kind,
                resource=resource,
                level="error" if event_kind == "error" else "info",
            )
            if _INGEST_STOP.is_set():
                break
        return proc.wait()
    finally:
        with _INGEST_LOCK:
            _INGEST_PROCS.pop(worker_id, None)


def _validate_repo_output(repo_out: Path) -> dict:
    graph_path = repo_out / "graphify-out" / "graph.json"
    if not graph_path.is_file():
        return {"ok": False, "error": f"missing {graph_path}"}
    try:
        graph = json.loads(graph_path.read_text())
    except (OSError, json.JSONDecodeError) as e:
        return {"ok": False, "error": f"invalid graph.json: {e}"}
    nodes = graph.get("nodes") if isinstance(graph, dict) else None
    edges = graph.get("edges") if isinstance(graph, dict) else None
    manifest_path = repo_out / "graphify-out" / "manifest.json"
    try:
        manifest = json.loads(manifest_path.read_text()) if manifest_path.is_file() else {}
    except (OSError, json.JSONDecodeError):
        manifest = {}
    wiki_dir = repo_out / "graphify-out" / "wiki"
    article_count = (
        len([p for p in wiki_dir.glob("*.md") if p.name != "index.md"])
        if wiki_dir.is_dir() else 0
    )
    return {
        "ok": True,
        "path": str(graph_path),
        "nodes": len(nodes or []),
        "edges": len(edges or []),
        "cached_files": len(manifest) if isinstance(manifest, dict) else 0,
        "articles_written": article_count,
    }


def _blake2_file(path: Path) -> str:
    digest = hashlib.blake2b(digest_size=20)
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _build_semantic_wiki(
    worker_id: str,
    repo: Path,
    repo_out: Path,
    graphify_bin: str,
    semantic_env: dict[str, str],
) -> dict:
    graph_dir = repo_out / "graphify-out"
    graph_path = graph_dir / "graph.json"
    checkpoint_path = graph_dir / "wiki_checkpoint.json"
    wiki_index = graph_dir / "wiki" / "index.md"
    if not graph_path.is_file():
        return {"ok": False, "error": "graph.json missing before article generation"}
    graph_hash = _blake2_file(graph_path)
    try:
        checkpoint = (
            json.loads(checkpoint_path.read_text()) if checkpoint_path.is_file() else {}
        )
    except (OSError, json.JSONDecodeError):
        checkpoint = {}
    if (
        checkpoint.get("graph_hash") == graph_hash
        and checkpoint.get("model") == EXPECTED_MODEL
        and wiki_index.is_file()
    ):
        article_count = len(
            [p for p in wiki_index.parent.glob("*.md") if p.name != "index.md"]
        )
        _emit_ingest_event(
            "article_cache",
            f"{worker_id} reused {article_count} cached wiki articles for {repo.name}.",
            worker=worker_id,
            repo=repo.name,
            stage="articles",
            resource="disk",
            data={"articles": article_count, "cache_hit": True},
        )
        return {"ok": True, "articles": article_count, "cache_hit": True}

    _set_worker(worker_id, status="running", stage="article_labels")
    _emit_ingest_event(
        "articles",
        f"Gemma is naming graph communities for {repo.name} before wiki export.",
        worker=worker_id,
        repo=repo.name,
        stage="article_labels",
        resource="gpu",
    )
    cluster_cmd = [
        graphify_bin,
        "cluster-only",
        str(repo_out),
        "--backend=ollama",
        f"--model={EXPECTED_MODEL}",
        "--max-concurrency=1",
        "--no-viz",
        "--timing",
    ]
    rc = _run_graphify_stream(
        cluster_cmd, worker_id, repo, "article_labels", env=semantic_env
    )
    if rc != 0 or _INGEST_STOP.is_set():
        return {"ok": False, "error": f"community labeling exited {rc}"}

    with _INGEST_LOCK:
        _INGEST_JOB["gpu"].update({"status": "idle", "repo": ""})
        _persist_ingest_locked()
    _set_worker(worker_id, status="running", stage="wiki_export")
    export_cmd = [
        graphify_bin,
        "export",
        "wiki",
        "--graph",
        str(graph_path),
    ]
    rc = _run_graphify_stream(export_cmd, worker_id, repo, "wiki_export")
    if rc != 0 or _INGEST_STOP.is_set():
        return {"ok": False, "error": f"wiki export exited {rc}"}
    if not wiki_index.is_file():
        return {"ok": False, "error": "wiki export did not write index.md"}
    article_count = len(
        [p for p in wiki_index.parent.glob("*.md") if p.name != "index.md"]
    )
    final_hash = _blake2_file(graph_path)
    _atomic_json_write(
        checkpoint_path,
        {
            "graph_hash": final_hash,
            "model": EXPECTED_MODEL,
            "articles": article_count,
            "written_at": utc_now(),
        },
    )
    _emit_ingest_event(
        "articles",
        f"{worker_id} wrote {article_count} semantic wiki articles for {repo.name}.",
        worker=worker_id,
        repo=repo.name,
        stage="articles",
        resource="disk",
        data={"articles": article_count, "cache_hit": False},
    )
    return {"ok": True, "articles": article_count, "cache_hit": False}


def _process_repo_item(worker_id: str, item: dict) -> bool:
    repo = Path(item["path"])
    mode = item.get("mode") or "code"
    started = time.monotonic()
    if not _wait_for_resume():
        return False

    _set_worker(
        worker_id,
        status="running",
        repo=repo.name,
        stage="inventory",
        mode=mode,
        started_at=utc_now(),
        elapsed_s=0,
        file_progress={"current": 0, "total": 0, "cache_hits": 0, "changed": 0},
    )
    inventory = _repo_inventory(repo, include_hashes=False)
    counts = inventory["counts"]
    planned_files = int(item.get("planned_files") or 0)
    if counts["total"] != planned_files:
        delta = counts["total"] - planned_files
        with _INGEST_LOCK:
            file_totals = _INGEST_JOB.setdefault("files", {})
            file_totals["total_discovered"] = max(
                0, int(file_totals.get("total_discovered") or 0) + delta
            )
            file_totals["remaining"] = max(
                0, int(file_totals.get("remaining") or 0) + delta
            )
            _persist_ingest_locked()
    estimate = _estimate_repo_seconds(mode, counts["total"])
    _set_worker(worker_id, files=counts, eta_seconds=round(estimate))
    _emit_ingest_event(
        "inventory",
        (
            f"{worker_id} identified {counts['total']:,} files in {repo.name}: "
            f"{counts['code']:,} code, {counts['semantic']:,} documents/media, "
            f"{counts['other']:,} other."
        ),
        worker=worker_id,
        repo=repo.name,
        stage="inventory",
        resource="cpu",
        data=counts,
    )

    graphify_bin = shutil.which("graphify")
    if not graphify_bin:
        raise RuntimeError("graphify binary not found")
    repo_out = KB / "graphify-out" / _safe_repo_name(repo.name)
    repo_out.mkdir(parents=True, exist_ok=True)

    code_cmd = [
        graphify_bin,
        "extract",
        str(repo),
        "--out",
        str(repo_out),
        "--max-workers",
        "4",
        "--code-only",
        "--no-cluster",
        "--timing",
    ]
    _emit_ingest_event(
        "decision",
        f"{worker_id} selected incremental AST extraction for {repo.name}.",
        worker=worker_id,
        repo=repo.name,
        stage="extract",
        resource="cpu",
    )
    rc = _run_graphify_stream(code_cmd, worker_id, repo, "extract")
    if rc != 0 or _INGEST_STOP.is_set():
        raise RuntimeError(f"Graphify code extraction exited {rc}")

    if mode == "semantic":
        with _INGEST_LOCK:
            gpu = _INGEST_JOB.setdefault("gpu", {})
            gpu["queue_depth"] = int(gpu.get("queue_depth") or 0) + 1
            _persist_ingest_locked()
        _set_worker(worker_id, status="waiting", stage="gpu_queue")
        _emit_ingest_event(
            "gpu_queue",
            f"{worker_id} queued {repo.name} for Gemma; semantic concurrency is locked to one.",
            worker=worker_id,
            repo=repo.name,
            stage="gpu_queue",
            resource="gpu",
        )
        acquired = False
        while not _INGEST_STOP.is_set() and not acquired:
            if not _wait_for_resume():
                return False
            acquired = _GPU_SEMAPHORE.acquire(timeout=0.5)
        if not acquired:
            return False
        try:
            with _INGEST_LOCK:
                gpu = _INGEST_JOB.setdefault("gpu", {})
                gpu["queue_depth"] = max(0, int(gpu.get("queue_depth") or 1) - 1)
                gpu.update({"status": "running", "repo": repo.name})
                _persist_ingest_locked()
            _emit_ingest_event(
                "semantic",
                f"Gemma started semantic enrichment for {repo.name} on the Ollama GPU lane.",
                worker=worker_id,
                repo=repo.name,
                stage="semantic",
                resource="gpu",
            )
            semantic_cmd = [
                graphify_bin,
                "extract",
                str(repo),
                "--out",
                str(repo_out),
                "--max-workers",
                "2",
                "--backend",
                "ollama",
                "--model",
                EXPECTED_MODEL,
                "--max-concurrency",
                "1",
                "--token-budget",
                "2000",
                "--timing",
            ]
            semantic_env = os.environ.copy()
            semantic_env.update(
                {
                    "OLLAMA_API_KEY": "local",
                    "GRAPHIFY_DISABLE_THINKING": "1",
                    "GRAPHIFY_API_TIMEOUT": "180",
                    "GRAPHIFY_MAX_RETRIES": "0",
                    "GRAPHIFY_OLLAMA_KEEP_ALIVE": "30m",
                }
            )
            rc = _run_graphify_stream(
                semantic_cmd, worker_id, repo, "semantic", env=semantic_env
            )
            if rc != 0 or _INGEST_STOP.is_set():
                raise RuntimeError(f"Graphify semantic extraction exited {rc}")
            article_result = _build_semantic_wiki(
                worker_id,
                repo,
                repo_out,
                graphify_bin,
                semantic_env,
            )
            with _INGEST_LOCK:
                outputs = _INGEST_JOB.setdefault("outputs", {})
                if article_result.get("cache_hit"):
                    outputs["article_cache_hits"] = int(
                        outputs.get("article_cache_hits") or 0
                    ) + 1
                if not article_result.get("ok"):
                    outputs["article_failures"] = int(
                        outputs.get("article_failures") or 0
                    ) + 1
                _persist_ingest_locked()
            if not article_result.get("ok"):
                _emit_ingest_event(
                    "article_error",
                    (
                        f"{worker_id} kept the valid graph checkpoint for {repo.name}, "
                        f"but wiki generation failed: {article_result.get('error')}"
                    ),
                    worker=worker_id,
                    repo=repo.name,
                    stage="articles",
                    resource="disk",
                    level="warning",
                )
        finally:
            with _INGEST_LOCK:
                _INGEST_JOB["gpu"].update({"status": "idle", "repo": ""})
                _persist_ingest_locked()
            _GPU_SEMAPHORE.release()

    _set_worker(worker_id, status="running", stage="validating")
    validation = _validate_repo_output(repo_out)
    if not validation["ok"]:
        raise RuntimeError(validation["error"])
    _emit_ingest_event(
        "checkpoint",
        (
            f"{worker_id} validated {repo.name}: {validation['nodes']:,} nodes, "
            f"{validation['edges']:,} edges. Checkpoint written."
        ),
        worker=worker_id,
        repo=repo.name,
        stage="checkpoint",
        resource="disk",
        data=validation,
    )
    with _INGEST_LOCK:
        outputs = _INGEST_JOB.setdefault("outputs", {})
        outputs["repositories"] = int(outputs.get("repositories") or 0) + 1
        outputs["graph_nodes"] = int(outputs.get("graph_nodes") or 0) + int(validation["nodes"])
        outputs["graph_edges"] = int(outputs.get("graph_edges") or 0) + int(validation["edges"])
        outputs["cached_files"] = int(outputs.get("cached_files") or 0) + int(validation["cached_files"])
        outputs["articles_written"] = int(outputs.get("articles_written") or 0) + int(validation["articles_written"])
        worker = next(
            (w for w in _INGEST_JOB.get("workers") or [] if w.get("id") == worker_id),
            {},
        )
        progress = worker.get("file_progress") or {}
        file_totals = _INGEST_JOB.setdefault("files", {})
        file_totals["processed"] = int(file_totals.get("processed") or 0) + counts["total"]
        file_totals["cached_skipped"] = int(
            file_totals.get("cached_skipped") or 0
        ) + int(progress.get("cache_hits") or 0)
        file_totals["changed"] = int(file_totals.get("changed") or 0) + int(
            progress.get("changed") or 0
        )
        file_totals["remaining"] = max(
            0, int(file_totals.get("remaining") or 0) - counts["total"]
        )
        _persist_ingest_locked()
    elapsed = time.monotonic() - started
    _record_repo_timing(mode, counts["total"], elapsed)
    _set_worker(worker_id, elapsed_s=round(elapsed, 1), eta_seconds=0)
    return True


def _coordinator_worker(worker_id: str) -> None:
    while not _INGEST_STOP.is_set():
        try:
            item = _INGEST_QUEUE.get(timeout=0.5)
        except queue.Empty:
            continue
        if item is None:
            _INGEST_QUEUE.task_done()
            break
        repo_name = str(item.get("name") or Path(item["path"]).name)
        with _INGEST_LOCK:
            _INGEST_QUEUED.discard(repo_name)
            _INGEST_JOB["queue_depth"] = _INGEST_QUEUE.qsize()
            _persist_ingest_locked()
        ok = False
        try:
            ok = _process_repo_item(worker_id, item)
        except Exception as e:
            _emit_ingest_event(
                "error",
                f"{worker_id} failed {repo_name}: {e}",
                worker=worker_id,
                repo=repo_name,
                stage="error",
                level="error",
            )
        with _INGEST_LOCK:
            if ok:
                _INGEST_JOB["done"] = int(_INGEST_JOB.get("done") or 0) + 1
            elif not _INGEST_STOP.is_set():
                _INGEST_JOB["failed"] = int(_INGEST_JOB.get("failed") or 0) + 1
            _persist_ingest_locked()
        _set_worker(worker_id, status="idle", repo="", stage="idle", mode="", started_at=None)
        _refresh_job_eta()
        _INGEST_QUEUE.task_done()


def _read_cpu_energy_uj() -> int | None:
    root = Path("/sys/class/powercap")
    try:
        values = [
            int(path.read_text().strip())
            for path in root.glob("intel-rapl*/energy_uj")
            if path.is_file()
        ]
    except (OSError, ValueError):
        return None
    return sum(values) if values else None


def _resource_monitor(job_id: str) -> None:
    last = time.monotonic()
    cpu_start = _read_cpu_energy_uj()
    gpu_energy_wh = 0.0
    while True:
        with _INGEST_LOCK:
            if _INGEST_JOB.get("id") != job_id or _INGEST_JOB.get("status") not in ("running", "paused"):
                return
            gpu_running = _INGEST_JOB.get("gpu", {}).get("status") == "running"
        now = time.monotonic()
        dt = max(0, now - last)
        last = now
        gpu_util = gpu_mem = 0.0
        gpu_power = 0.0
        try:
            result = subprocess.run(
                [
                    "nvidia-smi",
                    "--query-gpu=utilization.gpu,memory.used,power.draw",
                    "--format=csv,noheader,nounits",
                ],
                capture_output=True,
                text=True,
                timeout=3,
            )
            if result.returncode == 0:
                values = [float(value.strip()) for value in result.stdout.splitlines()[0].split(",")]
                gpu_util, gpu_mem, gpu_power = values[:3]
        except (OSError, ValueError, subprocess.TimeoutExpired, IndexError):
            pass
        if gpu_running:
            gpu_energy_wh += gpu_power * dt / 3600
        try:
            page_mb = os.sysconf("SC_PAGE_SIZE") / (1024 * 1024)
            rss_pages = int(Path("/proc/self/statm").read_text().split()[1])
            memory_mb = round(rss_pages * page_mb, 1)
        except (OSError, ValueError, IndexError):
            memory_mb = 0
        cpu_energy = _read_cpu_energy_uj()
        cpu_energy_wh = (
            max(0, cpu_energy - cpu_start) / 3_600_000_000
            if cpu_energy is not None and cpu_start is not None else None
        )
        cpu_load = min(999, (os.getloadavg()[0] / max(1, os.cpu_count() or 1)) * 100)
        with _INGEST_LOCK:
            resources = _INGEST_JOB.setdefault("resources", {})
            resources.update(
                {
                    "cpu_lanes": 2,
                    "parsers_per_lane": 4,
                    "cpu_load_percent": round(cpu_load, 1),
                    "dashboard_memory_mb": memory_mb,
                    "gpu_util_percent": round(gpu_util, 1),
                    "gpu_memory_mb": round(gpu_mem),
                    "gpu_power_w": round(gpu_power, 1),
                    "gpu_energy_wh": round(gpu_energy_wh, 3),
                    "cpu_energy_wh": round(cpu_energy_wh, 3) if cpu_energy_wh is not None else None,
                    "sampled_at": utc_now(),
                }
            )
            _persist_ingest_locked()
        time.sleep(5)


def _coordinator_run(job_id: str) -> None:
    threads = [
        threading.Thread(target=_coordinator_worker, args=("worker-a",), daemon=True),
        threading.Thread(target=_coordinator_worker, args=("worker-b",), daemon=True),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    with _INGEST_LOCK:
        stopped = _INGEST_STOP.is_set()
        _INGEST_JOB["status"] = "stopped" if stopped else "done"
        _INGEST_JOB["phase"] = "stopped" if stopped else "complete"
        _INGEST_JOB["finished_at"] = utc_now()
        _INGEST_JOB["current"] = ""
        _INGEST_JOB["queue_depth"] = 0
        _INGEST_JOB["gpu"] = {"status": "idle", "repo": "", "queue_depth": 0}
        _persist_ingest_locked()
        done = int(_INGEST_JOB.get("done") or 0)
        failed = int(_INGEST_JOB.get("failed") or 0)
        total = int(_INGEST_JOB.get("total") or 0)
    _emit_ingest_event(
        "complete",
        f"Ingestion {'stopped' if stopped else 'finished'}: {done}/{total} indexed, {failed} failed.",
        stage="complete",
    )
    append_activity(
        {
            "ts": utc_now(),
            "kind": "ingest_done",
            "status": "stopped" if stopped else "ok",
            "prompt": f"Graphify indexed {done}/{total} repos; {failed} failed",
            "ok": not stopped and failed == 0,
        }
    )
    if not stopped:
        _launch_pending_watch_job()


def ingest_job_snapshot() -> dict:
    with _INGEST_LOCK:
        snap = dict(_INGEST_JOB)
        snap["workers"] = [dict(w) for w in _INGEST_JOB.get("workers") or []]
        now = datetime.now(timezone.utc)
        for worker in snap["workers"]:
            if worker.get("repo") and worker.get("started_at"):
                try:
                    started = datetime.strptime(
                        worker["started_at"], "%Y-%m-%dT%H:%M:%SZ"
                    ).replace(tzinfo=timezone.utc)
                    elapsed = max(0, (now - started).total_seconds())
                    original_eta = float(worker.get("eta_seconds") or 0)
                    worker["elapsed_s"] = round(elapsed, 1)
                    worker["eta_seconds"] = max(0, round(original_eta - elapsed))
                except (ValueError, TypeError):
                    pass
        snap["gpu"] = dict(_INGEST_JOB.get("gpu") or {})
        snap["outputs"] = dict(_INGEST_JOB.get("outputs") or {})
        snap["files"] = dict(_INGEST_JOB.get("files") or {})
        snap["resources"] = dict(_INGEST_JOB.get("resources") or {})
        if snap.get("started_at"):
            try:
                started = datetime.strptime(
                    snap["started_at"], "%Y-%m-%dT%H:%M:%SZ"
                ).replace(tzinfo=timezone.utc)
                end = now
                if snap.get("finished_at"):
                    end = datetime.strptime(
                        snap["finished_at"], "%Y-%m-%dT%H:%M:%SZ"
                    ).replace(tzinfo=timezone.utc)
                snap["runtime_seconds"] = max(0, round((end - started).total_seconds()))
            except (ValueError, TypeError):
                snap["runtime_seconds"] = None
        snap["log_tail"] = list(_INGEST_JOB.get("log_tail") or [])
        snap["queue_depth"] = _INGEST_QUEUE.qsize()
        return snap


def start_ingest_job(
    mode: str = "code",
    max_workers: int = 4,
    max_repos: int = 0,
    *,
    repo_names: list[str] | None = None,
    trigger: str = "manual",
) -> dict:
    del max_workers  # Coordinator uses evidence-based 4+4 workers on this 10-core host.
    mode = "semantic" if mode == "semantic" else "code"
    max_repos = max(0, int(max_repos or 0))
    raw = get_raw_root()
    if not raw.is_dir():
        return {"ok": False, "error": f"raw folder missing: {raw}"}
    if not shutil.which("graphify"):
        return {"ok": False, "error": "graphify is not installed"}

    wanted = set(repo_names or [])
    repos = sorted(
        [
            p for p in raw.iterdir()
            if p.is_dir()
            and not p.name.startswith(".")
            and (not wanted or p.name in wanted)
        ],
        key=lambda p: p.name.lower(),
    )
    if max_repos:
        repos = repos[:max_repos]
    if not repos:
        return {"ok": False, "error": "no matching repository folders in raw"}

    with _WATCH_LOCK:
        planned_files = {
            repo.name: int(
                ((_WATCH_FINGERPRINTS.get(repo.name) or {}).get("counts") or {}).get("total")
                or 0
            )
            for repo in repos
        }
    selected_file_total = sum(planned_files.values())

    with _INGEST_LOCK:
        if _INGEST_JOB["status"] in ("running", "paused"):
            return {"ok": False, "error": "ingestion already active", "job": ingest_job_snapshot()}
        while True:
            try:
                _INGEST_QUEUE.get_nowait()
                _INGEST_QUEUE.task_done()
            except queue.Empty:
                break
        _INGEST_QUEUED.clear()
        _INGEST_STOP.clear()
        _INGEST_RESUME.set()
        job_id = f"ingest-{int(time.time())}"
        _INGEST_JOB.update(
            {
                "id": job_id,
                "status": "running",
                "phase": "preparing",
                "mode": mode,
                "raw": str(raw),
                "output": str(KB / "graphify-out"),
                "total": len(repos),
                "done": 0,
                "failed": 0,
                "current": "",
                "current_index": 0,
                "started_at": utc_now(),
                "finished_at": None,
                "error": None,
                "eta_seconds": None,
                "eta_calibrating": True,
                "timing_samples": 0,
                "trigger": trigger,
                "workers": [_worker_template("worker-a"), _worker_template("worker-b")],
                "gpu": {"status": "idle", "repo": "", "queue_depth": 0},
                "log_tail": [],
                "outputs": {
                    "repositories": 0,
                    "graph_nodes": 0,
                    "graph_edges": 0,
                    "articles_written": 0,
                    "cached_files": 0,
                    "article_cache_hits": 0,
                    "article_failures": 0,
                },
                "files": {
                    "total_discovered": selected_file_total,
                    "processed": 0,
                    "cached_skipped": 0,
                    "changed": 0,
                    "remaining": selected_file_total,
                },
                "resources": {
                    "cpu_lanes": 2,
                    "parsers_per_lane": 4,
                    "cpu_load_percent": 0,
                    "dashboard_memory_mb": 0,
                    "gpu_util_percent": 0,
                    "gpu_memory_mb": 0,
                    "gpu_power_w": 0,
                    "gpu_energy_wh": 0,
                    "cpu_energy_wh": None,
                },
            }
        )
        for repo in repos:
            _INGEST_QUEUE.put(
                {
                    "name": repo.name,
                    "path": str(repo),
                    "mode": mode,
                    "trigger": trigger,
                    "planned_files": planned_files.get(repo.name, 0),
                }
            )
            _INGEST_QUEUED.add(repo.name)
        _INGEST_QUEUE.put(None)
        _INGEST_QUEUE.put(None)
        _INGEST_JOB["queue_depth"] = len(repos)
        _persist_ingest_locked()

    _emit_ingest_event(
        "start",
        (
            f"Coordinator created {len(repos)} repository tasks with two CPU workers "
            f"and one serialized Gemma lane ({mode} mode)."
        ),
        stage="preparing",
        data={"repos": len(repos), "mode": mode, "trigger": trigger},
    )
    append_activity(
        {
            "ts": utc_now(),
            "kind": "ingest",
            "status": "running",
            "prompt": f"Graphify {mode} index · {len(repos)} repos · {raw}",
            "ok": True,
        }
    )
    _refresh_job_eta()
    threading.Thread(target=_coordinator_run, args=(job_id,), daemon=True).start()
    threading.Thread(target=_resource_monitor, args=(job_id,), daemon=True).start()
    return {"ok": True, "job": ingest_job_snapshot()}


def pause_ingest_job() -> dict:
    with _INGEST_LOCK:
        if _INGEST_JOB["status"] != "running":
            return {"ok": False, "error": "no running ingestion", "job": ingest_job_snapshot()}
        _INGEST_RESUME.clear()
        for proc in list(_INGEST_PROCS.values()):
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGSTOP)
                except OSError:
                    pass
        _INGEST_JOB["status"] = "paused"
        _INGEST_JOB["phase"] = "paused"
        for worker in _INGEST_JOB.get("workers") or []:
            if worker.get("status") in ("running", "waiting"):
                worker["status"] = "paused"
        _persist_ingest_locked()
    _emit_ingest_event("pause", "Coordinator paused both workers and the GPU lane.", stage="paused")
    return {"ok": True, "job": ingest_job_snapshot()}


def resume_ingest_job() -> dict:
    with _INGEST_LOCK:
        if _INGEST_JOB["status"] != "paused":
            return {"ok": False, "error": "no paused ingestion", "job": ingest_job_snapshot()}
        for proc in list(_INGEST_PROCS.values()):
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGCONT)
                except OSError:
                    pass
        _INGEST_RESUME.set()
        _INGEST_JOB["status"] = "running"
        _INGEST_JOB["phase"] = "indexing"
        for worker in _INGEST_JOB.get("workers") or []:
            if worker.get("status") == "paused":
                worker["status"] = "running"
        _persist_ingest_locked()
    _emit_ingest_event("resume", "Coordinator resumed both repository workers.", stage="indexing")
    return {"ok": True, "job": ingest_job_snapshot()}


def stop_ingest_job() -> dict:
    with _INGEST_LOCK:
        if _INGEST_JOB["status"] not in ("running", "paused"):
            return {"ok": False, "error": "no active ingestion", "job": ingest_job_snapshot()}
        _INGEST_STOP.set()
        _INGEST_RESUME.set()
        for proc in list(_INGEST_PROCS.values()):
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGCONT)
                    os.killpg(proc.pid, signal.SIGTERM)
                except OSError:
                    pass
        _INGEST_JOB["status"] = "stopped"
        _INGEST_JOB["phase"] = "stopped"
        _persist_ingest_locked()
    _emit_ingest_event("stop", "Coordinator stop requested; completed checkpoints remain valid.", stage="stopped")
    return {"ok": True, "job": ingest_job_snapshot()}


_WATCH_FINGERPRINTS: dict[str, dict] = {}
_WATCH_PENDING_SEMANTIC: set[str] = set()
_WATCH_CANDIDATES: dict[str, dict] = {}


def _persist_watch_state() -> None:
    with _WATCH_LOCK:
        payload = {
            "raw": str(get_raw_root()),
            "repos": _WATCH_FINGERPRINTS,
            "approvals": list(_WATCHER.get("approvals") or []),
            "pending_code": sorted(_WATCH_PENDING_CODE),
            "pending_semantic": sorted(_WATCH_PENDING_SEMANTIC),
            "updated_at": utc_now(),
        }
    _atomic_json_write(WATCH_STATE, payload)


def _load_watch_state() -> None:
    if not WATCH_STATE.exists():
        return
    try:
        saved = json.loads(WATCH_STATE.read_text())
    except (OSError, json.JSONDecodeError):
        return
    if saved.get("raw") != str(get_raw_root()):
        return
    repos = saved.get("repos")
    if isinstance(repos, dict):
        _WATCH_FINGERPRINTS.update(repos)
    _WATCH_PENDING_CODE.update(str(x) for x in saved.get("pending_code") or [])
    _WATCH_PENDING_SEMANTIC.update(str(x) for x in saved.get("pending_semantic") or [])
    with _WATCH_LOCK:
        _WATCHER["approvals"] = [
            row for row in saved.get("approvals") or [] if isinstance(row, dict)
        ]
        _WATCHER["pending_code"] = len(_WATCH_PENDING_CODE)
        _WATCHER["pending_semantic"] = (
            len(_WATCH_PENDING_SEMANTIC) + len(_WATCHER["approvals"])
        )


def _launch_pending_watch_job() -> None:
    with _INGEST_LOCK:
        if _INGEST_JOB.get("status") in ("running", "paused"):
            return
    mode = ""
    names: list[str] = []
    with _WATCH_LOCK:
        if _WATCH_PENDING_SEMANTIC:
            mode = "semantic"
            names = sorted(_WATCH_PENDING_SEMANTIC)
            _WATCH_PENDING_SEMANTIC.clear()
        elif _WATCH_PENDING_CODE:
            mode = "code"
            names = sorted(_WATCH_PENDING_CODE)
            _WATCH_PENDING_CODE.clear()
        _WATCHER["pending_code"] = len(_WATCH_PENDING_CODE)
        _WATCHER["pending_semantic"] = (
            len(_WATCH_PENDING_SEMANTIC) + len(_WATCHER.get("approvals") or [])
        )
    if not names:
        return
    result = start_ingest_job(mode=mode, repo_names=names, trigger="watcher")
    if not result.get("ok"):
        target = _WATCH_PENDING_SEMANTIC if mode == "semantic" else _WATCH_PENDING_CODE
        target.update(names)
        _emit_ingest_event(
            "watcher",
            f"Watcher retained {len(names)} {mode} updates for retry: {result.get('error')}",
            stage="watcher",
            level="warning",
        )
    _persist_watch_state()


def _queue_watcher_code(repo_name: str) -> None:
    with _WATCH_LOCK:
        _WATCH_PENDING_CODE.add(repo_name)
        _WATCHER["pending_code"] = len(_WATCH_PENDING_CODE)
    _persist_watch_state()
    _emit_ingest_event(
        "change",
        f"Hash watcher detected a code change in {repo_name}; incremental extraction queued.",
        repo=repo_name,
        stage="watcher",
        resource="cpu",
    )
    _launch_pending_watch_job()


def _queue_watcher_approval(repo_name: str, counts: dict) -> None:
    with _WATCH_LOCK:
        approvals = _WATCHER.setdefault("approvals", [])
        if any(row.get("repo") == repo_name for row in approvals):
            return
        approvals.append(
            {
                "id": f"approval-{int(time.time() * 1000)}-{_safe_repo_name(repo_name)}",
                "repo": repo_name,
                "kind": "documents",
                "reason": "Document or image metadata changed; Gemma semantic work needs approval.",
                "files": int(counts.get("semantic") or 0),
                "created_at": utc_now(),
            }
        )
        _WATCHER["pending_semantic"] = (
            len(_WATCH_PENDING_SEMANTIC) + len(approvals)
        )
    _persist_watch_state()
    _emit_ingest_event(
        "approval",
        f"Document/media changes in {repo_name} are waiting for semantic approval.",
        repo=repo_name,
        stage="approval",
        resource="gpu",
    )


def resolve_ingest_approval(approval_id: str, action: str) -> dict:
    selected = None
    with _WATCH_LOCK:
        approvals = _WATCHER.setdefault("approvals", [])
        selected = next((row for row in approvals if row.get("id") == approval_id), None)
        if selected is None:
            return {"ok": False, "error": "approval not found"}
        approvals.remove(selected)
        if action == "approve":
            _WATCH_PENDING_SEMANTIC.add(str(selected["repo"]))
        elif action != "dismiss":
            approvals.append(selected)
            return {"ok": False, "error": "action must be approve or dismiss"}
        _WATCHER["pending_semantic"] = (
            len(_WATCH_PENDING_SEMANTIC) + len(approvals)
        )
    _persist_watch_state()
    _emit_ingest_event(
        "approval",
        (
            f"Semantic update approved for {selected['repo']}."
            if action == "approve"
            else f"Semantic update dismissed for {selected['repo']}."
        ),
        repo=str(selected["repo"]),
        stage="approval",
        resource="gpu",
    )
    if action == "approve":
        _launch_pending_watch_job()
    return {"ok": True, "watcher": watcher_snapshot()}


def _watcher_loop() -> None:
    last_raw = ""
    while True:
        raw = get_raw_root()
        raw_key = str(raw)
        if raw_key != last_raw:
            last_raw = raw_key
            with _WATCH_LOCK:
                _WATCHER.update(
                    {
                        "status": "baseline",
                        "error": None,
                        "repos_checked": 0,
                        "changed_repos": 0,
                    }
                )
            if WATCH_STATE.exists():
                try:
                    saved = json.loads(WATCH_STATE.read_text())
                except (OSError, json.JSONDecodeError):
                    saved = {}
                if saved.get("raw") != raw_key:
                    _WATCH_FINGERPRINTS.clear()
        if not raw.is_dir():
            with _WATCH_LOCK:
                _WATCHER.update(
                    {
                        "status": "error",
                        "error": f"raw folder missing: {raw}",
                        "last_scan_at": utc_now(),
                    }
                )
            time.sleep(10)
            continue
        try:
            repos = sorted(
                [p for p in raw.iterdir() if p.is_dir() and not p.name.startswith(".")],
                key=lambda p: p.name.lower(),
            )
            changed = 0
            checked = 0
            for repo in repos:
                with _WATCH_LOCK:
                    _WATCHER["status"] = "scanning"
                current = _repo_inventory(repo, include_hashes=True)
                previous = _WATCH_FINGERPRINTS.get(repo.name)
                checked += 1
                if previous is None:
                    _WATCH_FINGERPRINTS[repo.name] = current
                else:
                    previous_hashes = previous.get("fingerprints") or {}
                    current_hashes = current.get("fingerprints") or {}
                    code_changed = previous_hashes.get("code") != current_hashes.get("code")
                    semantic_changed = (
                        previous_hashes.get("semantic") != current_hashes.get("semantic")
                    )
                    if code_changed or semantic_changed:
                        changed += 1
                        candidate = _WATCH_CANDIDATES.get(repo.name)
                        same_candidate = (
                            candidate
                            and candidate.get("fingerprints") == current_hashes
                        )
                        stable_for = (
                            time.monotonic() - float(candidate.get("first_seen") or 0)
                            if same_candidate else 0
                        )
                        if same_candidate and stable_for >= float(_WATCHER["debounce_s"]):
                            if code_changed:
                                _queue_watcher_code(repo.name)
                            if semantic_changed:
                                _queue_watcher_approval(repo.name, current["counts"])
                            _WATCH_FINGERPRINTS[repo.name] = current
                            _WATCH_CANDIDATES.pop(repo.name, None)
                        elif not same_candidate:
                            _WATCH_CANDIDATES[repo.name] = {
                                "fingerprints": current_hashes,
                                "first_seen": time.monotonic(),
                            }
                    else:
                        _WATCH_CANDIDATES.pop(repo.name, None)
                with _WATCH_LOCK:
                    _WATCHER["repos_checked"] = checked
                time.sleep(0.1)
            removed = set(_WATCH_FINGERPRINTS) - {p.name for p in repos}
            for repo_name in removed:
                _WATCH_FINGERPRINTS.pop(repo_name, None)
            now = time.time()
            with _WATCH_LOCK:
                _WATCHER.update(
                    {
                        "status": "watching",
                        "last_scan_at": utc_now(),
                        "next_scan_at": datetime.fromtimestamp(
                            now + int(_WATCHER["interval_s"]), timezone.utc
                        ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        "repos_checked": checked,
                        "changed_repos": changed,
                        "error": None,
                    }
                )
            _persist_watch_state()
        except Exception as e:
            with _WATCH_LOCK:
                _WATCHER.update(
                    {"status": "error", "error": str(e), "last_scan_at": utc_now()}
                )
        time.sleep(int(_WATCHER["interval_s"]))


def build_status() -> dict:
    state = ensure_state()
    sources = {}
    for k, v in source_map().items():
        sources[k] = scan_tree(v, force_shallow=(k == "raw"))
    rows = read_telemetry()
    oh = openharness_status()
    skills = list_oh_skills()
    ingest = ingest_info()
    ingest_status = ingest_job_snapshot().get("status")
    for stage in state.get("stages") or []:
        if stage.get("id") == "wiki_later":
            stage["label"] = "Graphify continuous ingestion + incremental cache"
            stage["status"] = (
                "running" if ingest_status in ("running", "paused")
                else "ready" if ingest.get("graphify_ready")
                else "error"
            )
    return {
        "ok": True,
        "generated_at": utc_now(),
        "kb_root": str(KB),
        "dashboard": str(ROOT),
        "state": state,
        "sources": sources,
        "openharness": oh,
        "skills": skills,
        "activity": read_activity(25),
        "sessions": list_recent_sessions(8),
        "job": job_snapshot(),
        "ingest_job": ingest_job_snapshot(),
        "watcher": watcher_snapshot(),
        "later": {
            "openwiki": "active — per-repository wiki checkpoints",
            "graphify": f"ready — {ingest.get('cache_manifest_repos', 0)} cached manifests",
        },
        "telemetry": telemetry_summary(rows),
        "telemetry_recent": rows[-15:],
        "gpu": oh.get("gpu") or ollama_ps(),
        "ingest": ingest,
        "links": {
            "this": f"http://127.0.0.1:{PORT}/",
            "khl": "http://127.0.0.1:3000",
            "open_webui": "http://127.0.0.1:8081",
            "filebrowser": "http://127.0.0.1:8083/",
            "filebrowser_raw": "http://127.0.0.1:8083/files/kb/raw",
            "filebrowser_harness": "http://127.0.0.1:8083/files/harness",
            "filebrowser_openharness": "http://127.0.0.1:8083/files/harness/OpenHarness-main",
            "ollama": "http://127.0.0.1:11434",
            "harden_doc": os.environ.get(
                "KB_HARDEN_DOC",
                str(Path.home() / "Desktop" / "KHL_Documentation" / "2026-07-20_OpenHarness_Harden.md"),
            ),
        },
        "pipeline": {
            "stack": "Gemma QAT → oh (OpenHarness) → governed tools",
            "model": EXPECTED_MODEL,
            "profile": "ollama",
            "raw_corpus": (
                f"{ingest.get('raw')} → {ingest.get('raw_resolved')} "
                f"({ingest.get('raw_repos')} top-level)"
            ),
            "openharness": str(OPENHARNESS_ROOT),
        },
        "commands": [
            "oh --dry-run -p \"…\"",
            "oh -p \"narrow task\" --max-turns 8",
            "oh --permission-mode plan",
            "oh provider list",
            "oh provider use ollama",
        ],
    }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt: str, *args) -> None:
        print(f"[oh-dash] {self.address_string()} {fmt % args}")

    def _json(self, code: int, obj: dict) -> None:
        body = json.dumps(obj, indent=2).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def _bytes(self, code: int, data: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self) -> None:
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parsed.query
        q = parse_qs(qs)
        if path in ("/", "/index.html"):
            self._bytes(200, (STATIC / "index.html").read_bytes(), "text/html; charset=utf-8")
            return
        if path == "/app.css":
            self._bytes(200, (STATIC / "app.css").read_bytes(), "text/css; charset=utf-8")
            return
        if path == "/app.js":
            self._bytes(200, (STATIC / "app.js").read_bytes(), "application/javascript; charset=utf-8")
            return
        if path == "/api/status":
            self._json(200, build_status())
            return
        if path == "/api/oh/dry-run":
            force = "force=1" in qs or "refresh=1" in qs
            self._json(200, run_oh_dryrun(force=force))
            return
        if path == "/api/oh/skills":
            self._json(200, list_oh_skills())
            return
        if path == "/api/activity":
            self._json(200, {"ok": True, "activity": read_activity(40)})
            return
        if path == "/api/sessions":
            self._json(200, {"ok": True, "sessions": list_recent_sessions(12)})
            return
        if path == "/api/oh/job":
            self._json(200, {"ok": True, "job": job_snapshot()})
            return
        if path == "/api/ingest":
            self._json(200, {"ok": True, **ingest_info()})
            return
        if path == "/api/ingest/job":
            self._json(200, {"ok": True, "job": ingest_job_snapshot()})
            return
        if path == "/api/ingest/events":
            try:
                after = int((q.get("after") or ["0"])[0])
                limit = int((q.get("limit") or ["250"])[0])
            except ValueError:
                after, limit = 0, 250
            events = read_ingest_events(after=after, limit=limit)
            self._json(
                200,
                {
                    "ok": True,
                    "events": events,
                    "latest_seq": events[-1]["seq"] if events else _EVENT_SEQ,
                    "watcher": watcher_snapshot(),
                },
            )
            return
        if path == "/api/browse":
            browse_path = (q.get("path") or [None])[0]
            show_files = (q.get("files") or ["1"])[0] != "0"
            try:
                limit = int((q.get("limit") or [str(BROWSE_PAGE_DEFAULT)])[0])
            except ValueError:
                limit = BROWSE_PAGE_DEFAULT
            try:
                offset = int((q.get("offset") or ["0"])[0])
            except ValueError:
                offset = 0
            self._json(
                200,
                browse_fs(browse_path, show_files=show_files, limit=limit, offset=offset),
            )
            return
        if path == "/api/health":
            self._json(200, {"ok": True, "ts": utc_now()})
            return
        self._json(404, {"ok": False, "error": "not found"})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"
        try:
            payload = json.loads(raw.decode() or "{}")
        except json.JSONDecodeError:
            self._json(400, {"ok": False, "error": "invalid json"})
            return

        if path == "/api/telemetry":
            DATA.mkdir(parents=True, exist_ok=True)
            event = {
                "ts": utc_now(),
                "agent": payload.get("agent") or "unknown",
                "model": payload.get("model") or "",
                "task": payload.get("task") or "",
                "tokens_in": int(payload.get("tokens_in") or 0),
                "tokens_out": int(payload.get("tokens_out") or 0),
                "latency_ms": float(payload.get("latency_ms") or 0),
                "local": bool(payload.get("local", True)),
            }
            with TELEMETRY.open("a") as f:
                f.write(json.dumps(event) + "\n")
            self._json(200, {"ok": True, "event": event})
            return

        if path == "/api/stage":
            state = ensure_state()
            sid = payload.get("id")
            status = payload.get("status")
            for st in state["stages"]:
                if st["id"] == sid:
                    st["status"] = status or st["status"]
                    break
            if payload.get("notes"):
                state["notes"] = payload["notes"]
            save_state(state)
            self._json(200, {"ok": True, "state": state})
            return

        if path == "/api/ingest":
            if payload.get("reset"):
                self._json(200, set_raw_root(None, reset=True))
                return
            path_str = payload.get("path") or payload.get("raw") or payload.get("raw_path")
            confirm = bool(payload.get("confirm") or payload.get("force"))
            self._json(
                200,
                set_raw_root(
                    str(path_str) if path_str is not None else "",
                    confirm=confirm,
                ),
            )
            return

        if path == "/api/ingest/job":
            action = str(payload.get("action") or "").lower()
            if action == "start":
                try:
                    max_workers = int(payload.get("max_workers") or 4)
                    max_repos = int(payload.get("max_repos") or 0)
                except (TypeError, ValueError):
                    self._json(400, {"ok": False, "error": "invalid numeric setting"})
                    return
                self._json(
                    200,
                    start_ingest_job(
                        mode=str(payload.get("mode") or "code"),
                        max_workers=max_workers,
                        max_repos=max_repos,
                    ),
                )
                return
            if action == "pause":
                self._json(200, pause_ingest_job())
                return
            if action == "resume":
                self._json(200, resume_ingest_job())
                return
            if action in ("stop", "cancel"):
                self._json(200, stop_ingest_job())
                return
            self._json(
                400,
                {"ok": False, "error": "action must be start|pause|resume|stop"},
            )
            return

        if path == "/api/ingest/approval":
            approval_id = str(payload.get("id") or "")
            action = str(payload.get("action") or "").lower()
            self._json(200, resolve_ingest_approval(approval_id, action))
            return

        if path == "/api/oh/dry-run":
            self._json(200, run_oh_dryrun(force=True))
            return

        if path == "/api/oh/run":
            prompt = str(payload.get("prompt") or "")
            skill = payload.get("skill") or None
            if skill is not None:
                skill = str(skill).strip() or None
            try:
                max_turns = int(payload.get("max_turns") or 3)
            except (TypeError, ValueError):
                max_turns = 3
            # Async by default so UI can Start/Pause; sync=1 waits
            if payload.get("sync") or payload.get("wait"):
                self._json(200, run_oh_task(prompt, max_turns=max_turns, skill=skill))
            else:
                self._json(200, start_oh_job(prompt, max_turns=max_turns, skill=skill))
            return

        if path == "/api/oh/job":
            action = str(payload.get("action") or "").lower()
            if action == "start":
                prompt = str(payload.get("prompt") or "")
                skill = payload.get("skill") or None
                if skill is not None:
                    skill = str(skill).strip() or None
                try:
                    max_turns = int(payload.get("max_turns") or 3)
                except (TypeError, ValueError):
                    max_turns = 3
                self._json(200, start_oh_job(prompt, max_turns=max_turns, skill=skill))
                return
            if action == "pause":
                self._json(200, pause_oh_job())
                return
            if action == "resume":
                self._json(200, resume_oh_job())
                return
            if action in ("stop", "cancel"):
                self._json(200, stop_oh_job())
                return
            self._json(400, {"ok": False, "error": "action must be start|pause|resume|stop"})
            return

        self._json(404, {"ok": False, "error": "not found"})


def main() -> None:
    ensure_state()
    _load_ingest_state()
    _load_watch_state()
    threading.Thread(target=_watcher_loop, name="hash-watcher", daemon=True).start()
    if not TELEMETRY.exists() or TELEMETRY.stat().st_size == 0:
        demo = {
            "ts": utc_now(),
            "agent": "dashboard-bootstrap",
            "model": "local",
            "task": "dashboard_up",
            "tokens_in": 0,
            "tokens_out": 0,
            "latency_ms": 0,
            "local": True,
        }
        TELEMETRY.write_text(json.dumps(demo) + "\n")
    httpd = ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    print(f"OpenHarness dashboard → http://127.0.0.1:{PORT}/")
    print(f"KB_ROOT={KB}")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()
