from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
# Permanent local store for every ingested zip (source of truth for line text —
# see lograg/db.py's module docstring-equivalent comment on why we never store
# one DB row per line). Nothing here is ever deleted by re-ingesting a
# *different* zip; only re-ingesting the same zip_name overwrites its own copy.
ZIP_STORE_DIR = DATA_DIR / "zips"
DEFAULT_ZIP = ZIP_STORE_DIR / "appdb-prod-support-bundle-20261211.zip"
SKILL_PATH = Path(__file__).parent / "skills" / "log_analyst.md"
WINDOW = 8
ENV_PATH = ROOT / ".env"


def _load_dotenv(path: Path) -> None:
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip("'").strip('"')
        if key:
            os.environ.setdefault(key, value)


_load_dotenv(ENV_PATH)

DATABASE_URL = os.environ.get(
    "LOGRAG_DATABASE_URL",
    "postgresql://lograg:lograg@127.0.0.1:5433/lograg",
)
FASTMCP_HOST = os.environ.get("FASTMCP_HOST", "0.0.0.0")
MCP_PORT = int(os.environ.get("MCP_PORT", "8000"))

# Used only for one-time, per-format-shape schema inference at ingest time
# (see schema_infer.py) — never called per line.
OLLAMA_API_BASE = os.environ.get("OLLAMA_API_BASE", "http://127.0.0.1:11434")
SCHEMA_INFER_MODEL = os.environ.get("OLLAMA_MODEL", "qwen2.5:7b-instruct")
