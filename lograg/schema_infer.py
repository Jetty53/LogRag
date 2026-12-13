"""Format-agnostic ingestion: infer a parsing recipe for an unknown log shape.

Called at most once per distinct log *shape* (not per line, not per file) —
the LLM designs a deterministic recipe (a regex or JSON field map, a
severity-normalization table, and the names of correlation-id fields), which
is then cached by a structural fingerprint and applied in plain Python for
every line. This keeps per-line parsing fast and free while still handling a
log format nobody hardcoded a parser for.
"""

from __future__ import annotations

import hashlib
import json
import re
import urllib.request
from datetime import datetime, timezone
from typing import Any

from lograg.config import OLLAMA_API_BASE, SCHEMA_INFER_MODEL

_SHAPE_RE = re.compile(r"[0-9]+")
_HEX_RE = re.compile(r"\b[0-9a-fA-F]{6,}\b")

CANONICAL_LEVELS = ("ERROR", "FATAL", "WARNING", "INFO", "DEBUG")

_SCHEMA_PROMPT = """You are a log-format analyst. Below are sample lines from one log file.
Infer a parsing recipe and return ONLY a JSON object (no prose, no markdown fences) with this shape:

{{
  "format": "regex" | "json_lines" | "unstructured",
  "regex": "<python re pattern with named groups (?P<ts>...), (?P<level>...), (?P<message>...), optionally (?P<host>...), (?P<service>...), (?P<pid>...), (?P<user>...)>",
  "json_fields": {{"ts": "<top-level JSON key for timestamp>", "level": "<key>", "message": "<key>", "host": "<key, optional>", "service": "<key, optional>"}},
  "severity_map": {{"<this format's level token>": "<one of ERROR, FATAL, WARNING, INFO, DEBUG>", ...}},
  "id_fields": ["<field name that looks like a correlation/request/trace/order/session id that could link this line to others>", ...]
}}

Rules:
- Use "regex" for plain-text lines with a recognizable structure; use "json_lines" only if every
  line is a standalone JSON object; use "unstructured" only if there is truly no recognizable structure.
- For "regex", the pattern must be a valid Python re pattern and must match the FULL sample lines
  (anchors not required). Favor named groups over unnamed ones.
- severity_map should cover every distinct level-like token you see in the samples.
- id_fields should list field/key NAMES only (e.g. "request_id"), not values, and only fields whose
  value could plausibly recur in other log lines/files to let an investigator hop between them.
- If you cannot find any correlation id fields, return an empty list for id_fields.

Sample lines:
{samples}
"""


def fingerprint_lines(sample_lines: list[str]) -> str:
    """Structural fingerprint: collapse digits/hex so similar-shaped lines (different
    timestamps/ids) hash the same, but differently-shaped logs hash differently."""
    shapes = []
    for line in sample_lines[:20]:
        s = _HEX_RE.sub("H", line)
        s = _SHAPE_RE.sub("#", s)
        shapes.append(s)
    digest = hashlib.sha256("\n".join(shapes).encode("utf-8", errors="replace")).hexdigest()
    return digest[:24]


def _ollama_chat_json(prompt: str) -> dict[str, Any] | None:
    payload = json.dumps(
        {
            "model": SCHEMA_INFER_MODEL,
            "messages": [{"role": "user", "content": prompt}],
            "format": "json",
            "stream": False,
            "options": {"temperature": 0.0},
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        f"{OLLAMA_API_BASE}/api/chat",
        data=payload,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            body = json.loads(resp.read())
    except (OSError, ValueError):
        return None
    content = (body.get("message") or {}).get("content")
    if not content:
        return None
    try:
        return json.loads(content)
    except ValueError:
        return None


def infer_schema(sample_lines: list[str]) -> dict[str, Any] | None:
    samples = "\n".join(sample_lines[:30])
    schema = _ollama_chat_json(_SCHEMA_PROMPT.format(samples=samples))
    if not isinstance(schema, dict) or "format" not in schema:
        return None
    schema.setdefault("severity_map", {})
    schema.setdefault("id_fields", [])
    schema.setdefault("json_fields", {})
    return schema


def _regex_group_names(regex: str | None) -> set[str]:
    if not regex:
        return set()
    try:
        return set(re.compile(regex).groupindex.keys())
    except re.error:
        return set()


def _schema_claims_ts(schema: dict[str, Any]) -> bool:
    if schema.get("format") == "json_lines":
        return bool((schema.get("json_fields") or {}).get("ts"))
    return "ts" in _regex_group_names(schema.get("regex"))


def _looks_like_timestamp(value: str) -> bool:
    """Format-agnostic check: does this string actually parse as a plausible
    date/time, not merely 'is it non-empty' or 'is it a number' (a pid or a
    byte count would pass that) — without hardcoding any one log's timestamp
    format. dateutil alone isn't strict enough on its own: parser.parse
    happily reads a bare "7801" as the year 7801, which would let exactly the
    pid-mislabeled-as-ts bug through — so a bare run of digits is rejected
    unless it's long enough to plausibly be an epoch timestamp (10 digits ~
    seconds since 1970, 13 ~ milliseconds), and any parsed date must fall in a
    sane calendar range."""
    if not value or not value.strip():
        return False
    value = value.strip()
    if value.isdigit():
        # Bare digits: dateutil tries to read these as a literal year (and
        # overflows on anything epoch-sized), so check plausible epoch ranges
        # directly instead. Anything else purely numeric (a pid, a byte
        # count, a short code) is too ambiguous to call a timestamp.
        if not (10 <= len(value) <= 13):
            return False
        try:
            seconds = int(value) / 1000.0 if len(value) == 13 else int(value)
            return 1970 <= datetime.fromtimestamp(seconds, tz=timezone.utc).year <= 2100
        except (ValueError, OverflowError, OSError):
            return False
    try:
        from dateutil import parser as dateutil_parser
    except ImportError:
        return True  # dependency unavailable: don't block ingestion on this
    try:
        dt = dateutil_parser.parse(value, fuzzy=False)
    except (ValueError, OverflowError, TypeError):
        return False
    return 1970 <= dt.year <= 2100


def _match_only(raw: str, schema: dict[str, Any]) -> dict[str, Any] | None:
    """Like apply_schema_line, but returns None whenever the format does not
    structurally match this line — never falls back to raw-only. Used only to
    measure whether a candidate schema actually fits real data; the always-
    succeeds behavior of apply_schema_line is correct for production ingest
    (every line must end up stored somehow) but makes "did it come through
    non-empty" checks on it vacuous, since even a line the schema failed to
    match still arrives as `message=raw text`, never empty."""
    fmt = schema.get("format")
    if fmt == "json_lines":
        try:
            obj = json.loads(raw)
        except ValueError:
            return None
        fields = schema.get("json_fields") or {}
        severity_map = schema.get("severity_map") or {}
        level = obj.get(fields.get("level", "level"))
        level = severity_map.get(str(level), str(level).upper() if level else None)
        message = obj.get(fields.get("message", "message"))
        return {"ts": obj.get(fields.get("ts", "timestamp")), "level": level, "message": str(message) if message else None}
    if fmt == "regex" and schema.get("regex"):
        try:
            cre = re.compile(schema["regex"])
        except re.error:
            return None
        m = cre.match(raw)
        if not m:
            return None
        groups = m.groupdict()
        level = groups.get("level")
        if level:
            level = (schema.get("severity_map") or {}).get(level, level.upper())
        return {"ts": groups.get("ts"), "level": level, "message": groups.get("message")}
    return None


def apply_schema_line(raw: str, schema: dict[str, Any]) -> dict[str, Any] | None:
    """Return the parse.py-shaped dict, or None to skip the line."""
    fmt = schema.get("format")
    severity_map = schema.get("severity_map") or {}
    if fmt == "json_lines":
        try:
            obj = json.loads(raw)
        except ValueError:
            return None
        fields = schema.get("json_fields") or {}
        level = obj.get(fields.get("level", "level"))
        level = severity_map.get(str(level), str(level).upper() if level else None)
        return {
            "ts": obj.get(fields.get("ts", "timestamp")),
            "pid": None,
            "user": None,
            "client_ip": None,
            "service": obj.get(fields.get("service")) if fields.get("service") else None,
            "host": obj.get(fields.get("host")) if fields.get("host") else None,
            "cluster": None,
            "level": level,
            "message": str(obj.get(fields.get("message", "message"), raw)),
            "raw": raw,
        }
    if fmt == "regex" and schema.get("regex"):
        try:
            cre = re.compile(schema["regex"])
        except re.error:
            return None
        m = cre.match(raw) or cre.search(raw)
        if not m:
            return {
                "ts": None,
                "pid": None,
                "user": None,
                "client_ip": None,
                "service": None,
                "host": None,
                "cluster": None,
                "level": None,
                "message": raw,
                "raw": raw,
            }
        groups = m.groupdict()
        level = groups.get("level")
        if level:
            level = severity_map.get(level, level.upper())
        return {
            "ts": groups.get("ts"),
            "pid": groups.get("pid"),
            "user": groups.get("user"),
            "client_ip": groups.get("client_ip"),
            "service": groups.get("service"),
            "host": groups.get("host"),
            "cluster": groups.get("cluster"),
            "level": level,
            "message": groups.get("message", raw),
            "raw": raw,
        }
    # "unstructured" or unrecognized format: raw-only, still searchable via search_text.
    return {
        "ts": None,
        "pid": None,
        "user": None,
        "client_ip": None,
        "service": None,
        "host": None,
        "cluster": None,
        "level": None,
        "message": raw,
        "raw": raw,
    }


def validate_schema(schema: dict[str, Any], sample_lines: list[str]) -> float:
    """Fraction of sample lines the schema genuinely matches/parses (via
    _match_only, which — unlike apply_schema_line — returns None rather than
    the raw line itself when the format doesn't fit), and, if the schema
    claims a ts field, whose extracted ts value actually looks like a
    timestamp rather than an arbitrary number the model mislabeled (a pid, a
    byte count...). Call with a sample spread across the whole file, not just
    its first lines, so a regex that only fits the lines the LLM was shown
    doesn't score as confident when the rest of the file looks different."""
    if not sample_lines:
        return 0.0
    claims_ts = _schema_claims_ts(schema)
    hits = 0
    for line in sample_lines:
        parsed = _match_only(line, schema)
        if not parsed or not parsed.get("message"):
            continue
        if claims_ts and not _looks_like_timestamp(parsed.get("ts") or ""):
            continue
        hits += 1
    return hits / len(sample_lines)


_ID_FIELD_RE_CACHE: dict[str, re.Pattern] = {}


def extract_ids_dynamic(text: str, id_fields: list[str]) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for field in id_fields:
        cre = _ID_FIELD_RE_CACHE.get(field)
        if cre is None:
            # Tolerate JSON's quoting around the key and/or value, e.g.
            # "request_id": "req-123" as well as plain request_id=req-123.
            cre = re.compile(re.escape(field) + r'["\']?\s*[=:]\s*["\']?([\w./:-]+)', re.IGNORECASE)
            _ID_FIELD_RE_CACHE[field] = cre
        for m in cre.finditer(text):
            pair = (field, m.group(1))
            if pair not in seen:
                seen.add(pair)
                found.append(pair)
    return found


def get_cached_schema(conn, fingerprint: str) -> dict[str, Any] | None:
    """Straight cache lookup, never infers. Used at read time (e.g. read_window)
    to replay the exact recipe a file was ingested with — zero LLM calls, no
    risk of a different sample drifting to a different schema later."""
    from lograg.db import execute

    row = execute(
        conn, "SELECT schema_json, confidence FROM log_schemas WHERE fingerprint = ?", (fingerprint,)
    ).fetchone()
    if not row:
        return None
    schema = json.loads(row["schema_json"])
    schema["confidence"] = row["confidence"]
    return schema


def get_or_infer_schema(conn, fingerprint: str, sample_lines: list[str]) -> tuple[dict[str, Any], float]:
    """Cache-aware: returns (schema, confidence). Confidence 0.0 means 'could not
    infer a usable schema' — caller should fall back to raw-only storage."""
    from lograg.db import execute

    row = execute(
        conn, "SELECT schema_json, confidence FROM log_schemas WHERE fingerprint = ?", (fingerprint,)
    ).fetchone()
    if row:
        return json.loads(row["schema_json"]), row["confidence"]

    schema = infer_schema(sample_lines)
    confidence = validate_schema(schema, sample_lines) if schema else 0.0
    schema = schema or {"format": "unstructured", "severity_map": {}, "id_fields": [], "json_fields": {}}
    execute(
        conn,
        """INSERT INTO log_schemas (fingerprint, schema_json, confidence, sample)
           VALUES (?, ?, ?, ?)
           ON CONFLICT (fingerprint) DO UPDATE SET
             schema_json = EXCLUDED.schema_json, confidence = EXCLUDED.confidence""",
        (fingerprint, json.dumps(schema), confidence, "\n".join(sample_lines[:5])),
    )
    conn.commit()
    return schema, confidence
