from __future__ import annotations

import re
from datetime import datetime
from typing import Any

LINE_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3} UTC) "
    r"\[(?P<pid>\d+)\] "
    r"(?P<user>\S+)"
    r"(?: from (?P<client_ip>[\d.]+))? "
    r"\[(?P<service>S[12])\] "
    r"\[(?P<host>[^\]]+)\] "
    r"\[(?P<cluster>[^\]]+)\] "
    r"(?P<level>LOG|ERROR|WARNING|FATAL|DETAIL|HINT|STATEMENT|CONTEXT):\s+"
    r"(?P<message>.*)$"
)

# A second known, hardcoded fast path alongside LINE_RE above — for a
# "<pid> LEVEL: message (source.cpp+line)" shape seen recurring across a real
# support bundle, with an occasional "*** MM/DD/YY HH:MM:SS ***" banner line
# that carries the wall-clock time for the lines that follow it (those lines
# never carry a timestamp of their own). Exact and free, like LINE_RE's own
# fast path; anything that doesn't match either still goes through the
# general LLM-based schema inference in schema_infer.py, so this is additive,
# not a replacement for handling an unfamiliar format.
PIDLEVEL_LINE_RE = re.compile(
    r"^\s*(?P<pid>\d+)\s+(?P<level>INFO|WARN|WARNING|ERROR|FATAL|DEBUG):\s*"
    r"(?P<message>.*?)(?:\s+\((?P<source>[\w./]+\+\d+)\))?$"
)
PIDLEVEL_BANNER_RE = re.compile(r"^\*{3}\s*(?P<ts>\d{2}/\d{2}/\d{2} \d{2}:\d{2}:\d{2})\s*\*{3}$")

ID_PATTERNS = (
    ("txid", re.compile(r"\btxid=([0-9A-Za-z]+)")),
    ("query_id", re.compile(r"\bquery_id=([0-9a-fA-F]+)")),
    ("lsn", re.compile(r"\blsn=([0-9A-Fa-f]+/[0-9A-Fa-f]+)")),
    ("replay_lsn", re.compile(r"\breplay_lsn=([0-9A-Fa-f]+/[0-9A-Fa-f]+)")),
    ("flush_lsn", re.compile(r"\bflush_lsn=([0-9A-Fa-f]+/[0-9A-Fa-f]+)")),
    # Optional parens after the keyword: some log writers phrase this as
    # "process (48984)" / "pid(48984)" rather than "pid=48984" — still the
    # same generic pid/backend/process vocabulary, just with parens instead
    # of "=" or a bare space before the number.
    ("pid", re.compile(r"\b(?:pid|backend|process)[ =]?\(?(\d+)\)?")),
    ("replica", re.compile(r"\breplica=([\w.-]+)")),
    ("primary", re.compile(r"\bprimary=([\w.-]+)")),
    ("session", re.compile(r"\bsession=([\d/]+)")),
    ("disk", re.compile(r"\bdisk=(\S+)")),
    ("relation", re.compile(r"\b(?:relation|rel)=([\w.]+)")),
)

def _path_parts(path: str) -> list[str]:
    return [p for p in path.replace("\\", "/").split("/") if p]


def service_from_path(path: str) -> str | None:
    """Best-effort fallback label when a line's own content doesn't carry a
    service/system name: the directory two levels above the file, by pure
    position in the path, not by matching any known product's naming
    convention. Works the same for any zip's layout; returns None for a path
    too shallow to have one (e.g. a file sitting at the zip's root)."""
    parts = _path_parts(path)
    return parts[-3] if len(parts) >= 3 else None


def host_from_path(path: str) -> str | None:
    """Same idea as service_from_path, one level closer to the file: the
    directory immediately containing it."""
    parts = _path_parts(path)
    return parts[-2] if len(parts) >= 2 else None


def extract_ids(message: str, pid: str | None = None) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for kind, cre in ID_PATTERNS:
        for m in cre.finditer(message):
            pair = (kind, m.group(1))
            if pair not in seen:
                seen.add(pair)
                found.append(pair)
    if pid:
        pair = ("pid", pid)
        if pair not in seen:
            found.append(pair)
    return found


def parse_line(raw: str, path: str = "") -> dict[str, Any] | None:
    text = raw.rstrip("\n")
    if not text or text.startswith("#"):
        return None
    m = LINE_RE.match(text)
    if not m:
        return {
            "ts": None,
            "pid": None,
            "user": None,
            "client_ip": None,
            "service": service_from_path(path),
            "host": host_from_path(path),
            "cluster": None,
            "level": None,
            "message": text,
            "raw": text,
            "ids": extract_ids(text),
        }
    data = m.groupdict()
    data["raw"] = text
    data["ids"] = extract_ids(data["message"], data.get("pid"))
    if not data.get("service"):
        data["service"] = service_from_path(path)
    if not data.get("host"):
        data["host"] = host_from_path(path)
    return data


def _normalize_pidlevel_ts(raw_ts: str) -> str:
    """"MM/DD/YY HH:MM:SS" (this banner format's native shape) sorts wrong as
    a plain string once a dataset spans more than one year or month — month
    is the leading field and year is the trailing one, so e.g. "08/11/25"
    (Aug 2025) sorts BEFORE "05/12/26" (May 2026) even though it's earlier,
    and a hop into a stale archived file from a past incident can end up
    ranked as "newest" purely from this, not from anything about the data
    itself. Every SQL ORDER BY e.ts and Python .sort(key=...ts...) in this
    codebase assumes plain string order is chronological order — true for
    the ISO "YYYY-MM-DD..." shape LINE_RE's format already uses, so
    converting to that same shape here (instead of patching every sort site)
    is the one place this needs fixing."""
    try:
        return datetime.strptime(raw_ts, "%m/%d/%y %H:%M:%S").strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return raw_ts


def parse_pidlevel_file(raw: str, path: str) -> list[dict[str, Any] | None]:
    """Whole-file parse for the PIDLEVEL_LINE_RE/PIDLEVEL_BANNER_RE shape.
    Needs to run over the whole file, not line by line in isolation, because
    a banner line's timestamp applies to every line after it until the next
    banner — state ordinary per-line parsing (parse_line above) doesn't need."""
    svc = service_from_path(path)
    host = host_from_path(path)
    current_ts: str | None = None
    out: list[dict[str, Any] | None] = []
    for raw_line in raw.splitlines():
        text = raw_line.rstrip("\n")
        if not text:
            out.append(None)
            continue
        banner = PIDLEVEL_BANNER_RE.match(text)
        if banner:
            current_ts = _normalize_pidlevel_ts(banner.group("ts"))
            out.append(None)
            continue
        m = PIDLEVEL_LINE_RE.match(text)
        if not m:
            out.append(
                {
                    "ts": current_ts, "pid": None, "level": None, "message": text,
                    "raw": text, "service": svc, "host": host, "ids": extract_ids(text),
                }
            )
            continue
        level = m.group("level")
        level = "WARNING" if level == "WARN" else level
        pid = m.group("pid")
        ids = extract_ids(m.group("message"), pid)
        source = m.group("source")
        if source:
            ids.append(("source", source))
        out.append(
            {
                "ts": current_ts, "pid": pid, "level": level, "message": m.group("message"),
                "raw": text, "service": svc, "host": host, "ids": ids,
            }
        )
    return out
