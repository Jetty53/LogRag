from __future__ import annotations

import shutil
import zipfile
from pathlib import Path

from lograg.config import ZIP_STORE_DIR
from lograg.db import connect, execute, executemany, init_db, reset_zip
from lograg.parse import (
    LINE_RE,
    PIDLEVEL_BANNER_RE,
    PIDLEVEL_LINE_RE,
    extract_ids,
    host_from_path,
    parse_line,
    parse_pidlevel_file,
    service_from_path,
)
from lograg.schema_infer import (
    apply_schema_line,
    extract_ids_dynamic,
    fingerprint_lines,
    get_or_infer_schema,
)

# Fraction of sampled lines that must match the hardcoded Postgres-style regex
# before we trust it for the whole file. Below this, the format is unknown and
# we fall back to LLM-assisted schema inference (schema_infer.py) instead.
_KNOWN_FORMAT_THRESHOLD = 0.5
_SAMPLE_SIZE = 30
# Validation uses a much bigger, whole-file sample than the LLM prompt does —
# a regex inferred from only the file's first lines can look perfect on those
# same lines and still fail on the rest of a file whose content isn't uniform
# (a captured stdout/stderr dump mixing banners, structured lines and raw
# text). Spreading the validation sample across the start/middle/end catches
# that; validate_schema would otherwise score such a schema as confident.
_VALIDATION_SAMPLE_SIZE = 150

# Lines at these levels get a full cached row in `events` (raw text + ts/pid).
# In any real log this is a tiny fraction of total volume — everything else
# (LOG/INFO/DEBUG-level lines, or whatever a foreign schema's severity_map
# didn't map to one of these) is never duplicated into Postgres; it's read
# back on demand straight from the stored zip (read_window/search_text). This
# is what lets ingest scale to a huge dataset without a per-line DB row.
EVENT_LEVELS = frozenset({"ERROR", "FATAL", "WARNING", "DETAIL", "CONTEXT", "HINT", "STATEMENT"})


def _sample_lines(raw: str) -> list[str]:
    lines = [ln for ln in raw.splitlines() if ln.strip()]
    return lines[:_SAMPLE_SIZE]


def _validation_sample(raw: str) -> list[str]:
    lines = [ln for ln in raw.splitlines() if ln.strip()]
    if len(lines) <= _VALIDATION_SAMPLE_SIZE:
        return lines
    third = _VALIDATION_SAMPLE_SIZE // 3
    mid = len(lines) // 2
    return lines[:third] + lines[mid - third // 2 : mid - third // 2 + third] + lines[-third:]


def parse_file_lines(raw: str, path: str, conn) -> tuple[list[dict | None], str, str | None]:
    """Route a file's lines through the known fast parser, or an inferred one.

    Returns (parsed_lines, format, fingerprint) — format/fingerprint are stored
    on the file's row so read_window/lookup_id can replay the exact same
    parsing recipe later without re-sampling or re-inferring anything.
    """
    sample = _sample_lines(raw)
    known_hits = sum(1 for ln in sample if LINE_RE.match(ln.rstrip("\n")))
    known_rate = (known_hits / len(sample)) if sample else 0.0

    # Every branch below returns a list the same length as raw.splitlines(),
    # one entry (dict or None) per original line, so line_no (assigned by the
    # caller via enumerate) always matches the real line number in the file —
    # even though blank lines are skipped (None), nothing is skipped's slot.
    if known_rate >= _KNOWN_FORMAT_THRESHOLD or not sample:
        return [parse_line(ln, path) for ln in raw.splitlines()], "known", None

    pidlevel_hits = sum(
        1 for ln in sample if PIDLEVEL_LINE_RE.match(ln) or PIDLEVEL_BANNER_RE.match(ln)
    )
    if sample and (pidlevel_hits / len(sample)) >= _KNOWN_FORMAT_THRESHOLD:
        return parse_pidlevel_file(raw, path), "known_pidlevel", None

    fingerprint = fingerprint_lines(sample)
    schema, confidence = get_or_infer_schema(conn, fingerprint, _validation_sample(raw))
    if confidence <= 0.0:
        # Could not infer anything usable: store every line raw-only so it is
        # still fully searchable via search_text, just not structured.
        out = []
        for ln in raw.splitlines():
            text = ln.rstrip("\n")
            if not text:
                out.append(None)
                continue
            out.append(
                {
                    "ts": None, "pid": None, "user": None, "client_ip": None,
                    "service": service_from_path(path), "host": host_from_path(path),
                    "cluster": None, "level": None, "message": text,
                    "raw": text, "ids": extract_ids(text),
                }
            )
        return out, "inferred", fingerprint

    id_fields = schema.get("id_fields") or []
    out = []
    for ln in raw.splitlines():
        text = ln.rstrip("\n")
        if not text:
            out.append(None)
            continue
        parsed = apply_schema_line(text, schema)
        if parsed is None:
            out.append(None)
            continue
        if not parsed.get("service"):
            parsed["service"] = service_from_path(path)
        if not parsed.get("host"):
            parsed["host"] = host_from_path(path)
        # Keep the fixed Postgres-style ids too (cheap, and some foreign logs
        # still embed e.g. a txid), unioned with the schema's own id fields.
        parsed["ids"] = extract_ids(text) + extract_ids_dynamic(text, id_fields)
        out.append(parsed)
    return out, "inferred", fingerprint


def _store_zip(zip_path: Path) -> Path:
    """Copy the uploaded zip into the permanent local store, if it isn't
    already there. This is the only durable copy of the actual log text."""
    ZIP_STORE_DIR.mkdir(parents=True, exist_ok=True)
    dest = ZIP_STORE_DIR / zip_path.name
    if zip_path.resolve() != dest.resolve():
        shutil.copyfile(zip_path, dest)
    return dest


def ingest_zip(zip_path: Path) -> dict[str, int]:
    zip_path = Path(zip_path)
    if not zip_path.exists():
        raise FileNotFoundError(zip_path)

    stored_path = _store_zip(zip_path)
    zip_name = stored_path.name

    conn = connect()
    init_db(conn)
    reset_zip(conn, zip_name)

    files = 0
    events_n = 0
    ids_n = 0
    total_lines = 0
    with zipfile.ZipFile(stored_path) as zf:
        for info in zf.infolist():
            if info.is_dir() or info.filename.endswith("/"):
                continue
            path = info.filename.replace("\\", "/")
            if not (path.endswith(".log") or path.endswith(".txt")):
                continue
            raw = zf.read(info).decode("utf-8", errors="replace")
            svc = service_from_path(path)
            host = host_from_path(path)

            parsed_lines, fmt, fingerprint = parse_file_lines(raw, path, conn)

            level_counts: dict[str, int] = {}
            ts_min: str | None = None
            ts_max: str | None = None
            event_rows: list[tuple] = []
            id_rows: list[tuple] = []
            # The file's true line count — len(parsed_lines), not the number of
            # entries that parsed to something — so read-time tools (read_window,
            # lookup_id) that clamp a window against files.line_count never cut
            # off real lines just because blank lines or banner lines in between
            # parsed to None (e.g. the known_pidlevel banner lines).
            true_line_count = len(parsed_lines)
            line_count = 0
            for i, parsed in enumerate(parsed_lines, start=1):
                if parsed is None:
                    continue
                line_count += 1
                level = parsed.get("level") or "UNKNOWN"
                level_counts[level] = level_counts.get(level, 0) + 1
                ts = parsed.get("ts")
                if ts:
                    if ts_min is None or ts < ts_min:
                        ts_min = ts
                    if ts_max is None or ts > ts_max:
                        ts_max = ts
                if level in EVENT_LEVELS:
                    event_rows.append((i, ts, parsed.get("pid"), level, parsed["raw"]))
                for kind, value in parsed.get("ids") or []:
                    id_rows.append((i, kind, value))

            cur = execute(
                conn,
                """INSERT INTO files (zip_name, path, service, host, line_count, ts_min, ts_max, format, fingerprint)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) RETURNING id""",
                (zip_name, path, svc, host, true_line_count, ts_min, ts_max, fmt, fingerprint),
            )
            file_id = cur.fetchone()["id"]
            files += 1
            total_lines += true_line_count

            executemany(
                conn,
                "INSERT INTO events (file_id, line_no, ts, pid, level, raw) VALUES (?, ?, ?, ?, ?, ?)",
                [(file_id, *r) for r in event_rows],
            )
            events_n += len(event_rows)
            executemany(
                conn,
                "INSERT INTO ids (file_id, line_no, kind, value) VALUES (?, ?, ?, ?)",
                [(file_id, *r) for r in id_rows],
            )
            ids_n += len(id_rows)
            executemany(
                conn,
                "INSERT INTO field_counts (file_id, field, value, count) VALUES (?, 'level', ?, ?)",
                [(file_id, lvl, n) for lvl, n in level_counts.items()],
            )
            if svc:
                execute(conn, "INSERT INTO field_counts (file_id, field, value, count) VALUES (?, 'service', ?, ?)", (file_id, svc, line_count))
            if host:
                execute(conn, "INSERT INTO field_counts (file_id, field, value, count) VALUES (?, 'host', ?, ?)", (file_id, host, line_count))

    conn.commit()
    conn.close()
    return {"files": files, "lines": total_lines, "events": events_n, "ids": ids_n, "zip": zip_name}
