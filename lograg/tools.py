from __future__ import annotations

import re
import zipfile
from collections import Counter, defaultdict
from typing import Any

from lograg.config import WINDOW, ZIP_STORE_DIR
from lograg.db import connect, execute
from lograg.ingest import parse_file_lines
from lograg.parse import extract_ids
from lograg.schema_infer import apply_schema_line, extract_ids_dynamic, get_cached_schema

_KEEP_LEVELS = frozenset({"ERROR", "FATAL", "DETAIL", "CONTEXT", "HINT", "STATEMENT", "WARNING"})
# Levels worth treating as "a first sign of trouble" to jump to — DETAIL/
# CONTEXT/HINT/STATEMENT are Postgres-style continuation lines that only make
# sense attached to a preceding ERROR, not a standalone entry point; WARNING is
# included because plenty of real root causes (a dependency being removed, a
# version mismatch) are only ever logged at WARNING, never ERROR/FATAL.
_ENTRY_LEVELS = ("ERROR", "FATAL", "WARNING")
_COUNT_FIELDS = frozenset({"level", "service", "host", "pid"})

# A line that literally reports its own clean completion — found, this means
# everything before it in the file is a closed-out run segment, not an
# in-progress one still heading toward a later failure. Exists because a
# file can carry more than one run appended one after another (a process
# restarts, logs to the same file again): the "newest significant line"
# read_window jumps to for a "why did it stop" question can land on a real
# WARNING/ERROR that nonetheless belongs to an earlier run that itself
# finished fine — the actual failure, if any, is in the run(s) after this
# marker, not before it.
_EXIT_MARKER_RE = re.compile(
    r"(?i)\bnormal exit\b|\bnormal(?:ly)? exit(?:ed|ing)?\b|\bclean(?:ly)? exit(?:ed|ing)?\b"
    r"|\bshutdown complete\b|\bgraceful(?:ly)? (?:shut ?down|exit(?:ed)?)\b"
    r"|\bexit(?:ed|ing)? (?:normally|cleanly|successfully)\b|\bstopped (?:normally|cleanly)\b"
)

# Session-scoped visited state (one RCA conversation at a time, per the MCP
# server process). Lets a tool steer next_tool away from a hop the agent has
# already taken, and tells the agent when it has looped back so it can
# backtrack to another candidate instead of dead-ending silently. Keyed by
# (path, line_no) — the same address the agent cites with, not an internal id.
_visited_lines: set[tuple[str, int]] = set()
_visited_ids: set[tuple[str, str]] = set()

# The ground-truth record of what read_window/lookup_id calls actually
# happened, in order — exists because a model's own narration of its
# "Investigation path" has repeatedly turned out to invent hops that never
# happened (a pid claimed to appear on a line it never appears on, etc.).
# investigation_path() renders this log mechanically, so the agent can paste
# its output instead of reconstructing the path from memory.
_trail: list[dict[str, Any]] = []

# Every line read_window flagged with a stop_warning — i.e. a candidate the
# agent looked at and the server itself determined was NOT where anything
# stopped. Tracked separately from _trail because the final answer must
# name these as distinct, ruled-out findings rather than silently dropping
# them or (as has happened repeatedly) blending them into the real cause's
# narrative as if they were part of one continuous sequence.
_ruled_out: list[dict[str, Any]] = []

# Every ERROR/FATAL-level line actually visited via read_window this
# conversation that was NOT itself flagged ruled-out (stop_warning). Exists
# because a model's own final answer has repeatedly ignored an ERROR it
# already fetched via its own tool calls earlier in the same conversation,
# writing up a dead-end WARNING-level thread instead. root_cause() renders
# this mechanically so the agent (or a deterministic post-processing step)
# can force the real one into the answer regardless of what the model wrote.
_root_cause_candidates: list[dict[str, Any]] = []

# Every (kind, value) hop id read_window has ever surfaced this conversation,
# in the order first seen — not just whichever one it picked as "next_tool".
# Exists because the model has repeatedly tried only the first id offered on
# a line that actually carries several (e.g. two different pids), hit a dead
# end, and given up instead of going back for the others — even though the
# skill text already tells it to backtrack. lookup_id surfaces the untried
# ones mechanically on a dead end so there's no instruction to forget.
_all_hop_ids_seen: list[tuple[str, str]] = []

# Every per-run/per-job subfolder (a path nested two or more levels deep —
# "logs/<run-name>/<file>", not just "logs/<file>") any lookup_id result has
# touched this conversation, in the order first seen, plus which of those
# have already been suggested via a "explore this folder" fallback. Tracked
# across the whole conversation, not just the current dead-end id's own
# results — a dead-end id that happens not to touch the real per-job
# subfolder itself would otherwise make the fallback miss a subfolder a
# DIFFERENT, earlier id already pointed at.
_all_subfolders_seen: list[str] = []
_folders_suggested: set[str] = set()

# The timestamp of the very first line visited this conversation — the
# anchor for "is this candidate actually part of the same incident". A
# dataset can carry old/archived copies of a log from a totally different
# past incident (ts a year apart from the one actually being investigated);
# a hop can wander into one of those and land on a real ERROR/FATAL line that
# is nonetheless irrelevant noise, not the cause. Gating root-cause
# candidates on proximity to this anchor stops that from being reported as
# confirmed just because it happens to be the last ERROR/FATAL line visited.
_anchor_ts: str | None = None
_ROOT_CAUSE_WINDOW_SECONDS = 3 * 24 * 60 * 60  # 3 days — covers a multi-day install run

# The zip currently under investigation. Every tool call is scoped to this
# dataset so two ingested zips never get mixed into the same answer. Set by
# ingest() and by use_dataset().
_active_zip: str | None = None


def reset_visited() -> None:
    """Call after a fresh ingest/use_dataset so a new session starts clean."""
    _visited_lines.clear()
    _visited_ids.clear()
    _trail.clear()
    _ruled_out.clear()
    _root_cause_candidates.clear()
    _all_hop_ids_seen.clear()
    _all_subfolders_seen.clear()
    _folders_suggested.clear()
    global _anchor_ts
    _anchor_ts = None


def set_active_zip(zip_name: str) -> None:
    global _active_zip
    _active_zip = zip_name


def get_active_zip() -> str | None:
    return _active_zip


# Rough log-message templating: collapse the parts of a line that vary call to
# call (numbers, hex addresses, UUIDs) so repeated noisy messages collapse to
# one template. A line whose template occurs rarely is more likely to be a
# distinct, significant event than yet another instance of a routine message.
_HEX_RE = re.compile(r"0x[0-9a-fA-F]+")
_UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_NUM_RE = re.compile(r"\d+")


def _template(raw: str) -> str:
    s = _UUID_RE.sub("<uuid>", raw or "")
    s = _HEX_RE.sub("0x#", s)
    s = _NUM_RE.sub("#", s)
    return s


def _parse_ts(ts: str | None):
    if not ts:
        return None
    from datetime import datetime

    for fmt in ("%m/%d/%y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(ts, fmt)
        except ValueError:
            continue
    return None


def _conn(conn=None):
    return conn if conn is not None else connect()


def _require_zip() -> str | None:
    return _active_zip


_NO_DATASET = {"error": "no active dataset — call ingest(zip_path) or use_dataset(zip_name) first"}


# ---------------------------------------------------------------------------
# Reading actual line text straight from the stored zip. Only ERROR/FATAL/
# WARNING/etc. lines are cached in Postgres (the `events` table); everything
# else — and the exact raw text even of cached lines, if you want wider
# context around them — is read back from the zip on demand. This is bounded
# to the size of the one file touched, never the whole dataset.
# ---------------------------------------------------------------------------


def _read_file_lines(zip_name: str, path: str, start: int, end: int) -> list[str]:
    """1-indexed, inclusive line range from a single file inside the stored zip."""
    zpath = ZIP_STORE_DIR / zip_name
    if not zpath.exists():
        return []
    with zipfile.ZipFile(zpath) as zf:
        try:
            raw = zf.read(path).decode("utf-8", errors="replace")
        except KeyError:
            return []
    lines = raw.splitlines()
    start = max(1, start)
    end = min(len(lines), end)
    if start > end:
        return []
    return lines[start - 1 : end]


def _parse_stored_format(
    raw_lines: list[str],
    path: str,
    fmt: str | None,
    fingerprint: str | None,
    conn,
    zip_name: str | None = None,
    start_line: int = 1,
) -> list[dict | None]:
    """Replay the exact parsing recipe a file was ingested with (known regex,
    or the cached per-shape LLM-inferred schema) — zero re-sampling, zero
    repeat LLM calls, deterministic every time."""
    from lograg.parse import host_from_path, parse_line, parse_pidlevel_file, service_from_path

    svc = service_from_path(path)
    host = host_from_path(path)

    if fmt == "known":
        return [parse_line(ln, path) for ln in raw_lines]

    if fmt == "known_pidlevel":
        # The banner timestamp a line depends on may sit well before this
        # slice, so replay from the start of this one file (never another
        # file) up through the end of the requested range, then return just
        # the requested portion.
        end_line = start_line + len(raw_lines) - 1
        if start_line > 1 and zip_name:
            full_lines = _read_file_lines(zip_name, path, 1, end_line)
        else:
            full_lines = raw_lines
        full_parsed = parse_pidlevel_file("\n".join(full_lines), path)
        return full_parsed[-len(raw_lines):] if raw_lines else []

    schema = get_cached_schema(conn, fingerprint) if fingerprint else None
    if not schema or schema.get("confidence", 0.0) <= 0.0:
        out = []
        for ln in raw_lines:
            text = ln.rstrip("\n")
            if not text:
                out.append(None)
                continue
            out.append(
                {
                    "ts": None, "pid": None, "level": None, "message": text,
                    "raw": text, "service": svc, "host": host, "ids": extract_ids(text),
                }
            )
        return out

    id_fields = schema.get("id_fields") or []
    out = []
    for ln in raw_lines:
        text = ln.rstrip("\n")
        if not text:
            out.append(None)
            continue
        parsed = apply_schema_line(text, schema)
        if parsed is None:
            out.append(None)
            continue
        parsed.setdefault("service", svc)
        parsed.setdefault("host", host)
        if not parsed.get("service"):
            parsed["service"] = svc
        if not parsed.get("host"):
            parsed["host"] = host
        parsed["ids"] = extract_ids(text) + extract_ids_dynamic(text, id_fields)
        out.append(parsed)
    return out


def find_errors(
    service: str | None = None,
    host: str | None = None,
    text: str | None = None,
    path_contains: str | None = None,
    # WARNING is included by default, not just ERROR/FATAL — in a lot of real
    # logs (this bundle included) the actual root cause is only ever logged
    # at WARNING, never ERROR/FATAL, so defaulting to ERROR/FATAL alone would
    # make find_errors structurally unable to ever surface it.
    levels: tuple[str, ...] = ("ERROR", "FATAL", "WARNING"),
    limit: int = 20,
    conn=None,
) -> dict[str, Any]:
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)
    # Guard against a hallucinated/guessed service or host (e.g. "postgres",
    # "localhost") silently turning every call into an empty result: only
    # apply a filter whose value actually occurs in the ingested data.
    # Case-insensitive: service/host are now literal path-segment names (e.g.
    # "logs"), not an uppercase product code like the old "S1"/"S2" scheme.
    if service is not None:
        known_services = {r["service"] for r in execute(db, "SELECT DISTINCT service FROM files WHERE zip_name = ? AND service IS NOT NULL", (zip_name,))}
        if not any(service.lower() == s.lower() for s in known_services if s):
            service = None
    if host is not None:
        known_hosts = {r["host"] for r in execute(db, "SELECT DISTINCT host FROM files WHERE zip_name = ? AND host IS NOT NULL", (zip_name,))}
        if not any(host.lower() == h.lower() for h in known_hosts if h):
            host = None
    placeholders = ",".join("?" * len(levels))
    sql = f"""
        SELECT f.path, e.line_no, e.ts, f.service, f.host, e.level, e.pid, e.raw
        FROM events e JOIN files f ON f.id = e.file_id
        WHERE f.zip_name = ? AND e.level IN ({placeholders})
    """
    args: list[Any] = [zip_name, *levels]
    if service:
        sql += " AND LOWER(f.service) = LOWER(?)"
        args.append(service)
    if host:
        sql += " AND LOWER(f.host) = LOWER(?)"
        args.append(host)
    if path_contains:
        # Lets a question that names a specific run/component (e.g. "the
        # simple-install service") scope straight to the files whose own path
        # mentions it, instead of ranking across the whole dataset — much
        # easier to get right than orchestrating list_files + read_window by
        # hand, and still works for any dataset since it's just a substring
        # match against whatever path text is actually there.
        sql += " AND LOWER(f.path) LIKE LOWER(?)"
        args.append(f"%{path_contains}%")
    if text:
        sql += " AND e.raw LIKE ?"
        args.append(f"%{text}%")
    sql += " ORDER BY e.ts DESC NULLS LAST, e.line_no DESC LIMIT ?"
    # Pull a wider pool than requested so template-frequency ranking has
    # enough rows to tell routine noise from a rare, likely-significant line.
    pool_limit = max(limit, 200)
    args.append(pool_limit)
    rows = [dict(r) for r in execute(db, sql, args)]
    counts = Counter(_template(r["raw"]) for r in rows)
    for r in rows:
        r["template_count"] = counts[_template(r["raw"])]
    unvisited = [r for r in rows if (r["path"], r["line_no"]) not in _visited_lines]
    pool = unvisited or rows
    best = None
    best_key = None
    for idx, r in enumerate(pool):
        key = (r["template_count"], idx)  # rarer template wins; ties keep newest-first order
        if best_key is None or key < best_key:
            best_key = key
            best = r
    nxt = {"name": "read_window", "path": best["path"], "line_no": best["line_no"]} if best else None
    out: dict[str, Any] = {
        "stop": False,
        "next_tool": nxt,
        "errors": rows[:limit],
    }
    # If nothing has been read yet this conversation and a question names a
    # service/component (path_contains given), this call alone must not
    # decide where to start — the driver/sequencer file is supposed to be
    # the starting point regardless of exact question wording, and ranking
    # straight into find_errors' results can skip it entirely in favor of a
    # deeply-nested per-job symptom file that merely has a rarer template.
    if path_contains and not _trail:
        driver = execute(
            db,
            """SELECT path FROM files WHERE zip_name = ? AND LOWER(path) LIKE LOWER(?)
               AND ts_min IS NOT NULL ORDER BY (LENGTH(path) - LENGTH(REPLACE(path, '/', ''))) ASC LIMIT 1""",
            (zip_name, f"%{path_contains}%"),
        ).fetchone()
        if driver and (best is None or driver["path"] != best["path"]):
            out["note"] = (
                f'Nothing has been read yet this conversation. Before trusting this result\'s ranking, '
                f'call list_files(path_contains="{path_contains}") and start at its "likely_driver" file '
                f'(likely {driver["path"]}) — this applies to any question about a cause, error, warning, '
                f"or issue in this service, not only one phrased as \"why did it fail/stop\"."
            )
    return out


def read_window(
    path: str | None = None,
    line_no: int | None = None,
    n: int = WINDOW,
    conn=None,
) -> dict[str, Any]:
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)
    entry_placeholders = ",".join("?" * len(_ENTRY_LEVELS))
    # Whether this call is asking "where does this file's activity end" (no
    # line_no given) rather than reading a specific, already-known line for
    # its own sake — stop_warning only makes sense for the former. A line
    # someone explicitly cites for a reason isn't invalidated by ordinary
    # content continuing after it in the same file.
    checking_file_end = bool(path and not line_no)
    if path and not line_no:
        # A specific file was named but no line — read it from the end
        # backward, the way a human tails a log: the newest significant event
        # in *this* file, not just whatever's newest dataset-wide.
        newest_in_file = execute(
            db,
            f"""SELECT e.line_no
               FROM events e JOIN files f ON f.id = e.file_id
               WHERE f.zip_name = ? AND f.path = ? AND e.level IN ({entry_placeholders})
               ORDER BY e.ts DESC NULLS LAST, e.line_no DESC LIMIT 1""",
            (zip_name, path, *_ENTRY_LEVELS),
        ).fetchone()
        if newest_in_file:
            line_no = newest_in_file["line_no"]
        else:
            frow0 = execute(db, "SELECT line_count FROM files WHERE zip_name = ? AND path = ?", (zip_name, path)).fetchone()
            if not frow0:
                return {"error": f"no such file in active dataset: {path}", "lines": []}
            line_no = frow0["line_count"] or 1  # no indexed error here: start from the file's last line instead
    elif not path or not line_no:
        newest = execute(
            db,
            f"""SELECT f.path, e.line_no
               FROM events e JOIN files f ON f.id = e.file_id
               WHERE f.zip_name = ? AND e.level IN ({entry_placeholders})
               ORDER BY e.ts DESC NULLS LAST, e.line_no DESC LIMIT 1""",
            (zip_name, *_ENTRY_LEVELS),
        ).fetchone()
        if not newest:
            return {"error": "no errors indexed", "lines": []}
        path, line_no = newest["path"], newest["line_no"]

    frow = execute(
        db, "SELECT id, line_count, format, fingerprint FROM files WHERE zip_name = ? AND path = ?", (zip_name, path)
    ).fetchone()
    if not frow:
        return {"error": f"no such file in active dataset: {path}", "lines": []}

    lo = max(1, line_no - n)
    hi = min(frow["line_count"] or (line_no + n), line_no + n)
    raw_lines = _read_file_lines(zip_name, path, lo, hi)
    if not raw_lines:
        return {"error": "line not found", "lines": []}
    parsed_lines = _parse_stored_format(raw_lines, path, frow["format"], frow["fingerprint"], db, zip_name, lo)

    lines: list[dict[str, Any]] = []
    center = None
    for offset, (raw, parsed) in enumerate(zip(raw_lines, parsed_lines)):
        this_line_no = lo + offset
        p = parsed or {}
        entry = {
            "path": path,
            "line_no": this_line_no,
            "ts": p.get("ts"),
            "level": p.get("level"),
            "pid": p.get("pid"),
            "raw": raw,
            "ids": p.get("ids") or [],
        }
        lines.append(entry)
        if this_line_no == line_no:
            center = entry

    if center is None:
        return {"error": "line not found", "lines": []}

    # Keep every significant-level line anywhere in the window, plus the
    # center line, plus its immediate textual neighbors regardless of level —
    # an unstructured line with no recognized level (e.g. a bare crash
    # message that doesn't match this format's normal "pid LEVEL:" shape)
    # sitting right next to the center is still very likely part of the same
    # event, and dropping it just because it has no level hides real evidence.
    _NEIGHBOR_RADIUS = 3
    useful = [
        ln for ln in lines
        if ln.get("level") in _KEEP_LEVELS or abs(ln["line_no"] - line_no) <= _NEIGHBOR_RADIUS
    ]
    # Only pull hop ids from the center line and its own same-pid continuation
    # lines (true DETAIL/CONTEXT of that error) — other pids in the window are
    # unrelated, interleaved sessions and would send the chain off after noise.
    center_pid = center.get("pid")
    same_pid = [ln for ln in useful if ln["line_no"] == line_no or (center_pid and ln.get("pid") == center_pid)]
    hop_ids: list[dict[str, str]] = []
    seen: set[tuple[str, str]] = set()
    for ln in same_pid:
        for kind, value in ln.get("ids") or []:
            pair = (kind, value)
            if pair in seen:
                continue
            seen.add(pair)
            hop_ids.append({"kind": kind, "value": value})

    already_visited = (path, line_no) in _visited_lines
    _visited_lines.add((path, line_no))
    global _anchor_ts
    if not _trail:
        _anchor_ts = center.get("ts")
    if not _trail or _trail[-1] != {"type": "visit", "path": path, "line_no": line_no}:
        _trail.append({"type": "visit", "path": path, "line_no": line_no})
    unvisited_hops = [h for h in hop_ids if (h["kind"], h["value"]) not in _visited_ids]
    pick = unvisited_hops[0] if unvisited_hops else (hop_ids[0] if hop_ids else None)
    nxt = {"name": "files_for_id", "kind": pick["kind"], "value": pick["value"]} if pick else None
    for h in hop_ids:
        pair = (h["kind"], h["value"])
        if pair not in _all_hop_ids_seen:
            _all_hop_ids_seen.append(pair)

    for ln in useful:
        ln.pop("ids", None)

    # How much of this file's own content sits after the window just shown —
    # the concrete number behind "does activity actually end here, or does it
    # keep going": a line with hundreds of lines still following it in the
    # same file is not where anything stopped, no matter its level, since the
    # file's own record of events plainly continues past it. A bare number in
    # a JSON field is easy for a model to see without actually weighing, so
    # spell out the implication as a ready-made warning string too whenever
    # it's large enough to matter.
    lines_after_window = max(0, (frow["line_count"] or hi) - hi)
    stop_warning = None
    exit_marker = None
    if checking_file_end and lines_after_window > 0:
        # Look for a literal clean-completion line between here and the
        # file's actual end — bounded to this one file's remaining lines,
        # never the whole dataset.
        rest = _read_file_lines(zip_name, path, hi + 1, frow["line_count"] or hi + lines_after_window)
        for offset, rline in enumerate(rest):
            if _EXIT_MARKER_RE.search(rline):
                exit_marker = {"path": path, "line_no": hi + 1 + offset, "raw": rline.strip()}
                break
    new_run_pid = None
    if exit_marker and exit_marker["line_no"] < (frow["line_count"] or exit_marker["line_no"]):
        # A clean-exit line is frequently immediately followed, in the very
        # same file, by a different pid starting up — the next run. hop_ids
        # above deliberately never surfaces this (it only pulls ids from
        # lines sharing the CENTER line's pid, to keep interleaved unrelated
        # sessions from polluting a normal hop) — exactly the restriction
        # that hides this specific, highly relevant transition. Checked for
        # here, specifically, rather than loosened generally.
        scan_start = exit_marker["line_no"] + 1
        scan_end = min(frow["line_count"] or scan_start + 10, scan_start + 10)
        next_raw = _read_file_lines(zip_name, path, scan_start, scan_end)
        if next_raw:
            next_parsed = _parse_stored_format(next_raw, path, frow["format"], frow["fingerprint"], db, zip_name, scan_start)
            for p in next_parsed:
                cand_pid = (p or {}).get("pid")
                if cand_pid and cand_pid != center_pid:
                    new_run_pid = cand_pid
                    exit_marker["new_run_pid"] = new_run_pid
                    break
    if checking_file_end and (exit_marker or lines_after_window > 20):
        if exit_marker:
            stop_warning = (
                f'This file literally reports its own clean completion shortly after this line — '
                f'"{exit_marker["raw"]}" at {exit_marker["path"]}:{exit_marker["line_no"]}. Everything '
                f"up to and including that point is a run segment that finished successfully, not a "
                f"failure. Do NOT present this line as where anything stopped."
                + (
                    f' A DIFFERENT process (pid={new_run_pid}) starts immediately after that marker — '
                    f"that is the next run. Call lookup_id(kind=\"pid\", value=\"{new_run_pid}\") next, not "
                    f'a "source" id from the dead run you were just reading — those only repeat inside '
                    f"the same finished segment and go nowhere new."
                    if new_run_pid else
                    " If the file continues after that marker (a new run restarting in the same file), "
                    "the actual answer — if there is one — is somewhere after it, not before."
                )
            )
        else:
            stop_warning = (
                f"{lines_after_window} more lines of this file's own recorded activity follow after "
                f"line {hi} — this file plainly keeps going past this point. Do NOT present this line "
                f"as where anything stopped, regardless of its level. Look for a later candidate instead: "
                f"a line nearer this file's actual end, a different file's last event, or search_text for "
                f'a word like "stop"/"exit"/"shutdown"/"fatal" near the true end of the run.'
            )
        if new_run_pid:
            # Point straight at the new process's own id, not just the next
            # line — a plain read_window there would again only build
            # hop_ids from THAT line's own pid, so this is the one call that
            # actually gets the agent across the run boundary in one step.
            nxt = {"name": "lookup_id", "kind": "pid", "value": new_run_pid}
        elif exit_marker and exit_marker["line_no"] < (frow["line_count"] or exit_marker["line_no"]):
            nxt = {"name": "read_window", "path": path, "line_no": exit_marker["line_no"] + 1}
        if not any(r["path"] == path and r["line_no"] == line_no for r in _ruled_out):
            _ruled_out.append(
                {
                    "path": path,
                    "line_no": line_no,
                    "ts": center.get("ts"),
                    "raw": center.get("raw"),
                    "lines_after": lines_after_window,
                    "exit_marker": exit_marker,
                }
            )
    elif center.get("level") in ("ERROR", "FATAL"):
        # A real ERROR/FATAL line, not ruled out — record it as a root-cause
        # candidate regardless of whether this call was checking a file's end
        # or reading an already-known path:line_no (the latter is in fact the
        # common case: a hop lands here with an explicit line_no). But only if
        # it's plausibly part of the same incident as the anchor (the first
        # line visited this conversation) — a hop can wander into an old/
        # archived copy of a log from a completely different past incident
        # and land on a real ERROR that is nonetheless irrelevant noise.
        anchor_dt = _parse_ts(_anchor_ts)
        candidate_dt = _parse_ts(center.get("ts"))
        in_window = (
            anchor_dt is None
            or candidate_dt is None
            or abs((candidate_dt - anchor_dt).total_seconds()) <= _ROOT_CAUSE_WINDOW_SECONDS
        )
        if in_window and not any(c["path"] == path and c["line_no"] == line_no for c in _root_cause_candidates):
            _root_cause_candidates.append(
                {"path": path, "line_no": line_no, "ts": center.get("ts"), "raw": center.get("raw")}
            )

    trail_so_far = _render_trail()
    return {
        "stop": False,
        "path": path,
        "already_visited": already_visited,
        "lines_after_window_in_file": lines_after_window,
        "stop_warning": stop_warning,
        "exit_marker": exit_marker,
        "hop_ids": hop_ids,
        "next_tool": nxt,
        # The real "Investigation path" line as it stands after this call —
        # if this is your last tool call before answering, copy this
        # verbatim rather than writing your own version of it.
        "investigation_path_line": f"Investigation path: {trail_so_far}" if trail_so_far else None,
        "lines": useful,
    }


def lookup_id(
    kind: str,
    value: str,
    limit: int = 50,
    conn=None,
) -> dict[str, Any]:
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)
    # Capped per file (via ROW_NUMBER, not a plain ORDER BY line_no LIMIT) so
    # an id that recurs many times in one file can never crowd out every
    # other file it also appears in — a real cross-file hop depends on this;
    # without the per-file cap, "limit" rows could all come from a single
    # file and this would silently stop being a hop at all.
    rows = execute(
        db,
        """SELECT line_no, path, service, host, format, fingerprint FROM (
               SELECT i.line_no, f.path, f.service, f.host, f.format, f.fingerprint,
                      ROW_NUMBER() OVER (PARTITION BY f.path ORDER BY i.line_no) AS rn
               FROM ids i JOIN files f ON f.id = i.file_id
               WHERE f.zip_name = ? AND i.kind = ? AND i.value = ?
           ) sub
           WHERE rn <= ?
           ORDER BY path, line_no
           LIMIT ?""",
        (zip_name, kind, value, max(5, limit // 3), limit),
    ).fetchall()

    by_path: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        by_path[r["path"]].append(r)

    results: list[dict[str, Any]] = []
    for path, group in by_path.items():
        meta = group[0]
        line_nos = sorted(g["line_no"] for g in group)
        lo, hi = line_nos[0], line_nos[-1]
        raw_slice = _read_file_lines(zip_name, path, lo, hi)
        parsed_slice = _parse_stored_format(raw_slice, path, meta["format"], meta["fingerprint"], db, zip_name, lo)
        for g in group:
            idx = g["line_no"] - lo
            p = parsed_slice[idx] if 0 <= idx < len(parsed_slice) else None
            raw_text = raw_slice[idx] if 0 <= idx < len(raw_slice) else ""
            results.append(
                {
                    "path": path,
                    "line_no": g["line_no"],
                    "ts": (p or {}).get("ts"),
                    # service/host are per-file, not per-line — repeating them on
                    # every single line here just bloats the payload for no
                    # benefit; files_for_id already reports them per file.
                    "level": (p or {}).get("level"),
                    "pid": (p or {}).get("pid"),
                    "raw": raw_text,
                }
            )
    results.sort(key=lambda r: (r["ts"] is None, r["ts"] or "", r["path"], r["line_no"]))

    already_visited = (kind, value) in _visited_ids
    _visited_ids.add((kind, value))
    for r in results:
        p = r["path"]
        if p.count("/") >= 2:
            folder = p.rsplit("/", 1)[0].rsplit("/", 1)[-1]
            if folder not in _all_subfolders_seen:
                _all_subfolders_seen.append(folder)
    errors = [r for r in results if r.get("level") in ("ERROR", "FATAL")]
    # The id is often only on a CONTEXT/DETAIL continuation line, with the actual
    # ERROR/FATAL a line or two above in the same file — still worth a read_window hop.
    noteworthy = [r for r in results if r.get("level") in _KEEP_LEVELS]

    def _unvisited(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [r for r in candidates if (r["path"], r["line_no"]) not in _visited_lines]

    target = (
        (_unvisited(errors)[0] if _unvisited(errors) else None)
        or (_unvisited(noteworthy)[0] if _unvisited(noteworthy) else None)
        # Everything here has already been visited — still offer a hop rather
        # than dead-ending null, but the agent should treat this as a loop.
        or (errors[0] if errors else None)
        or (noteworthy[0] if noteworthy else None)
    )
    nxt = None
    if target:
        nxt = {"name": "read_window", "path": target["path"], "line_no": target["line_no"]}

    # When this id leads nowhere further, name any OTHER hop id read_window
    # has already surfaced this conversation that hasn't been tried yet — a
    # line can carry more than one correlation id (two different pids, say),
    # and only one of them turns out to actually explain the cause. Without
    # this, nothing stops the agent from treating "this one id dead-ended"
    # as "nothing more to try" and giving up instead of going back for it.
    try_also = None
    if nxt is None:
        # "source" ids are excluded here, deliberately — they're C++
        # file+line tags, not correlation ids: the same handful recur across
        # every line in one already-dead run segment and essentially never
        # lead anywhere new, so offering them burns tool-call budget one at
        # a time for no benefit (verified: 4 straight dead "source" lookups
        # before ever reaching a real next step). A real correlation id
        # (pid, txid, etc.) is the only kind worth suggesting here.
        untried = [
            {"kind": k, "value": v}
            for k, v in _all_hop_ids_seen
            if k != "source" and (k, v) != (kind, value) and (k, v) not in _visited_ids
        ]
        if untried:
            try_also = untried

    # Fully dead end — no further read_window target, no untried hop id
    # either. Rather than leave the agent to decide what to do next, point
    # at the deepest-nested folder any of this id's own citations already
    # touched: a per-run/per-job subfolder (e.g. "install_2026.05.11.../")
    # the sequencer/driver file only references by filename, never actually
    # carries an id into — its own sibling files there (a job's own output
    # log) are exactly where a per-job failure the driver never correlates
    # an id to would actually show up.
    explore_folder = None
    if nxt is None and not try_also:
        explore_folder = next((f for f in _all_subfolders_seen if f not in _folders_suggested), None)
        if explore_folder:
            _folders_suggested.add(explore_folder)

    # One representative path:line_no per distinct file this id touches —
    # exactly the citations an "Investigation path" line needs, spelled out
    # so the model can quote them directly instead of describing the hop in
    # vague prose ("pointed back to initialization in secondary files").
    by_path_first: dict[str, dict[str, Any]] = {}
    for r in results:
        by_path_first.setdefault(r["path"], r)
    citations = [f"{p}:{r['line_no']}" for p, r in by_path_first.items()]

    # Record this hop and its real destination in the ground-truth trail —
    # the id itself, plus the first file it actually touches, so
    # investigation_path() can render a real arrow even if the agent never
    # calls read_window on that destination again.
    if citations:
        _trail.append({"type": "hop", "kind": kind, "value": value})
        # Prefer a destination in a different file from wherever the trail
        # currently sits — the id often also hits the very file/line the
        # agent is already reading (that's where it noticed the id), which
        # makes a poor "destination" to show an arrow into.
        current_path = next(
            (e["path"] for e in reversed(_trail[:-1]) if e["type"] == "visit"), None
        )
        dest = next((r for p, r in by_path_first.items() if p != current_path), None)
        dest = dest or by_path_first[next(iter(by_path_first))]
        _trail.append({"type": "visit", "path": dest["path"], "line_no": dest["line_no"]})

    trail_so_far = _render_trail()
    out = {
        "stop": False,
        "already_visited": already_visited,
        "next_tool": nxt,
        "errors": errors,
        "files_touched_citations": citations,
        # If this is your last tool call before answering, copy this
        # verbatim as the Investigation path line rather than writing your
        # own version of it.
        "investigation_path_line": f"Investigation path: {trail_so_far}" if trail_so_far else None,
        "lines": results,
    }
    if try_also:
        out["try_also"] = try_also
        out["note"] = (
            f"This id ({kind}={value}) led nowhere further. But this conversation already saw "
            f"{len(try_also)} other hop id(s) on an earlier line that you have not tried yet "
            f'(listed in "try_also") — go back and lookup_id() one of those before concluding '
            f"there's no cause to find. Only give up once every id you've seen has been tried."
        )
    elif explore_folder:
        out["next_tool"] = {"name": "list_files", "path_contains": explore_folder}
        out["note"] = (
            f"This id ({kind}={value}) led nowhere further, and there's no other untried hop id "
            f'either. But one of its own citations sits in "{explore_folder}" — a per-run/per-job '
            f"subfolder the driver file only ever references by name, never actually carries an id "
            f"into. Call list_files(path_contains=\"{explore_folder}\") next: its sibling files there "
            f"(a job's own output log) are exactly where a per-job failure would show up that the "
            f"driver's own id chain never reaches. Don't conclude there's no cause to find without "
            f"checking there first."
        )
    return out


def _render_trail() -> str | None:
    if not _trail:
        return None
    out = ""
    last_cite: str | None = None
    pending_hop: str | None = None
    for entry in _trail:
        if entry["type"] == "visit":
            cite = f'{entry["path"]}:{entry["line_no"]}'
            if cite == last_cite:
                # A hop's synthetic destination followed by an actual
                # read_window on that exact same line — the same place
                # confirmed twice, not a further step, so don't repeat it.
                pending_hop = None
                continue
            if not out:
                out = cite
            elif pending_hop:
                out += f" --{pending_hop}--> {cite}"
                pending_hop = None
            else:
                out += f" , {cite}"
            last_cite = cite
        else:
            pending_hop = f'{entry["kind"]}={entry["value"]}'
    return out


def investigation_path() -> dict[str, Any]:
    """The real "Investigation path" line, built mechanically from the
    read_window/lookup_id calls actually made this conversation — not from
    anything inferred or remembered. Call this right before writing a final
    answer that used more than one tool call, and paste its "path" value
    verbatim; never reconstruct the path yourself, since any citation or id
    you did not get from an actual tool result is fabrication, not a hop."""
    out = _render_trail()
    if out is None:
        return {"path": None, "note": "No read_window/lookup_id calls recorded yet this conversation."}
    return {"path": out, "line": f"Investigation path: {out}"}


def ruled_out_findings() -> dict[str, Any]:
    """Every line this conversation's read_window calls flagged with a
    stop_warning — a candidate the server itself determined was NOT where
    anything stopped, given as ready-made disclosure text. These must be
    named in the final answer as separate, ruled-out findings, never folded
    into the real cause's narrative as if part of one continuous sequence,
    even though they were encountered along the way to it."""
    def _note(r: dict[str, Any]) -> str:
        head = f'{r["path"]}:{r["line_no"]} (ts={r["ts"]}) — "{(r.get("raw") or "").strip()}" — examined but ruled out as the cause: '
        marker = r.get("exit_marker")
        if marker:
            return (
                head + f'this file reports its own clean completion shortly after — '
                f'"{marker["raw"]}" at {marker["path"]}:{marker["line_no"]} — so this is a run '
                f"segment that finished successfully, not a failure."
            )
        return head + f'{r["lines_after"]} more lines of ordinary activity follow it in that same file.'

    notes = [_note(r) for r in _ruled_out]
    return {"ruled_out": _ruled_out, "notes": notes}


def root_cause() -> dict[str, Any]:
    """The most specific real, non-ruled-out ERROR/FATAL-level line actually
    visited via read_window this conversation — computed mechanically, never
    inferred, because a model's final answer has repeatedly ignored an ERROR
    it already fetched via its own earlier tool calls, writing up a dead-end
    WARNING-level thread instead. If "line" is non-null here, it is the real
    root cause: lead your final answer with it, in bold, even if you also
    describe other candidates afterward. If null, no ERROR/FATAL line was
    found not-ruled-out this conversation — say so plainly rather than
    presenting a WARNING-level guess as if it were confirmed."""
    if not _root_cause_candidates:
        return {"root_cause": None, "line": None}
    c = _root_cause_candidates[-1]
    return {"root_cause": c, "line": f'Root cause: {c["raw"].strip()} ({c["path"]}:{c["line_no"]})'}


def files_for_id(kind: str, value: str, conn=None) -> dict[str, Any]:
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)
    rows = execute(
        db,
        """SELECT f.path, f.service, f.host, COUNT(*) AS hits
           FROM ids i JOIN files f ON f.id = i.file_id
           WHERE f.zip_name = ? AND i.kind = ? AND i.value = ?
           GROUP BY f.path, f.service, f.host
           ORDER BY hits DESC""",
        (zip_name, kind, value),
    ).fetchall()
    files = [dict(r) for r in rows]
    return {
        "stop": False,
        "next_tool": {"name": "lookup_id", "kind": kind, "value": value},
        "most_hits": files[0] if files else None,
        "files": files,
    }


def count_by(
    field: str,
    level: str | None = None,
    service: str | None = None,
    host: str | None = None,
    path_contains: str | None = None,
    bucket: str | None = None,
    limit: int = 50,
    conn=None,
) -> dict[str, Any]:
    """Frequency/trend question, e.g. 'how many timeouts per hour': group matching
    lines by field (level/service/host/pid), optionally bucketed by hour/minute.
    Pass path_contains to scope the count to files whose path mentions a named
    service/component/run, the same way find_errors' path_contains does —
    without it, counts are across the whole active dataset."""
    if field not in _COUNT_FIELDS:
        return {"error": f"field must be one of {sorted(_COUNT_FIELDS)}"}
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)

    if bucket in ("hour", "minute") or field == "pid":
        # Per-line granularity is only available for lines cached in `events`
        # (ERROR/FATAL/WARNING/etc.) — routine log/info lines were never
        # duplicated into Postgres, so bucketed/pid counts can't cover them.
        bucket_len = 13 if bucket == "hour" else 16  # "YYYY-MM-DD HH" / "...HH:MM"
        select_cols = []
        group_cols = []
        if bucket:
            select_cols.append(f"substr(e.ts, 1, {bucket_len}) AS bucket")
            group_cols.append("bucket")
        select_cols.append(f"e.{field} AS {field}")
        group_cols.append(field)
        sql = f"SELECT {', '.join(select_cols)}, COUNT(*) AS n FROM events e JOIN files f ON f.id = e.file_id WHERE f.zip_name = ?"
        args: list[Any] = [zip_name]
        if level:
            sql += " AND e.level = ?"
            args.append(level.upper())
        if service:
            sql += " AND LOWER(f.service) = LOWER(?)"
            args.append(service)
        if host:
            sql += " AND LOWER(f.host) = LOWER(?)"
            args.append(host)
        if path_contains:
            sql += " AND LOWER(f.path) LIKE LOWER(?)"
            args.append(f"%{path_contains}%")
        sql += f" GROUP BY {', '.join(group_cols)} ORDER BY n DESC LIMIT ?"
        args.append(limit)
        rows = [dict(r) for r in execute(db, sql, args)]
        return {
            "stop": True,
            "counts": rows,
            "note": "bucketed/pid counts cover only cached significant-level lines (ERROR/FATAL/WARNING/DETAIL/CONTEXT/HINT/STATEMENT), not routine log/info lines",
        }

    sql = "SELECT fc.value AS value, SUM(fc.count) AS n FROM field_counts fc JOIN files f ON f.id = fc.file_id WHERE f.zip_name = ? AND fc.field = ?"
    args = [zip_name, field]
    if field != "service" and service:
        sql += " AND LOWER(f.service) = LOWER(?)"
        args.append(service)
    if field != "host" and host:
        sql += " AND LOWER(f.host) = LOWER(?)"
        args.append(host)
    if field != "level" and level:
        sql += " AND fc.file_id IN (SELECT file_id FROM field_counts WHERE field='level' AND value = ?)"
        args.append(level.upper())
    if path_contains:
        sql += " AND LOWER(f.path) LIKE LOWER(?)"
        args.append(f"%{path_contains}%")
    sql += f" GROUP BY fc.value ORDER BY n DESC LIMIT ?"
    args.append(limit)
    rows = [{field: r["value"], "n": r["n"]} for r in execute(db, sql, args)]
    return {"stop": True, "counts": rows}


def top_templates(
    level: str | None = None,
    service: str | None = None,
    path_contains: str | None = None,
    limit: int = 10,
    conn=None,
) -> dict[str, Any]:
    """Most common recurring message shapes (numbers/ids masked) among cached
    significant-level lines — a bounded, not whole-dataset, view (see note).
    Pass path_contains to scope to files whose path mentions a named
    service/component/run."""
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)
    sql = """SELECT f.path, e.line_no, e.ts, f.service, f.host, e.level, e.pid, e.raw
             FROM events e JOIN files f ON f.id = e.file_id WHERE f.zip_name = ?"""
    args: list[Any] = [zip_name]
    if level:
        sql += " AND e.level = ?"
        args.append(level.upper())
    if service:
        sql += " AND LOWER(f.service) = LOWER(?)"
        args.append(service)
    if path_contains:
        sql += " AND LOWER(f.path) LIKE LOWER(?)"
        args.append(f"%{path_contains}%")
    sql += " ORDER BY e.ts DESC NULLS LAST"
    rows = [dict(r) for r in execute(db, sql, args)]
    groups: dict[str, dict[str, Any]] = {}
    for r in rows:
        key = _template(r["raw"])
        g = groups.setdefault(key, {"template": key, "count": 0, "example": r})
        g["count"] += 1
    top = sorted(groups.values(), key=lambda g: g["count"], reverse=True)[:limit]
    return {
        "stop": True,
        "templates": top,
        "note": "computed only over cached significant-level lines (errors/warnings/etc.), not routine log/info lines",
    }


def window_stats(
    since: str | None = None,
    until: str | None = None,
    path: str | None = None,
    conn=None,
) -> dict[str, Any]:
    """Aggregate facts (exact, from per-file histograms computed at ingest —
    never a line scan) about a time range or file: counts by level, files
    touched, total lines — data to summarize, not a single root cause."""
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)
    sql = "SELECT id, path, ts_min, ts_max, line_count FROM files WHERE zip_name = ?"
    args: list[Any] = [zip_name]
    if path:
        sql += " AND path = ?"
        args.append(path)
    note = None
    if since:
        sql += " AND (ts_max IS NULL OR ts_max >= ?)"
        args.append(since)
        note = "since/until matched whole files whose time range overlaps the window; counts are each file's full totals, not trimmed to the exact window"
    if until:
        sql += " AND (ts_min IS NULL OR ts_min <= ?)"
        args.append(until)
        note = "since/until matched whole files whose time range overlaps the window; counts are each file's full totals, not trimmed to the exact window"
    frows = execute(db, sql, args).fetchall()

    file_ids = [r["id"] for r in frows]
    files_touched = sorted(r["path"] for r in frows)
    total_lines = sum(r["line_count"] for r in frows)
    ts_values = [r["ts_min"] for r in frows if r["ts_min"]] + [r["ts_max"] for r in frows if r["ts_max"]]

    level_counts: dict[str, int] = {}
    if file_ids:
        ph = ",".join("?" * len(file_ids))
        rows = execute(
            db,
            f"SELECT value, SUM(count) AS n FROM field_counts WHERE field = 'level' AND file_id IN ({ph}) GROUP BY value",
            file_ids,
        ).fetchall()
        level_counts = {r["value"]: r["n"] for r in rows}

    out = {
        "stop": True,
        "total_lines": total_lines,
        "level_counts": level_counts,
        "files_touched": files_touched,
        "time_range": [min(ts_values), max(ts_values)] if ts_values else None,
    }
    if note:
        out["note"] = note
    return out


def search_text(query: str, limit: int = 20, max_files: int = 50, conn=None) -> dict[str, Any]:
    """Full-text fallback: find lines by keyword when no ERROR/FATAL or ID hop
    gets traction. Greps the stored zip directly (bounded to max_files, since
    routine log/info lines were never indexed in Postgres at this scale) —
    files_scanned vs files_total tells you whether this was exhaustive."""
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)
    frows = execute(db, "SELECT path, service, host, line_count FROM files WHERE zip_name = ? ORDER BY path", (zip_name,)).fetchall()

    needle = query.lower()
    hits: list[dict[str, Any]] = []
    scanned = 0
    for f in frows:
        if scanned >= max_files or len(hits) >= limit:
            break
        raw_lines = _read_file_lines(zip_name, f["path"], 1, f["line_count"] or 10**9)
        scanned += 1
        for i, ln in enumerate(raw_lines, start=1):
            if needle in ln.lower():
                hits.append({"path": f["path"], "line_no": i, "service": f["service"], "host": f["host"], "raw": ln})
                if len(hits) >= limit:
                    break

    nxt = None
    if hits:
        pick = next((h for h in hits if (h["path"], h["line_no"]) not in _visited_lines), hits[0])
        nxt = {"name": "read_window", "path": pick["path"], "line_no": pick["line_no"]}
    return {
        "stop": False,
        "next_tool": nxt,
        "hits": hits,
        "files_scanned": scanned,
        "files_total": len(frows),
    }


def list_files(path_contains: str | None = None, conn=None) -> dict[str, Any]:
    """Every file in the active dataset, with its own error count and path
    depth — the file listing a human would scan to pick which log to start
    from. Pass path_contains to narrow it to files whose path mentions a
    named service/component/run. One row carries "likely_driver": true — the
    lowest-depth file that actually has timestamped activity (ts_min set);
    for a "why did it fail/stop" question, call read_window(path=that file)
    before reading anything else, not a file you noticed first some other
    way. Not the tool for reading a file's actual lines — follow up with
    read_window(path=...) for that."""
    zip_name = _require_zip()
    if not zip_name:
        return _NO_DATASET
    db = _conn(conn)
    sql = """SELECT f.path, f.line_count,
                  f.ts_min, f.ts_max,
                  COUNT(e.line_no) AS error_count
           FROM files f LEFT JOIN events e
             ON e.file_id = f.id AND e.level IN ('ERROR', 'FATAL')
           WHERE f.zip_name = ?"""
    args: list[Any] = [zip_name]
    if path_contains:
        sql += " AND LOWER(f.path) LIKE LOWER(?)"
        args.append(f"%{path_contains}%")
    sql += " GROUP BY f.id ORDER BY f.path"
    # format/service/host dropped here: format is an ingest-internal detail
    # the agent never needs, and service/host are generic path-derived labels
    # that add little beyond the path itself already shown — keeping this
    # listing lean matters because it can cover 100+ files in one call.
    rows = [dict(r) for r in execute(db, sql, args).fetchall()]
    for r in rows:
        r["depth"] = r["path"].count("/")
    # Precompute the driver-file pick the skill's own procedure asks the
    # agent to work out from depth/ts_min — doing it here means there's no
    # step where the agent can skip it or pick a file it noticed some other
    # way instead.
    timestamped = [r for r in rows if r["ts_min"]]
    if timestamped:
        driver = min(timestamped, key=lambda r: r["depth"])
        for r in rows:
            r["likely_driver"] = r is driver
    return {"files": rows}


def list_datasets(conn=None) -> dict[str, Any]:
    """Previously ingested zips you can switch to with use_dataset(zip_name)."""
    db = _conn(conn)
    rows = execute(
        db,
        "SELECT zip_name, COUNT(*) AS files, SUM(line_count) AS lines FROM files GROUP BY zip_name ORDER BY zip_name",
    ).fetchall()
    return {
        "active": _active_zip,
        "datasets": [dict(r) for r in rows],
    }


def use_dataset(zip_name: str, conn=None) -> dict[str, Any]:
    db = _conn(conn)
    exists = execute(db, "SELECT 1 FROM files WHERE zip_name = ? LIMIT 1", (zip_name,)).fetchone()
    if not exists:
        return {"error": f"no such ingested dataset: {zip_name}"}
    set_active_zip(zip_name)
    reset_visited()
    return {"active": zip_name}
