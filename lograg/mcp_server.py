"""MCP tools only. Langflow is the agent."""

from __future__ import annotations

import json
from pathlib import Path

from mcp.server.fastmcp import FastMCP
from starlette.requests import Request
from starlette.responses import JSONResponse

from lograg.config import DEFAULT_ZIP, FASTMCP_HOST, MCP_PORT, SKILL_PATH
from lograg.ingest import ingest_zip
from lograg.tools import count_by as count_by_fn
from lograg.tools import files_for_id as files_for_id_fn
from lograg.tools import find_errors as find_errors_fn
from lograg.tools import investigation_path as investigation_path_fn
from lograg.tools import ruled_out_findings as ruled_out_findings_fn
from lograg.tools import list_datasets as list_datasets_fn
from lograg.tools import list_files as list_files_fn
from lograg.tools import lookup_id as lookup_id_fn
from lograg.tools import read_window as read_window_fn
from lograg.tools import reset_visited, set_active_zip
from lograg.tools import root_cause as root_cause_fn
from lograg.tools import search_text as search_text_fn
from lograg.tools import top_templates as top_templates_fn
from lograg.tools import use_dataset as use_dataset_fn
from lograg.tools import window_stats as window_stats_fn

mcp = FastMCP(
    "lograg-rca",
    instructions=SKILL_PATH.read_text(encoding="utf-8"),
    host=FASTMCP_HOST,
    port=MCP_PORT,
)


def _json(data) -> str:
    return json.dumps(data, default=str)


@mcp.tool()
def ingest(zip_path: str = "") -> str:
    """Index a zip of log files and make it the active dataset. Every previously
    ingested zip is kept (switch back with use_dataset)."""
    result = ingest_zip(Path(zip_path) if zip_path else DEFAULT_ZIP)
    set_active_zip(result["zip"])
    reset_visited()
    return _json(result)


@mcp.tool()
def list_datasets() -> str:
    """Zips already ingested and available to switch to with use_dataset(zip_name)."""
    return _json(list_datasets_fn())


@mcp.tool()
def use_dataset(zip_name: str) -> str:
    """Switch the active dataset to a previously ingested zip (by its exact name,
    as list_datasets reports it) without re-ingesting it."""
    return _json(use_dataset_fn(zip_name=zip_name))


@mcp.tool()
def list_files(path_contains: str = "") -> str:
    """Every file in the active dataset with its path, depth, line count and
    error count. Pass path_contains to narrow it to files whose path mentions
    a named service/component/run. One row carries "likely_driver": true —
    for a "why did it fail/stop" question, start there, not at a file you
    noticed some other way."""
    return _json(list_files_fn(path_contains=path_contains or None))


@mcp.tool()
def read_window(path: str = "", line_no: int = 0, n: int = 8) -> str:
    """Lines around path:line_no (from find_errors/lookup_id/search_text's next_tool
    or hop_ids). If path/line_no are omitted, uses the newest ERROR/FATAL.
    Check "stop_warning" in the result before treating this line as a cause —
    if present, this file's own activity continues well past here, so this is
    NOT where anything stopped. If this is your last tool call before
    answering, your final answer's "Investigation path:" line must be this
    result's own "investigation_path_line" value, copied character for
    character — never a line you compose yourself."""
    return _json(
        read_window_fn(
            path=path or None,
            line_no=line_no or None,
            n=n,
        )
    )


@mcp.tool()
def lookup_id(kind: str, value: str, limit: int = 50) -> str:
    """All lines with this txid, query_id, lsn, pid, replica, session, or any other
    correlation id this dataset's lines carry. Required hop after read_window.
    If this dead-ends (next_tool null), check "try_also" — other hop ids
    read_window already surfaced this conversation that you have not tried
    yet. Call lookup_id on one of those before concluding there's no cause to
    find; a line can carry more than one id and only one of them may actually
    lead anywhere. If this is your last tool call before answering, your
    final answer's "Investigation path:" line must be this result's own
    "investigation_path_line" value, copied character for character — never
    a line you compose yourself."""
    return _json(lookup_id_fn(kind=kind, value=value, limit=limit))


@mcp.tool()
def files_for_id(kind: str, value: str) -> str:
    """Other log files that contain this ID. Call this after you see txid=/lsn=/query_id= in a window."""
    return _json(files_for_id_fn(kind=kind, value=value))


@mcp.tool()
def find_errors(
    service: str = "",
    host: str = "",
    text: str = "",
    path_contains: str = "",
    levels: str = "ERROR,FATAL,WARNING",
    limit: int = 20,
) -> str:
    """ERROR/FATAL/WARNING lines, newest first (levels is a comma-separated
    list — narrow it to e.g. "ERROR,FATAL" if you want to exclude WARNING).
    First row is the last matching line (often a symptom). Always read_window
    that path:line_no next. If the question names a specific
    service/component/run (e.g. "the simple-install service"), pass that
    exact word as path_contains to scope results to files whose path mentions
    it, instead of ranking across the whole dataset. Don't skip WARNING by
    assumption — plenty of real root causes are only ever logged at that
    level, never ERROR/FATAL. If you call this before reading anything else
    this conversation and the question names a service, check the result's
    "note" field — it tells you to start at list_files' "likely_driver" file
    instead if this ranking would have skipped it."""
    return _json(
        find_errors_fn(
            service=service or None,
            host=host or None,
            text=text or None,
            path_contains=path_contains or None,
            levels=tuple(lv.strip().upper() for lv in levels.split(",") if lv.strip()),
            limit=limit,
        )
    )


@mcp.tool()
def search_text(query: str, limit: int = 20) -> str:
    """Keyword search over log lines. Use when find_errors is empty or the next hop
    needs a word (e.g. "timeout", "disk") rather than an exact id. Bounded to a
    number of files per call (see files_scanned/files_total in the result)."""
    return _json(search_text_fn(query=query, limit=limit))


@mcp.tool()
def count_by(
    field: str,
    level: str = "",
    service: str = "",
    host: str = "",
    path_contains: str = "",
    bucket: str = "",
    limit: int = 50,
) -> str:
    """Frequency/trend counts (e.g. 'how many timeouts per hour'). field must be
    level, service, host, or pid. bucket (optional): 'hour' or 'minute'. If the
    question names a specific service/component/run, pass that word as
    path_contains — without it, counts are across the whole active dataset,
    not scoped to anything."""
    return _json(
        count_by_fn(
            field=field,
            level=level or None,
            service=service or None,
            host=host or None,
            path_contains=path_contains or None,
            bucket=bucket or None,
            limit=limit,
        )
    )


@mcp.tool()
def top_templates(level: str = "", service: str = "", path_contains: str = "", limit: int = 10) -> str:
    """Most common recurring log message shapes (numbers/ids masked) among
    error/warning-type lines. Use for 'what's routine noise' or 'what keeps happening'.
    Pass path_contains to scope to a named service/component/run."""
    return _json(
        top_templates_fn(level=level or None, service=service or None, path_contains=path_contains or None, limit=limit)
    )


@mcp.tool()
def window_stats(since: str = "", until: str = "", path: str = "") -> str:
    """Exact counts by level, files touched, and time range for a time window or a
    single file — data to summarize 'what happened', not a single root cause."""
    return _json(window_stats_fn(since=since or None, until=until or None, path=path or None))


@mcp.tool()
def investigation_path() -> str:
    """Call this right before writing a final answer that used more than one
    tool call, and paste its "line" value into your answer character for
    character — do not reformat it or write your own version. This is the
    real, mechanically-recorded sequence of read_window/lookup_id hops you
    actually made, not something to reconstruct or recall yourself; any
    path/id you did not get from this or another tool's own output is
    fabrication."""
    return _json(investigation_path_fn())


@mcp.tool()
def ruled_out_findings() -> str:
    """Candidates read_window itself flagged as NOT where anything stopped
    (its "stop_warning"), across this whole conversation. If this is
    non-empty and you cite a different line as the real cause, your answer
    must name each of these separately, with the reason it was ruled out —
    never blend them into the real cause's narrative as if part of one
    continuous sequence just because you passed through them on the way."""
    return _json(ruled_out_findings_fn())


@mcp.tool()
def root_cause() -> str:
    """Call this right before writing a final answer. Returns the most
    specific real, non-ruled-out ERROR/FATAL-level line actually visited via
    read_window this conversation, computed mechanically, never inferred. If
    "line" is non-null, your final answer must lead with it, in bold, as the
    confirmed root cause — do not instead lead with or settle on a
    WARNING-level candidate, a dead-end thread, or "further exploration
    needed" when this tool returns a real line. If "line" is null, no
    not-ruled-out ERROR/FATAL line was found yet — say so plainly."""
    return _json(root_cause_fn())


@mcp.resource("skill://log_analyst")
def log_analyst_skill() -> str:
    return SKILL_PATH.read_text(encoding="utf-8")


@mcp.custom_route("/investigation_path", methods=["GET"])
async def investigation_path_http(request: Request) -> JSONResponse:
    """Plain HTTP endpoint (not an MCP tool) returning the same real,
    mechanically-recorded investigation trail — for a post-processing step
    outside the LLM to append deterministically, since the model cannot be
    relied on to paste it itself."""
    return JSONResponse(investigation_path_fn())


@mcp.custom_route("/ruled_out_findings", methods=["GET"])
async def ruled_out_findings_http(request: Request) -> JSONResponse:
    """Plain HTTP endpoint (not an MCP tool) returning the same real,
    mechanically-recorded ruled-out candidates — for the same deterministic
    post-processing step, since the model has repeatedly blended these into
    the real cause's narrative instead of disclosing them separately."""
    return JSONResponse(ruled_out_findings_fn())


@mcp.custom_route("/root_cause", methods=["GET"])
async def root_cause_http(request: Request) -> JSONResponse:
    """Plain HTTP endpoint (not an MCP tool) returning the same real,
    mechanically-recorded root-cause ERROR/FATAL line — for the same
    deterministic post-processing step, since the model has repeatedly
    ignored an ERROR it already fetched via its own tool calls in favor of a
    dead-end WARNING-level thread."""
    return JSONResponse(root_cause_fn())


def main() -> None:
    import argparse

    p = argparse.ArgumentParser()
    p.add_argument("--transport", default="stdio", choices=("stdio", "sse", "streamable-http"))
    args = p.parse_args()
    mcp.run(transport=args.transport)


if __name__ == "__main__":
    main()
