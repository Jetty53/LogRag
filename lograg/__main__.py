from __future__ import annotations

import argparse
import json
from pathlib import Path

from lograg.config import DEFAULT_ZIP
from lograg.ingest import ingest_zip


def main() -> None:
    p = argparse.ArgumentParser(prog="lograg")
    sub = p.add_subparsers(dest="cmd", required=True)
    ing = sub.add_parser("ingest", help="Index a zip of log files")
    ing.add_argument("zip", nargs="?", default=str(DEFAULT_ZIP))
    mcpp = sub.add_parser("mcp", help="MCP server for Langflow")
    mcpp.add_argument("--transport", default="stdio", choices=("stdio", "sse", "streamable-http"))
    args = p.parse_args()
    if args.cmd == "ingest":
        print(json.dumps(ingest_zip(Path(args.zip)), indent=2))
    elif args.cmd == "mcp":
        from lograg.mcp_server import mcp

        mcp.run(transport=args.transport)


if __name__ == "__main__":
    main()
