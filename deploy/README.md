# Langflow + Postgres + MCP

Postgres and the MCP server run in Docker. Ollama and Langflow run natively on
the Windows host (Langflow's Docker image is blocked by org policy here).

```text
ollama pull qwen2.5:7b-instruct
docker compose --env-file .env -f deploy/docker-compose.yml up --build
python -m lograg ingest
```

- Postgres localhost:5433 (`lograg` DB)
- MCP SSE http://localhost:8010/sse
- Langflow http://localhost:7860 (run natively, see below)

## Langflow (host Python)

1. `uv venv .venv-langflow && uv pip install --python .venv-langflow/Scripts/python.exe langflow`
2. `$env:LANGFLOW_SUPERUSER="admin"; $env:LANGFLOW_SUPERUSER_PASSWORD="<pw>"; .venv-langflow\Scripts\langflow run`
3. Register the MCP server once: `POST /api/v2/mcp/servers/lograg-rca` with
   `{"url": "http://127.0.0.1:8010/sse"}`

Flow: Chat Input → Agent → Chat Output.
Agent tools = MCP server `lograg-rca` (`http://127.0.0.1:8010/sse`), exposing
`ingest`, `find_errors`, `read_window`, `lookup_id`, `files_for_id`,
`search_text`, `count_by`, `top_templates`, `window_stats`.
Model = Language Model component, provider Ollama, model `qwen2.5:7b-instruct`,
base URL `http://127.0.0.1:11434`.
System prompt = `lograg/skills/log_analyst.md`.
