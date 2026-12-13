import re

import requests

from lfx.custom.custom_component.component import Component
from lfx.io import MessageInput, MessageTextInput, Output
from lfx.schema.message import Message


class AppendInvestigationPath(Component):
    display_name = "Append Investigation Path"
    description = (
        "Overwrites any Investigation path line the model wrote with the real, "
        "backend-verified one from the MCP server, so the chain shown is always "
        "exactly what the agent actually called, never a line the model composed."
    )
    icon = "git-branch"
    name = "AppendInvestigationPath"

    # A plain URL field, not the MCP Tools component's server picker: that
    # picker only stores a server *name* for a generic component (its
    # "config" comes back empty — only the built-in MCPTools component has
    # the internal logic to resolve a name into the real url), so it cannot
    # actually be reused here. This default matches MCP_PORT in the
    # project's .env; change it if that ever changes.
    inputs = [
        MessageInput(name="input_message", display_name="Agent Message"),
        MessageTextInput(
            name="mcp_investigation_path_url",
            display_name="MCP investigation_path URL",
            value="http://127.0.0.1:8010/investigation_path",
            info="Where the MCP server's /investigation_path endpoint is reachable from Langflow.",
        ),
    ]
    outputs = [
        Output(display_name="Message", name="output_message", method="run"),
    ]

    def run(self) -> Message:
        text = self.input_message.text or ""
        line = None
        ip_error = None
        notes: list[str] = []
        ro_error = None
        root_cause_line = None
        rc_error = None
        try:
            root_cause_url = self.mcp_investigation_path_url.replace(
                "/investigation_path", "/root_cause"
            )
            resp0 = requests.get(root_cause_url, timeout=5)
            resp0.raise_for_status()
            root_cause_line = resp0.json().get("line")
        except Exception as exc:  # noqa: BLE001 - surfaced below, not swallowed
            rc_error = f"{type(exc).__name__}: {exc}"
        try:
            resp = requests.get(self.mcp_investigation_path_url, timeout=5)
            resp.raise_for_status()
            line = resp.json().get("line")
        except Exception as exc:  # noqa: BLE001 - surfaced below, not swallowed
            ip_error = f"{type(exc).__name__}: {exc}"
        try:
            ruled_out_url = self.mcp_investigation_path_url.replace(
                "/investigation_path", "/ruled_out_findings"
            )
            resp2 = requests.get(ruled_out_url, timeout=5)
            resp2.raise_for_status()
            notes = resp2.json().get("notes") or []
        except Exception as exc:  # noqa: BLE001 - surfaced below, not swallowed
            ro_error = f"{type(exc).__name__}: {exc}"
        # Strip everything from the model's own "Investigation path:" onward
        # (not just that one line — it sometimes puts the header on its own
        # line and the actual content on the next, which a single-line regex
        # would miss and leave behind, duplicating the real one appended
        # below). It has repeatedly turned out fabricated or malformed, so
        # none of it is trusted here regardless of what it says.
        text = re.sub(r"(?is)investigation path:.*", "", text).rstrip()
        if root_cause_line:
            # Forced to the very top, in bold — the model has repeatedly
            # already fetched this exact ERROR via its own tool calls earlier
            # in the conversation, then ignored it in favor of a dead-end
            # WARNING-level thread when writing the final answer. This makes
            # the confirmed cause visible regardless of what the model wrote.
            _, _, rest = root_cause_line.partition(": ")
            text = f"**Root cause:** {rest or root_cause_line}\n\n{text}"
        elif rc_error:
            text = f"[Root cause lookup failed: {rc_error}]\n\n{text}"
        if notes:
            # Always disclosed separately, mechanically — the model has
            # repeatedly blended a ruled-out candidate into the real cause's
            # narrative as if it were part of one continuous sequence
            # instead of naming it as its own distinct, ruled-out finding.
            bullets = "\n".join(f"- {n}" for n in notes)
            text = f"{text}\n\nAlso investigated, but ruled out as the cause:\n{bullets}"
        elif ro_error:
            text = f"{text}\n\n[Ruled-out findings lookup failed: {ro_error}]"
        if line:
            text = f"{text}\n\n{line}"
        elif ip_error:
            # Fail loud, not silent: if this ever breaks again, it must show
            # up in the chat itself, not just quietly produce no path line.
            text = f"{text}\n\n[Investigation path lookup failed: {ip_error}]"
        self.input_message.text = text
        self.status = self.input_message
        return self.input_message
