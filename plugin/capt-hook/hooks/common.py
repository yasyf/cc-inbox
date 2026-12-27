from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

from captain_hook import BaseHookEvent
from captain_hook.harness.registry import current_provider
from captain_hook.protocol.v1 import PROVIDER_TO_HARNESS
from captain_hook.util import reqenv

__capt_hook_skip__ = True

PLUGIN_ROOT = Path(__file__).resolve().parents[2]
BIN = PLUGIN_ROOT / "bin" / "cci"


def resolve_binary() -> str | None:
    override = reqenv.getenv("PI_CCI_BIN")
    if isinstance(override, str) and override:
        return override
    if BIN.exists():
        return str(BIN)
    return shutil.which("cci")


def build_payload(
    evt: BaseHookEvent,
    event_name: str,
    *,
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = dict(evt._raw)
    payload["hook_event_name"] = event_name
    if harness := PROVIDER_TO_HARNESS.get(current_provider()):
        payload["harness"] = harness
    if evt.is_subagent:
        parent_session = reqenv.getenv("PI_PARENT_SESSION_ID")
        if isinstance(parent_session, str) and parent_session:
            payload["session_id"] = parent_session
    if extra:
        payload.update(extra)
    return payload


def call_cci(
    evt: BaseHookEvent,
    subcommand: str,
    event_name: str,
    *,
    timeout: int = 10,
    extra: dict[str, Any] | None = None,
) -> str | None:
    binary = resolve_binary()
    if not binary:
        return None
    payload = build_payload(evt, event_name, extra=extra)
    try:
        return evt.ctx.call_cli(
            [binary, "hook", subcommand],
            input=json.dumps(payload),
            timeout=timeout,
            cwd=str(evt.cwd) if evt.cwd else None,
            throw=False,
        )
    except UnicodeDecodeError:
        return None


def parse_additional_context(raw: str | None, expected_event: str) -> str | None:
    if not raw:
        return None
    try:
        envelope = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None
    if not isinstance(envelope, dict):
        return None
    specific = envelope.get("hookSpecificOutput")
    if not isinstance(specific, dict) or specific.get("hookEventName") != expected_event:
        return None
    text = specific.get("additionalContext")
    if not isinstance(text, str) or not text:
        return None
    return text


def parse_block_reason(raw: str | None) -> str | None:
    if not raw:
        return None
    try:
        decision = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None
    if not isinstance(decision, dict):
        return None
    reason = decision.get("reason")
    if decision.get("decision") != "block" or not isinstance(reason, str) or not reason:
        return None
    return reason
