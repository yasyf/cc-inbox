from __future__ import annotations

from captain_hook import (
    Event,
    Harness,
    HookResult,
    PostToolUseEvent,
    PostToolUseFailureEvent,
    SessionEndEvent,
    SessionStartEvent,
    StopEvent,
    SubagentStopEvent,
    UserPromptSubmitEvent,
    on,
)

from . import common

NATIVE_HARNESS = Harness("claude", "cursor")


@on(Event.SessionStart, skip_if=[NATIVE_HARNESS], skip_planning_agents=False)
def cci_session_start(evt: SessionStartEvent) -> HookResult | None:
    out = common.call_cci(evt, "session-start", "SessionStart", timeout=15)
    if not evt.is_subagent:
        common.call_cci(evt, "announce", "SessionStart", timeout=10)
    if text := common.parse_additional_context(out, "SessionStart"):
        return evt.context(text)
    return None


@on(Event.UserPromptSubmit, skip_if=[NATIVE_HARNESS], skip_planning_agents=False)
def cci_prompt(evt: UserPromptSubmitEvent) -> None:
    common.call_cci(evt, "prompt", "UserPromptSubmit", timeout=10)


@on(Event.PostToolUse | Event.PostToolUseFailure, skip_if=[NATIVE_HARNESS], skip_planning_agents=False)
def cci_post_tool_use(evt: PostToolUseEvent | PostToolUseFailureEvent) -> HookResult | None:
    event_name = "PostToolUseFailure" if evt.event is Event.PostToolUseFailure else "PostToolUse"
    out = common.call_cci(evt, "post-tool-use", event_name, timeout=10)
    if text := common.parse_additional_context(out, event_name):
        return evt.context(text)
    return None


@on(Event.Stop, skip_if=[NATIVE_HARNESS], skip_planning_agents=False)
def cci_stop(evt: StopEvent) -> HookResult | None:
    outcome = evt._raw.get("outcome")
    if outcome == "aborted":
        return None
    if outcome == "error":
        error = str(evt._raw.get("error") or "turn_error")
        common.call_cci(evt, "stop-failure", "StopFailure", timeout=10, extra={"error": error})
        return None
    out = common.call_cci(evt, "stop", "Stop", timeout=10)
    if reason := common.parse_block_reason(out):
        return evt.block(reason)
    return None


@on(Event.SubagentStop, skip_if=[NATIVE_HARNESS], skip_planning_agents=False)
def cci_subagent_stop(evt: SubagentStopEvent) -> HookResult | None:
    out = common.call_cci(evt, "subagent-stop", "SubagentStop", timeout=10)
    if reason := common.parse_block_reason(out):
        return evt.block(reason)
    return None


@on(Event.SessionEnd, skip_if=[NATIVE_HARNESS], skip_planning_agents=False)
def cci_session_end(evt: SessionEndEvent) -> None:
    common.call_cci(evt, "session-end", "SessionEnd", timeout=5)
