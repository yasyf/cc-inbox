# /// script
# dependencies = ["capt-hook>=12.122.24"]
# ///

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from contextlib import AbstractContextManager
from pathlib import Path

from captain_hook import Action, Event, app
from captain_hook.conditions import matches_conditions
from captain_hook.loader import discover_pack
from captain_hook.packs.manager import pack_module_name
from captain_hook.testing.helpers import mock_event
from captain_hook.util import reqenv

HOOKS = Path(__file__).resolve().parents[1]
PLUGIN_ROOT = Path(__file__).resolve().parents[3]


class PackTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        app.reset()
        name = PLUGIN_ROOT.name
        discover_pack(name, HOOKS)
        cls.package = f"captain_hook._packs.{pack_module_name(name)}"
        cls.common = sys.modules[f"{cls.package}.common"]
        cls.session = sys.modules[f"{cls.package}.session"]
        cls.original_bin = cls.common.BIN

    @classmethod
    def tearDownClass(cls) -> None:
        cls.common.BIN = cls.original_bin
        app.reset()

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cwd = Path(self.tmp.name) / "repo"
        self.cwd.mkdir()

    def tearDown(self) -> None:
        self.common.BIN = self.original_bin
        self.tmp.cleanup()

    def request_env(self, provider: str | None = "pi", **extra: str) -> AbstractContextManager[reqenv.RequestOverrides]:
        env = dict(extra)
        if provider is not None:
            env["CAPT_HOOK_PROVIDER"] = provider
        return reqenv.use_request(
            reqenv.RequestOverrides(
                env=env,
                cwd=str(self.cwd),
                client_ppid=0,
                session_id="pi-sess-1",
            )
        )

    def stub(
        self,
        *,
        stdout_by_sub: dict[str, str] | None = None,
        stdout: str = "",
        returncode: int = 0,
        name: str = "stub-cci",
        bind: bool = True,
    ) -> tuple[Path, Path]:
        root = Path(self.tmp.name)
        log = root / f"{name}.jsonl"
        binary = root / name
        mapping = stdout_by_sub or {}
        binary.write_text(
            "#!/usr/bin/env python3\n"
            "import json, pathlib, sys\n"
            f"log = pathlib.Path({str(log)!r})\n"
            f"mapping = {mapping!r}\n"
            "raw = sys.stdin.read()\n"
            "entry = {'argv': sys.argv[1:], 'stdin': json.loads(raw) if raw.strip() else None}\n"
            "with log.open('a') as f:\n"
            "    f.write(json.dumps(entry) + '\\n')\n"
            "sub = sys.argv[2] if len(sys.argv) > 2 else ''\n"
            f"out = mapping.get(sub, {stdout!r})\n"
            "sys.stdout.write(out)\n"
            f"raise SystemExit({returncode})\n"
        )
        binary.chmod(0o755)
        if bind:
            self.common.BIN = binary
        return binary, log

    def calls(self, log: Path) -> list[dict[str, object]]:
        if not log.exists():
            return []
        return [json.loads(line) for line in log.read_text().splitlines() if line.strip()]

    def test_discover_pack_loads_every_module_and_hook(self) -> None:
        self.assertEqual(app._state.load_errors, [])
        self.assertEqual(len(app._state.hooks), 6)
        for module in ("common", "session"):
            self.assertIn(f"{self.package}.{module}", sys.modules)

        expected = {
            "cci_session_start": (Event.SessionStart, False, False),
            "cci_prompt": (Event.UserPromptSubmit, False, False),
            "cci_post_tool_use": (Event.PostToolUse | Event.PostToolUseFailure, False, False),
            "cci_stop": (Event.Stop, False, False),
            "cci_subagent_stop": (Event.SubagentStop, False, False),
            "cci_session_end": (Event.SessionEnd, False, False),
        }
        actual = {
            hook.name: (hook.spec.events, hook.spec.async_, hook.spec.skip_planning_agents)
            for hook in app._state.hooks
        }
        self.assertEqual(actual, expected)

    def test_provider_gate_requires_explicit_pi_provider(self) -> None:
        evt = mock_event(Event.SessionStart)
        cases: tuple[tuple[str, str | None, dict[str, str], bool], ...] = (
            ("explicit-pi", "pi", {}, True),
            ("explicit-claude", "claude", {}, False),
            ("explicit-cursor", "cursor", {}, False),
            ("explicit-cursor-cloud", "cursor_cloud", {}, False),
            ("explicit-codex", "codex", {}, False),
            ("empty-provider", "", {}, False),
            ("unset-provider", None, {}, False),
            (
                "claude-under-pi-shell",
                None,
                {"PI_SESSION_ID": "pi-outer", "CLAUDE_CODE_SESSION_ID": "cc-inner"},
                False,
            ),
            ("pi-env-without-explicit-provider", None, {"PI_CODING_AGENT": "1", "AI_AGENT": "pi"}, False),
        )
        for label, provider, extra, expected in cases:
            with self.subTest(case=label), self.request_env(provider, **extra):
                for hook in app._state.hooks:
                    self.assertEqual(matches_conditions(hook.spec, evt), expected, hook.name)

    def test_session_start_runs_session_start_and_announce_and_injects_context(self) -> None:
        text = "cci subscribed this window to peer:pi-sess-1"
        envelope = json.dumps(
            {"hookSpecificOutput": {"hookEventName": "SessionStart", "additionalContext": text}}
        )
        _, log = self.stub(stdout_by_sub={"session-start": envelope + "\n"})
        evt = mock_event(Event.SessionStart, source="startup")
        evt._raw["session_id"] = "pi-sess-1"
        evt._raw["cwd"] = str(self.cwd)

        with self.request_env("pi"):
            result = self.session.cci_session_start(evt)

        self.assertIsNotNone(result)
        self.assertEqual(result.action, Action.warn)
        self.assertEqual(result.message, text)
        recorded = self.calls(log)
        self.assertEqual([c["argv"] for c in recorded], [["hook", "session-start"], ["hook", "announce"]])
        self.assertEqual(recorded[0]["stdin"]["hook_event_name"], "SessionStart")
        self.assertEqual(recorded[0]["stdin"]["harness"], "pi")
        self.assertEqual(recorded[0]["stdin"]["session_id"], "pi-sess-1")

    def test_session_start_skips_announce_for_subagent_and_aligns_parent_session(self) -> None:
        _, log = self.stub()
        evt = mock_event(Event.SessionStart, source="startup")
        evt._raw["session_id"] = "child-sess-9"
        evt._raw["agent_id"] = "agent-42"
        evt._raw["cwd"] = str(self.cwd)

        with self.request_env("pi", PI_PARENT_SESSION_ID="parent-sess-1"):
            result = self.session.cci_session_start(evt)

        self.assertIsNone(result)
        recorded = self.calls(log)
        self.assertEqual([c["argv"] for c in recorded], [["hook", "session-start"]])
        self.assertEqual(recorded[0]["stdin"]["session_id"], "parent-sess-1")
        self.assertEqual(recorded[0]["stdin"]["agent_id"], "agent-42")

    def test_user_prompt_submit_forwards_to_prompt(self) -> None:
        _, log = self.stub()
        evt = mock_event(Event.UserPromptSubmit, prompt="ship the fix")
        evt._raw["session_id"] = "pi-sess-1"
        evt._raw["cwd"] = str(self.cwd)

        with self.request_env("pi"):
            self.assertIsNone(self.session.cci_prompt(evt))

        recorded = self.calls(log)
        self.assertEqual([c["argv"] for c in recorded], [["hook", "prompt"]])
        self.assertEqual(recorded[0]["stdin"]["hook_event_name"], "UserPromptSubmit")
        self.assertEqual(recorded[0]["stdin"]["prompt"], "ship the fix")
        self.assertEqual(recorded[0]["stdin"]["harness"], "pi")

    def test_post_tool_use_and_failure_forward_and_inject_context(self) -> None:
        for ev, expected_name in (
            (Event.PostToolUse, "PostToolUse"),
            (Event.PostToolUseFailure, "PostToolUseFailure"),
        ):
            with self.subTest(event=expected_name):
                text = f"cci mail on {expected_name}"
                envelope = json.dumps(
                    {"hookSpecificOutput": {"hookEventName": expected_name, "additionalContext": text}}
                )
                _, log = self.stub(stdout=envelope + "\n", name=f"stub-{expected_name}")
                evt = mock_event(ev, tool="TaskStop")
                evt._raw["session_id"] = "child-sess-2"
                evt._raw["agent_id"] = "agent-7"
                evt._raw["tool_input"] = {"task_id": "agent-8"}
                evt._raw["cwd"] = str(self.cwd)

                with self.request_env("pi", PI_PARENT_SESSION_ID="parent-sess-1"):
                    result = self.session.cci_post_tool_use(evt)

                self.assertIsNotNone(result)
                self.assertEqual(result.action, Action.warn)
                self.assertEqual(result.message, text)
                recorded = self.calls(log)
                self.assertEqual([c["argv"] for c in recorded], [["hook", "post-tool-use"]])
                self.assertEqual(recorded[0]["stdin"]["hook_event_name"], expected_name)
                self.assertEqual(recorded[0]["stdin"]["tool_name"], "TaskStop")
                self.assertEqual(recorded[0]["stdin"]["tool_input"], {"task_id": "agent-8"})
                self.assertEqual(recorded[0]["stdin"]["session_id"], "parent-sess-1")
                self.assertEqual(recorded[0]["stdin"]["agent_id"], "agent-7")

    def test_stop_completed_block_and_allow(self) -> None:
        _, log = self.stub(stdout='{"decision":"block","reason":"post a closing record"}\n')
        evt = mock_event(Event.Stop)
        evt._raw["session_id"] = "pi-sess-1"
        evt._raw["cwd"] = str(self.cwd)
        evt._raw["outcome"] = "completed"
        evt._raw["last_assistant_message"] = "done"

        with self.request_env("pi"):
            result = self.session.cci_stop(evt)

        self.assertIsNotNone(result)
        self.assertEqual(result.action, Action.block)
        self.assertEqual(result.message, "post a closing record")
        recorded = self.calls(log)
        self.assertEqual([c["argv"] for c in recorded], [["hook", "stop"]])
        self.assertEqual(recorded[0]["stdin"]["hook_event_name"], "Stop")
        self.assertEqual(recorded[0]["stdin"]["last_assistant_message"], "done")

        self.stub(stdout="", name="stub-stop-allow")
        with self.request_env("pi"):
            self.assertIsNone(self.session.cci_stop(evt))

    def test_stop_error_routes_to_stop_failure_and_aborted_is_silent(self) -> None:
        _, log = self.stub(name="stub-stop-error")
        evt = mock_event(Event.Stop)
        evt._raw["session_id"] = "pi-sess-1"
        evt._raw["cwd"] = str(self.cwd)
        evt._raw["outcome"] = "error"
        evt._raw["error"] = "rate_limit"
        evt._raw["last_assistant_message"] = "partial"

        with self.request_env("pi"):
            self.assertIsNone(self.session.cci_stop(evt))

        recorded = self.calls(log)
        self.assertEqual([c["argv"] for c in recorded], [["hook", "stop-failure"]])
        self.assertEqual(recorded[0]["stdin"]["hook_event_name"], "StopFailure")
        self.assertEqual(recorded[0]["stdin"]["error"], "rate_limit")

        _, aborted_log = self.stub(name="stub-stop-aborted")
        aborted = mock_event(Event.Stop)
        aborted._raw["outcome"] = "aborted"
        with self.request_env("pi"):
            self.assertIsNone(self.session.cci_stop(aborted))
        self.assertEqual(self.calls(aborted_log), [])

    def test_subagent_stop_translates_block_decision(self) -> None:
        _, log = self.stub(stdout='{"decision":"block","reason":"lane owes a typed end"}\n')
        evt = mock_event(Event.SubagentStop, agent_type="worker", agent_id="a1")
        evt._raw["session_id"] = "pi-sess-1"
        evt._raw["cwd"] = str(self.cwd)

        with self.request_env("pi"):
            result = self.session.cci_subagent_stop(evt)

        self.assertIsNotNone(result)
        self.assertEqual(result.action, Action.block)
        self.assertEqual(result.message, "lane owes a typed end")
        recorded = self.calls(log)
        self.assertEqual([c["argv"] for c in recorded], [["hook", "subagent-stop"]])
        self.assertEqual(recorded[0]["stdin"]["hook_event_name"], "SubagentStop")
        self.assertEqual(recorded[0]["stdin"]["agent_id"], "a1")

    def test_session_end_forwards_to_session_end(self) -> None:
        _, log = self.stub()
        evt = mock_event(Event.SessionEnd, reason="shutdown")
        evt._raw["session_id"] = "pi-sess-1"
        evt._raw["cwd"] = str(self.cwd)

        with self.request_env("pi"):
            self.assertIsNone(self.session.cci_session_end(evt))

        recorded = self.calls(log)
        self.assertEqual([c["argv"] for c in recorded], [["hook", "session-end"]])
        self.assertEqual(recorded[0]["stdin"]["hook_event_name"], "SessionEnd")
        self.assertEqual(recorded[0]["stdin"]["reason"], "shutdown")
        self.assertEqual(recorded[0]["stdin"]["harness"], "pi")

    def test_pi_cci_bin_override_takes_precedence(self) -> None:
        _, default_log = self.stub(name="default-cci")
        override_bin, override_log = self.stub(name="override-cci", bind=False)
        evt = mock_event(Event.SessionEnd, reason="shutdown")
        evt._raw["session_id"] = "pi-sess-1"
        evt._raw["cwd"] = str(self.cwd)

        with self.request_env("pi", PI_CCI_BIN=str(override_bin)):
            self.session.cci_session_end(evt)

        self.assertEqual(self.calls(default_log), [])
        self.assertEqual([c["argv"] for c in self.calls(override_log)], [["hook", "session-end"]])

    def test_invalid_envelopes_fail_open(self) -> None:
        evt = mock_event(Event.PostToolUse, tool="Bash")
        evt._raw["cwd"] = str(self.cwd)
        for label, stdout in (
            ("not-json", "not json\n"),
            ("wrong-event", json.dumps({"hookSpecificOutput": {"hookEventName": "SessionStart", "additionalContext": "x"}})),
            ("empty-context", json.dumps({"hookSpecificOutput": {"hookEventName": "PostToolUse", "additionalContext": ""}})),
        ):
            with self.subTest(case=label):
                self.stub(stdout=stdout, name=f"stub-{label}")
                with self.request_env("pi"):
                    self.assertIsNone(self.session.cci_post_tool_use(evt))

        stop_evt = mock_event(Event.Stop)
        stop_evt._raw["cwd"] = str(self.cwd)
        for label, stdout in (
            ("not-json", "not json\n"),
            ("non-block", '{"decision":"allow","reason":"ok"}\n'),
            ("empty-reason", '{"decision":"block","reason":""}\n'),
        ):
            with self.subTest(stop_case=label):
                self.stub(stdout=stdout, name=f"stub-stop-{label}")
                with self.request_env("pi"):
                    self.assertIsNone(self.session.cci_stop(stop_evt))


if __name__ == "__main__":
    unittest.main()
