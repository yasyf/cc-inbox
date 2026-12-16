package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func TestPiIdentityHooksAndWho(t *testing.T) {
	st, clk := testutil.Store(t)
	piDir := t.TempDir()
	claudeDir := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", claudeDir)
	t.Setenv(harness.PiSessionsDirEnv, piDir)

	sessionID := "01a27e22-2222-7000-8000-000000000002"
	sockPath := filepath.Join(piDir, sessionID+".sock")
	cwd := t.TempDir()
	raw, _ := json.Marshal(harness.PiSession{
		ID:            sessionID,
		PID:           os.Getpid(),
		Cwd:           cwd,
		SessionFile:   filepath.Join(piDir, sessionID+".jsonl"),
		StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
		ChannelSocket: sockPath,
	})
	if err := os.WriteFile(filepath.Join(piDir, sessionID+".json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv(cciSessionEnv, "")
	t.Setenv(agentEnv, "")
	t.Setenv(piSessionEnv, sessionID)
	t.Setenv(piProjectDirEnv, cwd)
	t.Setenv(piChannelSocketEnv, sockPath)
	t.Setenv(homeEnv, st.HomeDir())

	run := func(stdin string, args ...string) string {
		t.Helper()
		ctx, err := WithStore(t.Context(), st)
		if err != nil {
			t.Fatal(err)
		}
		ctx = harness.WithPiDir(ctx, piDir)
		root := NewRootCmd()
		var out, errBuf bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&errBuf)
		root.SetIn(strings.NewReader(stdin))
		root.SetArgs(args)
		if err := root.ExecuteContext(ctx); err != nil {
			t.Fatalf("cci %v failed: %v (stderr: %s)", args, err, errBuf.String())
		}
		return out.String()
	}

	startPayload, _ := json.Marshal(map[string]any{
		"session_id":      sessionID,
		"cwd":             cwd,
		"hook_event_name": "SessionStart",
		"source":          "startup",
	})
	startOut := run(string(startPayload), "hook", "session-start")
	if !strings.Contains(startOut, "peer:"+sessionID) {
		t.Fatalf("session-start output missing peer mail subscription: %s", startOut)
	}

	run(string(startPayload), "hook", "announce")

	whoOut := run("", "who", "--session", sessionID[:8])
	if !strings.Contains(whoOut, "pi ") || !strings.Contains(whoOut, "session="+sessionID[:8]) || !strings.Contains(whoOut, "-> pi:"+sockPath) {
		t.Fatalf("who output unexpected: %s", whoOut)
	}

	run("", "announce", "--drive", "demo", "--lane", "worker")

	postToolPayload, _ := json.Marshal(map[string]any{
		"session_id":      sessionID,
		"cwd":             cwd,
		"hook_event_name": "PostToolUse",
		"tool_name":       "bash",
	})
	ask := testutil.Post(t, st, store.Record{
		Drive: "demo",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"worker"},
		Text:  "please confirm schema",
	})
	ptuOut := run(string(postToolPayload), "hook", "post-tool-use")
	if !strings.Contains(ptuOut, "please confirm schema") {
		t.Fatalf("post-tool-use did not inject context: %s", ptuOut)
	}

	stopPayload, _ := json.Marshal(map[string]any{
		"session_id":      sessionID,
		"cwd":             cwd,
		"hook_event_name": "Stop",
	})
	if out := run(string(stopPayload), "hook", "stop"); strings.TrimSpace(out) != "" {
		t.Fatalf("first stop should only watermark, got: %s", out)
	}

	overdueAsk := testutil.Post(t, st, store.Record{
		Drive: "demo",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"worker"},
		Text:  "answer this overdue ask",
	})
	_ = ask
	clk.Advance(15 * time.Minute)
	stopOut := run(string(stopPayload), "hook", "stop")
	if !strings.Contains(stopOut, `"decision":"block"`) || !strings.Contains(stopOut, "answer this overdue ask") {
		t.Fatalf("stop did not block on overdue ask #%d: %s", overdueAsk.Seq, stopOut)
	}
}
