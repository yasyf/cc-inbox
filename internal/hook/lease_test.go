package hook_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func TestCursorLeaseRoundTripAndExpiry(t *testing.T) {
	home := t.TempDir()
	ws := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	if _, ok, err := hook.ReadLease(home, ws, now); err != nil || ok {
		t.Fatalf("missing lease = %v, %v; want false, nil", ok, err)
	}

	want := hook.Lease{
		SessionID: "conv-cursor-123",
		Workspace: ws,
		Drive:     "release-v3",
		Lane:      "worker-a",
		UpdatedAt: now,
		ExpiresAt: now.Add(time.Hour),
	}
	if err := hook.WriteLease(home, want); err != nil {
		t.Fatalf("WriteLease: %v", err)
	}

	got, ok, err := hook.ReadLease(home, ws, now.Add(30*time.Minute))
	if err != nil || !ok {
		t.Fatalf("ReadLease = %+v, %v, %v", got, ok, err)
	}
	if got.SessionID != want.SessionID || got.Drive != want.Drive || got.Lane != want.Lane {
		t.Fatalf("lease = %+v, want %+v", got, want)
	}

	if _, ok, err := hook.ReadLease(home, ws, now.Add(time.Hour)); err != nil || ok {
		t.Fatalf("expired lease = %v, %v; want false, nil", ok, err)
	}
}

func TestReadNormalizesCursorPayloadAndEnvelopes(t *testing.T) {
	ctx := t.Context()
	st, clk := testutil.Store(t)
	ws := t.TempDir()

	p, err := hook.Read(strings.NewReader(`{
		"conversation_id": "cursor-conv-1",
		"workspace_roots": ["` + ws + `"],
		"cursor_version": "2026.12.01",
		"hook_event_name": "sessionStart"
	}`))
	if err != nil {
		t.Fatalf("hook.Read: %v", err)
	}
	if !p.IsCursor() {
		t.Fatal("expected IsCursor() == true")
	}
	if p.SessionID != "cursor-conv-1" || p.Cwd != ws {
		t.Fatalf("normalized = (%q, %q), want (cursor-conv-1, %q)", p.SessionID, p.Cwd, ws)
	}

	// Unbound Cursor sessionStart still emits env with CCI_SESSION_ID.
	var startOut bytes.Buffer
	if err := hook.SessionStart(ctx, st, p, store.Window{}, false, &startOut); err != nil {
		t.Fatalf("SessionStart: %v", err)
	}
	var startEnv struct {
		Env map[string]string `json:"env"`
	}
	if err := json.Unmarshal(startOut.Bytes(), &startEnv); err != nil {
		t.Fatalf("decode sessionStart output %q: %v", startOut.String(), err)
	}
	if startEnv.Env["CCI_SESSION_ID"] != "cursor-conv-1" {
		t.Fatalf("env = %+v, want CCI_SESSION_ID=cursor-conv-1", startEnv.Env)
	}

	// Bind lane and deliver mail on postToolUse using Cursor top-level additional_context.
	if err := st.BindLane(ctx, p.Key(), "release-v3", "lane-a", time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{
		Drive: "release-v3",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"lane-a"},
		Text:  "ready to cut?",
	}, 0); err != nil {
		t.Fatal(err)
	}
	p.Event = "postToolUse"
	var ptuOut bytes.Buffer
	if err := hook.PostToolUse(ctx, st, p, func() (store.Window, error) { return store.Window{}, nil }, &ptuOut); err != nil {
		t.Fatalf("PostToolUse: %v", err)
	}
	var ptuMsg map[string]any
	if err := json.Unmarshal(ptuOut.Bytes(), &ptuMsg); err != nil {
		t.Fatalf("decode postToolUse %q: %v", ptuOut.String(), err)
	}
	ctxText, _ := ptuMsg["additional_context"].(string)
	if !strings.Contains(ctxText, "ready to cut?") {
		t.Fatalf("Cursor postToolUse output = %q, want additional_context with ask", ptuOut.String())
	}
	if _, hasCC := ptuMsg["hookSpecificOutput"]; hasCC {
		t.Fatalf("Cursor postToolUse should not emit Claude Code hookSpecificOutput: %s", ptuOut.String())
	}

	// Overdue ask on Stop emits Cursor followup_message instead of CC decision/reason.
	var stopOut bytes.Buffer
	if err := hook.Stop(ctx, st, p, &stopOut); err != nil {
		t.Fatalf("first Stop (watermark): %v", err)
	}
	clk.Advance(15 * time.Minute)
	if _, _, err := st.Post(ctx, store.Record{
		Drive: "release-v3",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"lane-a"},
		Text:  "still waiting on signoff?",
	}, 0); err != nil {
		t.Fatal(err)
	}
	clk.Advance(15 * time.Minute)
	stopOut.Reset()
	if err := hook.Stop(ctx, st, p, &stopOut); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	var stopMsg map[string]string
	if err := json.Unmarshal(stopOut.Bytes(), &stopMsg); err != nil {
		t.Fatalf("decode stop %q: %v", stopOut.String(), err)
	}
	if !strings.Contains(stopMsg["followup_message"], "still waiting on signoff?") {
		t.Fatalf("Cursor stop output = %q, want followup_message", stopOut.String())
	}
	if _, hasDecision := stopMsg["decision"]; hasDecision {
		t.Fatalf("Cursor stop should not emit CC decision: %s", stopOut.String())
	}
}
