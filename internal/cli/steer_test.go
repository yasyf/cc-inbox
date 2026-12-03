package cli_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
)

const testCloudAgentID = "bc-21f8dc88-45d5-5c54-9376-d4ed94dba241"

type cliSteerCall struct {
	AgentID  string
	Text     string
	Delivery string
}

func startFakeSteerAPI(t *testing.T, status int) (*httptest.Server, *[]cliSteerCall, *sync.Mutex) {
	t.Helper()
	var (
		mu    sync.Mutex
		calls []cliSteerCall
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/v1/agents/")
		agentID, _ := strings.CutSuffix(path, "/runs")
		var req struct {
			Prompt struct {
				Text string `json:"text"`
			} `json:"prompt"`
			Delivery string `json:"delivery"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		calls = append(calls, cliSteerCall{AgentID: agentID, Text: req.Prompt.Text, Delivery: req.Delivery})
		mu.Unlock()
		if status == 0 {
			status = http.StatusOK
		}
		w.WriteHeader(status)
		if status >= 200 && status < 300 {
			_ = json.NewEncoder(w).Encode(map[string]string{"id": agentID})
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &calls, &mu
}

func TestPostAutoSteersCursorCloudTargets(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "aaaa1111-root-mac")
	if _, err := run(t, "drive", "use", "tooling", "--root"); err != nil {
		t.Fatal(err)
	}

	// Register a Cursor Cloud worker peer on the drive via Announce + BindLane.
	st, err := store.Open(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Announce(context.Background(), store.Peer{Session: testCloudAgentID}); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	if err := st.BindLane(context.Background(), store.PeerKey{Session: testCloudAgentID}, "tooling", "worker", st.Now()); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	_ = st.Close()

	srv, calls, mu := startFakeSteerAPI(t, http.StatusOK)
	t.Setenv("CURSOR_API_BASE_URL", srv.URL)

	// 1. Without CURSOR_API_KEY, posting to a bc-* target succeeds with zero steers.
	t.Setenv("CURSOR_API_KEY", "")
	if out, err := run(t, "post", "--lane", "root", "--kind", "ask", "--to", "peer:144ffadb3d797d00/"+testCloudAgentID, "--text", "no key yet"); err != nil || out != "#1\n" {
		t.Fatalf("post without key = %q, %v", out, err)
	}
	mu.Lock()
	gotCalls := len(*calls)
	mu.Unlock()
	if gotCalls != 0 {
		t.Fatalf("expected 0 steer calls without CURSOR_API_KEY, got %d", gotCalls)
	}

	// 2. With CURSOR_API_KEY set, posting to peer:<node>/<bc-uuid>, peer:<bc-uuid>, bare <bc-uuid>, and registered lane steers each once.
	t.Setenv("CURSOR_API_KEY", "cur_test_key")

	otherBC := "bc-33333333-3333-4333-8333-333333333333"
	for _, to := range []string{
		"peer:244ffadb3d797d00/" + otherBC,
		"peer:" + otherBC,
		otherBC,
		"worker",
	} {
		if _, err := run(t, "post", "--lane", "root", "--kind", "ask", "--to", to, "--text", "ping "+to); err != nil {
			t.Fatalf("post --to %s: %v", to, err)
		}
	}

	// 3. Duplicate post (--id) must NOT re-steer.
	if _, err := run(t, "post", "--lane", "root", "--kind", "ask", "--id", "dup-1", "--to", "worker", "--text", "idempotent"); err != nil {
		t.Fatal(err)
	}
	if _, err := run(t, "post", "--lane", "root", "--kind", "ask", "--id", "dup-1", "--to", "worker", "--text", "idempotent"); err != nil {
		t.Fatal(err)
	}

	// 4. Self-sent post from the same bc-* session must NOT steer itself.
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CCI_SESSION_ID", otherBC)
	if _, err := run(t, "post", "--drive", "tooling", "--lane", "root", "--kind", "note", "--to", "peer:244ffadb3d797d00/"+otherBC, "--text", "self note"); err != nil {
		t.Fatalf("self post: %v", err)
	}
	t.Setenv("CCI_SESSION_ID", "")
	t.Setenv("CLAUDE_CODE_SESSION_ID", "aaaa1111-root-mac")

	// 5. Short unknown prefix must still be rejected by resolvePeer.
	if _, err := run(t, "post", "--lane", "root", "--kind", "ask", "--to", "peer:244ffadb3d797d00/bc-33333333", "--text", "short prefix"); err == nil || !strings.Contains(err.Error(), "no session has that id prefix or name") {
		t.Fatalf("expected unknown short bc prefix error, got %v", err)
	}

	// 6. Explicitly disabled via CCI_CURSOR_AUTO_STEER=0 -> no steer.
	t.Setenv("CCI_CURSOR_AUTO_STEER", "0")
	if _, err := run(t, "post", "--lane", "root", "--kind", "ask", "--to", "worker", "--text", "disabled"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CCI_CURSOR_AUTO_STEER", "")

	mu.Lock()
	got := append([]cliSteerCall(nil), (*calls)...)
	mu.Unlock()
	if len(got) != 5 {
		t.Fatalf("got %d steer calls, want 5: %+v", len(got), got)
	}
	if got[0].AgentID != otherBC || got[1].AgentID != otherBC || got[2].AgentID != otherBC || got[3].AgentID != testCloudAgentID || got[4].AgentID != testCloudAgentID {
		t.Fatalf("unexpected steer targets: %+v", got)
	}
	if !strings.Contains(got[3].Text, "ping worker") || !strings.Contains(got[3].Text, "Reply: cci post") {
		t.Fatalf("unexpected steer prompt: %q", got[3].Text)
	}
}

func TestPostAutoSteerFailureDoesNotFailPost(t *testing.T) {
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}
	t.Setenv("CLAUDE_CODE_SESSION_ID", "aaaa1111-root-mac")
	if _, err := run(t, "drive", "use", "tooling", "--root"); err != nil {
		t.Fatal(err)
	}
	srv, calls, mu := startFakeSteerAPI(t, http.StatusInternalServerError)
	t.Setenv("CURSOR_API_KEY", "cur_test_key")
	t.Setenv("CURSOR_API_BASE_URL", srv.URL)

	out, err := run(t, "post", "--lane", "root", "--kind", "ask", "--to", "peer:144ffadb3d797d00/"+testCloudAgentID, "--text", "still stores")
	if err != nil || out != "#1\n" {
		t.Fatalf("post should succeed despite 500 from Cursor API: out=%q err=%v", out, err)
	}
	mu.Lock()
	n := len(*calls)
	mu.Unlock()
	if n != 1 {
		t.Fatalf("expected 1 steer attempt, got %d", n)
	}
}
