package cli_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yasyf/cc-inbox/cursorcloud"
	"github.com/yasyf/cc-inbox/internal/cli"
	"github.com/yasyf/cc-inbox/internal/hook"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/version"
	"github.com/yasyf/cc-inbox/internal/wire"
)

func TestSelfPeerSupportsCursorAndGrokSessions(t *testing.T) {
	t.Run("CCI_SESSION_ID wins over CLAUDE_CODE_SESSION_ID", func(t *testing.T) {
		t.Setenv("CCI_SESSION_ID", "explicit-cci")
		t.Setenv("CLAUDE_CODE_SESSION_ID", "claude-id")
		if got := cli.SelfPeer(t.Context()).Session; got != "explicit-cci" {
			t.Fatalf("SelfPeer = %q, want explicit-cci", got)
		}
	})

	t.Run("GROK_SESSION_ID resolves", func(t *testing.T) {
		t.Setenv("GROK_SESSION_ID", "grok-1")
		if got := cli.SelfPeer(t.Context()).Session; got != "grok-1" {
			t.Fatalf("SelfPeer = %q, want grok-1", got)
		}
	})

	t.Run("CLAUDE_CODE_SESSION_ID wins over CURSOR_CONVERSATION_ID", func(t *testing.T) {
		t.Setenv("CLAUDE_CODE_SESSION_ID", "claude-1")
		t.Setenv("CURSOR_CONVERSATION_ID", "cursor-1")
		if got := cli.SelfPeer(t.Context()).Session; got != "claude-1" {
			t.Fatalf("SelfPeer = %q, want claude-1", got)
		}
	})

	t.Run("CURSOR_CONVERSATION_ID resolves", func(t *testing.T) {
		t.Setenv("CURSOR_CONVERSATION_ID", "cursor-conv-9")
		if got := cli.SelfPeer(t.Context()).Session; got != "cursor-conv-9" {
			t.Fatalf("SelfPeer = %q, want cursor-conv-9", got)
		}
	})

	t.Run("CURSOR_AGENT_SOCKET resolves bcId", func(t *testing.T) {
		sock := filepath.Join(shortTempDir(t), "cursor.sock")
		ln, err := net.Listen("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = ln.Close() }()
		mux := http.NewServeMux()
		mux.HandleFunc(cursorcloud.AgentIDMetadataPath, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("bc-cloud-99"))
		})
		srv := &http.Server{Handler: mux}
		go func() { _ = srv.Serve(ln) }()
		defer func() { _ = srv.Shutdown(context.Background()) }()

		t.Setenv("CURSOR_AGENT_SOCKET", sock)
		if got := cli.SelfPeer(t.Context()).Session; got != "bc-cloud-99" {
			t.Fatalf("SelfPeer = %q, want bc-cloud-99", got)
		}
	})
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	// t.TempDir and os.TempDir on macOS overflow the 104-byte unix socket sun_path.
	dir, err := os.MkdirTemp("/tmp", "cci-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func startMCPStdioSession(t *testing.T, args ...string) (sendAndRecv func(string) map[string]any, notify func(string), closeAndWait func()) {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	done := make(chan error, 1)
	go func() {
		root := cli.NewRootCmd()
		root.SetIn(inR)
		root.SetOut(outW)
		root.SetErr(io.Discard)
		root.SetArgs(append([]string{"mcp-stdio"}, args...))
		err := root.ExecuteContext(t.Context())
		_ = outW.Close()
		done <- err
	}()

	reader := bufio.NewReader(outR)
	sendAndRecv = func(msg string) map[string]any {
		t.Helper()
		if _, err := io.WriteString(inW, msg+"\n"); err != nil {
			t.Fatalf("write rpc: %v", err)
		}
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read rpc: %v", err)
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		return obj
	}
	notify = func(msg string) {
		t.Helper()
		if _, err := io.WriteString(inW, msg+"\n"); err != nil {
			t.Fatalf("write notification: %v", err)
		}
	}
	closeAndWait = func() {
		t.Helper()
		_ = inW.Close()
		if err := <-done; err != nil {
			t.Fatalf("mcp-stdio exit: %v", err)
		}
	}
	return sendAndRecv, notify, closeAndWait
}

func rpcToolText(t *testing.T, reply map[string]any) (string, bool) {
	t.Helper()
	res, ok := reply["result"].(map[string]any)
	if !ok {
		t.Fatalf("reply missing result: %#v", reply)
	}
	isErr, _ := res["isError"].(bool)
	content, _ := res["content"].([]any)
	if len(content) == 0 {
		return "", isErr
	}
	first, _ := content[0].(map[string]any)
	text, _ := first["text"].(string)
	return text, isErr
}

func TestMCPStdioResolvesSessionViaWorkspaceAndDynamicHookLease(t *testing.T) {
	home := t.TempDir()
	ws := filepath.Join(t.TempDir(), "ws")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CCI_HOME", home)

	// Announce and bind a workspace-scoped peer (no session env var will be passed to mcp-stdio).
	st, err := cli.OpenStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := peers.Announce(t.Context(), st, peers.Options{Session: "ws-peer-1", Cwd: ws}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindLane(t.Context(), store.PeerKey{Session: "ws-peer-1"}, "cursor-drive", "ws-lane", st.Now()); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	sendAndRecv, notify, closeAndWait := startMCPStdioSession(t, "--workspace", ws)

	initReply := sendAndRecv(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"cursor","version":"1.0"}}}`)
	if initReply["error"] != nil {
		t.Fatalf("initialize error: %#v", initReply)
	}
	result, _ := initReply["result"].(map[string]any)
	if got, _ := result["instructions"].(string); len(got) == 0 || len(got) > 600 {
		t.Fatalf("mcp-stdio instructions = %d bytes, want 1..600", len(got))
	}
	notify(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)

	// Call 1: post without drive or lane — resolves via workspace-scoped binding!
	post1 := sendAndRecv(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"post","arguments":{"kind":"state","text":"via workspace binding"}}}`)
	text1, isErr1 := rpcToolText(t, post1)
	if isErr1 || text1 != "1" {
		t.Fatalf("workspace post = %q, isErr=%v; want seq 1", text1, isErr1)
	}

	// Now bind a second Cursor session and fire `cci hook cursor-lease` for the same workspace!
	st, err = cli.OpenStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := st.BindLane(t.Context(), store.PeerKey{Session: "cursor-conv-2"}, "cursor-drive", "lease-lane", st.Now()); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	var hookOut bytes.Buffer
	hookCmd := cli.NewRootCmd()
	hookCmd.SetIn(strings.NewReader(`{"conversation_id":"cursor-conv-2","workspace_roots":["` + ws + `"],"cursor_version":"2026.12","hook_event_name":"sessionStart"}`))
	hookCmd.SetOut(&hookOut)
	hookCmd.SetErr(&hookOut)
	hookCmd.SetArgs([]string{"hook", "cursor-lease"})
	if err := hookCmd.ExecuteContext(t.Context()); err != nil {
		t.Fatalf("cci hook cursor-lease: %v (%s)", err, hookOut.String())
	}
	if !strings.Contains(hookOut.String(), `"CCI_SESSION_ID":"cursor-conv-2"`) {
		t.Fatalf("cursor-lease sessionStart output = %q, want CCI_SESSION_ID env", hookOut.String())
	}

	// Call 2 on the SAME running mcp-stdio server: resolves the new lease automatically!
	post2 := sendAndRecv(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"post","arguments":{"kind":"state","text":"via hook lease"}}}`)
	text2, isErr2 := rpcToolText(t, post2)
	if isErr2 || text2 != "2" {
		t.Fatalf("lease post = %q, isErr=%v; want seq 2", text2, isErr2)
	}

	readReply := sendAndRecv(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"read","arguments":{"seqs":[1,2]}}}`)
	readText, readErr := rpcToolText(t, readReply)
	if readErr {
		t.Fatalf("read error: %s", readText)
	}
	if !strings.Contains(readText, "1 state ws-lane via workspace binding") {
		t.Fatalf("read output missing ws-lane record:\n%s", readText)
	}
	if !strings.Contains(readText, "2 state lease-lane via hook lease") {
		t.Fatalf("read output missing lease-lane record:\n%s", readText)
	}

	closeAndWait()
}

func TestMCPStdioExplicitDriveAndLaneFlags(t *testing.T) {
	t.Setenv("CCI_HOME", t.TempDir())
	sendAndRecv, notify, closeAndWait := startMCPStdioSession(t, "--drive", "flag-drive", "--lane", "flag-lane")

	initReply := sendAndRecv(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"cursor","version":"1.0"}}}`)
	if initReply["error"] != nil {
		t.Fatalf("initialize error: %#v", initReply)
	}
	notify(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)

	postText, isErr := rpcToolText(t, sendAndRecv(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"post","arguments":{"kind":"note","text":"posted with default flags"}}}`))
	if isErr || postText != "1" {
		t.Fatalf("post = %q, isErr=%v", postText, isErr)
	}
	readText, isErr := rpcToolText(t, sendAndRecv(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"read","arguments":{"seqs":[1]}}}`))
	if isErr || !strings.Contains(readText, "1 note flag-lane posted with default flags") {
		t.Fatalf("read = %q, isErr=%v", readText, isErr)
	}
	closeAndWait()
}

func TestMCPStdioBridgesOverDaemonUnixSocket(t *testing.T) {
	home := shortTempDir(t)
	ws := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CCI_HOME", home)

	st, err := cli.OpenStore(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	if err := hook.WriteLease(home, hook.Lease{
		SessionID: "daemon-cursor-sess",
		Workspace: ws,
		Drive:     "daemon-drive",
		Lane:      "daemon-lane",
		UpdatedAt: st.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	sock := filepath.Join(home, wire.SocketName)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	srvDone := make(chan error, 1)
	go func() { srvDone <- cli.ServeCommands(ctx, ln, st, home) }()

	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	var stderr bytes.Buffer
	type exchangeResult struct {
		code int
		ok   bool
	}
	exDone := make(chan exchangeResult, 1)
	go func() {
		code, ok := wire.Exchange(conn, wire.Request{
			Version: version.String(),
			Argv:    []string{"cci", "mcp-stdio", "--workspace", ws},
			Env:     []string{"CCI_HOME=" + home},
			Cwd:     ws,
			PID:     os.Getpid(),
		}, inR, outW, &stderr)
		_ = outW.Close()
		exDone <- exchangeResult{code: code, ok: ok}
	}()

	reader := bufio.NewReader(outR)
	sendAndRecv := func(msg string) map[string]any {
		t.Helper()
		if _, err := io.WriteString(inW, msg+"\n"); err != nil {
			t.Fatalf("write: %v", err)
		}
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		return obj
	}

	initReply := sendAndRecv(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"cursor","version":"1.0"}}}`)
	if initReply["error"] != nil {
		t.Fatalf("initialize error: %#v", initReply)
	}
	if _, err := io.WriteString(inW, `{"jsonrpc":"2.0","method":"notifications/initialized"}`+"\n"); err != nil {
		t.Fatal(err)
	}
	postText, isErr := rpcToolText(t, sendAndRecv(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"post","arguments":{"kind":"state","text":"bridged over unix socket"}}}`))
	if isErr || postText != "1" {
		t.Fatalf("daemon post = %q, isErr=%v", postText, isErr)
	}
	readText, isErr := rpcToolText(t, sendAndRecv(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"read","arguments":{"seqs":[1]}}}`))
	if isErr || !strings.Contains(readText, "1 state daemon-lane bridged over unix socket") {
		t.Fatalf("daemon read = %q, isErr=%v", readText, isErr)
	}

	_ = inW.Close()
	res := <-exDone
	if !res.ok || res.code != 0 {
		t.Fatalf("wire.Exchange = (%d, %v), stderr=%q", res.code, res.ok, stderr.String())
	}

	cancel()
	if err := <-srvDone; err != nil {
		t.Fatalf("ServeCommands: %v", err)
	}
}

func TestRelaySteerCommand(t *testing.T) {
	var (
		gotPath string
		gotReq  cursorcloud.RunRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&gotReq)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"runId":"run-9","agentId":"bc-42","status":"queued"}`))
	}))
	defer srv.Close()

	out, err := run(t, "relay", "steer", "--agent", "bc-42", "--text", "pr #12 failed CI", "--base-url", srv.URL, "--api-key", "test-key")
	if err != nil {
		t.Fatalf("relay steer: %v (%s)", err, out)
	}
	if gotPath != "/v1/agents/bc-42/runs" || gotReq.Delivery != "steer" || gotReq.Prompt.Text != "pr #12 failed CI" {
		t.Fatalf("got path=%q req=%+v", gotPath, gotReq)
	}
	if !strings.Contains(out, `"runId":"run-9"`) {
		t.Fatalf("stdout = %q, want runId json", out)
	}
}
