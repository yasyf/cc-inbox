package cli_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/shirou/gopsutil/v4/process"
	"github.com/yasyf/daemonkit"

	"github.com/yasyf/cc-inbox/internal/cli"
	"github.com/yasyf/cc-inbox/internal/daemon"
	"github.com/yasyf/cc-inbox/internal/harness"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/toolserver"
)

var testDaemonSeq int

func startIsolatedToolDaemon(t *testing.T, home string) (string, *store.Store) {
	t.Helper()
	kitDir, err := os.MkdirTemp("/tmp", "cd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(kitDir) })
	t.Setenv("DAEMONKIT_HOME", kitDir)

	toolsDir, err := os.MkdirTemp("/tmp", "ct")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(toolsDir) })
	t.Setenv(toolserver.ToolsDirEnv, toolsDir)

	d, err := daemon.Definition()
	if err != nil {
		t.Fatal(err)
	}
	testDaemonSeq++
	d.Label = daemonkit.Label(fmt.Sprintf("com.yasyf.cci.t%d.%d", os.Getpid(), testDaemonSeq))

	ln, err := daemon.Listen(home, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rt := daemon.New(home, ln, func(ctx context.Context, st *store.Store) (daemon.ReadAPI, error) {
		return cli.NativeReadHandler(ctx, st, home)
	})
	rt.ServeTools(cli.ServeTools(""))

	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		defer close(served)
		_, err := daemonkit.Serve(ctx, d, rt.Start)
		served <- err
	}()
	t.Cleanup(func() {
		cancel()
		if err, ok := <-served; ok && err != nil {
			t.Errorf("daemon Serve = %v", err)
		}
	})

	sockPath := filepath.Join(toolsDir, "cci.sock")
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-served:
			t.Fatalf("daemon exited before ready: %v", err)
		default:
		}
		if conn, err := net.DialTimeout("unix", sockPath, 100*time.Millisecond); err == nil {
			_ = conn.Close()
			break
		}
		time.Sleep(25 * time.Millisecond)
	}

	st, err := store.Open(t.Context(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return sockPath, st
}

type udsClient struct {
	t      *testing.T
	conn   net.Conn
	reader *bufio.Reader
	seq    int
}

func dialToolsUDS(t *testing.T, sockPath string) *udsClient {
	t.Helper()
	conn, err := net.DialTimeout("unix", sockPath, 3*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", sockPath, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &udsClient{t: t, conn: conn, reader: bufio.NewReader(conn)}
}

func (c *udsClient) roundTrip(msg map[string]any) map[string]any {
	c.t.Helper()
	raw, err := json.Marshal(msg)
	if err != nil {
		c.t.Fatal(err)
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second)); err != nil {
		c.t.Fatal(err)
	}
	if _, err := c.conn.Write(append(raw, '\n')); err != nil {
		c.t.Fatalf("write: %v", err)
	}
	for {
		if err := c.conn.SetReadDeadline(time.Now().Add(10 * time.Second)); err != nil {
			c.t.Fatal(err)
		}
		line, err := c.reader.ReadString('\n')
		if err != nil {
			c.t.Fatalf("read: %v", err)
		}
		var out map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSuffix(line, "\n")), &out); err != nil {
			c.t.Fatalf("decode %q: %v", line, err)
		}
		if out["type"] == "tools.progress" {
			continue
		}
		return out
	}
}

func (c *udsClient) call(name string, args map[string]any, callCtx map[string]any) (string, bool, map[string]any) {
	c.t.Helper()
	c.seq++
	res := c.roundTrip(map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        fmt.Sprintf("tc-%d", c.seq),
		"name":      name,
		"arguments": args,
		"context":   callCtx,
	})
	if res["type"] != "tools.result" {
		c.t.Fatalf("expected tools.result for %s, got %v", name, res)
	}
	isErr, _ := res["is_error"].(bool)
	blocks, _ := res["content"].([]any)
	var text string
	if len(blocks) > 0 {
		text, _ = blocks[0].(map[string]any)["text"].(string)
	}
	return text, isErr, res
}

func TestToolCatalogMatchesMCPTools(t *testing.T) {
	home := t.TempDir()
	st, err := store.Open(t.Context(), home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	cat := cli.NewToolCatalog(t.Context(), st, home)
	ns := cat.Namespace()
	if ns.Name != "cci" || !slices.Equal(ns.Aliases, []string{"cc-inbox"}) {
		t.Fatalf("namespace = %+v", ns)
	}

	mcpTools := cli.ChannelTools()
	descs := cat.Descriptors()
	if len(descs) != len(mcpTools) {
		t.Fatalf("tool counts differ: uds=%d mcp=%d", len(descs), len(mcpTools))
	}
	wantMode := map[string]string{
		"post":   "sequential",
		"read":   "parallel",
		"inbox":  "sequential",
		"find":   "parallel",
		"close":  "sequential",
		"who":    "parallel",
		"digest": "parallel",
	}
	for i, mt := range mcpTools {
		d := descs[i]
		if d.Name != mt.Name || d.Description != mt.Description {
			t.Errorf("tool[%d] mismatch: uds=(%q,%q) mcp=(%q,%q)", i, d.Name, d.Description, mt.Name, mt.Description)
		}
		if d.Exposure != "deferred" {
			t.Errorf("tool %s exposure = %q, want deferred", d.Name, d.Exposure)
		}
		if d.ExecutionMode != wantMode[d.Name] {
			t.Errorf("tool %s execution_mode = %q, want %q", d.Name, d.ExecutionMode, wantMode[d.Name])
		}
		if d.InputSchema["type"] != "object" {
			t.Errorf("tool %s input_schema type = %v, want object", d.Name, d.InputSchema["type"])
		}
		udsSchema, _ := json.Marshal(d.InputSchema)
		mcpSchema, _ := json.Marshal(mt.InputSchema)
		if string(udsSchema) != string(mcpSchema) {
			t.Errorf("tool %s input_schema differs between UDS and MCP", d.Name)
		}
	}
}

func TestToolDaemonRoundTripAllTools(t *testing.T) {
	home := t.TempDir()
	sockPath, _ := startIsolatedToolDaemon(t, home)
	client := dialToolsUDS(t, sockPath)

	hello := client.roundTrip(map[string]any{
		"v": 1, "type": "hello", "id": "h-1", "min_v": 1, "max_v": 1,
		"client": map[string]any{"name": "pi-cc", "version": "0.1.0", "harness": "pi", "session_id": "sess-rt", "pid": os.Getpid()},
	})
	if hello["type"] != "hello.ok" || hello["selected_v"] != float64(1) {
		t.Fatalf("hello = %v", hello)
	}
	limits := hello["limits"].(map[string]any)
	if limits["default_timeout_ms"] != float64(120000) {
		t.Fatalf("default_timeout_ms = %v, want 120000", limits["default_timeout_ms"])
	}

	ping := client.roundTrip(map[string]any{"v": 1, "type": "health.ping", "id": "p-1"})
	if ping["type"] != "health.ok" || ping["ok"] != true {
		t.Fatalf("ping = %v", ping)
	}

	listed := client.roundTrip(map[string]any{"v": 1, "type": "tools.list", "id": "tl-1", "cwd": home, "session_id": "sess-rt"})
	if listed["type"] != "tools.list.ok" {
		t.Fatalf("tools.list = %v", listed)
	}
	tools := listed["tools"].([]any)
	if len(tools) != 7 {
		t.Fatalf("tools count = %d, want 7", len(tools))
	}

	callCtx := map[string]any{
		"harness":    "pi",
		"session_id": "sess-rt",
		"cwd":        home,
	}

	postOut, isErr, _ := client.call("post", map[string]any{
		"drive": "d",
		"lane":  "worker",
		"kind":  "ask",
		"to":    []string{"root"},
		"text":  "ready to merge?",
		"body":  "ready to merge?\nfull body detail\n",
	}, callCtx)
	if isErr {
		t.Fatalf("post failed: %s", postOut)
	}
	seq, _, _ := strings.Cut(postOut, "\n")
	if seq != "1" {
		t.Fatalf("post seq = %q, want 1", postOut)
	}

	readOut, isErr, _ := client.call("read", map[string]any{"seqs": []any{1}}, callCtx)
	if isErr || !strings.Contains(readOut, "ready to merge?") || !strings.Contains(readOut, "full body detail") {
		t.Fatalf("read = (%q, %v)", readOut, isErr)
	}

	inboxOut, isErr, _ := client.call("inbox", map[string]any{"drive": "d", "lane": "root"}, callCtx)
	if isErr || !strings.Contains(inboxOut, "ready to merge?") {
		t.Fatalf("inbox = (%q, %v)", inboxOut, isErr)
	}
	inboxAgain, isErr, _ := client.call("inbox", map[string]any{"drive": "d", "lane": "root"}, callCtx)
	if isErr || inboxAgain != "none" {
		t.Fatalf("second inbox = (%q, %v), want none", inboxAgain, isErr)
	}

	findOut, isErr, _ := client.call("find", map[string]any{"drive": "d", "pattern": "ready to merge"}, callCtx)
	if isErr || !strings.Contains(findOut, "1 ask worker>root") {
		t.Fatalf("find = (%q, %v)", findOut, isErr)
	}

	closeOut, isErr, _ := client.call("close", map[string]any{
		"drive": "d",
		"lane":  "root",
		"seqs":  []any{1},
		"how":   "answer",
		"text":  "yes, ship it",
	}, callCtx)
	if isErr || !strings.HasPrefix(closeOut, "2") {
		t.Fatalf("close = (%q, %v)", closeOut, isErr)
	}

	digestOut, isErr, _ := client.call("digest", map[string]any{"drive": "d"}, callCtx)
	if isErr || !strings.Contains(digestOut, "yes, ship it") {
		t.Fatalf("digest = (%q, %v)", digestOut, isErr)
	}

	whoOut, isErr, _ := client.call("who", map[string]any{"drive": "d"}, callCtx)
	if isErr {
		t.Fatalf("who = (%q, %v)", whoOut, isErr)
	}

	badOut, isErr, badFrame := client.call("post", map[string]any{
		"drive": "d",
		"lane":  "worker",
		"kind":  "not-a-kind",
		"text":  "boom",
	}, callCtx)
	if !isErr {
		t.Fatalf("expected invalid kind error, got %q", badOut)
	}
	errObj := badFrame["error"].(map[string]any)
	if errObj["code"] != "invalid_arguments" {
		t.Fatalf("invalid kind error code = %v, want invalid_arguments", errObj)
	}
}

func TestToolDaemonSessionAttributionAndEnvIsolation(t *testing.T) {
	home := t.TempDir()
	otherHome := t.TempDir()
	configDir := t.TempDir()
	workDir := t.TempDir()
	noteBody := "relative body from caller cwd\n"
	if err := os.WriteFile(filepath.Join(workDir, "note.txt"), []byte(noteBody), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("CLAUDE_CODE_SESSION_ID", "daemon-poison-claude")
	t.Setenv("PI_SESSION_ID", "daemon-poison-pi")
	t.Setenv("CCI_SESSION_ID", "daemon-poison-cci")
	t.Setenv("CLAUDE_LONG_RUNNING_DRIVE", "daemon-poison-drive")
	t.Setenv("CCI_AGENT_ID", "daemon-poison-agent")
	t.Setenv("CLAUDE_CONFIG_DIR", configDir)
	for _, name := range peers.IdentityEnv {
		t.Setenv(name, "")
	}

	sockPath, st := startIsolatedToolDaemon(t, home)

	if err := st.BindLane(t.Context(), store.PeerKey{Session: "sess-alpha"}, "alpha-drive", "alpha", time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := st.BindLane(t.Context(), store.PeerKey{Session: "sess-beta"}, "beta-drive", "beta", time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := peers.Announce(t.Context(), st, peers.Options{Session: "sess-alpha", Cwd: workDir}); err != nil {
		t.Fatal(err)
	}
	if _, err := peers.Announce(t.Context(), st, peers.Options{Session: "sess-beta", Cwd: workDir}); err != nil {
		t.Fatal(err)
	}

	client := dialToolsUDS(t, sockPath)

	alphaOut, isErr, _ := client.call("post", map[string]any{
		"kind": "report",
		"text": "from alpha",
		"path": "note.txt",
	}, map[string]any{
		"harness":    "pi",
		"session_id": "sess-alpha",
		"cwd":        workDir,
		"env": map[string]any{
			"CLAUDE_CODE_SESSION_ID": "stale-caller-env-session",
			"PI_SESSION_ID":          "stale-pi-env-session",
			"CCI_SESSION_ID":         "stale-cci-env-session",
		},
	})
	if isErr {
		t.Fatalf("alpha post failed: %s", alphaOut)
	}
	alphaSeq, _, _ := strings.Cut(alphaOut, "\n")

	betaOut, isErr, _ := client.call("post", map[string]any{
		"kind": "report",
		"text": "from beta",
	}, map[string]any{
		"harness":    "pi",
		"session_id": "sess-beta",
		"cwd":        home,
	})
	if isErr {
		t.Fatalf("beta post failed: %s", betaOut)
	}
	betaSeq, _, _ := strings.Cut(betaOut, "\n")

	rAlpha, err := st.Get(t.Context(), 1)
	if err != nil {
		t.Fatalf("get alpha record: %v", err)
	}
	if rAlpha.Session != "sess-alpha" || rAlpha.Drive != "alpha-drive" || rAlpha.Lane != "alpha" {
		t.Fatalf("alpha record attribution = (session=%q, drive=%q, lane=%q), want (sess-alpha, alpha-drive, alpha)", rAlpha.Session, rAlpha.Drive, rAlpha.Lane)
	}

	readAlpha, isErr, _ := client.call("read", map[string]any{"seqs": []any{alphaSeq}}, map[string]any{
		"harness":    "pi",
		"session_id": "sess-alpha",
		"cwd":        workDir,
	})
	if isErr || !strings.Contains(readAlpha, "relative body from caller cwd") {
		t.Fatalf("read alpha relative cwd body = (%q, %v)", readAlpha, isErr)
	}

	rBeta, err := st.Get(t.Context(), 2)
	if err != nil {
		t.Fatalf("get beta record (seq %s): %v", betaSeq, err)
	}
	if rBeta.Session != "sess-beta" || rBeta.Drive != "beta-drive" || rBeta.Lane != "beta" {
		t.Fatalf("beta record attribution = (session=%q, drive=%q, lane=%q), want (sess-beta, beta-drive, beta)", rBeta.Session, rBeta.Drive, rBeta.Lane)
	}

	whoAlpha, isErr, _ := client.call("who", map[string]any{}, map[string]any{
		"harness":    "pi",
		"session_id": "sess-alpha",
		"cwd":        workDir,
		"env":        map[string]any{"CLAUDE_CONFIG_DIR": configDir},
	})
	if isErr || !strings.Contains(whoAlpha, "sess-alp") || strings.Contains(whoAlpha, "sess-bet") {
		t.Fatalf("who for alpha = (%q, %v), want only sess-alpha on alpha-drive", whoAlpha, isErr)
	}

	overrideOut, isErr, _ := client.call("post", map[string]any{
		"drive": "isolated-drive",
		"lane":  "override-lane",
		"kind":  "note",
		"text":  "stored in overridden CCI_HOME",
	}, map[string]any{
		"harness":    "pi",
		"session_id": "sess-override",
		"cwd":        workDir,
		"env": map[string]any{
			"CCI_HOME": otherHome,
		},
	})
	if isErr {
		t.Fatalf("override CCI_HOME post failed: %s", overrideOut)
	}

	otherSt, err := store.Open(t.Context(), otherHome)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = otherSt.Close() }()
	rOther, err := otherSt.Get(t.Context(), 1)
	if err != nil {
		t.Fatalf("override store missing record: %v", err)
	}
	if rOther.Session != "sess-override" || rOther.Drive != "isolated-drive" || rOther.Text != "stored in overridden CCI_HOME" {
		t.Fatalf("override record = %+v", rOther)
	}
	if rLeaked, err := st.Get(t.Context(), 3); err == nil {
		t.Fatalf("override post leaked into daemon default store: %+v", rLeaked)
	}
}

func TestToolDaemonPostRejectsNullRecordsWithoutCrashing(t *testing.T) {
	home := t.TempDir()
	sockPath, st := startIsolatedToolDaemon(t, home)
	client := dialToolsUDS(t, sockPath)
	callCtx := map[string]any{
		"harness":    "pi",
		"session_id": "sess-null-records",
		"cwd":        home,
	}

	out, isErr, frame := client.call("post", map[string]any{
		"drive":   "d-null",
		"lane":    "lane-a",
		"records": []any{nil},
	}, callCtx)
	if !isErr || !strings.Contains(out, "expected JSON object") {
		t.Fatalf("records:[null] = (%q, %v), want expected JSON object error", out, isErr)
	}
	if errObj, _ := frame["error"].(map[string]any); errObj["code"] != "invalid_arguments" {
		t.Fatalf("records:[null] error code = %v, want invalid_arguments", errObj)
	}

	out, isErr, frame = client.call("post", map[string]any{
		"drive":   "d-null",
		"lane":    "lane-a",
		"records": nil,
	}, callCtx)
	if !isErr {
		t.Fatalf("records:null = (%q, %v), want error", out, isErr)
	}
	if errObj, _ := frame["error"].(map[string]any); errObj["code"] != "invalid_arguments" {
		t.Fatalf("records:null error code = %v, want invalid_arguments", errObj)
	}

	okOut, isErr, _ := client.call("post", map[string]any{
		"drive": "d-null",
		"lane":  "lane-a",
		"kind":  "note",
		"text":  "daemon still alive after null records",
	}, callCtx)
	if isErr {
		t.Fatalf("follow-up post after null records failed: %s", okOut)
	}
	got, err := st.Get(t.Context(), 1)
	if err != nil || got.Text != "daemon still alive after null records" {
		t.Fatalf("follow-up stored record = (%+v, %v)", got, err)
	}
}

func TestToolDaemonRejectsNonRegularPathsAndBoundsRead(t *testing.T) {
	home := t.TempDir()
	workDir := t.TempDir()
	sockPath, _ := startIsolatedToolDaemon(t, home)
	client := dialToolsUDS(t, sockPath)
	callCtx := map[string]any{
		"harness":    "pi",
		"session_id": "sess-paths",
		"cwd":        workDir,
	}

	zeroOut, isErr, _ := client.call("post", map[string]any{
		"drive": "d-paths",
		"lane":  "lane-a",
		"kind":  "note",
		"text":  "try /dev/zero",
		"path":  "/dev/zero",
	}, callCtx)
	if !isErr || !strings.Contains(zeroOut, "not a regular file") {
		t.Fatalf("post path=/dev/zero = (%q, %v), want not a regular file", zeroOut, isErr)
	}

	fifoPath := filepath.Join(workDir, "blocked.fifo")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatal(err)
	}
	fifoStart := time.Now()
	fifoOut, isErr, _ := client.call("post", map[string]any{
		"drive": "d-paths",
		"lane":  "lane-a",
		"kind":  "note",
		"text":  "try fifo",
		"path":  fifoPath,
	}, callCtx)
	if !isErr || !strings.Contains(fifoOut, "not a regular file") {
		t.Fatalf("post path=fifo = (%q, %v), want not a regular file", fifoOut, isErr)
	}
	if elapsed := time.Since(fifoStart); elapsed > 2*time.Second {
		t.Fatalf("post path=fifo took %s, want immediate rejection", elapsed)
	}

	oversizedPath := filepath.Join(workDir, "oversized.txt")
	f, err := os.Create(oversizedPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate((16 << 20) + 1); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	_ = f.Close()
	bigPostOut, isErr, _ := client.call("post", map[string]any{
		"drive": "d-paths",
		"lane":  "lane-a",
		"kind":  "note",
		"text":  "oversized attachment",
		"path":  oversizedPath,
	}, callCtx)
	if !isErr || !strings.Contains(bigPostOut, "exceeds") {
		t.Fatalf("post oversized file = (%q, %v), want exceeds size error", bigPostOut, isErr)
	}

	const payloadLen = 256 * 1024
	bigBodyPath := filepath.Join(workDir, "big.txt")
	bigContent := "header line\n" + strings.Repeat("a", payloadLen)
	if err := os.WriteFile(bigBodyPath, []byte(bigContent), 0o600); err != nil {
		t.Fatal(err)
	}
	postOut, isErr, _ := client.call("post", map[string]any{
		"drive": "d-paths",
		"lane":  "lane-a",
		"kind":  "report",
		"text":  "header line",
		"path":  bigBodyPath,
	}, callCtx)
	if isErr {
		t.Fatalf("post big regular file failed: %s", postOut)
	}
	seq, _, _ := strings.Cut(postOut, "\n")

	readOut, isErr, _ := client.call("read", map[string]any{
		"seqs":   []any{seq},
		"budget": 100,
	}, callCtx)
	if isErr {
		t.Fatalf("read big regular file failed: %s", readOut)
	}
	wantCut := fmt.Sprintf("... cut %d bytes; read seqs [%s] budget %d returns it whole", payloadLen-100, seq, payloadLen+1)
	if !strings.Contains(readOut, wantCut) {
		t.Fatalf("read cut notice = %q, want substring %q", readOut, wantCut)
	}

	if err := os.Remove(bigBodyPath); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(bigBodyPath, 0o600); err != nil {
		t.Fatal(err)
	}
	readFifoStart := time.Now()
	readFifoOut, isErr, _ := client.call("read", map[string]any{
		"seqs":   []any{seq},
		"budget": 100,
	}, callCtx)
	if isErr || !strings.Contains(readFifoOut, "not a regular file") {
		t.Fatalf("read replaced fifo = (%q, %v), want body error naming not a regular file", readFifoOut, isErr)
	}
	if elapsed := time.Since(readFifoStart); elapsed > 2*time.Second {
		t.Fatalf("read replaced fifo took %s, want immediate rejection", elapsed)
	}
}

func TestToolDaemonResolvesRelativeOverridesAgainstCallerCWD(t *testing.T) {
	daemonCWD := t.TempDir()
	clientCWD := t.TempDir()
	t.Chdir(daemonCWD)

	home := t.TempDir()
	sockPath, st := startIsolatedToolDaemon(t, home)
	client := dialToolsUDS(t, sockPath)

	relHome := "rel-cci-home"
	relClaude := "rel-claude"
	relAgentCore := "rel-agent-core"
	emptyClaude := "empty-claude"
	emptyAgentCore := "empty-agent-core"

	claudeSessions := filepath.Join(clientCWD, relClaude, "sessions")
	if err := os.MkdirAll(claudeSessions, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(clientCWD, emptyClaude, "sessions"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(clientCWD, emptyAgentCore), 0o700); err != nil {
		t.Fatal(err)
	}
	proc, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatal(err)
	}
	created, err := proc.CreateTime()
	if err != nil {
		t.Fatal(err)
	}
	ccMeta, err := json.Marshal(map[string]any{
		"pid":             os.Getpid(),
		"sessionId":       "sess-rel-claude",
		"cwd":             clientCWD,
		"procStart":       time.UnixMilli(created).UTC().Format(time.ANSIC),
		"name":            "rel-claude-win",
		"status":          "idle",
		"statusUpdatedAt": time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(claudeSessions, fmt.Sprintf("%d.json", os.Getpid())), ccMeta, 0o600); err != nil {
		t.Fatal(err)
	}

	acDir := filepath.Join(clientCWD, relAgentCore)
	if _, err := harness.WriteAgentCoreSession(harness.WithAgentCoreDir(t.Context(), acDir), harness.AgentCoreSession{
		V:         1,
		ID:        "sess-rel-agentcore",
		Harness:   "pi",
		PID:       os.Getpid(),
		Cwd:       clientCWD,
		StartedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Name:      "pi",
		Status:    "idle",
	}); err != nil {
		t.Fatal(err)
	}

	postOut, isErr, _ := client.call("post", map[string]any{
		"drive": "d-rel",
		"lane":  "lane-rel",
		"kind":  "note",
		"text":  "stored via relative CCI_HOME",
	}, map[string]any{
		"harness":    "pi",
		"session_id": "sess-rel-agentcore",
		"cwd":        clientCWD,
		"env": map[string]any{
			"CCI_HOME":                relHome,
			"CLAUDE_CONFIG_DIR":       relClaude,
			"AGENT_CORE_SESSIONS_DIR": relAgentCore,
		},
	})
	if isErr {
		t.Fatalf("post with relative CCI_HOME failed: %s", postOut)
	}

	if _, err := os.Stat(filepath.Join(daemonCWD, relHome)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("relative CCI_HOME resolved against daemon cwd: stat = %v", err)
	}
	if _, err := st.Get(t.Context(), 1); err == nil {
		t.Fatal("relative CCI_HOME post leaked into daemon default store")
	}

	relSt, err := store.Open(t.Context(), filepath.Join(clientCWD, relHome))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = relSt.Close() }()
	got, err := relSt.Get(t.Context(), 1)
	if err != nil || got.Text != "stored via relative CCI_HOME" || got.Session != "sess-rel-agentcore" {
		t.Fatalf("record in client-cwd relative CCI_HOME = (%+v, %v)", got, err)
	}

	whoAC, isErr, _ := client.call("who", map[string]any{}, map[string]any{
		"harness":    "pi",
		"session_id": "sess-rel-agentcore",
		"cwd":        clientCWD,
		"env": map[string]any{
			"CCI_HOME":                relHome,
			"CLAUDE_CONFIG_DIR":       emptyClaude,
			"AGENT_CORE_SESSIONS_DIR": relAgentCore,
		},
	})
	if isErr || !strings.Contains(whoAC, "sess-rel") {
		t.Fatalf("who with relative AGENT_CORE_SESSIONS_DIR = (%q, %v), want live session from client cwd", whoAC, isErr)
	}

	whoCC, isErr, _ := client.call("who", map[string]any{}, map[string]any{
		"harness":    "claude-code",
		"session_id": "sess-rel-claude",
		"cwd":        clientCWD,
		"env": map[string]any{
			"CCI_HOME":                relHome,
			"CLAUDE_CONFIG_DIR":       relClaude,
			"AGENT_CORE_SESSIONS_DIR": emptyAgentCore,
		},
	})
	if isErr || !strings.Contains(whoCC, "sess-rel") {
		t.Fatalf("who with relative CLAUDE_CONFIG_DIR = (%q, %v), want live session from client cwd", whoCC, isErr)
	}
}

func TestToolDaemonUnsentReplayUsesCallerInvocation(t *testing.T) {
	home := t.TempDir()
	workDir := t.TempDir()

	t.Setenv("CLAUDE_CODE_SESSION_ID", "daemon-poison-claude")
	t.Setenv("PI_SESSION_ID", "daemon-poison-pi")
	t.Setenv("CCI_SESSION_ID", "daemon-poison-cci")

	sockPath, st := startIsolatedToolDaemon(t, home)
	client := dialToolsUDS(t, sockPath)

	unsentPath := filepath.Join(home, "unsent", "1.json")
	if err := os.MkdirAll(filepath.Dir(unsentPath), 0o700); err != nil {
		t.Fatal(err)
	}
	keptBody, err := json.Marshal(map[string]any{
		"args": []string{"post", "--drive=d-unsent", "--lane=lane-a", "--kind=note", "--text=replayed unsent post"},
		"dir":  workDir,
		"at":   time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unsentPath, keptBody, 0o600); err != nil {
		t.Fatal(err)
	}

	out, isErr, _ := client.call("post", map[string]any{
		"drive": "d-unsent",
		"lane":  "lane-a",
		"kind":  "note",
		"text":  "trigger unsent drain",
	}, map[string]any{
		"harness":    "pi",
		"session_id": "sess-caller-replay",
		"cwd":        workDir,
	})
	if isErr {
		t.Fatalf("trigger post failed: %s", out)
	}

	if _, err := os.Stat(unsentPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unsent file still exists after drain: %v", err)
	}

	recs, err := st.Query(t.Context(), store.Filter{Drive: "d-unsent"})
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, r := range recs {
		if r.Text == "replayed unsent post" {
			found = true
			if r.Session != "sess-caller-replay" {
				t.Fatalf("replayed unsent record session = %q, want sess-caller-replay", r.Session)
			}
		}
	}
	if !found {
		t.Fatalf("replayed unsent post not found in store; records = %+v", recs)
	}
}
