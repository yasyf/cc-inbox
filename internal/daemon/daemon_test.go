package daemon_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yasyf/daemonkit"

	"github.com/yasyf/cc-inbox/internal/cli"
	"github.com/yasyf/cc-inbox/internal/daemon"
	"github.com/yasyf/cc-inbox/internal/inbox"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/toolserver"
)

func TestDaemonServesDigestAndHTTP(t *testing.T) {
	home := t.TempDir()
	ctx := context.Background()
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{Drive: "d", Lane: "desk", Kind: kinds.Hold, Text: "hold #1", Topic: "#1", Refs: store.Refs{PRs: []store.PR{{Number: 1}}}}, 0); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	d, ln, _ := serve(t, home)
	client, err := daemonkit.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(daemon.DigestRequest{Drive: "d", Since: time.Now().Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	var reply daemonkit.Reply
	deadline := time.Now().Add(10 * time.Second)
	for {
		callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		reply, err = client.Business().Call(callCtx, "digest", body)
		cancel()
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("digest call: %v", err)
	}
	var v inbox.DigestView
	if err := json.Unmarshal(reply.Body, &v); err != nil {
		t.Fatal(err)
	}
	if len(v.Holds) != 1 || v.Holds[0].Text != "hold #1" {
		t.Fatalf("daemon digest = %+v", v)
	}
	resp, err := http.Get("http://" + ln.Addr().String() + "/v1/records?drive=d")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var records []store.Record
	if err := json.NewDecoder(resp.Body).Decode(&records); err != nil || len(records) != 1 || records[0].Status != "open" {
		t.Fatalf("daemon http records = %+v, %v", records, err)
	}
}

func serve(t *testing.T, home string) (daemonkit.Daemon, net.Listener, func() error) {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	d, stopped := serveOn(t, home, ln)
	return d, ln, stopped
}

func serveOn(t *testing.T, home string, ln *net.TCPListener) (daemonkit.Daemon, func() error) {
	t.Helper()
	kit, err := os.MkdirTemp("/tmp", "cci-dk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(kit) })
	t.Setenv("DAEMONKIT_HOME", kit)
	d, err := daemon.Definition()
	if err != nil {
		t.Fatal(err)
	}
	d.Label = daemonkit.Label(fmt.Sprintf("com.yasyf.cc-inbox.test%d.%s", os.Getpid(), filepath.Base(home)))
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		_, err := daemonkit.Serve(ctx, d, daemon.New(home, ln, func(ctx context.Context, st *store.Store) (daemon.ReadAPI, error) {
			return cli.NativeReadHandler(ctx, st, home)
		}).Start)
		served <- err
	}()
	stopped := sync.OnceValue(func() error {
		stop()
		return <-served
	})
	t.Cleanup(func() {
		if err := stopped(); err != nil {
			t.Errorf("Serve() = %v", err)
		}
	})
	return d, stopped
}

func TestDaemonStopsWithAStreamStillOpen(t *testing.T) {
	_, ln, stopped := serve(t, t.TempDir())
	var resp *http.Response
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		var err error
		if resp, err = http.Get("http://" + ln.Addr().String() + "/v1/stream?drive=d"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("open stream: %v", err)
		}
	}
	defer func() { _ = resp.Body.Close() }()
	done := make(chan error, 1)
	go func() { done <- stopped() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve() with a stream open = %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("the daemon kept running past its drain budget with a stream open")
	}
}

func TestDaemonReportsAListenerFailure(t *testing.T) {
	kit, err := os.MkdirTemp("/tmp", "cci-dk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(kit) })
	t.Setenv("DAEMONKIT_HOME", kit)
	d, err := daemon.Definition()
	if err != nil {
		t.Fatal(err)
	}
	d.Label = daemonkit.Label(fmt.Sprintf("com.yasyf.cc-inbox.test%d.fail", os.Getpid()))
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	_ = ln.Close()
	home := t.TempDir()
	rt := daemon.New(home, ln, func(ctx context.Context, st *store.Store) (daemon.ReadAPI, error) {
		return cli.NativeReadHandler(ctx, st, home)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := daemonkit.Serve(ctx, d, rt.Start); err != nil {
		t.Fatalf("Serve() = %v", err)
	}
	if err := rt.Err(); err == nil || !strings.Contains(err.Error(), "http listener") {
		t.Fatalf("Err() = %v, want the listener failure", err)
	}
}

type blockingToolCatalog struct {
	st      *store.Store
	started chan struct{}
	done    chan struct{}
	readErr error
}

func (c *blockingToolCatalog) Namespace() toolserver.ToolNamespace {
	return toolserver.ToolNamespace{Name: "cci"}
}

func (c *blockingToolCatalog) Descriptors() []toolserver.ToolDescriptor {
	return []toolserver.ToolDescriptor{{
		Name:        "hold",
		Description: "blocks until cancelled",
		InputSchema: map[string]any{"type": "object"},
	}}
}

func (c *blockingToolCatalog) HasTool(name string) bool { return name == "hold" }

func (c *blockingToolCatalog) Call(ctx context.Context, _ string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
	close(c.started)
	<-ctx.Done()
	_, c.readErr = c.st.MaxSeq(context.WithoutCancel(ctx))
	close(c.done)
	return toolserver.CallOutcome{
		IsError: true,
		Content: []toolserver.ContentBlock{{Type: "text", Text: "cancelled"}},
		Error:   &toolserver.ToolError{Code: "cancelled", Message: "cancelled"},
	}
}

type testToolsServer struct {
	srv *toolserver.Server
	ln  *toolserver.Listener
}

func (s *testToolsServer) Serve(ctx context.Context) error {
	defer func() { _ = s.ln.Close() }()
	return s.srv.Serve(ctx, s.ln)
}

func (s *testToolsServer) CancelCalls() {
	s.srv.CancelCalls()
}

func TestDaemonDrainsLiveToolCallsWithinBudgetAndBeforeStoreClose(t *testing.T) {
	kit, err := os.MkdirTemp("/tmp", "cci-dk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(kit) })
	t.Setenv("DAEMONKIT_HOME", kit)

	sockDir, err := os.MkdirTemp("/tmp", "cci-ts")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "cci.sock")

	home := t.TempDir()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}

	cat := &blockingToolCatalog{
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
	rt := daemon.New(home, ln, func(ctx context.Context, st *store.Store) (daemon.ReadAPI, error) {
		return cli.NativeReadHandler(ctx, st, home)
	})
	rt.ServeTools(func(_ context.Context, st *store.Store, _ string, _ func()) (daemon.ToolsServer, error) {
		cat.st = st
		tln, err := toolserver.ListenAt(sockPath, "cci", "test")
		if err != nil {
			return nil, err
		}
		srv := toolserver.New(toolserver.Config{
			Name:         "cci",
			Version:      "test",
			Catalog:      cat,
			DrainTimeout: 10 * time.Second,
		})
		return &testToolsServer{srv: srv, ln: tln}, nil
	})

	d, err := daemon.Definition()
	if err != nil {
		t.Fatal(err)
	}
	d.Label = daemonkit.Label(fmt.Sprintf("com.yasyf.cc-inbox.test%d.drain", os.Getpid()))

	type serveResult struct {
		drained daemonkit.Drained
		err     error
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan serveResult, 1)
	go func() {
		drained, err := daemonkit.Serve(ctx, d, rt.Start)
		served <- serveResult{drained: drained, err: err}
	}()

	var conn net.Conn
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(25 * time.Millisecond) {
		conn, err = net.DialTimeout("unix", sockPath, 100*time.Millisecond)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			stop()
			t.Fatalf("dial tool socket: %v", err)
		}
	}
	defer func() { _ = conn.Close() }()

	writeMsg := func(v map[string]any) {
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Write(append(raw, '\n')); err != nil {
			t.Fatal(err)
		}
	}
	reader := bufio.NewReader(conn)
	writeMsg(map[string]any{
		"v":            1,
		"type":         "hello",
		"id":           "h-drain",
		"min_v":        1,
		"max_v":        1,
		"client":       map[string]any{"name": "pi", "version": "0.1.0", "pid": os.Getpid()},
		"capabilities": []string{"tools.call"},
	})
	if _, err := reader.ReadString('\n'); err != nil {
		t.Fatalf("read hello.ok: %v", err)
	}
	writeMsg(map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-live",
		"name":      "hold",
		"arguments": map[string]any{},
		"context":   map[string]any{"harness": "pi", "session_id": "s-drain", "cwd": home},
	})

	select {
	case <-cat.started:
	case <-time.After(3 * time.Second):
		stop()
		t.Fatal("live tool call did not start")
	}

	stopAt := time.Now()
	stop()

	select {
	case res := <-served:
		if res.err != nil {
			t.Fatalf("Serve() = %v", res.err)
		}
		if len(res.drained.Abandoned) != 0 {
			t.Fatalf("Serve() abandoned stages %v (elapsed %s), want all settled", res.drained.Abandoned, time.Since(stopAt))
		}
	case <-time.After(6 * time.Second):
		t.Fatal("daemonkit.Serve parked or outlived shutdown budget while draining live tool call")
	}

	select {
	case <-cat.done:
	default:
		t.Fatal("Serve() returned while live tool call was still running")
	}
	if cat.readErr != nil {
		t.Fatalf("store was closed under live tool call: %v", cat.readErr)
	}
}
