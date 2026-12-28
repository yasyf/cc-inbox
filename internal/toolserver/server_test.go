package toolserver_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/toolserver"
)

type stubCatalog struct {
	ns      toolserver.ToolNamespace
	tools   []toolserver.ToolDescriptor
	handler func(ctx context.Context, name string, args json.RawMessage, callCtx toolserver.ToolCallContext, progress func(toolserver.ProgressUpdate)) toolserver.CallOutcome
}

func (c *stubCatalog) Namespace() toolserver.ToolNamespace {
	return c.ns
}

func (c *stubCatalog) Descriptors() []toolserver.ToolDescriptor {
	return c.tools
}

func (c *stubCatalog) HasTool(name string) bool {
	for _, t := range c.tools {
		if t.Name == name {
			return true
		}
	}
	return false
}

func (c *stubCatalog) Call(ctx context.Context, name string, args json.RawMessage, callCtx toolserver.ToolCallContext, progress func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
	return c.handler(ctx, name, args, callCtx, progress)
}

func startTestServer(t *testing.T, cfg toolserver.Config) (string, *toolserver.Server, context.CancelFunc, <-chan error) {
	t.Helper()
	dir, err := os.MkdirTemp("", "ts-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	ln, err := toolserver.Listen(dir, cfg.Name, cfg.Version)
	if err != nil {
		t.Fatal(err)
	}
	srv := toolserver.New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		defer close(done)
		defer func() { _ = ln.Close() }()
		done <- srv.Serve(ctx, ln)
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	return ln.SocketPath, srv, cancel, done
}

func dialTestClient(t *testing.T, sockPath string) (net.Conn, *bufio.Reader) {
	t.Helper()
	conn, err := net.DialTimeout("unix", sockPath, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", sockPath, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, bufio.NewReader(conn)
}

func sendRaw(t *testing.T, conn net.Conn, line string) {
	t.Helper()
	if err := conn.SetWriteDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write([]byte(line)); err != nil {
		t.Fatalf("write %q: %v", line, err)
	}
}

func sendJSON(t *testing.T, conn net.Conn, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	sendRaw(t, conn, string(raw)+"\n")
}

func readFrameMap(t *testing.T, r *bufio.Reader, conn net.Conn) map[string]any {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSuffix(line, "\n")), &out); err != nil {
		t.Fatalf("unmarshal frame %q: %v", line, err)
	}
	return out
}

func assertValidProtocolFrame(t *testing.T, frame map[string]any) {
	t.Helper()
	if v, ok := frame["v"].(float64); !ok || v != 1 {
		t.Errorf("frame v = %v, want 1", frame["v"])
	}
	typ, _ := frame["type"].(string)
	switch typ {
	case "hello.ok":
		if frame["selected_v"] != float64(1) {
			t.Errorf("hello.ok selected_v = %v, want 1", frame["selected_v"])
		}
		srv, ok := frame["server"].(map[string]any)
		if !ok || srv["name"] == "" || srv["version"] == "" || srv["role"] != "tool_daemon" {
			t.Errorf("hello.ok invalid server: %v", frame["server"])
		}
		if pid, _ := srv["pid"].(float64); pid < 1 {
			t.Errorf("hello.ok pid = %v, want >= 1", srv["pid"])
		}
		limits, ok := frame["limits"].(map[string]any)
		if !ok || limits["default_timeout_ms"] != float64(120000) {
			t.Errorf("hello.ok limits = %v, want default_timeout_ms=120000", frame["limits"])
		}
	case "health.ok":
		if frame["ok"] != true {
			t.Errorf("health.ok ok = %v, want true", frame["ok"])
		}
		if pid, _ := frame["pid"].(float64); pid < 1 {
			t.Errorf("health.ok pid = %v, want >= 1", frame["pid"])
		}
	case "tools.list.ok":
		ns, ok := frame["namespace"].(map[string]any)
		if !ok || ns["name"] == "" {
			t.Errorf("tools.list.ok invalid namespace: %v", frame["namespace"])
		}
		tools, ok := frame["tools"].([]any)
		if !ok {
			t.Errorf("tools.list.ok missing tools array: %v", frame["tools"])
		}
		for _, item := range tools {
			desc, ok := item.(map[string]any)
			if !ok || desc["name"] == "" {
				t.Errorf("invalid tool descriptor: %v", item)
			}
			inSchema, ok := desc["input_schema"].(map[string]any)
			if !ok || inSchema["type"] != "object" {
				t.Errorf("tool %v input_schema must have type=object: %v", desc["name"], desc["input_schema"])
			}
		}
	case "tools.progress":
		if seq, _ := frame["seq"].(float64); seq < 1 {
			t.Errorf("tools.progress seq = %v, want >= 1", frame["seq"])
		}
	case "tools.result":
		isErr, ok := frame["is_error"].(bool)
		if !ok {
			t.Errorf("tools.result missing boolean is_error")
		}
		blocks, ok := frame["content"].([]any)
		if !ok {
			t.Errorf("tools.result missing content array")
		}
		for _, block := range blocks {
			bm, ok := block.(map[string]any)
			if !ok {
				t.Errorf("content block not object: %v", block)
				continue
			}
			switch bm["type"] {
			case "text":
				if _, ok := bm["text"].(string); !ok {
					t.Errorf("text content block missing required string field text: %v", bm)
				}
			case "image":
				if data, _ := bm["data"].(string); data == "" {
					t.Errorf("image content block missing data: %v", bm)
				}
				if mt, _ := bm["mime_type"].(string); mt == "" {
					t.Errorf("image content block missing mime_type: %v", bm)
				}
			default:
				t.Errorf("unknown content block type: %v", bm)
			}
		}
		errObj, hasErr := frame["error"]
		if isErr && !hasErr {
			t.Errorf("tools.result is_error=true requires error object")
		}
		if !isErr && hasErr {
			t.Errorf("tools.result is_error=false forbids error object: %v", errObj)
		}
		if hasErr {
			em, ok := errObj.(map[string]any)
			if !ok || em["code"] == "" || em["message"] == "" {
				t.Errorf("tools.result invalid error: %v", errObj)
			}
		}
		if elapsed, ok := frame["elapsed_ms"].(float64); !ok || elapsed < 0 {
			t.Errorf("tools.result invalid elapsed_ms: %v", frame["elapsed_ms"])
		}
	case "tools.changed":
		if _, hasID := frame["id"]; hasID {
			t.Errorf("tools.changed must not carry id")
		}
	case "error":
		if frame["code"] == "" || frame["message"] == "" {
			t.Errorf("error frame missing code/message: %v", frame)
		}
	default:
		t.Errorf("unexpected frame type %q", typ)
	}
}

func TestProtocolControlAndToolsGoldens(t *testing.T) {
	readOnly := true
	notReadOnly := false
	cat := &stubCatalog{
		ns: toolserver.ToolNamespace{
			Name:        "cci",
			Aliases:     []string{"cc-inbox"},
			Description: "Coordination inbox",
		},
		tools: []toolserver.ToolDescriptor{
			{
				Name:          "post",
				Description:   "Post a record",
				InputSchema:   map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string"}}},
				Annotations:   &toolserver.ToolAnnotations{ReadOnly: &notReadOnly},
				Exposure:      "deferred",
				ExecutionMode: "sequential",
			},
			{
				Name:          "read",
				Description:   "Read a record",
				InputSchema:   map[string]any{"type": "object", "properties": map[string]any{"seqs": map[string]any{"type": "array"}}},
				Annotations:   &toolserver.ToolAnnotations{ReadOnly: &readOnly},
				Exposure:      "deferred",
				ExecutionMode: "parallel",
			},
			{
				Name:          "empty",
				Description:   "Returns empty text",
				InputSchema:   map[string]any{"type": "object"},
				Annotations:   &toolserver.ToolAnnotations{ReadOnly: &readOnly},
				Exposure:      "deferred",
				ExecutionMode: "parallel",
			},
		},
		handler: func(_ context.Context, name string, args json.RawMessage, callCtx toolserver.ToolCallContext, progress func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
			if name == "empty" {
				return toolserver.CallOutcome{
					IsError: false,
					Content: []toolserver.ContentBlock{{Type: "text", Text: ""}},
				}
			}
			p1, total := 1.0, 2.0
			progress(toolserver.ProgressUpdate{
				Message:  "working",
				Progress: &p1,
				Total:    &total,
				Content:  []toolserver.ContentBlock{{Type: "text", Text: "step 1"}},
			})
			var parsed map[string]any
			_ = json.Unmarshal(args, &parsed)
			return toolserver.CallOutcome{
				IsError: false,
				Content: []toolserver.ContentBlock{{Type: "text", Text: name + ":" + callCtx.SessionID}},
				StructuredContent: map[string]any{
					"tool":       name,
					"session_id": callCtx.SessionID,
					"cwd":        callCtx.CWD,
					"args":       parsed,
				},
			}
		},
	}

	sockPath, _, _, _ := startTestServer(t, toolserver.Config{
		Name:         "cci",
		Version:      "1.0.0",
		Instructions: "cci tools",
		Catalog:      cat,
	})

	conn, reader := dialTestClient(t, sockPath)

	sendRaw(t, conn, `{"v":1,"type":"hello","id":"h-1","min_v":1,"max_v":1,"client":{"name":"pi-cc","version":"0.1.0","harness":"pi","pid":123}}`+"\r\n")
	hello := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, hello)
	if hello["id"] != "h-1" {
		t.Fatalf("hello id = %v, want h-1", hello["id"])
	}

	sendJSON(t, conn, map[string]any{"v": 1, "type": "health.ping", "id": "p-1"})
	ping := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, ping)
	if ping["id"] != "p-1" {
		t.Fatalf("ping id = %v, want p-1", ping["id"])
	}

	sendJSON(t, conn, map[string]any{"v": 1, "type": "tools.list", "id": "tl-1", "cwd": "/repo", "session_id": "s-1"})
	listed := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, listed)
	if listed["id"] != "tl-1" {
		t.Fatalf("tools.list id = %v, want tl-1", listed["id"])
	}

	textWithLineSep := "before\u2028middle\u2029after"
	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-1",
		"name":      "post",
		"arguments": map[string]any{"text": textWithLineSep},
		"context": map[string]any{
			"harness":         "pi",
			"session_id":      "sess-golden",
			"cwd":             "/work/repo",
			"client_pid":      42,
			"stream_progress": true,
		},
	})
	prog := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, prog)
	if prog["type"] != "tools.progress" || prog["id"] != "tc-1" || prog["seq"] != float64(1) {
		t.Fatalf("progress frame = %v", prog)
	}
	res := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, res)
	if res["type"] != "tools.result" || res["id"] != "tc-1" || res["is_error"] != false {
		t.Fatalf("result frame = %v", res)
	}
	sc := res["structured_content"].(map[string]any)
	if sc["args"].(map[string]any)["text"] != textWithLineSep {
		t.Fatalf("U+2028/U+2029 corrupted: got %q, want %q", sc["args"].(map[string]any)["text"], textWithLineSep)
	}

	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-noprogress",
		"name":      "read",
		"arguments": map[string]any{},
		"context": map[string]any{
			"harness":         "pi",
			"session_id":      "sess-golden",
			"cwd":             "/work/repo",
			"stream_progress": false,
		},
	})
	noProgRes := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, noProgRes)
	if noProgRes["type"] != "tools.result" || noProgRes["id"] != "tc-noprogress" {
		t.Fatalf("expected direct tools.result with stream_progress=false, got %v", noProgRes)
	}

	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-empty",
		"name":      "empty",
		"arguments": map[string]any{},
		"context":   map[string]any{"harness": "pi", "session_id": "sess-golden", "cwd": "/work/repo"},
	})
	emptyRes := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, emptyRes)
	if emptyRes["type"] != "tools.result" || emptyRes["id"] != "tc-empty" {
		t.Fatalf("expected tools.result for empty text block, got %v", emptyRes)
	}

	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-unknown",
		"name":      "does_not_exist",
		"arguments": map[string]any{},
		"context":   map[string]any{"harness": "pi", "session_id": "s-1", "cwd": "/repo"},
	})
	unknownErr := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, unknownErr)
	if unknownErr["type"] != "error" || unknownErr["code"] != "unknown_tool" || unknownErr["id"] != "tc-unknown" {
		t.Fatalf("unknown tool reply = %v", unknownErr)
	}

	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-badargs",
		"name":      "post",
		"arguments": []string{"not-an-object"},
		"context":   map[string]any{"harness": "pi", "session_id": "s-1", "cwd": "/repo"},
	})
	badArgs := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, badArgs)
	if badArgs["type"] != "error" || badArgs["code"] != "invalid_request" {
		t.Fatalf("bad args reply = %v", badArgs)
	}

	sendRaw(t, conn, "{not-valid-json\n")
	badJSON := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, badJSON)
	if badJSON["type"] != "error" || badJSON["code"] != "invalid_json" {
		t.Fatalf("bad json reply = %v", badJSON)
	}

	sendJSON(t, conn, map[string]any{"v": 1, "type": "unknown.verb", "id": "u-1"})
	unknownVerb := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, unknownVerb)
	if unknownVerb["type"] != "error" || unknownVerb["code"] != "unknown_type" {
		t.Fatalf("unknown verb reply = %v", unknownVerb)
	}

	v2Conn, v2Reader := dialTestClient(t, sockPath)
	sendJSON(t, v2Conn, map[string]any{
		"v": 1, "type": "hello", "id": "h-v2", "min_v": 2, "max_v": 2,
		"client": map[string]any{"name": "future", "version": "2.0.0", "pid": 99},
	})
	v2Reply := readFrameMap(t, v2Reader, v2Conn)
	assertValidProtocolFrame(t, v2Reply)
	if v2Reply["type"] != "error" || v2Reply["code"] != "unsupported_version" {
		t.Fatalf("v2 reply = %v, want unsupported_version", v2Reply)
	}
	details := v2Reply["details"].(map[string]any)
	if details["supported_min_v"] != float64(1) || details["supported_max_v"] != float64(1) {
		t.Fatalf("v2 details = %v", details)
	}
}

func TestDefaultAndExplicitDeadlines(t *testing.T) {
	cat := &stubCatalog{
		ns: toolserver.ToolNamespace{Name: "cci"},
		tools: []toolserver.ToolDescriptor{
			{Name: "hang", Description: "blocks", InputSchema: map[string]any{"type": "object"}},
		},
		handler: func(ctx context.Context, _ string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
			<-ctx.Done()
			return toolserver.CallOutcome{IsError: false, Content: []toolserver.ContentBlock{{Type: "text", Text: "late"}}}
		},
	}

	sockPath, _, _, _ := startTestServer(t, toolserver.Config{
		Name:           "cci",
		Version:        "1.0.0",
		Catalog:        cat,
		DefaultTimeout: 80 * time.Millisecond,
	})
	conn, reader := dialTestClient(t, sockPath)

	for _, tc := range []struct {
		name     string
		deadline any
	}{
		{"omitted", nil},
		{"zero", 0},
		{"explicit", time.Now().Add(60 * time.Millisecond).UnixMilli()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callCtx := map[string]any{"harness": "pi", "session_id": "s-timeout", "cwd": "/repo"}
			if tc.deadline != nil {
				callCtx["deadline_unix_ms"] = tc.deadline
			}
			sendJSON(t, conn, map[string]any{
				"v":         1,
				"type":      "tools.call",
				"id":        "tc-" + tc.name,
				"name":      "hang",
				"arguments": map[string]any{},
				"context":   callCtx,
			})
			res := readFrameMap(t, reader, conn)
			assertValidProtocolFrame(t, res)
			if res["is_error"] != true {
				t.Fatalf("expected timeout error, got %v", res)
			}
			errObj := res["error"].(map[string]any)
			if errObj["code"] != "timeout" || errObj["retryable"] != true {
				t.Fatalf("timeout error = %v, want code=timeout retryable=true", errObj)
			}
		})
	}
}

func TestMidHandlerCancelNeverReturnsSuccess(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	cat := &stubCatalog{
		ns: toolserver.ToolNamespace{Name: "cci"},
		tools: []toolserver.ToolDescriptor{
			{Name: "stubborn", Description: "ignores cancel", InputSchema: map[string]any{"type": "object"}},
		},
		handler: func(ctx context.Context, _ string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
			close(started)
			<-ctx.Done()
			<-release
			return toolserver.CallOutcome{
				IsError: false,
				Content: []toolserver.ContentBlock{{Type: "text", Text: "must not succeed"}},
			}
		},
	}

	sockPath, _, _, _ := startTestServer(t, toolserver.Config{
		Name:    "cci",
		Version: "1.0.0",
		Catalog: cat,
	})
	conn, reader := dialTestClient(t, sockPath)

	sendJSON(t, conn, map[string]any{"v": 1, "type": "tools.cancel", "target_id": "unknown-id"})

	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-cancel",
		"name":      "stubborn",
		"arguments": map[string]any{},
		"context":   map[string]any{"harness": "pi", "session_id": "s-cancel", "cwd": "/repo"},
	})
	<-started
	sendJSON(t, conn, map[string]any{"v": 1, "type": "tools.cancel", "target_id": "tc-cancel", "reason": "user_abort"})
	close(release)

	res := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, res)
	if res["id"] != "tc-cancel" || res["is_error"] != true {
		t.Fatalf("cancelled call must return is_error=true, got %v", res)
	}
	errObj := res["error"].(map[string]any)
	if errObj["code"] != "cancelled" || !strings.Contains(errObj["message"].(string), "user_abort") {
		t.Fatalf("cancelled error = %v", errObj)
	}
}

func TestClosingClientCancelsInFlightCall(t *testing.T) {
	started := make(chan struct{})
	cancelled := make(chan struct{})
	cat := &stubCatalog{
		ns: toolserver.ToolNamespace{Name: "cci"},
		tools: []toolserver.ToolDescriptor{
			{Name: "wait", Description: "waits", InputSchema: map[string]any{"type": "object"}},
		},
		handler: func(ctx context.Context, _ string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
			close(started)
			<-ctx.Done()
			close(cancelled)
			return toolserver.CallOutcome{IsError: true, Content: []toolserver.ContentBlock{}, Error: &toolserver.ToolError{Code: "cancelled", Message: "cancelled"}}
		},
	}

	sockPath, _, _, _ := startTestServer(t, toolserver.Config{
		Name:    "cci",
		Version: "1.0.0",
		Catalog: cat,
	})
	conn, _ := dialTestClient(t, sockPath)
	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-drop",
		"name":      "wait",
		"arguments": map[string]any{},
		"context":   map[string]any{"harness": "pi", "session_id": "s-drop", "cwd": "/repo"},
	})
	<-started
	_ = conn.Close()

	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("closing client connection did not cancel in-flight call")
	}
}

func TestStalledPeerDoesNotWedgeNotifyToolsChanged(t *testing.T) {
	cat := &stubCatalog{
		ns: toolserver.ToolNamespace{Name: "cci"},
		tools: []toolserver.ToolDescriptor{
			{Name: "big", Description: "big payload", InputSchema: map[string]any{"type": "object"}},
		},
		handler: func(_ context.Context, _ string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
			return toolserver.CallOutcome{
				IsError: false,
				Content: []toolserver.ContentBlock{{Type: "text", Text: strings.Repeat("x", 64*1024)}},
			}
		},
	}

	sockPath, srv, _, _ := startTestServer(t, toolserver.Config{
		Name:             "cci",
		Version:          "1.0.0",
		Catalog:          cat,
		WriteTimeout:     150 * time.Millisecond,
		BroadcastTimeout: 150 * time.Millisecond,
	})

	stalled, _ := dialTestClient(t, sockPath)
	for i := range 32 {
		sendJSON(t, stalled, map[string]any{
			"v":         1,
			"type":      "tools.call",
			"id":        "fill-" + string(rune('a'+i%26)) + "-" + string(rune('0'+i/26)),
			"name":      "big",
			"arguments": map[string]any{},
			"context":   map[string]any{"harness": "pi", "session_id": "s-stalled", "cwd": "/repo"},
		})
	}
	time.Sleep(50 * time.Millisecond)

	healthy, healthyReader := dialTestClient(t, sockPath)
	sendJSON(t, healthy, map[string]any{"v": 1, "type": "health.ping", "id": "p-ready"})
	readyPing := readFrameMap(t, healthyReader, healthy)
	assertValidProtocolFrame(t, readyPing)

	start := time.Now()
	srv.NotifyToolsChanged("catalog_updated")
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("NotifyToolsChanged blocked for %s on stalled peer", elapsed)
	}

	changed := readFrameMap(t, healthyReader, healthy)
	assertValidProtocolFrame(t, changed)
	if changed["type"] != "tools.changed" || changed["reason"] != "catalog_updated" {
		t.Fatalf("healthy peer got %v, want tools.changed", changed)
	}

	sendJSON(t, healthy, map[string]any{"v": 1, "type": "health.ping", "id": "p-healthy"})
	ping := readFrameMap(t, healthyReader, healthy)
	assertValidProtocolFrame(t, ping)
	if ping["id"] != "p-healthy" {
		t.Fatalf("healthy peer ping = %v", ping)
	}
}

func TestStaleSocketRecoveryRefusesNonSocketFiles(t *testing.T) {
	dir, err := os.MkdirTemp("", "ts-stale-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	regular := filepath.Join(dir, "cci.sock")
	if err := os.WriteFile(regular, []byte("precious"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := toolserver.Listen(dir, "cci", "1.0.0"); err == nil {
		t.Fatal("Listen succeeded over a regular file, want refusal")
	}
	data, err := os.ReadFile(regular)
	if err != nil || string(data) != "precious" {
		t.Fatalf("regular file was modified or unlinked: data=%q err=%v", data, err)
	}

	linkTarget := filepath.Join(dir, "target.txt")
	if err := os.WriteFile(linkTarget, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(dir, "link.sock")
	if err := os.Symlink(linkTarget, linkPath); err != nil {
		t.Fatal(err)
	}
	if _, err := toolserver.ListenAt(linkPath, "link", "1.0.0"); err == nil {
		t.Fatal("ListenAt succeeded over a symlink, want refusal")
	}
	if _, err := os.Lstat(linkPath); err != nil {
		t.Fatalf("symlink was unlinked: %v", err)
	}

	stalePath := filepath.Join(dir, "stale.sock")
	staleLn, err := net.Listen("unix", stalePath)
	if err != nil {
		t.Fatal(err)
	}
	staleLn.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = staleLn.Close()

	rebound, err := toolserver.ListenAt(stalePath, "stale", "1.0.0")
	if err != nil {
		t.Fatalf("ListenAt over stale socket failed: %v", err)
	}
	if _, err := toolserver.ListenAt(stalePath, "stale", "1.0.0"); err == nil {
		t.Fatal("ListenAt over live socket succeeded, want refusal")
	}
	if err := rebound.Close(); err != nil {
		t.Fatalf("Close rebound listener: %v", err)
	}
	if _, err := os.Lstat(stalePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Close did not remove bound socket: %v", err)
	}
}

func TestLongSocketPathWritesAtomicPointerFile(t *testing.T) {
	base, err := os.MkdirTemp("", "ts-ptr-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })

	deepDir := filepath.Join(base, strings.Repeat("a", 50), strings.Repeat("b", 50))
	ln, err := toolserver.Listen(deepDir, "cci", "1.2.3")
	if err != nil {
		t.Fatalf("Listen in deep dir: %v", err)
	}
	if len([]byte(ln.SocketPath)) > toolserver.MaxSocketPathBytes {
		t.Fatalf("SocketPath length = %d, exceeds %d", len([]byte(ln.SocketPath)), toolserver.MaxSocketPathBytes)
	}
	wantPtr := filepath.Join(deepDir, "cci.json")
	if ln.PointerPath != wantPtr {
		t.Fatalf("PointerPath = %q, want %q", ln.PointerPath, wantPtr)
	}
	dirInfo, err := os.Stat(deepDir)
	if err != nil || dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("deepDir mode = %v, err = %v; want 0700", dirInfo.Mode().Perm(), err)
	}
	sockInfo, err := os.Lstat(ln.SocketPath)
	if err != nil || sockInfo.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode = %v, err = %v; want 0600", sockInfo.Mode().Perm(), err)
	}
	ptrInfo, err := os.Lstat(ln.PointerPath)
	if err != nil || ptrInfo.Mode().Perm() != 0o600 {
		t.Fatalf("pointer mode = %v, err = %v; want 0600", ptrInfo.Mode().Perm(), err)
	}
	raw, err := os.ReadFile(ln.PointerPath)
	if err != nil {
		t.Fatal(err)
	}
	var ptr toolserver.PointerFile
	if err := json.Unmarshal(raw, &ptr); err != nil {
		t.Fatal(err)
	}
	if ptr.V != 1 || ptr.Name != "cci" || ptr.Socket != ln.SocketPath || ptr.PID != os.Getpid() || ptr.Version != "1.2.3" {
		t.Fatalf("pointer = %+v", ptr)
	}
	if err := ln.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := os.Lstat(ln.PointerPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pointer not removed on Close: %v", err)
	}
	if _, err := os.Lstat(ln.SocketPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket not removed on Close: %v", err)
	}
}

func TestBinaryUpgradeDrainsInFlightAndExits(t *testing.T) {
	binDir := t.TempDir()
	binPath := filepath.Join(binDir, "cci")
	if err := os.WriteFile(binPath, []byte("v1"), 0o700); err != nil {
		t.Fatal(err)
	}
	watcher, err := toolserver.NewExecutableWatcher(binPath)
	if err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var upgraded atomic.Bool
	cat := &stubCatalog{
		ns: toolserver.ToolNamespace{Name: "cci"},
		tools: []toolserver.ToolDescriptor{
			{Name: "slow", Description: "drains", InputSchema: map[string]any{"type": "object"}},
		},
		handler: func(_ context.Context, _ string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
			close(started)
			<-release
			return toolserver.CallOutcome{
				IsError: false,
				Content: []toolserver.ContentBlock{{Type: "text", Text: "drained-ok"}},
			}
		},
	}

	sockPath, _, _, done := startTestServer(t, toolserver.Config{
		Name:            "cci",
		Version:         "1.0.0",
		Catalog:         cat,
		BinaryChanged:   watcher,
		UpgradeInterval: 20 * time.Millisecond,
		DrainTimeout:    2 * time.Second,
		OnUpgrade:       func() { upgraded.Store(true) },
	})

	conn, reader := dialTestClient(t, sockPath)
	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-drain",
		"name":      "slow",
		"arguments": map[string]any{},
		"context":   map[string]any{"harness": "pi", "session_id": "s-drain", "cwd": "/repo"},
	})
	<-started

	nextPath := filepath.Join(binDir, "cci.new")
	if err := os.WriteFile(nextPath, []byte("v2-upgraded"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(nextPath, binPath); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for !upgraded.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !upgraded.Load() {
		t.Fatal("OnUpgrade did not fire after binary replacement")
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		time.Sleep(30 * time.Millisecond)
		close(release)
	})

	res := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, res)
	if res["id"] != "tc-drain" || res["is_error"] != false {
		t.Fatalf("in-flight call during upgrade drain = %v, want success", res)
	}
	wg.Wait()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve after upgrade = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve did not exit after draining upgraded binary")
	}
}

func TestHandlerPanicRecoversIntoInternalError(t *testing.T) {
	cat := &stubCatalog{
		ns: toolserver.ToolNamespace{Name: "cci"},
		tools: []toolserver.ToolDescriptor{
			{Name: "boom", Description: "panics", InputSchema: map[string]any{"type": "object"}},
			{Name: "ok", Description: "succeeds", InputSchema: map[string]any{"type": "object"}},
		},
		handler: func(_ context.Context, name string, args json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
			if name == "boom" {
				var parsed struct {
					Huge bool `json:"huge"`
				}
				_ = json.Unmarshal(args, &parsed)
				if parsed.Huge {
					panic(strings.Repeat("P", toolserver.DefaultControlFrameBytes+1024))
				}
				panic("nil map write")
			}
			return toolserver.CallOutcome{
				IsError: false,
				Content: []toolserver.ContentBlock{{Type: "text", Text: "alive"}},
			}
		},
	}

	sockPath, _, _, _ := startTestServer(t, toolserver.Config{
		Name:    "cci",
		Version: "1.0.0",
		Catalog: cat,
	})
	conn, reader := dialTestClient(t, sockPath)

	for _, tc := range []struct {
		id   string
		huge bool
	}{
		{"tc-panic", false},
		{"tc-huge-panic", true},
	} {
		sendJSON(t, conn, map[string]any{
			"v":         1,
			"type":      "tools.call",
			"id":        tc.id,
			"name":      "boom",
			"arguments": map[string]any{"huge": tc.huge},
			"context":   map[string]any{"harness": "pi", "session_id": "s-panic", "cwd": "/repo"},
		})
		res := readFrameMap(t, reader, conn)
		assertValidProtocolFrame(t, res)
		if res["type"] != "error" || res["id"] != tc.id || res["code"] != "internal_error" {
			t.Fatalf("%s panic reply = %v, want internal_error error frame", tc.id, res)
		}
	}

	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-after-panic",
		"name":      "ok",
		"arguments": map[string]any{},
		"context":   map[string]any{"harness": "pi", "session_id": "s-panic", "cwd": "/repo"},
	})
	okRes := readFrameMap(t, reader, conn)
	assertValidProtocolFrame(t, okRes)
	if okRes["type"] != "tools.result" || okRes["id"] != "tc-after-panic" || okRes["is_error"] != false {
		t.Fatalf("call after panic = %v, want success", okRes)
	}
}

func TestCancelCallsStopsDrainBeforeTimeout(t *testing.T) {
	started := make(chan struct{})
	cancelled := make(chan struct{})
	cat := &stubCatalog{
		ns: toolserver.ToolNamespace{Name: "cci"},
		tools: []toolserver.ToolDescriptor{
			{Name: "hang", Description: "blocks", InputSchema: map[string]any{"type": "object"}},
		},
		handler: func(ctx context.Context, _ string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
			close(started)
			<-ctx.Done()
			close(cancelled)
			return toolserver.CallOutcome{IsError: true, Error: &toolserver.ToolError{Code: "cancelled", Message: "cancelled"}}
		},
	}

	sockPath, srv, cancel, done := startTestServer(t, toolserver.Config{
		Name:         "cci",
		Version:      "1.0.0",
		Catalog:      cat,
		DrainTimeout: 10 * time.Second,
	})
	conn, _ := dialTestClient(t, sockPath)
	sendJSON(t, conn, map[string]any{
		"v":         1,
		"type":      "tools.call",
		"id":        "tc-hang",
		"name":      "hang",
		"arguments": map[string]any{},
		"context":   map[string]any{"harness": "pi", "session_id": "s-drain", "cwd": "/repo"},
	})
	<-started

	start := time.Now()
	cancel()
	time.Sleep(30 * time.Millisecond)
	srv.CancelCalls()

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("CancelCalls did not cancel in-flight call")
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve did not exit promptly after CancelCalls")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("drain took %s, want well under DrainTimeout", elapsed)
	}
}

func TestFatalProtocolErrorsCancelAndCloseBeforeJoiningCalls(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wantCode string
		sendBad  func(t *testing.T, conn net.Conn)
	}{
		{
			name:     "unsupported_version",
			wantCode: "unsupported_version",
			sendBad: func(t *testing.T, conn net.Conn) {
				sendJSON(t, conn, map[string]any{"v": 2, "type": "health.ping", "id": "bad-v"})
			},
		},
		{
			name:     "oversized_frame",
			wantCode: "frame_too_large",
			sendBad: func(t *testing.T, conn net.Conn) {
				if err := conn.SetWriteDeadline(time.Now().Add(5 * time.Second)); err != nil {
					t.Fatal(err)
				}
				chunk := strings.Repeat("a", 64*1024)
				for range 3 {
					if _, err := io.WriteString(conn, chunk); err != nil {
						return
					}
				}
				_, _ = io.WriteString(conn, "\n")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			cancelled := make(chan struct{})
			cat := &stubCatalog{
				ns: toolserver.ToolNamespace{Name: "cci"},
				tools: []toolserver.ToolDescriptor{
					{Name: "wait", Description: "blocks", InputSchema: map[string]any{"type": "object"}},
				},
				handler: func(ctx context.Context, _ string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
					close(started)
					<-ctx.Done()
					close(cancelled)
					return toolserver.CallOutcome{IsError: true, Error: &toolserver.ToolError{Code: "cancelled", Message: "cancelled"}}
				},
			}

			sockPath, _, _, _ := startTestServer(t, toolserver.Config{
				Name:          "cci",
				Version:       "1.0.0",
				Catalog:       cat,
				MaxFrameBytes: 128 * 1024,
			})
			conn, reader := dialTestClient(t, sockPath)
			sendJSON(t, conn, map[string]any{
				"v":         1,
				"type":      "tools.call",
				"id":        "tc-inflight",
				"name":      "wait",
				"arguments": map[string]any{},
				"context":   map[string]any{"harness": "pi", "session_id": "s-fatal", "cwd": "/repo"},
			})
			<-started

			tc.sendBad(t, conn)

			res := readFrameMap(t, reader, conn)
			assertValidProtocolFrame(t, res)
			if res["type"] != "error" || res["code"] != tc.wantCode {
				t.Fatalf("fatal error frame = %v, want code=%s", res, tc.wantCode)
			}

			select {
			case <-cancelled:
			case <-time.After(time.Second):
				t.Fatal("in-flight call was not cancelled on fatal protocol error")
			}

			if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
				t.Fatalf("read after fatal protocol error = %v, want io.EOF", err)
			}
		})
	}
}

func TestListenerClosePreservesReplacedSocketInode(t *testing.T) {
	dir, err := os.MkdirTemp("", "ts-inode-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	sockPath := filepath.Join(dir, "cci.sock")
	ln1, err := toolserver.ListenAt(sockPath, "cci", "1.0.0")
	if err != nil {
		t.Fatalf("ListenAt ln1: %v", err)
	}
	if err := os.Remove(sockPath); err != nil {
		t.Fatalf("remove ln1 path: %v", err)
	}

	ln2, err := toolserver.ListenAt(sockPath, "cci", "2.0.0")
	if err != nil {
		t.Fatalf("ListenAt ln2: %v", err)
	}
	wantStat, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatalf("lstat ln2: %v", err)
	}

	if err := ln1.Close(); err != nil {
		t.Fatalf("ln1.Close: %v", err)
	}

	afterStat, err := os.Lstat(sockPath)
	if err != nil {
		t.Fatalf("ln1.Close unlinked replacement socket: %v", err)
	}
	if !os.SameFile(wantStat, afterStat) {
		t.Fatal("socket inode changed after ln1.Close")
	}

	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln2.Accept()
		if err == nil {
			accepted <- c
		}
	}()
	client, err := net.DialTimeout("unix", sockPath, time.Second)
	if err != nil {
		t.Fatalf("dial replacement socket after ln1.Close: %v", err)
	}
	_ = client.Close()
	select {
	case c := <-accepted:
		_ = c.Close()
	case <-time.After(time.Second):
		t.Fatal("replacement listener did not accept connection")
	}

	if err := ln2.Close(); err != nil {
		t.Fatalf("ln2.Close: %v", err)
	}
	if _, err := os.Lstat(sockPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ln2.Close did not remove its own socket: %v", err)
	}
}

type failingListener struct {
	err    error
	closed atomic.Bool
}

func (l *failingListener) Accept() (net.Conn, error) {
	if l.closed.Load() {
		return nil, net.ErrClosed
	}
	return nil, l.err
}

func (l *failingListener) Close() error {
	l.closed.Store(true)
	return nil
}

func (l *failingListener) Addr() net.Addr {
	return &net.UnixAddr{Name: "failing.sock", Net: "unix"}
}

func TestAcceptErrorCancelsBinaryWatcherAndSurfacesError(t *testing.T) {
	srv := toolserver.New(toolserver.Config{
		Name:            "cci",
		Version:         "1.0.0",
		Catalog:         &stubCatalog{ns: toolserver.ToolNamespace{Name: "cci"}},
		BinaryChanged:   func() bool { return false },
		UpgradeInterval: time.Hour,
	})

	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(context.Background(), &failingListener{err: syscall.EMFILE})
	}()

	select {
	case err := <-done:
		if !errors.Is(err, syscall.EMFILE) {
			t.Fatalf("Serve error = %v, want syscall.EMFILE", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Serve deadlocked waiting on binary watcher after Accept error")
	}
}

type failOnResultConn struct {
	net.Conn
	failWrites atomic.Bool
	closed     chan struct{}
	closeOnce  sync.Once
}

func (c *failOnResultConn) Write(p []byte) (int, error) {
	if c.failWrites.Load() && strings.Contains(string(p), `"type":"tools.result"`) {
		return 0, io.ErrClosedPipe
	}
	return c.Conn.Write(p)
}

func (c *failOnResultConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

type singleConnListener struct {
	conn   net.Conn
	served atomic.Bool
	closed chan struct{}
	once   sync.Once
}

func (l *singleConnListener) Accept() (net.Conn, error) {
	if l.served.CompareAndSwap(false, true) {
		return l.conn, nil
	}
	<-l.closed
	return nil, net.ErrClosed
}

func (l *singleConnListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *singleConnListener) Addr() net.Addr {
	return &net.UnixAddr{Name: "pipe.sock", Net: "unix"}
}

func TestResultEncodingAndTransportFailures(t *testing.T) {
	t.Run("oversized_and_unencodable", func(t *testing.T) {
		hugeText := strings.Repeat("x", toolserver.DefaultToolFrameBytes+1)
		handled := make(chan string, 1)
		cat := &stubCatalog{
			ns: toolserver.ToolNamespace{Name: "cci"},
			tools: []toolserver.ToolDescriptor{
				{Name: "huge", Description: "oversized", InputSchema: map[string]any{"type": "object"}},
				{Name: "huge-image", Description: "oversized image", InputSchema: map[string]any{"type": "object"}},
				{Name: "nan", Description: "unencodable", InputSchema: map[string]any{"type": "object"}},
				{Name: "ok", Description: "small", InputSchema: map[string]any{"type": "object"}},
			},
			handler: func(_ context.Context, name string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
				defer func() { handled <- name }()
				switch name {
				case "huge":
					return toolserver.CallOutcome{
						IsError: false,
						Content: []toolserver.ContentBlock{{Type: "text", Text: hugeText}},
					}
				case "huge-image":
					return toolserver.CallOutcome{
						IsError: false,
						Content: []toolserver.ContentBlock{{Type: "image", Data: hugeText, MIMEType: "image/png"}},
					}
				case "nan":
					return toolserver.CallOutcome{
						IsError:           false,
						Content:           []toolserver.ContentBlock{{Type: "text", Text: "bad"}},
						StructuredContent: map[string]any{"v": math.NaN()},
					}
				default:
					return toolserver.CallOutcome{
						IsError: false,
						Content: []toolserver.ContentBlock{
							{Type: "text", Text: "ok"},
							{Type: "image", Data: "YWJj", MIMEType: "image/png"},
						},
					}
				}
			},
		}

		sockPath, _, _, _ := startTestServer(t, toolserver.Config{
			Name:    "cci",
			Version: "1.0.0",
			Catalog: cat,
		})
		conn, reader := dialTestClient(t, sockPath)

		callAndWait := func(id, name string) map[string]any {
			t.Helper()
			sendJSON(t, conn, map[string]any{
				"v":         1,
				"type":      "tools.call",
				"id":        id,
				"name":      name,
				"arguments": map[string]any{},
				"context":   map[string]any{"harness": "pi", "session_id": "s-enc", "cwd": "/repo"},
			})
			if got := <-handled; got != name {
				t.Fatalf("handled tool = %q, want %q", got, name)
			}
			res := readFrameMap(t, reader, conn)
			assertValidProtocolFrame(t, res)
			return res
		}

		hugeRes := callAndWait("tc-huge", "huge")
		if hugeRes["type"] != "error" || hugeRes["id"] != "tc-huge" || hugeRes["code"] != "frame_too_large" {
			t.Fatalf("oversized result reply = %v, want frame_too_large error", hugeRes)
		}

		hugeImgRes := callAndWait("tc-huge-image", "huge-image")
		if hugeImgRes["type"] != "error" || hugeImgRes["id"] != "tc-huge-image" || hugeImgRes["code"] != "frame_too_large" {
			t.Fatalf("oversized image result reply = %v, want frame_too_large error", hugeImgRes)
		}

		nanRes := callAndWait("tc-nan", "nan")
		if nanRes["type"] != "error" || nanRes["id"] != "tc-nan" || nanRes["code"] != "internal_error" {
			t.Fatalf("unencodable result reply = %v, want internal_error error", nanRes)
		}

		okRes := callAndWait("tc-ok", "ok")
		if okRes["type"] != "tools.result" || okRes["id"] != "tc-ok" || okRes["is_error"] != false {
			t.Fatalf("follow-up call after encoding errors = %v, want success", okRes)
		}
	})

	t.Run("custom_max_frame_bytes", func(t *testing.T) {
		const maxBytes = 4096
		hugeProgress := strings.Repeat("p", toolserver.DefaultProgressFrameBytes+1)
		boundaryText := strings.Repeat("x", maxBytes-40)
		bigStructured := strings.Repeat("s", maxBytes)
		handled := make(chan string, 1)
		cat := &stubCatalog{
			ns: toolserver.ToolNamespace{Name: "cci"},
			tools: []toolserver.ToolDescriptor{
				{Name: "boundary", Description: "exceeds after marshal", InputSchema: map[string]any{"type": "object"}},
				{Name: "structured", Description: "oversized structured", InputSchema: map[string]any{"type": "object"}},
				{Name: "oversized-progress", Description: "drops oversized progress", InputSchema: map[string]any{"type": "object"}},
				{Name: "ok", Description: "small", InputSchema: map[string]any{"type": "object"}},
			},
			handler: func(_ context.Context, name string, _ json.RawMessage, _ toolserver.ToolCallContext, progress func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
				defer func() { handled <- name }()
				switch name {
				case "boundary":
					return toolserver.CallOutcome{
						IsError: false,
						Content: []toolserver.ContentBlock{{Type: "text", Text: boundaryText}},
					}
				case "structured":
					return toolserver.CallOutcome{
						IsError:           false,
						Content:           []toolserver.ContentBlock{{Type: "text", Text: "ok"}},
						StructuredContent: map[string]any{"big": bigStructured},
					}
				case "oversized-progress":
					progress(toolserver.ProgressUpdate{
						Message: "dropped",
						Content: []toolserver.ContentBlock{{Type: "text", Text: hugeProgress}},
					})
					return toolserver.CallOutcome{
						IsError: false,
						Content: []toolserver.ContentBlock{{Type: "text", Text: "after-progress"}},
					}
				default:
					return toolserver.CallOutcome{
						IsError: false,
						Content: []toolserver.ContentBlock{{Type: "text", Text: "ok"}},
					}
				}
			},
		}

		sockPath, _, _, _ := startTestServer(t, toolserver.Config{
			Name:          "cci",
			Version:       "1.0.0",
			Catalog:       cat,
			MaxFrameBytes: maxBytes,
		})
		conn, reader := dialTestClient(t, sockPath)

		sendJSON(t, conn, map[string]any{
			"v":      1,
			"type":   "hello",
			"id":     "h-max",
			"min_v":  1,
			"max_v":  1,
			"client": map[string]any{"name": "pi", "version": "0.1.0", "pid": os.Getpid()},
		})
		helloRes := readFrameMap(t, reader, conn)
		assertValidProtocolFrame(t, helloRes)
		limits, _ := helloRes["limits"].(map[string]any)
		if limits["max_frame_bytes"] != float64(maxBytes) {
			t.Fatalf("hello.ok max_frame_bytes = %v, want %d", limits["max_frame_bytes"], maxBytes)
		}

		callAndWait := func(id, name string) map[string]any {
			t.Helper()
			sendJSON(t, conn, map[string]any{
				"v":         1,
				"type":      "tools.call",
				"id":        id,
				"name":      name,
				"arguments": map[string]any{},
				"context":   map[string]any{"harness": "pi", "session_id": "s-max", "cwd": "/repo"},
			})
			if got := <-handled; got != name {
				t.Fatalf("handled tool = %q, want %q", got, name)
			}
			res := readFrameMap(t, reader, conn)
			assertValidProtocolFrame(t, res)
			return res
		}

		boundaryRes := callAndWait("tc-boundary", "boundary")
		if boundaryRes["type"] != "error" || boundaryRes["id"] != "tc-boundary" || boundaryRes["code"] != "frame_too_large" {
			t.Fatalf("boundary result reply = %v, want frame_too_large error", boundaryRes)
		}

		structuredRes := callAndWait("tc-structured", "structured")
		if structuredRes["type"] != "error" || structuredRes["id"] != "tc-structured" || structuredRes["code"] != "frame_too_large" {
			t.Fatalf("oversized structured reply = %v, want frame_too_large error", structuredRes)
		}

		progressRes := callAndWait("tc-progress", "oversized-progress")
		if progressRes["type"] != "tools.result" || progressRes["id"] != "tc-progress" || progressRes["is_error"] != false {
			t.Fatalf("oversized progress result reply = %v, want tools.result", progressRes)
		}

		okRes := callAndWait("tc-ok", "ok")
		if okRes["type"] != "tools.result" || okRes["id"] != "tc-ok" || okRes["is_error"] != false {
			t.Fatalf("follow-up call = %v, want success", okRes)
		}
	})

	t.Run("transport_failure_cancels_and_closes_connection", func(t *testing.T) {
		siblingStarted := make(chan struct{})
		siblingCancelled := make(chan struct{})
		cat := &stubCatalog{
			ns: toolserver.ToolNamespace{Name: "cci"},
			tools: []toolserver.ToolDescriptor{
				{Name: "wait", Description: "blocks", InputSchema: map[string]any{"type": "object"}},
				{Name: "fast", Description: "returns immediately", InputSchema: map[string]any{"type": "object"}},
			},
			handler: func(ctx context.Context, name string, _ json.RawMessage, _ toolserver.ToolCallContext, _ func(toolserver.ProgressUpdate)) toolserver.CallOutcome {
				if name == "wait" {
					close(siblingStarted)
					<-ctx.Done()
					close(siblingCancelled)
					return toolserver.CallOutcome{IsError: true, Error: &toolserver.ToolError{Code: "cancelled", Message: "cancelled"}}
				}
				return toolserver.CallOutcome{
					IsError: false,
					Content: []toolserver.ContentBlock{{Type: "text", Text: "done"}},
				}
			},
		}

		serverSide, clientSide := net.Pipe()
		t.Cleanup(func() {
			_ = serverSide.Close()
			_ = clientSide.Close()
		})
		wrapped := &failOnResultConn{Conn: serverSide, closed: make(chan struct{})}
		wrapped.failWrites.Store(true)
		ln := &singleConnListener{conn: wrapped, closed: make(chan struct{})}

		srv := toolserver.New(toolserver.Config{
			Name:    "cci",
			Version: "1.0.0",
			Catalog: cat,
		})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- srv.Serve(ctx, ln) }()
		t.Cleanup(func() {
			cancel()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		})

		sendJSON(t, clientSide, map[string]any{
			"v":            1,
			"type":         "hello",
			"id":           "h-tx",
			"min_v":        1,
			"max_v":        1,
			"client":       map[string]any{"name": "pi", "version": "0.1.0", "pid": os.Getpid()},
			"capabilities": []string{"tools.call"},
		})
		reader := bufio.NewReader(clientSide)
		helloOK := readFrameMap(t, reader, clientSide)
		if helloOK["type"] != "hello.ok" {
			t.Fatalf("hello reply = %v, want hello.ok", helloOK)
		}

		sendJSON(t, clientSide, map[string]any{
			"v":         1,
			"type":      "tools.call",
			"id":        "tc-sibling",
			"name":      "wait",
			"arguments": map[string]any{},
			"context":   map[string]any{"harness": "pi", "session_id": "s-tx", "cwd": "/repo"},
		})
		<-siblingStarted

		sendJSON(t, clientSide, map[string]any{
			"v":         1,
			"type":      "tools.call",
			"id":        "tc-fail-write",
			"name":      "fast",
			"arguments": map[string]any{},
			"context":   map[string]any{"harness": "pi", "session_id": "s-tx", "cwd": "/repo"},
		})

		select {
		case <-wrapped.closed:
		case <-time.After(time.Second):
			t.Fatal("connection was not closed after transport write failure")
		}
		select {
		case <-siblingCancelled:
		case <-time.After(time.Second):
			t.Fatal("sibling in-flight call was not cancelled after transport write failure")
		}
	})
}
