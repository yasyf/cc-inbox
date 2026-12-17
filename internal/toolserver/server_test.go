package toolserver_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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
		<-done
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
