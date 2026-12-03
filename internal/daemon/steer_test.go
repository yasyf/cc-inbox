package daemon_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
)

func TestDaemonAutoSteersRelayedRecordsAndSkipsHistory(t *testing.T) {
	home := t.TempDir()
	ctx := context.Background()
	agentID := "bc-44444444-4444-4444-8444-444444444444"

	// Seed a historical record before the daemon starts — it must NOT be steered.
	st, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm1/" + agentID},
		Text:  "historical before daemon boot",
	}, 0); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	_ = st.Close()

	var (
		mu       sync.Mutex
		received []string
		gotCh    = make(chan struct{}, 4)
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Prompt struct {
				Text string `json:"text"`
			} `json:"prompt"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		received = append(received, r.URL.Path+"|"+req.Prompt.Text)
		mu.Unlock()
		select {
		case gotCh <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"id": agentID})
	}))
	t.Cleanup(srv.Close)

	t.Setenv("CURSOR_API_KEY", "daemon-test-key")
	t.Setenv("CURSOR_API_BASE_URL", srv.URL)

	serve(t, home)

	// Wait for the daemon's steer watcher to initialize its watermark at seq #1
	// before simulating a remote record arriving in SQLite (as relay pull does).
	statePath := filepath.Join(home, "cursor-steer", "state.json")
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(statePath); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s to initialize", statePath)
		}
		time.Sleep(20 * time.Millisecond)
	}

	writer, err := store.Open(ctx, home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Close() }()
	if _, err := writer.Apply(ctx, []store.Row{{
		Origin:    "remote-vm",
		OriginSeq: 9,
		Drive:     "tooling",
		Lane:      "coord",
		Kind:      kinds.Ask,
		To:        []string{"peer:vm1/" + agentID},
		Text:      "relayed task for cloud agent",
		At:        time.Now().UTC(),
	}}, nil); err != nil {
		t.Fatal(err)
	}

	select {
	case <-gotCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for daemon auto-steer")
	}

	// Ensure no duplicate or historical steer arrives.
	time.Sleep(150 * time.Millisecond)

	mu.Lock()
	got := append([]string(nil), received...)
	mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("daemon sent %d steers, want 1: %+v", len(got), got)
	}
	if !strings.Contains(got[0], "/v1/agents/"+agentID+"/runs") || !strings.Contains(got[0], "relayed task for cloud agent") {
		t.Fatalf("unexpected daemon steer payload: %q", got[0])
	}
}
