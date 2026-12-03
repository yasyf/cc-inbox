package cursorcloud_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/yasyf/cc-inbox/cursorcloud"
	"github.com/yasyf/cc-inbox/service"
)

func TestClientSteerPostsExpectedRequest(t *testing.T) {
	var (
		gotMethod string
		gotPath   string
		gotAuth   string
		gotReq    cursorcloud.RunRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"runId":"run-123","status":"running","agentId":"bc-abc"}`))
	}))
	defer srv.Close()

	client := cursorcloud.Client{
		BaseURL: srv.URL,
		APIKey:  "key-secret",
		HTTP:    srv.Client(),
	}
	resp, err := client.Steer(t.Context(), "bc-abc", "CI check failed on PR #42")
	if err != nil {
		t.Fatalf("Steer: %v", err)
	}
	if gotMethod != http.MethodPost {
		t.Fatalf("method = %q, want POST", gotMethod)
	}
	if gotPath != "/v1/agents/bc-abc/runs" {
		t.Fatalf("path = %q, want /v1/agents/bc-abc/runs", gotPath)
	}
	if gotAuth != "Bearer key-secret" {
		t.Fatalf("Authorization = %q, want Bearer key-secret", gotAuth)
	}
	if gotReq.Delivery != cursorcloud.DeliverySteer {
		t.Fatalf("delivery = %q, want %q", gotReq.Delivery, cursorcloud.DeliverySteer)
	}
	if gotReq.Prompt.Text != "CI check failed on PR #42" {
		t.Fatalf("prompt.text = %q", gotReq.Prompt.Text)
	}
	if resp.RunID != "run-123" || resp.AgentID != "bc-abc" {
		t.Fatalf("resp = %+v", resp)
	}
}

func TestClientSteerRecordsAndValidation(t *testing.T) {
	var gotBody cursorcloud.RunRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	client := cursorcloud.Client{
		BaseURL: srv.URL,
		APIKey:  "tok",
		HTTP:    srv.Client(),
	}
	rec := service.Record{
		Drive:   "github",
		Kind:    "github",
		Topic:   "ci",
		To:      []string{"root"},
		PRs:     []string{"yasyf/cc-inbox#77"},
		Outcome: "failure",
		Commit:  "0123456789abcdef1234",
		URL:     "https://github.com/yasyf/cc-inbox/pull/77",
		Text:    "test job failed",
	}
	if _, err := client.SteerRecord(t.Context(), "bc-77", rec); err != nil {
		t.Fatalf("SteerRecord: %v", err)
	}
	for _, want := range []string{"[cci github github t:ci]", "to:root", "pr:yasyf/cc-inbox#77", "outcome:failure", "commit:0123456789ab", "test job failed"} {
		if !strings.Contains(gotBody.Prompt.Text, want) {
			t.Fatalf("formatted steer text %q missing %q", gotBody.Prompt.Text, want)
		}
	}

	if _, err := client.SteerRecords(t.Context(), "bc-77"); err != nil {
		t.Fatalf("empty SteerRecords should be no-op, got: %v", err)
	}

	tests := []struct {
		name     string
		client   cursorcloud.Client
		agentID  string
		text     string
		delivery string
		wantErr  error
	}{
		{"missing agent", client, "", "hi", "", cursorcloud.ErrMissingAgentID},
		{"missing text", client, "bc-1", "   ", "", cursorcloud.ErrMissingText},
		{"missing key", cursorcloud.Client{BaseURL: srv.URL}, "bc-1", "hi", "", cursorcloud.ErrMissingAPIKey},
		{"bad delivery", client, "bc-1", "hi", "bogus", cursorcloud.ErrInvalidDelivery},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.client.Deliver(t.Context(), tc.agentID, tc.text, tc.delivery)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Deliver err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestClientAPIError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "agent not found", http.StatusNotFound)
	}))
	defer srv.Close()

	client := cursorcloud.Client{BaseURL: srv.URL, APIKey: "tok", HTTP: srv.Client()}
	_, err := client.Steer(t.Context(), "bc-missing", "hello")
	var apiErr *cursorcloud.APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.StatusCode != http.StatusNotFound || !strings.Contains(apiErr.Body, "agent not found") {
		t.Fatalf("unexpected APIError: %+v", apiErr)
	}
}

func TestAgentIDFromUnixSocket(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "api.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer func() { _ = ln.Close() }()

	mux := http.NewServeMux()
	mux.HandleFunc(cursorcloud.AgentIDMetadataPath, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("bc-test-agent-id\n"))
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Shutdown(context.Background()) }()

	id, err := cursorcloud.AgentID(t.Context(), sock)
	if err != nil {
		t.Fatalf("AgentID: %v", err)
	}
	if id != "bc-test-agent-id" {
		t.Fatalf("AgentID = %q, want bc-test-agent-id", id)
	}
}
