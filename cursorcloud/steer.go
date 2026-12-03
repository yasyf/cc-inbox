// Package cursorcloud steers Cursor Cloud Agents via POST /v1/agents/{bcId}/runs
// and resolves a Cloud Agent's own ID from CURSOR_AGENT_SOCKET.
package cursorcloud

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/yasyf/cc-inbox/service"
)

const (
	// DefaultBaseURL is the Cursor Cloud Agents API base URL.
	DefaultBaseURL = "https://api.cursor.com"
	// DeliverySteer injects a prompt into an active Cloud Agent turn immediately.
	DeliverySteer = "steer"
	// DeliveryQueued appends a follow-up prompt behind any active Cloud Agent turn.
	DeliveryQueued = "queued"
	// AgentSocketEnv names the Unix socket serving Cloud Agent instance metadata.
	AgentSocketEnv = "CURSOR_AGENT_SOCKET"
	// AgentIDMetadataPath is the metadata path that returns the running Cloud Agent's bcId.
	AgentIDMetadataPath = "/v1/meta-data/agent/id"

	maxResponseBytes = 64 << 10
	defaultTimeout   = 30 * time.Second
)

var (
	// ErrMissingAgentID indicates an empty Cloud Agent ID.
	ErrMissingAgentID = errors.New("cursor cloud agent id is required")
	// ErrMissingAPIKey indicates an empty Cursor API key or bearer token.
	ErrMissingAPIKey = errors.New("cursor api key is required")
	// ErrMissingText indicates an empty prompt text.
	ErrMissingText = errors.New("steer prompt text is required")
	// ErrInvalidDelivery indicates an unsupported delivery mode.
	ErrInvalidDelivery = errors.New("delivery must be \"steer\" or \"queued\"")
)

// APIError is returned when the Cursor Cloud Agents API answers with a non-2xx status.
type APIError struct {
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("cursor cloud api answered %d", e.StatusCode)
	}
	return fmt.Sprintf("cursor cloud api answered %d: %s", e.StatusCode, e.Body)
}

// Prompt is the prompt object inside a Cloud Agents run request.
type Prompt struct {
	Text string `json:"text"`
}

// RunRequest is the JSON payload sent to POST /v1/agents/{bcId}/runs.
type RunRequest struct {
	Prompt   Prompt `json:"prompt"`
	Delivery string `json:"delivery"`
}

// RunResponse carries the fields returned by POST /v1/agents/{bcId}/runs.
type RunResponse struct {
	ID      string `json:"id,omitempty"`
	RunID   string `json:"runId,omitempty"`
	Status  string `json:"status,omitempty"`
	AgentID string `json:"agentId,omitempty"`
}

// Client delivers prompts and cci service records to Cursor Cloud Agents via
// POST /v1/agents/{bcId}/runs.
type Client struct {
	BaseURL  string
	APIKey   string
	Delivery string
	HTTP     *http.Client
}

// Steer sends text to agentID using delivery "steer".
func (c Client) Steer(ctx context.Context, agentID, text string) (RunResponse, error) {
	return c.Deliver(ctx, agentID, text, DeliverySteer)
}

// Deliver sends text to agentID with the given delivery mode ("steer" or "queued").
// An empty delivery uses c.Delivery, defaulting to DeliverySteer.
func (c Client) Deliver(ctx context.Context, agentID, text, delivery string) (RunResponse, error) {
	agentID = strings.TrimSpace(agentID)
	if agentID == "" {
		return RunResponse{}, ErrMissingAgentID
	}
	text = strings.TrimSpace(text)
	if text == "" {
		return RunResponse{}, ErrMissingText
	}
	apiKey := strings.TrimSpace(c.APIKey)
	if apiKey == "" {
		return RunResponse{}, ErrMissingAPIKey
	}
	mode := cmp.Or(strings.TrimSpace(delivery), strings.TrimSpace(c.Delivery), DeliverySteer)
	if mode != DeliverySteer && mode != DeliveryQueued {
		return RunResponse{}, fmt.Errorf("%w: %q", ErrInvalidDelivery, mode)
	}
	base := strings.TrimSuffix(cmp.Or(strings.TrimSpace(c.BaseURL), DefaultBaseURL), "/")
	endpoint := base + "/v1/agents/" + url.PathEscape(agentID) + "/runs"

	body, err := json.Marshal(RunRequest{
		Prompt:   Prompt{Text: text},
		Delivery: mode,
	})
	if err != nil {
		return RunResponse{}, fmt.Errorf("encode run request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return RunResponse{}, fmt.Errorf("build run request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	httpClient := c.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultTimeout}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return RunResponse{}, fmt.Errorf("post cursor cloud run: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return RunResponse{}, fmt.Errorf("read cursor cloud response: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		return RunResponse{}, &APIError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(raw))}
	}
	var out RunResponse
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return RunResponse{}, fmt.Errorf("decode cursor cloud response: %w", err)
		}
	}
	return out, nil
}

// SteerRecord formats rec and steers agentID with it.
func (c Client) SteerRecord(ctx context.Context, agentID string, rec service.Record) (RunResponse, error) {
	return c.Deliver(ctx, agentID, FormatRecord(rec), cmp.Or(c.Delivery, DeliverySteer))
}

// SteerRecords formats records into one steer prompt and delivers it to agentID.
// Calling SteerRecords with no records is a no-op.
func (c Client) SteerRecords(ctx context.Context, agentID string, records ...service.Record) (RunResponse, error) {
	if len(records) == 0 {
		return RunResponse{}, nil
	}
	return c.Deliver(ctx, agentID, FormatRecords(records), cmp.Or(c.Delivery, DeliverySteer))
}

// FormatRecord renders one service.Record as a compact single-record steer line.
func FormatRecord(rec service.Record) string {
	var header []string
	if rec.Drive != "" {
		header = append(header, rec.Drive)
	}
	if rec.Kind != "" {
		header = append(header, rec.Kind)
	}
	if rec.Topic != "" {
		header = append(header, "t:"+rec.Topic)
	}
	prefix := "[cci]"
	if len(header) > 0 {
		prefix = "[cci " + strings.Join(header, " ") + "]"
	}
	var meta []string
	if len(rec.To) > 0 {
		meta = append(meta, "to:"+strings.Join(rec.To, ","))
	}
	if len(rec.PRs) > 0 {
		meta = append(meta, "pr:"+strings.Join(rec.PRs, ","))
	}
	if len(rec.Builds) > 0 {
		meta = append(meta, "build:"+strings.Join(rec.Builds, ","))
	}
	if rec.Outcome != "" {
		meta = append(meta, "outcome:"+rec.Outcome)
	}
	if rec.Commit != "" {
		commit := rec.Commit
		if len(commit) > 12 {
			commit = commit[:12]
		}
		meta = append(meta, "commit:"+commit)
	}
	if rec.URL != "" {
		meta = append(meta, rec.URL)
	}
	parts := []string{prefix}
	if len(meta) > 0 {
		parts = append(parts, "("+strings.Join(meta, " ")+")")
	}
	if text := strings.TrimSpace(rec.Text); text != "" {
		parts = append(parts, text)
	}
	return strings.Join(parts, " ")
}

// FormatRecords renders a batch of service records as newline-separated steer lines.
func FormatRecords(records []service.Record) string {
	lines := make([]string, 0, len(records))
	for _, rec := range records {
		if line := FormatRecord(rec); line != "" {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n")
}

// AgentID queries the Cursor Cloud Agent Unix metadata socket for the running
// agent's bcId (GET /v1/meta-data/agent/id).
func AgentID(ctx context.Context, socketPath string) (string, error) {
	socketPath = strings.TrimSpace(socketPath)
	if socketPath == "" {
		return "", errors.New("cursor agent socket path is empty")
	}
	dialer := &net.Dialer{}
	transport := &http.Transport{
		DialContext: func(dialCtx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(dialCtx, "unix", socketPath)
		},
	}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://localhost"+AgentIDMetadataPath, nil)
	if err != nil {
		return "", fmt.Errorf("build metadata request: %w", err)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("query cursor agent socket: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return "", fmt.Errorf("read cursor agent id: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		return "", &APIError{StatusCode: resp.StatusCode, Body: strings.TrimSpace(string(raw))}
	}
	id := strings.TrimSpace(string(raw))
	if id == "" {
		return "", errors.New("cursor agent metadata returned empty agent id")
	}
	return id, nil
}
