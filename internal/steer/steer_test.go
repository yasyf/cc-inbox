package steer_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/cursorcloud"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/steer"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

const (
	bcAgentA = "bc-11111111-1111-4111-8111-111111111111"
	bcAgentB = "bc-22222222-2222-4222-8222-222222222222"
	bcAgentC = "bc-33333333-3333-4333-8333-333333333333"
)

type steerCall struct {
	AgentID  string
	Text     string
	Delivery string
	Auth     string
}

type fakeCursorServer struct {
	srv     *httptest.Server
	mu      sync.Mutex
	calls   []steerCall
	handler func(agentID string, callNum int) int
}

func newFakeCursorServer(t *testing.T, handler func(agentID string, callNum int) int) *fakeCursorServer {
	t.Helper()
	f := &fakeCursorServer{handler: handler}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		path := strings.TrimPrefix(r.URL.Path, "/v1/agents/")
		agentID, ok := strings.CutSuffix(path, "/runs")
		if !ok || agentID == "" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req struct {
			Prompt struct {
				Text string `json:"text"`
			} `json:"prompt"`
			Delivery string `json:"delivery"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.calls = append(f.calls, steerCall{
			AgentID:  agentID,
			Text:     req.Prompt.Text,
			Delivery: req.Delivery,
			Auth:     r.Header.Get("Authorization"),
		})
		n := len(f.calls)
		fn := f.handler
		f.mu.Unlock()

		status := http.StatusOK
		if fn != nil {
			status = fn(agentID, n)
		}
		w.WriteHeader(status)
		if status >= 200 && status < 300 {
			_ = json.NewEncoder(w).Encode(map[string]string{"id": agentID})
		} else {
			_, _ = w.Write([]byte(`{"error":"mock failure"}`))
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeCursorServer) snapshot() []steerCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func TestConfigFromEnv(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		env      map[string]string
		enabled  bool
		baseURL  string
		delivery string
	}{
		{
			name:    "absent api key disables",
			env:     map[string]string{},
			enabled: false,
		},
		{
			name:    "api key enables",
			env:     map[string]string{steer.APIKeyEnv: "key_123"},
			enabled: true,
		},
		{
			name:    "explicitly disabled with 0",
			env:     map[string]string{steer.APIKeyEnv: "key_123", steer.AutoSteerEnv: "0"},
			enabled: false,
		},
		{
			name:    "explicitly disabled with false",
			env:     map[string]string{steer.APIKeyEnv: "key_123", steer.AutoSteerEnv: "FALSE"},
			enabled: false,
		},
		{
			name:    "explicitly disabled with off",
			env:     map[string]string{steer.APIKeyEnv: "key_123", steer.AutoSteerEnv: "off"},
			enabled: false,
		},
		{
			name:     "base url and delivery mode forwarded",
			env:      map[string]string{steer.APIKeyEnv: "key_123", steer.BaseURLEnv: "https://cursor.example", steer.DeliveryEnv: "queued"},
			enabled:  true,
			baseURL:  "https://cursor.example",
			delivery: "queued",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := steer.ConfigFromEnv(func(k string) string { return tc.env[k] })
			if cfg.Enabled() != tc.enabled {
				t.Fatalf("Enabled() = %v, want %v", cfg.Enabled(), tc.enabled)
			}
			if cfg.BaseURL != tc.baseURL {
				t.Fatalf("BaseURL = %q, want %q", cfg.BaseURL, tc.baseURL)
			}
			if cfg.Delivery != tc.delivery {
				t.Fatalf("Delivery = %q, want %q", cfg.Delivery, tc.delivery)
			}
		})
	}
}

func TestCloudAgentIDHelpers(t *testing.T) {
	t.Parallel()
	if !steer.IsCloudAgentID(bcAgentA) || !steer.IsFullCloudAgentID(bcAgentA) {
		t.Fatalf("expected canonical bc UUID to pass both checks")
	}
	if !steer.IsCloudAgentID("bc-short-1") || steer.IsFullCloudAgentID("bc-short-1") {
		t.Fatalf("expected short bc id to pass IsCloudAgentID only")
	}
	for _, bad := range []string{"", "bc-", "worker", "11111111-1111-4111-8111-111111111111", "bc-bad/id"} {
		if steer.IsCloudAgentID(bad) {
			t.Fatalf("IsCloudAgentID(%q) = true, want false", bad)
		}
	}
}

func TestResolveTargets(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, clk := testutil.Store(t)

	// Idle bc-* worker registered 2 hours ago (well past 15m stale cutoff) must still resolve.
	if _, err := st.Announce(ctx, store.Peer{
		Session:   bcAgentA,
		Role:      "implementer",
		AgentName: "builder",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindLane(ctx, store.PeerKey{Session: bcAgentA}, "tooling", "worker-2", clk.Now()); err != nil {
		t.Fatal(err)
	}
	// Advance clock by 2 hours so bcAgentA is idle well past 15m stale cutoff.
	clk.Advance(2 * time.Hour)

	// Root bc-* agent on another drive.
	if _, err := st.Announce(ctx, store.Peer{
		Session: bcAgentB,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.Bind(ctx, store.PeerKey{Session: bcAgentB}, "infra", true); err != nil {
		t.Fatal(err)
	}

	// Non-bc Claude Code peer on the same drive must never resolve to a steer target.
	if _, err := st.Announce(ctx, store.Peer{
		Session: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
		Role:    "reviewer",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindLane(ctx, store.PeerKey{Session: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"}, "tooling", "claude-worker", clk.Now()); err != nil {
		t.Fatal(err)
	}

	// Remote bc-* agent discovered via relayed BinderAttr (how cross-node relay identifies lane holders).
	bcRemote := "bc-99999999-9999-4999-8999-999999999999"
	if _, err := st.Apply(ctx, []store.Row{{
		Origin:    "remote-vm-09",
		OriginSeq: 1,
		Drive:     "tooling",
		Lane:      "remote-worker",
		Kind:      kinds.State,
		Text:      "remote worker online",
		At:        clk.Now(),
		Fields:    store.Fields{Attrs: map[string]string{store.BinderAttr: bcRemote}},
	}}, nil); err != nil {
		t.Fatal(err)
	}

	// Stood-down bc-* lane must be skipped.
	if _, err := st.Announce(ctx, store.Peer{Session: bcAgentC}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindLane(ctx, store.PeerKey{Session: bcAgentC}, "tooling", "retired", clk.Now()); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute)
	if _, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.StandDown,
		To:    []string{"retired"},
		Text:  "standing down retired",
	}, 0); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		rec  store.Record
		want []string
	}{
		{
			name: "peer node and full bc id",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"peer:unseen-node/" + bcAgentA}},
			want: []string{bcAgentA},
		},
		{
			name: "peer direct bc id",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"peer:" + bcAgentB}},
			want: []string{bcAgentB},
		},
		{
			name: "peer node bc id with subagent",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"peer:remote-vm-01/" + bcAgentA + "/sub-1"}},
			want: []string{bcAgentA},
		},
		{
			name: "peer prefix resolves registered bc session",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"peer:bc-11111111"}},
			want: []string{bcAgentA},
		},
		{
			name: "relayed RemoteBinder resolves remote bc worker by lane",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"remote-worker"}},
			want: []string{bcRemote},
		},
		{
			name: "direct canonical bc id",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{bcAgentA}},
			want: []string{bcAgentA},
		},
		{
			name: "direct bc id with drive suffix",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{bcAgentB + "@infra"}},
			want: []string{bcAgentB},
		},
		{
			name: "registered lane stem matches idle bc worker",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"worker"}},
			want: []string{bcAgentA},
		},
		{
			name: "registered exact lane matches idle bc worker",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"worker-2"}},
			want: []string{bcAgentA},
		},
		{
			name: "registered role@drive resolves cross-drive bc worker",
			rec:  store.Record{Drive: "other", Lane: "root", Kind: kinds.Ask, To: []string{"implementer@tooling"}},
			want: []string{bcAgentA},
		},
		{
			name: "registered agent name resolves bc worker",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"builder"}},
			want: []string{bcAgentA},
		},
		{
			name: "root@drive resolves remote bc root",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"root@infra"}},
			want: []string{bcAgentB},
		},
		{
			name: "claude code peer ignored",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"claude-worker", "reviewer"}},
			want: nil,
		},
		{
			name: "stood down bc lane skipped",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"retired"}},
			want: nil,
		},
		{
			name: "broadcasts all and owner skipped",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Note, To: []string{"all", "owner"}},
			want: nil,
		},
		{
			name: "digest skipped",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Digest, To: []string{bcAgentA}},
			want: nil,
		},
		{
			name: "duplicate targets deduplicated preserving order",
			rec:  store.Record{Drive: "tooling", Lane: "root", Kind: kinds.Ask, To: []string{"worker", "peer:remote-vm-01/" + bcAgentA, "root@infra", bcAgentB}},
			want: []string{bcAgentA, bcAgentB},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := steer.ResolveTargets(ctx, st, tc.rec, "mac-root-session")
			if err != nil {
				t.Fatalf("ResolveTargets: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("ResolveTargets = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestResolveTargetsSelfSendSuppression(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, clk := testutil.Store(t)

	// Remote bc-* agent bound to worker on vm-node-1 via relayed BinderAttr.
	if _, err := st.Apply(ctx, []store.Row{{
		Origin:    "vm-node-1",
		OriginSeq: 1,
		Drive:     "tooling",
		Lane:      "worker",
		Kind:      kinds.State,
		Text:      "worker online",
		At:        clk.Now(),
		Fields:    store.Fields{Attrs: map[string]string{store.BinderAttr: bcAgentA}},
	}}, nil); err != nil {
		t.Fatal(err)
	}

	// 1. Explicit selfSession matches target -> suppressed.
	got, err := steer.ResolveTargets(ctx, st, store.Record{
		Drive: "tooling",
		Lane:  "worker",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm-node-1/" + bcAgentA},
	}, bcAgentA)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected selfSession suppression, got %v", got)
	}

	// 2. BinderAttr matches target (daemon watcher has empty selfSession) -> suppressed.
	got, err = steer.ResolveTargets(ctx, st, store.Record{
		Drive:  "tooling",
		Lane:   "worker",
		Kind:   kinds.Ask,
		To:     []string{"worker"},
		Fields: store.Fields{Attrs: map[string]string{store.BinderAttr: bcAgentA}},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected binder attr self suppression, got %v", got)
	}

	// 3. Relayed record from same (Origin, Drive, Lane) without binder -> suppressed.
	got, err = steer.ResolveTargets(ctx, st, store.Record{
		Origin: "vm-node-1",
		Drive:  "tooling",
		Lane:   "worker",
		Kind:   kinds.Ask,
		To:     []string{"worker"},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 0 {
		t.Fatalf("expected same-origin same-lane self suppression, got %v", got)
	}

	// 4. Local Mac root (Origin == "") steering remote VM root (Origin == "vm-node-1") -> NOT suppressed.
	got, err = steer.ResolveTargets(ctx, st, store.Record{
		Origin: "",
		Drive:  "tooling",
		Lane:   "root",
		Kind:   kinds.Ask,
		To:     []string{"peer:vm-node-1/" + bcAgentA},
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{bcAgentA}) {
		t.Fatalf("expected cross-node root steer to be allowed, got %v", got)
	}
}

func TestFormatPrompt(t *testing.T) {
	t.Parallel()
	bodyPath := filepath.Join(t.TempDir(), "body.txt")
	longBody := "line 1\n" + strings.Repeat("x", 2400)
	if err := os.WriteFile(bodyPath, []byte(longBody), 0o600); err != nil {
		t.Fatal(err)
	}
	rec := store.Record{
		Seq:   42,
		Num:   "#42",
		ID:    "req-42",
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		Topic: "auto-steer",
		Text:  "Please check CI status.",
		Refs: store.Refs{
			Path:   bodyPath,
			PRs:    []store.PR{{Repo: "yasyf/cc-inbox", Number: 77}},
			Builds: []string{"run-99"},
			URL:    "https://example.com/run/99",
		},
		Fields: store.Fields{
			Outcome: "failed",
			Commit:  "abcdef1234567890",
		},
	}

	prompt := steer.FormatPrompt(rec)
	for _, want := range []string{
		"[cci #42 drive=tooling kind=ask from=root id=req-42 t:auto-steer]",
		"(pr:yasyf/cc-inbox#77 build:run-99 outcome:failed commit:abcdef123456 https://example.com/run/99)",
		"Please check CI status.",
		"run `cci show #42`",
		`Reply: cci post --drive tooling --kind answer --re #42 --resolves #42 --to root "<reply>"`,
	} {
		if !strings.Contains(prompt, want) {
			t.Errorf("FormatPrompt missing %q in:\n%s", want, prompt)
		}
	}

	noteRec := store.Record{
		Seq:   7,
		Num:   "#7@abcd1234",
		Drive: "tooling",
		Lane:  "worker",
		Kind:  kinds.Note,
		Text:  "FYI build green",
	}
	notePrompt := steer.FormatPrompt(noteRec)
	wantReply := `Reply: cci post --drive tooling --kind note --re #7@abcd1234 --to worker "<reply>"`
	if !strings.Contains(notePrompt, wantReply) {
		t.Errorf("non-opener FormatPrompt missing %q in:\n%s", wantReply, notePrompt)
	}
	if strings.Contains(notePrompt, "--resolves") {
		t.Errorf("non-opener FormatPrompt unexpectedly included --resolves:\n%s", notePrompt)
	}
}

func TestDeliverRecordsDedupConcurrencyAndErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, _ := testutil.Store(t)

	rec, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm1/" + bcAgentA},
		Text:  "wake up",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}

	// Missing API key -> graceful no-op, no ledger dir created.
	srv := newFakeCursorServer(t, nil)
	sum := steer.DeliverRecords(ctx, st, []store.Record{rec}, "mac-session", steer.Config{BaseURL: srv.srv.URL})
	if sum != (steer.DeliverySummary{}) || len(srv.snapshot()) != 0 {
		t.Fatalf("missing api key should no-op: sum=%+v calls=%d", sum, len(srv.snapshot()))
	}
	if _, err := os.Stat(filepath.Join(st.HomeDir(), "cursor-steer")); !os.IsNotExist(err) {
		t.Fatalf("expected no ledger dir on no-op, stat err=%v", err)
	}

	// Concurrent delivery of the same record -> steered at most once.
	cfg := steer.Config{
		APIKey:   "test-key",
		BaseURL:  srv.srv.URL,
		Delivery: cursorcloud.DeliveryQueued,
	}
	var wg sync.WaitGroup
	var steeredTotal atomic.Int64
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := steer.DeliverRecords(ctx, st, []store.Record{rec}, "mac-session", cfg)
			steeredTotal.Add(int64(s.Steered))
		}()
	}
	wg.Wait()
	if steeredTotal.Load() != 1 {
		t.Fatalf("concurrent DeliverRecords steered %d times, want 1", steeredTotal.Load())
	}
	calls := srv.snapshot()
	if len(calls) != 1 || calls[0].AgentID != bcAgentA || calls[0].Delivery != cursorcloud.DeliveryQueued {
		t.Fatalf("unexpected calls: %+v", calls)
	}

	// Permanent 404 error -> marked failed, never retried.
	permSrv := newFakeCursorServer(t, func(string, int) int { return http.StatusNotFound })
	rec404, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm1/" + bcAgentB},
		Text:  "gone agent",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	permCfg := steer.Config{APIKey: "test-key", BaseURL: permSrv.srv.URL, MaxAttempts: 3}
	s1 := steer.DeliverRecords(ctx, st, []store.Record{rec404}, "mac-session", permCfg)
	s2 := steer.DeliverRecords(ctx, st, []store.Record{rec404}, "mac-session", permCfg)
	if s1.Failed != 1 || s2.Skipped != 1 || len(permSrv.snapshot()) != 1 {
		t.Fatalf("404 should fail permanently once: s1=%+v s2=%+v calls=%d", s1, s2, len(permSrv.snapshot()))
	}

	// Transient 503 error -> retries up to recovery.
	var attempts atomic.Int32
	flakySrv := newFakeCursorServer(t, func(string, int) int {
		if attempts.Add(1) < 2 {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	rec503, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm1/" + bcAgentC},
		Text:  "flaky api",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	flakyCfg := steer.Config{APIKey: "test-key", BaseURL: flakySrv.srv.URL, MaxAttempts: 3}
	r1 := steer.DeliverRecords(ctx, st, []store.Record{rec503}, "mac-session", flakyCfg)
	r2 := steer.DeliverRecords(ctx, st, []store.Record{rec503}, "mac-session", flakyCfg)
	r3 := steer.DeliverRecords(ctx, st, []store.Record{rec503}, "mac-session", flakyCfg)
	if r1.Retryable != 1 || r2.Steered != 1 || r3.Skipped != 1 || len(flakySrv.snapshot()) != 2 {
		t.Fatalf("503 retry lifecycle mismatch: r1=%+v r2=%+v r3=%+v calls=%d", r1, r2, r3, len(flakySrv.snapshot()))
	}
}

func TestWatcherCatchUpBackfillAndRetries(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	st, clk := testutil.Store(t)

	// 1. Historical record present before watcher ever initializes -> must NOT be steered.
	if _, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm1/" + bcAgentA},
		Text:  "historical before startup",
	}, 0); err != nil {
		t.Fatal(err)
	}

	var flakyCount atomic.Int32
	srv := newFakeCursorServer(t, func(agentID string, _ int) int {
		if agentID == bcAgentC && flakyCount.Add(1) == 1 {
			return http.StatusTooManyRequests
		}
		return http.StatusOK
	})
	cfg := steer.Config{
		APIKey:      "test-key",
		BaseURL:     srv.srv.URL,
		MaxAge:      15 * time.Minute,
		MaxAttempts: 3,
		RetryBase:   5 * time.Second,
	}
	w := steer.NewWatcher(st.HomeDir(), st, cfg)
	if _, err := w.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if len(srv.snapshot()) != 0 {
		t.Fatalf("watcher steered historical pre-existing record: %+v", srv.snapshot())
	}

	// 2. Backfilled record written after startup -> must NOT be steered.
	if _, err := st.Backfill(ctx, []store.Row{{
		Origin:    "remote-vm",
		OriginSeq: 1,
		Drive:     "tooling",
		Lane:      "root",
		Kind:      kinds.Ask,
		To:        []string{"peer:vm1/" + bcAgentA},
		Text:      "backfilled replay",
		At:        clk.Now(),
	}}, nil); err != nil {
		t.Fatal(err)
	}

	// 3. Stale synced record (older than MaxAge) -> must NOT be steered.
	if _, err := st.Apply(ctx, []store.Row{{
		Origin:    "remote-vm",
		OriginSeq: 2,
		Drive:     "tooling",
		Lane:      "root",
		Kind:      kinds.Ask,
		To:        []string{"peer:vm1/" + bcAgentA},
		Text:      "stale relay sync",
		At:        clk.Now().Add(-30 * time.Minute),
	}}, nil); err != nil {
		t.Fatal(err)
	}

	// 4. Fresh synced record -> MUST be steered.
	if _, err := st.Apply(ctx, []store.Row{{
		Origin:    "remote-vm",
		OriginSeq: 3,
		Drive:     "tooling",
		Lane:      "root",
		Kind:      kinds.Ask,
		To:        []string{"peer:vm1/" + bcAgentB},
		Text:      "fresh remote ask",
		At:        clk.Now(),
	}}, nil); err != nil {
		t.Fatal(err)
	}

	// 5. Fresh record that initially gets 429, followed by another fresh record -> neither blocks the other.
	if _, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm1/" + bcAgentC},
		Text:  "transient 429 ask",
	}, 0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm1/" + bcAgentA},
		Text:  "fresh local ask",
	}, 0); err != nil {
		t.Fatal(err)
	}

	sum, err := w.Step(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum.Steered != 2 || sum.Retryable != 1 {
		t.Fatalf("Step summary = %+v, want Steered=2 Retryable=1", sum)
	}

	// Advance clock past retry backoff and step again -> bcAgentC succeeds on retry.
	clk.Advance(10 * time.Second)
	sum2, err := w.Step(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum2.Steered != 1 {
		t.Fatalf("retry Step summary = %+v, want Steered=1", sum2)
	}

	// Restarting a fresh Watcher instance against the same home/store must NOT re-steer anything.
	w2 := steer.NewWatcher(st.HomeDir(), st, cfg)
	sum3, err := w2.Step(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum3.Steered != 0 {
		t.Fatalf("restarted watcher re-steered: %+v", sum3)
	}

	// Record posted while watcher was offline IS steered when watcher restarts.
	if _, _, err := st.Post(ctx, store.Record{
		Drive: "tooling",
		Lane:  "root",
		Kind:  kinds.Ask,
		To:    []string{"peer:vm1/" + bcAgentB},
		Text:  "posted while offline",
	}, 0); err != nil {
		t.Fatal(err)
	}
	w3 := steer.NewWatcher(st.HomeDir(), st, cfg)
	sum4, err := w3.Step(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sum4.Steered != 1 {
		t.Fatalf("restarted watcher missed offline record: %+v", sum4)
	}
}
