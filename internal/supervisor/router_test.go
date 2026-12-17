package supervisor

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/e2e"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/relay/relaytest"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func TestEnsureRouterRegistersOncePerWritableNamedNode(t *testing.T) {
	cases := []struct {
		name      string
		join      bool
		tier      string
		member    string
		wantAlias string
	}{
		{
			name: "unjoined node skips router",
			join: false,
		},
		{
			name:   "read-only paired mesh skips router",
			join:   true,
			tier:   e2e.TierPaired,
			member: "yasyf",
		},
		{
			name:   "unnamed writable mesh skips router",
			join:   true,
			tier:   e2e.TierOwner,
			member: "",
		},
		{
			name:      "named writable mesh registers router once",
			join:      true,
			tier:      e2e.TierOwner,
			member:    "yasyf",
			wantAlias: RouterAlias,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, _ := testutil.Store(t)
			id, err := node.Load(st.HomeDir())
			if err != nil {
				t.Fatal(err)
			}
			if tc.join {
				srv := relaytest.NewServer(t)
				srv.AddMemberNamed(id, tc.tier, tc.member)
				n, err := relay.Open(st.HomeDir(), st, id, relay.Config{URL: srv.URL, Mesh: relay.DefaultMesh, Tier: tc.tier})
				if err != nil {
					t.Fatal(err)
				}
				if err := n.Join(ctx); err != nil {
					t.Fatal(err)
				}
			}

			r1, created1, err := EnsureRouter(ctx, st)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantAlias == "" {
				if created1 || r1.Alias != "" {
					t.Fatalf("EnsureRouter = (%+v, %v), want no registration", r1, created1)
				}
				return
			}
			if !created1 || r1.Alias != tc.wantAlias {
				t.Fatalf("first EnsureRouter = (%+v, %v), want created alias %s", r1, created1, tc.wantAlias)
			}
			if !r1.PeerOnly() {
				t.Fatalf("router subscription is not peer-only: %+v", r1.Subscription)
			}
			if want := []string{store.UserAddressOn(st.Self())}; !slices.Equal(r1.Peers, want) {
				t.Fatalf("router Peers = %v, want %v", r1.Peers, want)
			}
			if !strings.Contains(r1.Command, "--model sonnet") || !strings.Contains(r1.Command, "--channels plugin:cc-inbox@cc-inbox") {
				t.Fatalf("router Command = %q, want sonnet and channel flags", r1.Command)
			}

			r2, created2, err := EnsureRouter(ctx, st)
			if err != nil {
				t.Fatal(err)
			}
			if created2 || r2.Session != r1.Session {
				t.Fatalf("second EnsureRouter = (%+v, %v), want idempotent reuse of session %s", r2, created2, r1.Session)
			}
			all, err := st.Registrations(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(all) != 1 {
				t.Fatalf("registrations = %d, want 1", len(all))
			}
		})
	}
}

func TestRouterRestartsAfterExit(t *testing.T) {
	defer func(pause time.Duration) { restartPause = pause }(restartPause)
	restartPause = 10 * time.Millisecond

	ctx := context.Background()
	config := t.TempDir()
	t.Setenv("CLAUDE_CONFIG_DIR", config)
	projects := filepath.Join(config, "projects", "-router")
	if err := os.MkdirAll(projects, 0o700); err != nil {
		t.Fatal(err)
	}

	st, _ := testutil.Store(t)
	id, err := node.Load(st.HomeDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := relaytest.NewServer(t)
	srv.AddMemberNamed(id, e2e.TierOwner, "yasyf")
	n, err := relay.Open(st.HomeDir(), st, id, relay.Config{URL: srv.URL, Mesh: relay.DefaultMesh, Tier: e2e.TierOwner})
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Join(ctx); err != nil {
		t.Fatal(err)
	}

	r, created, err := EnsureRouter(ctx, st)
	if err != nil || !created {
		t.Fatalf("EnsureRouter = (%+v, %v, %v)", r, created, err)
	}
	fakeTmux := filepath.Join(t.TempDir(), "tmux")
	if err := os.WriteFile(fakeTmux, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	starts := filepath.Join(t.TempDir(), "starts")
	r.Cwd = t.TempDir()
	r.Shell = "/bin/sh"
	r.Tmux = fakeTmux
	r.Command = "touch " + filepath.Join(projects, r.Session+".jsonl") + "; echo run >> " + starts
	if _, err := st.Register(ctx, r); err != nil {
		t.Fatal(err)
	}

	var stderr bytes.Buffer
	ran := make(chan error, 1)
	go func() { ran <- Run(ctx, st, RouterAlias, strings.NewReader(""), io.Discard, &stderr) }()

	var lines []string
	for deadline := time.Now().Add(5 * time.Second); len(lines) < 2; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("router started %d times in 5s, want 2 (stderr=%q)", len(lines), stderr.String())
		}
		out, _ := os.ReadFile(starts)
		lines = strings.FieldsFunc(string(out), func(c rune) bool { return c == '\n' })
	}

	if _, ok, err := st.Unregister(ctx, RouterAlias); err != nil || !ok {
		t.Fatalf("Unregister = %v, %v", ok, err)
	}
	select {
	case err := <-ran:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept restarting router after unregister")
	}

	if !strings.HasPrefix(lines[0], "run --session-id "+r.Session+" -- ") || !strings.HasPrefix(lines[1], "run --resume "+r.Session+" -- ") {
		t.Fatalf("router launches = %q, want --session-id then --resume for %s", lines, r.Session)
	}
	if !strings.Contains(stderr.String(), "cci: starting "+RouterAlias+" again:") {
		t.Fatalf("stderr = %q, want restart line", stderr.String())
	}
}
