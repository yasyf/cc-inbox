package cli

import (
	"context"
	"maps"
	"testing"

	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func TestCallerIdentityIsTheCallersEnvironment(t *testing.T) {
	name := peers.IdentityEnv[0]
	t.Setenv(name, "this process")
	if got, want := callerIdentity(context.Background()), (map[string]string{name: "this process"}); !maps.Equal(got, want) {
		t.Errorf("in its own process = %v, want %v", got, want)
	}
	ctx := context.WithValue(context.Background(), invocationKey{}, &invocation{env: map[string]string{name: "the caller"}})
	if got, want := callerIdentity(ctx), (map[string]string{name: "the caller"}); !maps.Equal(got, want) {
		t.Errorf("for a daemon's caller = %v, want %v", got, want)
	}
	ctx = context.WithValue(context.Background(), invocationKey{}, &invocation{env: map[string]string{}})
	if got := callerIdentity(ctx); len(got) != 0 {
		t.Errorf("for a caller with none = %v, want none", got)
	}
}

func TestWorkspacePeerBindingSkipsDaemonRows(t *testing.T) {
	st, _ := testutil.Store(t)
	ctx := t.Context()
	ws := t.TempDir()
	if _, err := st.Announce(ctx, store.Peer{Session: "daemon-1", Role: peers.RoleDaemon, Cwd: ws}); err != nil {
		t.Fatal(err)
	}
	if got, ok := workspacePeerBinding(ctx, st, ws); ok {
		t.Fatalf("workspacePeerBinding() = %+v, true; want daemon row skipped", got)
	}
	if _, err := st.Announce(ctx, store.Peer{Session: "sess-1", Role: peers.RoleSession, Cwd: ws}); err != nil {
		t.Fatal(err)
	}
	got, ok := workspacePeerBinding(ctx, st, ws)
	if !ok || got.SessionID != "sess-1" {
		t.Fatalf("workspacePeerBinding() = %+v, %t; want sess-1", got, ok)
	}
}
