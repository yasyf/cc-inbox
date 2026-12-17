package supervisor

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"

	"github.com/google/uuid"

	"github.com/yasyf/cc-inbox/e2e"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/store"
)

const (
	RouterAlias        = "cci-router"
	RouterCursor       = "channel-" + RouterAlias
	RouterCommand      = "claude --channels plugin:cc-inbox@cc-inbox --model sonnet"
	RouterResumePrompt = "Load /cc-inbox:router and stay ready for incoming peer:<user> messages on your cci channel."
)

func SelfWritableName(ctx context.Context, st *store.Store) (string, bool, error) {
	configs, err := relay.Configs(st.HomeDir())
	if err != nil {
		return "", false, err
	}
	self := st.Self()
	for _, c := range configs {
		if c.Tier == e2e.TierPaired || c.Delegation != nil {
			continue
		}
		m, err := st.Member(ctx, c.Mesh, self)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return "", false, err
		}
		if m.Name != "" {
			return m.Name, true, nil
		}
	}
	return "", false, nil
}

func EnsureRouter(ctx context.Context, st *store.Store) (store.Registration, bool, error) {
	if _, ok, err := SelfWritableName(ctx, st); err != nil || !ok {
		return store.Registration{}, false, err
	}
	if r, ok, err := st.Registration(ctx, RouterAlias); err != nil || ok {
		return r, false, err
	}
	cwd, err := os.UserHomeDir()
	if err != nil {
		return store.Registration{}, false, fmt.Errorf("resolve router cwd: %w", err)
	}
	tmuxPath, err := exec.LookPath("tmux")
	if err != nil {
		return store.Registration{}, false, fmt.Errorf("cci keeps the user router in tmux, and none is on PATH: %w", err)
	}
	shell := cmp.Or(os.Getenv("SHELL"), "/bin/sh")
	r := store.Registration{
		Subscription: store.Subscription{
			Alias:   RouterAlias,
			Session: uuid.NewString(),
			Peers:   []string{store.UserAddressOn(st.Self())},
			Cursor:  RouterCursor,
		},
		Cwd:          cwd,
		Command:      RouterCommand,
		ResumePrompt: RouterResumePrompt,
		Shell:        shell,
		Tmux:         tmuxPath,
	}
	r, err = st.Register(ctx, r)
	if err != nil {
		return store.Registration{}, false, err
	}
	return r, true, nil
}
