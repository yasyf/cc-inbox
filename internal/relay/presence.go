package relay

import (
	"context"

	"github.com/yasyf/cc-inbox/e2e"
	"github.com/yasyf/cc-inbox/internal/store"
)

func PublishPresence(ctx context.Context, st *store.Store) error {
	configs, err := Configs(st.HomeDir())
	if err != nil {
		return err
	}
	writable := make([]string, 0, len(configs))
	for _, c := range configs {
		if c.Tier != e2e.TierPaired {
			writable = append(writable, c.Mesh)
		}
	}
	if len(writable) == 0 {
		return nil
	}
	return st.PostPresence(ctx, writable)
}
