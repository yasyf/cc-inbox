package relay

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/yasyf/cc-inbox/e2e"
	"github.com/yasyf/cc-inbox/internal/store"
)

const (
	PushInterval   = time.Second
	PullWait       = 20 * time.Second
	ConfigInterval = 5 * time.Second
	maxBackoff     = time.Minute
)

type Loop struct {
	home      string
	st        *store.Store
	id        e2e.Identity
	onControl ControlHandler
	onApply   func()
	onMesh    func(string)
}

func NewLoop(home string, st *store.Store, id e2e.Identity) *Loop {
	return &Loop{home: home, st: st, id: id}
}

func (l *Loop) OnControl(h ControlHandler) { l.onControl = h }

// OnApply registers a callback invoked after a pull inserts or releases records.
func (l *Loop) OnApply(fn func()) { l.onApply = fn }

func (l *Loop) OnMesh(fn func(string)) { l.onMesh = fn }

type worker struct {
	stop context.CancelFunc
	done chan struct{}
}

func (l *Loop) Run(ctx context.Context) {
	running := map[string]worker{}
	defer func() {
		for _, w := range running {
			w.stop()
			<-w.done
		}
	}()
	tick := time.NewTicker(ConfigInterval)
	defer tick.Stop()
	for {
		configs, err := Configs(l.home)
		if err != nil {
			slog.Warn("relay configs unreadable", "err", err)
		}
		live := map[string]bool{}
		for _, c := range configs {
			live[c.Mesh] = true
		}
		for mesh, w := range running {
			select {
			case <-w.done:
				delete(running, mesh)
				continue
			default:
			}
			if !live[mesh] {
				w.stop()
				<-w.done
				delete(running, mesh)
			}
		}
		for mesh := range live {
			if _, ok := running[mesh]; !ok {
				running[mesh] = l.start(ctx, mesh)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (l *Loop) start(ctx context.Context, mesh string) worker {
	mctx, stop := context.WithCancel(ctx)
	w := worker{stop: stop, done: make(chan struct{})}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); l.syncSelf(mctx, mesh) }()
	go func() { defer wg.Done(); l.pushing(mctx, mesh) }()
	go func() { defer wg.Done(); l.every(mctx, mesh, "pull", l.pull) }()
	go func() { wg.Wait(); stop(); close(w.done) }()
	return w
}

func (l *Loop) syncSelf(ctx context.Context, mesh string) {
	n, _, ok, err := l.node(mesh)
	if err != nil || !ok || n.Config.Tier == e2e.TierPaired || n.Config.Delegation != nil {
		return
	}
	if m, err := l.st.Member(ctx, mesh, l.id.ID()); err != nil || m.Name == "" {
		backoff := time.Second
		for ctx.Err() == nil {
			n, _, ok, err = l.node(mesh)
			if err == nil && !ok {
				return
			}
			if err == nil {
				_, err = n.SyncSelfMember(ctx)
			}
			if err == nil {
				break
			}
			slog.Warn("relay self member sync failed", "mesh", mesh, "err", err, "retry", backoff)
			if sleep(ctx, backoff) != nil {
				return
			}
			backoff = min(2*backoff, maxBackoff)
		}
	}
	if ctx.Err() == nil && l.onMesh != nil {
		l.onMesh(mesh)
	}
}

func (l *Loop) node(mesh string) (*Node, []Config, bool, error) {
	configs, err := Configs(l.home)
	if err != nil {
		return nil, nil, false, err
	}
	for _, c := range configs {
		if c.Mesh == mesh {
			n, err := Open(l.home, l.st, l.id, c)
			return n, configs, err == nil, err
		}
	}
	return nil, nil, false, nil
}

func (l *Loop) pushing(ctx context.Context, mesh string) {
	var changes *store.ChangeVersion
	defer func() {
		if changes != nil {
			_ = changes.Close()
		}
	}()
	l.every(ctx, mesh, "push", func(ctx context.Context, n *Node, configs []Config) error {
		if changes == nil {
			observer, err := l.st.OpenChangeVersion(ctx)
			if err != nil {
				return err
			}
			changes = observer
		}
		version, err := changes.Read(ctx)
		if err != nil {
			return err
		}
		if _, err := n.Push(ctx, configs); err != nil {
			return err
		}
		_, err = changes.Await(ctx, version, PushInterval)
		return err
	})
}

func (l *Loop) pull(ctx context.Context, n *Node, _ []Config) error {
	if err := n.Renew(ctx); err != nil {
		slog.Warn("relay delegation renewal failed", "mesh", n.Config.Mesh, "err", err)
	}
	applied, err := n.Pull(ctx, PullWait, l.onControl)
	if err == nil && l.onApply != nil && (applied.Inserted > 0 || applied.Released > 0) {
		l.onApply()
	}
	return err
}

func (l *Loop) every(ctx context.Context, mesh, what string, step func(context.Context, *Node, []Config) error) {
	backoff := time.Second
	for ctx.Err() == nil {
		n, configs, ok, err := l.node(mesh)
		if err == nil && !ok {
			return
		}
		if err == nil {
			err = step(ctx, n, configs)
		}
		if err == nil || ctx.Err() != nil {
			backoff = time.Second
			continue
		}
		slog.Warn("relay "+what+" failed", "mesh", mesh, "err", err, "retry", backoff)
		if sleep(ctx, backoff) != nil {
			return
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
