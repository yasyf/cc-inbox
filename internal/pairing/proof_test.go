package pairing_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/e2e"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/pairing"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/relay/relaytest"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func runOwnerSync(t *testing.T, owner *peer, stop <-chan struct{}) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-stop:
				done <- nil
				return
			case <-tick.C:
				if _, err := relayNode(t, owner).Pull(context.Background(), 0, pairing.Handler(owner.home(), owner.st, owner.id)); err != nil {
					done <- err
					return
				}
			}
		}
	}()
	return done
}

func TestProofJoinTiersAndKeyWrap(t *testing.T) {
	cases := []struct {
		name      string
		tier      string
		canPush   bool
		wantTexts []string
	}{
		{
			name:      "owner self-join gets wrapped and exchanges records",
			tier:      e2e.TierOwner,
			canPush:   true,
			wantTexts: []string{"from founder", "from joiner"},
		},
		{
			name:      "paired self-join reads but never pushes",
			tier:      e2e.TierPaired,
			canPush:   false,
			wantTexts: []string{"from founder"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			srv := relaytest.NewServer(t)
			founder := newPeer(t)
			svc := newPeer(t)
			srv.AddMemberNamed(founder.id, e2e.TierOwner, "alice")
			srv.AddMemberNamed(svc.id, e2e.TierService, "ci-bot")
			fn, err := relay.Open(founder.home(), founder.st, founder.id, relay.Config{URL: srv.URL, Mesh: relay.DefaultMesh, Tier: e2e.TierOwner})
			if err != nil {
				t.Fatal(err)
			}
			if err := fn.Join(ctx); err != nil {
				t.Fatal(err)
			}
			srv.ProofPolicy = func(mesh string, proof json.RawMessage) (string, string, error) {
				if mesh != relay.DefaultMesh {
					return "", "", errors.New("unexpected mesh")
				}
				return tc.tier, "amb@example.com", nil
			}

			joiner := newPeer(t)
			stop := make(chan struct{})
			syncErr := runOwnerSync(t, founder, stop)

			var out bytes.Buffer
			joinedCfg, err := pairing.ProofJoin(ctx, joiner.home(), joiner.st, joiner.id, pairing.ProofJoinOptions{
				URL:   srv.URL,
				Mesh:  relay.DefaultMesh,
				Proof: json.RawMessage(`{"token":"opaque-proof"}`),
				Poll:  10 * time.Millisecond,
			}, &out)
			close(stop)
			if err != nil {
				t.Fatalf("ProofJoin: %v", err)
			}
			if err := <-syncErr; err != nil {
				t.Fatalf("founder sync: %v", err)
			}
			if joinedCfg.Tier != tc.tier {
				t.Fatalf("joined tier = %q, want %q", joinedCfg.Tier, tc.tier)
			}

			if m, ok := pinned(t, joiner, founder.id.ID()); !ok || m.Name != "alice" || m.Tier != node.TierOwner {
				t.Fatalf("joiner founder pin = %+v %v", m, ok)
			}
			if m, ok := pinned(t, joiner, svc.id.ID()); !ok || m.Name != "ci-bot" || m.Tier != node.TierService {
				t.Fatalf("joiner service pin = %+v %v", m, ok)
			}
			if m, ok := pinned(t, founder, joiner.id.ID()); !ok || m.Name != "amb" || string(m.Tier) != tc.tier {
				t.Fatalf("founder joiner pin = %+v %v", m, ok)
			}

			post(t, founder, "from founder")
			pull(t, joiner)
			if got := texts(t, joiner); !slices.Equal(got, []string{"from founder"}) {
				t.Fatalf("joiner texts after founder post = %v", got)
			}

			testutil.Post(t, joiner.st, store.Record{Kind: kinds.Note, Text: "from joiner"})
			cs, err := relay.Configs(joiner.home())
			if err != nil {
				t.Fatal(err)
			}
			res, err := relayNode(t, joiner).Push(ctx, cs)
			if err != nil {
				t.Fatalf("joiner push: %v", err)
			}
			if tc.canPush && res.Pushed == 0 {
				t.Fatalf("owner joiner pushed 0 records")
			}
			if !tc.canPush && res.Pushed != 0 {
				t.Fatalf("paired joiner pushed %d records, want 0", res.Pushed)
			}

			pull(t, founder)
			if got := texts(t, founder); !slices.Equal(got, tc.wantTexts) {
				t.Fatalf("founder texts = %v, want %v", got, tc.wantTexts)
			}
		})
	}
}

func TestProofJoinRejoinAndRejectedProof(t *testing.T) {
	ctx := context.Background()
	srv := relaytest.NewServer(t)
	founder := newOwners(t, srv, 1)[0]

	var deny bool
	srv.ProofPolicy = func(_ string, _ json.RawMessage) (string, string, error) {
		if deny {
			return "", "", errors.New("bad proof")
		}
		return e2e.TierOwner, "amb@example.com", nil
	}

	joiner := newPeer(t)
	deny = true
	if _, err := pairing.ProofJoin(ctx, joiner.home(), joiner.st, joiner.id, pairing.ProofJoinOptions{
		URL:   srv.URL,
		Mesh:  relay.DefaultMesh,
		Proof: json.RawMessage(`{"token":"bad"}`),
		Poll:  10 * time.Millisecond,
	}, &bytes.Buffer{}); err == nil {
		t.Fatal("ProofJoin succeeded on rejected proof")
	}
	if _, ok, err := relay.LoadConfig(joiner.home(), relay.DefaultMesh); err != nil || ok {
		t.Fatalf("rejected ProofJoin left config: ok=%v err=%v", ok, err)
	}

	deny = false
	stop := make(chan struct{})
	syncErr := runOwnerSync(t, founder, stop)
	opts := pairing.ProofJoinOptions{
		URL:   srv.URL,
		Mesh:  relay.DefaultMesh,
		Proof: json.RawMessage(`{"token":"good"}`),
		Poll:  10 * time.Millisecond,
	}
	if _, err := pairing.ProofJoin(ctx, joiner.home(), joiner.st, joiner.id, opts, &bytes.Buffer{}); err != nil {
		close(stop)
		t.Fatalf("first ProofJoin: %v", err)
	}
	if _, err := pairing.ProofJoin(ctx, joiner.home(), joiner.st, joiner.id, opts, &bytes.Buffer{}); err != nil {
		close(stop)
		t.Fatalf("rejoin ProofJoin: %v", err)
	}
	close(stop)
	if err := <-syncErr; err != nil {
		t.Fatalf("founder sync: %v", err)
	}
	post(t, joiner, "after rejoin")
	pull(t, founder)
	if got := texts(t, founder); !slices.Equal(got, []string{"after rejoin"}) {
		t.Fatalf("founder texts after rejoin = %v", got)
	}
}
