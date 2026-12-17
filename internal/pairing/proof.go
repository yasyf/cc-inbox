package pairing

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/yasyf/cc-inbox/e2e"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/store"
)

type ProofJoinOptions struct {
	URL    string
	Mesh   string
	Routes []string
	Proof  json.RawMessage
	Poll   time.Duration
}

type proofJoinRequest struct {
	Mesh        string            `json:"mesh"`
	Pub         []byte            `json:"pub"`
	Proof       json.RawMessage   `json:"proof"`
	Endorsement *node.Endorsement `json:"endorsement,omitempty"`
}

type proofOwner struct {
	ID   string `json:"id"`
	Pub  []byte `json:"pub"`
	Name string `json:"name,omitempty"`
}

type proofJoinReply struct {
	Member Directory    `json:"member"`
	Owners []proofOwner `json:"owners"`
	Epoch  uint64       `json:"epoch"`
}

func ProofJoin(ctx context.Context, home string, st *store.Store, self node.Node, opts ProofJoinOptions, out io.Writer) (relay.Config, error) {
	if opts.Poll <= 0 {
		return relay.Config{}, fmt.Errorf("pairing: poll interval %s must be positive", opts.Poll)
	}
	if len(opts.Proof) == 0 || !json.Valid(opts.Proof) {
		return relay.Config{}, errors.New("pairing: proof must be valid JSON")
	}
	if opts.Mesh == "" {
		opts.Mesh = relay.DefaultMesh
	}
	if err := relay.ValidMesh(opts.Mesh); err != nil {
		return relay.Config{}, err
	}
	have, ok, err := relay.LoadConfig(home, opts.Mesh)
	if err != nil {
		return relay.Config{}, err
	}
	cfg := relay.Config{URL: opts.URL, Mesh: opts.Mesh, Routes: opts.Routes}
	relayPub, err := fetchRelayKey(ctx, relay.Client{Config: cfg, Identity: self})
	if err != nil {
		return relay.Config{}, fmt.Errorf("pin the relay key: %w", err)
	}
	if ok && len(have.RelayPub) > 0 && !bytes.Equal(have.RelayPub, relayPub) {
		return relay.Config{}, fmt.Errorf("pairing: %s presents a different relay key than the one mesh %s pinned; refusing", opts.URL, opts.Mesh)
	}
	cfg.RelayPub = relayPub
	req := proofJoinRequest{
		Mesh:  cfg.Mesh,
		Pub:   self.PublicKey(),
		Proof: opts.Proof,
	}
	if e, endorsed := self.Endorsement(); endorsed {
		req.Endorsement = &e
	}
	c := relay.Client{Config: cfg, Identity: self}
	var resp proofJoinReply
	if err := c.Call(ctx, http.MethodPost, "/v1/join/proof", req, &resp); err != nil {
		return relay.Config{}, fmt.Errorf("self-join mesh %s: %w", cfg.Mesh, err)
	}
	if resp.Member.ID != self.ID() {
		return relay.Config{}, fmt.Errorf("pairing: relay admitted %s, not this node %s", resp.Member.ID, self.ID())
	}
	if resp.Member.Tier != node.TierOwner && resp.Member.Tier != node.TierPaired && resp.Member.Tier != node.TierService {
		return relay.Config{}, fmt.Errorf("pairing: relay returned unknown tier %q", resp.Member.Tier)
	}
	now := st.Now()
	for _, o := range resp.Owners {
		if node.IDOf(o.Pub) != o.ID {
			return relay.Config{}, fmt.Errorf("pairing: owner id %s does not match its key", o.ID)
		}
		if o.ID == self.ID() {
			continue
		}
		if err := st.PutMember(ctx, store.Member{
			Mesh: cfg.Mesh, Node: o.ID, PublicKey: o.Pub, Name: o.Name,
			Tier: node.TierOwner, Via: viaRelay, By: resp.Member.By, At: now,
		}); err != nil {
			return relay.Config{}, err
		}
	}
	cfg.Tier = string(resp.Member.Tier)
	c.Config = cfg
	dir, err := FetchDirectory(ctx, c)
	if err != nil {
		return relay.Config{}, fmt.Errorf("read directory for mesh %s: %w", cfg.Mesh, err)
	}
	for _, d := range dir {
		if d.ID == self.ID() {
			continue
		}
		if d.Tier == node.TierService {
			if node.IDOf(d.Pub) != d.ID {
				return relay.Config{}, fmt.Errorf("pairing: service id %s does not match its key", d.ID)
			}
			at := d.At
			if at.IsZero() {
				at = now
			}
			if err := st.PutMember(ctx, store.Member{
				Mesh: cfg.Mesh, Node: d.ID, PublicKey: d.Pub, Name: d.Name,
				Tier: node.TierService, Via: viaRelay, By: d.By, At: at,
			}); err != nil {
				return relay.Config{}, err
			}
			continue
		}
		if d.Name != "" {
			if err := st.SetMemberName(ctx, d.ID, d.Name); err != nil {
				return relay.Config{}, err
			}
		}
	}
	if err := relay.SaveConfig(home, cfg); err != nil {
		return relay.Config{}, err
	}
	n, err := relay.Open(home, st, self, cfg)
	if err != nil {
		return relay.Config{}, err
	}
	if err := n.RefreshKeys(ctx); err != nil {
		return relay.Config{}, err
	}
	if n.Keyring.Latest(cfg.Mesh) == 0 && cfg.Tier == e2e.TierOwner && resp.Epoch == 0 {
		if _, err := n.Rotate(ctx); err != nil && !errors.Is(err, relay.ErrEpochTaken) {
			return relay.Config{}, err
		}
	}
	if n.Keyring.Latest(cfg.Mesh) == 0 {
		if _, err := fmt.Fprintf(out, "admitted to mesh %s as %s; waiting for an online owner to wrap the group key\n", cfg.Mesh, cfg.Tier); err != nil {
			return relay.Config{}, err
		}
		tick := time.NewTicker(opts.Poll)
		defer tick.Stop()
		for n.Keyring.Latest(cfg.Mesh) == 0 {
			select {
			case <-ctx.Done():
				return relay.Config{}, fmt.Errorf("wait for group key on mesh %s: %w", cfg.Mesh, ctx.Err())
			case <-tick.C:
			}
			if err := n.RefreshKeys(ctx); err != nil {
				return relay.Config{}, err
			}
		}
	}
	if _, err := fmt.Fprintf(out, "joined mesh %s at %s as %s %s, group key epoch %d\n",
		cfg.Mesh, cfg.URL, cfg.Tier, self.ID(), n.Keyring.Latest(cfg.Mesh)); err != nil {
		return relay.Config{}, err
	}
	return cfg, nil
}
