package steer

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
)

type resolvedTarget struct {
	agentID string
	peer    *store.Peer
}

// ResolveTargets resolves all unique Cursor Cloud agent IDs (bc-*) addressed by
// rec.To, suppressing self-sent records and stood-down lanes.
func ResolveTargets(ctx context.Context, st *store.Store, rec store.Record, selfSession string) ([]string, error) {
	if st == nil || rec.Kind == kinds.Digest || len(rec.To) == 0 {
		return nil, nil
	}
	senderSession := strings.TrimSpace(selfSession)
	if senderSession == "" {
		if binder := strings.TrimSpace(rec.Fields.Attrs[store.BinderAttr]); binder != "" {
			senderSession, _, _ = strings.Cut(binder, "/")
		}
	}

	drivePeers := map[string][]store.Peer{}
	driveDowns := map[string]store.StandDowns{}
	peersOnDrive := func(drive string) ([]store.Peer, store.StandDowns, error) {
		if list, ok := drivePeers[drive]; ok {
			return list, driveDowns[drive], nil
		}
		list, err := st.Peers(ctx, store.PeerQuery{Drive: drive})
		if err != nil {
			return nil, nil, err
		}
		downs, err := st.StandDowns(ctx, drive)
		if err != nil {
			return nil, nil, err
		}
		drivePeers[drive] = list
		driveDowns[drive] = downs
		return list, downs, nil
	}

	var candidates []resolvedTarget
	for _, raw := range rec.To {
		to := strings.TrimSpace(raw)
		if to == "" || to == "all" || to == "owner" {
			continue
		}
		if target, ok := strings.CutPrefix(to, "peer:"); ok {
			got, err := resolvePeerAddress(ctx, st, target)
			if err != nil {
				return nil, err
			}
			candidates = append(candidates, got...)
			continue
		}
		if IsFullCloudAgentID(to) {
			candidates = append(candidates, resolvedTarget{agentID: to})
			continue
		}
		handle, targetDrive, cross := strings.Cut(to, "@")
		if handle == "" {
			continue
		}
		if IsFullCloudAgentID(handle) {
			candidates = append(candidates, resolvedTarget{agentID: handle})
			continue
		}
		drive := rec.Drive
		if cross && targetDrive != "" {
			drive = targetDrive
		}
		peersList, downs, err := peersOnDrive(drive)
		if err != nil {
			return nil, err
		}
		matchedAny := false
		for i := range peersList {
			p := peersList[i]
			if !peerMatchesHandle(p, handle) {
				continue
			}
			matchedAny = true
			if !IsCloudAgentID(p.Session) {
				continue
			}
			if isStoodDown(p, downs) {
				continue
			}
			cp := p
			candidates = append(candidates, resolvedTarget{agentID: p.Session, peer: &cp})
		}
		if !matchedAny {
			binderRec, ok, err := st.RemoteBinder(ctx, drive, handle, time.UnixMilli(0))
			if err != nil {
				return nil, err
			}
			if ok {
				if binder := strings.TrimSpace(binderRec.Fields.Attrs[store.BinderAttr]); binder != "" {
					session, _, _ := strings.Cut(binder, "/")
					if IsCloudAgentID(session) {
						down, stoodDown := downs[handle]
						if !stoodDown || down.Seq == 0 || binderRec.At.After(down.At) {
							candidates = append(candidates, resolvedTarget{
								agentID: session,
								peer: &store.Peer{
									Origin:  binderRec.Origin,
									Session: session,
									Drive:   drive,
									Lane:    handle,
									SeenAt:  binderRec.At,
								},
							})
							matchedAny = true
						}
					}
				}
			}
		}
		if !matchedAny && IsCloudAgentID(handle) {
			got, err := resolveSessionID(ctx, st, handle)
			if err != nil {
				return nil, err
			}
			candidates = append(candidates, got)
		}
	}

	seen := make(map[string]bool, len(candidates))
	out := make([]string, 0, len(candidates))
	for _, c := range candidates {
		if c.agentID == "" || seen[c.agentID] {
			continue
		}
		suppressed, err := isSelfTarget(ctx, st, rec, senderSession, c)
		if err != nil {
			return nil, err
		}
		if suppressed {
			continue
		}
		seen[c.agentID] = true
		out = append(out, c.agentID)
	}
	return out, nil
}

func resolvePeerAddress(ctx context.Context, st *store.Store, target string) ([]resolvedTarget, error) {
	origin, rest := store.SplitPeer(target)
	session, agent, hasSlash := strings.Cut(rest, "/")
	if origin == "" && hasSlash && !IsCloudAgentID(session) {
		// Also tolerate non-hex node names such as peer:<host>/<bc-id>[/<subagent>].
		nextSession, nextAgent, _ := strings.Cut(agent, "/")
		if IsCloudAgentID(nextSession) {
			origin, session, agent = session, nextSession, nextAgent
		}
	}
	if IsFullCloudAgentID(agent) {
		return []resolvedTarget{{agentID: agent}}, nil
	}
	if IsFullCloudAgentID(session) {
		p, err := lookupPeerSession(ctx, st, origin, session)
		if err != nil {
			return nil, err
		}
		return []resolvedTarget{{agentID: session, peer: p}}, nil
	}
	localOnly := origin == "" || origin == st.Self()
	rows, err := st.Peers(ctx, store.PeerQuery{
		Session: session,
		Agent:   agent,
		Root:    agent == "",
		Local:   localOnly,
	})
	if err != nil {
		return nil, err
	}
	var out []resolvedTarget
	for i := range rows {
		p := rows[i]
		if !localOnly && !strings.HasPrefix(p.Origin, origin) {
			continue
		}
		if IsCloudAgentID(p.Session) {
			cp := p
			out = append(out, resolvedTarget{agentID: p.Session, peer: &cp})
		}
	}
	if len(out) > 0 {
		return out, nil
	}
	if IsCloudAgentID(agent) {
		return []resolvedTarget{{agentID: agent}}, nil
	}
	if IsCloudAgentID(session) {
		return []resolvedTarget{{agentID: session}}, nil
	}
	return nil, nil
}

func lookupPeerSession(ctx context.Context, st *store.Store, origin, session string) (*store.Peer, error) {
	localOnly := origin == "" || origin == st.Self()
	rows, err := st.Peers(ctx, store.PeerQuery{Session: session, Root: true})
	if err != nil {
		return nil, err
	}
	for i := range rows {
		p := rows[i]
		if p.Session != session {
			continue
		}
		if origin != "" {
			if localOnly {
				if p.Origin != "" {
					continue
				}
			} else if !strings.HasPrefix(p.Origin, origin) {
				continue
			}
		}
		cp := p
		return &cp, nil
	}
	return nil, nil
}

func resolveSessionID(ctx context.Context, st *store.Store, session string) (resolvedTarget, error) {
	p, err := lookupPeerSession(ctx, st, "", session)
	if err != nil {
		return resolvedTarget{}, err
	}
	return resolvedTarget{agentID: session, peer: p}, nil
}

func peerMatchesHandle(p store.Peer, handle string) bool {
	if p.Lane != "" && (store.SameLane(p.Lane, handle) || store.AnswersTo(p.Lane, handle)) {
		return true
	}
	if p.Root && store.RootName(handle) {
		return true
	}
	if p.Role != "" && p.Role == handle {
		return true
	}
	if p.AgentName != "" && p.AgentName == handle {
		return true
	}
	return false
}

func isStoodDown(p store.Peer, downs store.StandDowns) bool {
	if p.Lane == "" || len(downs) == 0 {
		return false
	}
	down, ok := downs[p.Lane]
	if !ok || down.Seq == 0 {
		return false
	}
	return !p.SeenAt.After(down.At)
}

func isSelfTarget(ctx context.Context, st *store.Store, rec store.Record, senderSession string, c resolvedTarget) (bool, error) {
	if senderSession != "" {
		return senderSession == c.agentID, nil
	}
	if rec.Lane == c.agentID {
		return true, nil
	}
	if rec.Lane == "" {
		return false, nil
	}
	p := c.peer
	if p == nil {
		var err error
		if rec.Origin == "" {
			localPeer, err := st.Peer(ctx, store.PeerKey{Session: c.agentID})
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return false, err
			}
			if err == nil {
				p = &localPeer
			}
		} else {
			p, err = lookupPeerSession(ctx, st, rec.Origin, c.agentID)
			if err != nil {
				return false, err
			}
		}
	}
	if p == nil {
		return false, nil
	}
	if p.Origin != rec.Origin || p.Drive != rec.Drive {
		return false, nil
	}
	if p.Lane != "" && store.SameLane(p.Lane, rec.Lane) {
		return true, nil
	}
	if p.Root && store.RootName(rec.Lane) {
		return true, nil
	}
	return false, nil
}
