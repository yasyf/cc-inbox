package kinds

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
)

type Kind string

const (
	Go         Kind = "go"
	Owner      Kind = "owner"
	Decide     Kind = "decide"
	Decision   Kind = "decision"
	Ask        Kind = "ask"
	Answer     Kind = "answer"
	Hold       Kind = "hold"
	Lift       Kind = "lift"
	Incident   Kind = "incident"
	Mechanism  Kind = "mechanism"
	Evidence   Kind = "evidence"
	FixLive    Kind = "fix-live"
	Defect     Kind = "defect"
	Correction Kind = "correction"
	Opened     Kind = "opened"
	Landed     Kind = "landed"
	Release    Kind = "release"
	Applied    Kind = "applied"
	Handoff    Kind = "handoff"
	Done       Kind = "done"
	Head       Kind = "head"
	Contract   Kind = "contract"
	Blocker    Kind = "blocker"
	Withdraw   Kind = "withdraw"
	Digest     Kind = "digest"
	Claim      Kind = "claim"
	Note       Kind = "note"
	State      Kind = "state"
	Matrix     Kind = "matrix"
	Report     Kind = "report"
	Blocked    Kind = "blocked"
	Unblock    Kind = "unblock"
	Review     Kind = "review"
	Retro      Kind = "retro"
	Posted     Kind = "posted"
	Design     Kind = "design"
	Serving    Kind = "serving"
	Ready      Kind = "ready"
	Duplicate  Kind = "duplicate"
	StandDown  Kind = "stand-down"
	NotOurs    Kind = "not-ours"
	Stopped    Kind = "stopped"
	Refuse     Kind = "refuse"
	Fail       Kind = "fail"
	Recovered  Kind = "recovered"
	DeleteList Kind = "delete-list"
	Skew       Kind = "skew"
	NotLive    Kind = "not-live"
	Urgent     Kind = "urgent"
	Peer       Kind = "peer"
	Red        Kind = "red"
	Queue      Kind = "queue"
	Ejected    Kind = "ejected"
	Github     Kind = "github"
	Spawn      Kind = "spawn"
	Disconnect Kind = "disconnect"
	Bounced    Kind = "bounced"
	Presence   Kind = "presence"
)

const EphemeralTTL = 24 * time.Hour

type Spec struct {
	TTL               time.Duration
	Latest            bool
	NeedsPR           bool
	NeedsMentionedPRs bool
	NeedsRef          bool
	Internal          bool
	Broadcast         bool
}

var specs = map[Kind]Spec{
	Go:         {},
	Owner:      {},
	Decide:     {},
	Decision:   {},
	Ask:        {},
	Answer:     {NeedsRef: true},
	Hold:       {NeedsMentionedPRs: true},
	Lift:       {NeedsRef: true},
	Incident:   {},
	Mechanism:  {},
	Evidence:   {},
	FixLive:    {},
	Defect:     {},
	Correction: {},
	Opened:     {NeedsPR: true},
	Landed:     {NeedsPR: true},
	Release:    {},
	Applied:    {},
	Handoff:    {},
	Done:       {},
	Head:       {Broadcast: true},
	Contract:   {},
	Blocker:    {},
	Withdraw:   {NeedsRef: true},
	Digest:     {Internal: true},
	Presence:   {TTL: EphemeralTTL, Internal: true},
	Claim:      {TTL: EphemeralTTL, Broadcast: true},
	Note:       {TTL: EphemeralTTL},
	State:      {TTL: EphemeralTTL, Latest: true, Broadcast: true},
	Matrix:     {TTL: EphemeralTTL, Broadcast: true},
	Report:     {TTL: EphemeralTTL, Latest: true},
	Peer:       {TTL: EphemeralTTL},
	Blocked:    {},
	Unblock:    {NeedsRef: true},
	Review:     {Broadcast: true},
	Retro:      {},
	Posted:     {},
	Design:     {},
	Serving:    {},
	Ready:      {},
	Duplicate:  {},
	StandDown:  {},
	NotOurs:    {},
	Stopped:    {},
	Refuse:     {},
	Fail:       {},
	Recovered:  {},
	DeleteList: {},
	Skew:       {},
	NotLive:    {},
	Urgent:     {},
	Red:        {NeedsPR: true},
	Queue:      {NeedsPR: true},
	Ejected:    {NeedsPR: true},
	Github:     {TTL: ServiceTTL},
	Spawn:      {},
	Disconnect: {},
	Bounced:    {},
}

var aliases = map[string]Kind{
	"released":      Release,
	"merged":        Landed,
	"outcome":       Report,
	"registered":    State,
	"reclaim":       Note,
	"launch-failed": Defect,
	"fixlive":       FixLive,
	"fix_live":      FixLive,
	"open":          Opened,
	"land":          Landed,
	"apply":         Applied,
	"ruling":        Owner,
	"refused":       Refuse,
	"failed":        Fail,
	"status":        State,
}

var openers = map[Kind][]Kind{
	Ask:        {Answer, Go, Withdraw},
	Decide:     {Answer, Go, Withdraw},
	Hold:       {Lift},
	Incident:   {FixLive, Done},
	Blocker:    {Withdraw, Answer, Done},
	Blocked:    {Unblock},
	Defect:     {FixLive, Done},
	Disconnect: {Withdraw},
}

// ServiceTTL is how long a namespaced service kind lives without an override.
const ServiceTTL = 14 * 24 * time.Hour

var service = regexp.MustCompile(`^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)+$`)

func Parse(s string) (Kind, error) {
	if k, ok := Lookup(s); ok {
		return k, nil
	}
	if k := Kind(s); k.Service() {
		return k, nil
	}
	return "", fmt.Errorf("unknown kind %q: see cci post --help for kinds, or use a dotted service kind such as oncall.fix.status", s)
}

// ParseAll parses each name in ss.
func ParseAll(ss []string) ([]Kind, error) {
	out := make([]Kind, 0, len(ss))
	for _, s := range ss {
		k, err := Parse(s)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, nil
}

// Service reports whether k is a dotted, namespaced kind a service writes,
// such as oncall.fix.status, outside the fixed vocabulary.
func (k Kind) Service() bool {
	return service.MatchString(string(k))
}

func Lookup(word string) (Kind, bool) {
	w := strings.ToLower(word)
	if _, ok := specs[Kind(w)]; ok {
		return Kind(w), true
	}
	k, ok := aliases[w]
	return k, ok
}

func (k Kind) Spec() Spec {
	if k.Service() {
		return Spec{TTL: ServiceTTL}
	}
	return specs[k]
}

func (k Kind) Opens() bool {
	_, ok := openers[k]
	return ok
}

func (k Kind) ClosesByRef() bool {
	return k == FixLive || k == Lift || k == Done
}

func (k Kind) Closes(opener Kind) bool {
	return slices.Contains(openers[opener], k)
}

func Openers() []Kind {
	out := make([]Kind, 0, len(openers))
	for k := range openers {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func Latests() []Kind {
	var out []Kind
	for k, spec := range specs {
		if spec.Latest {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

// Orders lists the kinds that tell a lane to act or answer it.
func Orders() []Kind {
	return []Kind{Go, Decide, StandDown, Ask, Correction, Answer}
}

func Broadcasts() []Kind {
	var out []Kind
	for k, spec := range specs {
		if spec.Broadcast {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}

func Closers() []Kind {
	var out []Kind
	for _, cs := range openers {
		for _, c := range cs {
			if !slices.Contains(out, c) {
				out = append(out, c)
			}
		}
	}
	slices.Sort(out)
	return out
}

func Names() []string {
	out := make([]string, 0, len(specs))
	for k := range specs {
		out = append(out, string(k))
	}
	slices.Sort(out)
	return out
}
