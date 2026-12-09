package hook

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/store"
)

// Bouncer tells the writer of each open ask, blocker or question when the last
// live session reading the lane it names goes away. A lane is bounced only
// after it was read at one sweep and unread at the next two in a row, and each
// ask gets at most one bounced record.
type Bouncer struct {
	read   map[[2]string]bool
	lapsed map[[2]string]bool
}

// Sweep checks live peer sessions on st and posts a bounced record to the
// writer of each open ask whose addressee lane lost its last live reader across
// two consecutive sweeps.
func (b *Bouncer) Sweep(ctx context.Context, st *store.Store) error {
	if !st.OwnerNode() {
		return nil
	}
	views, err := peers.Resolve(ctx, st, peers.Filter{})
	if err != nil {
		return err
	}
	readers := peers.NewReaders(st, views)
	read := map[[2]string]bool{}
	for _, v := range views {
		if v.Drive != "" && v.Lane != "" && !skipBounceLane(v.Lane) {
			read[[2]string{v.Drive, v.Lane}] = true
		}
		for _, tag := range v.Tags {
			spec, ok := strings.CutPrefix(tag, "reads:")
			if !ok {
				continue
			}
			lane, drive, hasDrive := strings.Cut(spec, "@")
			if !hasDrive || lane == "" || drive == "" || strings.Contains(drive, "@") || skipBounceLane(lane) {
				continue
			}
			read[[2]string{drive, lane}] = true
		}
	}
	for _, prev := range []map[[2]string]bool{b.read, b.lapsed} {
		for k := range prev {
			if read[k] {
				continue
			}
			ok, _, err := readers.Read(ctx, k[0], k[1])
			if err != nil {
				return err
			}
			if ok {
				read[k] = true
			}
		}
	}
	gone := make([][2]string, 0, len(b.lapsed))
	for k := range b.lapsed {
		if !read[k] {
			gone = append(gone, k)
		}
	}
	slices.SortFunc(gone, func(x, y [2]string) int {
		if c := cmp.Compare(x[0], y[0]); c != 0 {
			return c
		}
		return cmp.Compare(x[1], y[1])
	})
	var records []store.Record
	for _, k := range gone {
		drive, lane := k[0], k[1]
		owed, err := Owed(ctx, st, drive, lane)
		if err != nil {
			return err
		}
		for _, ask := range owed {
			address, targetDrive, _ := strings.Cut(ask.To[0], "@")
			stillRead, _, err := readers.Read(ctx, cmp.Or(targetDrive, ask.Drive), address)
			if err != nil {
				return err
			}
			if stillRead {
				continue
			}
			records = append(records, store.Record{
				ID:     fmt.Sprintf("bounced:%d", ask.Seq),
				Drive:  ask.Drive,
				Lane:   peers.RegistryLane,
				Kind:   kinds.Bounced,
				To:     []string{ask.Lane},
				Re:     ask.Seq,
				Text:   store.Clip(fmt.Sprintf("%s ended with your %s %s open: no live session reads %s any more, so it will not be answered; ask another lane or withdraw it", lane, ask.Kind, ask.Name(), lane)),
				Source: "post",
			})
		}
	}
	if len(records) > 0 {
		if _, err := st.PostAll(ctx, nil, records, 0, st.Now()); err != nil {
			return err
		}
	}
	lapsed := map[[2]string]bool{}
	for k := range b.read {
		if !read[k] {
			lapsed[k] = true
		}
	}
	b.lapsed = lapsed
	b.read = read
	return nil
}

func skipBounceLane(lane string) bool {
	return store.RootName(lane) || lane == "owner" || lane == "all"
}
