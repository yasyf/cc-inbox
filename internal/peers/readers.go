package peers

import (
	"context"
	"slices"
	"time"

	"github.com/yasyf/cc-inbox/internal/store"
)

// Readers checks whether a lane on a drive has a live reader among resolved
// peer views, memoizing lane alias lookups across queries.
type Readers struct {
	st      *store.Store
	views   []View
	aliases map[[2]string][]string
}

// NewReaders builds a Readers over views backed by st.
func NewReaders(st *store.Store, views []View) *Readers {
	return &Readers{
		st:      st,
		views:   views,
		aliases: map[[2]string][]string{},
	}
}

// Read reports whether any live view in r reads lane on drive or another node
// wrote its newest record; when false, it also returns the newest last-seen
// time among matching ended views, or zero when never seen.
func (r *Readers) Read(ctx context.Context, drive, lane string) (bool, time.Time, error) {
	readsTag := "reads:" + lane + "@" + drive
	var last time.Time
	for _, v := range r.views {
		matched := slices.Contains(v.Tags, readsTag)
		if !matched && v.Drive == drive && v.Lane != "" {
			var err error
			if matched, err = r.answers(ctx, v, lane); err != nil {
				return false, time.Time{}, err
			}
		}
		if !matched {
			continue
		}
		if v.Live {
			return true, time.Time{}, nil
		}
		if at := v.LastSeen(); at.After(last) {
			last = at
		}
	}
	newest, found, err := r.st.NewestOfLane(ctx, drive, lane)
	if err != nil {
		return false, time.Time{}, err
	}
	if found && newest.Origin != "" {
		return true, time.Time{}, nil
	}
	return false, last, nil
}

func (r *Readers) answers(ctx context.Context, v View, lane string) (bool, error) {
	if store.AnswersTo(v.Lane, lane) {
		return true, nil
	}
	key := [2]string{v.Drive, v.Lane}
	list, ok := r.aliases[key]
	if !ok {
		var err error
		list, err = r.st.ReaderAliases(ctx, v.Drive, v.Lane)
		if err != nil {
			return false, err
		}
		r.aliases[key] = list
	}
	return slices.Contains(list, lane), nil
}
