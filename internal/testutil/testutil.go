package testutil

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/yasyf/cc-inbox/internal/store"
)

type Clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func Store(t *testing.T) (*store.Store, *Clock) {
	t.Helper()
	st, err := store.Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	c := &Clock{now: time.Date(2026, 10, 4, 22, 0, 0, 0, time.UTC)}
	st.Now = c.Now
	return st, c
}

func Post(t *testing.T, st *store.Store, r store.Record) store.Record {
	t.Helper()
	if r.Drive == "" {
		r.Drive = "d"
	}
	if r.Lane == "" {
		r.Lane = "lane-a"
	}
	got, _, err := st.Post(context.Background(), r, 0)
	if err != nil {
		t.Fatalf("Post(%+v) error = %v", r, err)
	}
	return got
}

// PostAll inserts records in bounded PostAll transactions using the same
// default drive and lane as Post.
func PostAll(t *testing.T, st *store.Store, records []store.Record) []store.Record {
	t.Helper()
	const batch = 250
	out := make([]store.Record, 0, len(records))
	for start := 0; start < len(records); start += batch {
		end := min(start+batch, len(records))
		chunk := make([]store.Record, end-start)
		for i, r := range records[start:end] {
			if r.Drive == "" {
				r.Drive = "d"
			}
			if r.Lane == "" {
				r.Lane = "lane-a"
			}
			chunk[i] = r
		}
		posted, err := st.PostAll(context.Background(), nil, chunk, 0, st.Now())
		if err != nil {
			t.Fatalf("PostAll(%d..%d) error = %v", start, end, err)
		}
		for _, p := range posted {
			out = append(out, p.Record)
		}
	}
	return out
}

func VariableLimit(ctx context.Context, t *testing.T, st *store.Store) int {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(st.HomeDir(), "inbox.db")+"?_pragma=busy_timeout(10000)")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	limit, err := sqlite.Limit(conn, sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, -1)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("modernc.org/sqlite binds at most %d variables per statement", limit)
	return limit
}
