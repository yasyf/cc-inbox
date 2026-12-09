package cli_test

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/yasyf/cc-inbox/internal/store"
)

type nativeTailSet struct {
	seq int64
	set string
}

func seedNativeTailFixture(t *testing.T, tx *sql.Tx, node string) {
	t.Helper()
	const at = 4102444800000
	for i, row := range []struct {
		drive, lane, kind, recipients string
		also                          any
		resolves                      int64
		refs                          string
	}{
		{"d", "root", "ask", `["api"]`, nil, 0, `{}`},
		{"f", "api", "note", `["peer:reader"]`, nil, 0, `{}`},
		{"x", "irrelevant", "note", `["peer:other"]`, `[900001]`, 0, `{}`},
		{"d", "api", "note", `[]`, nil, 0, `{"stacks":["p/e"]}`},
		{"f", "api", "note", `["` + store.PeerAddressOn(node, "reader") + `"]`, nil, 0, `{}`},
		{"f", "api", "note", `["api@d"]`, nil, 0, `{}`},
		{"f", "api", "done", `[]`, nil, 1, `{}`},
		{"f", "api", "note", `["root@d"]`, nil, 0, `{}`},
		{"d", "api", "ask", `[]`, nil, 0, `{}`},
		{"f", "api", "done", `[]`, `[9]`, 4, `{}`},
		{"x", "irrelevant", "note", `["peer:other"]`, `[900002]`, 900003, `{}`},
		{"d", "root", "note", `[]`, nil, 0, `{}`},
		{"d", "root", "note", `["peer:reader"]`, nil, 0, `{"stacks":["p/e"]}`},
		{"x", "irrelevant", "note", `["someone"]`, nil, 0, `{}`},
		{"d", "api", "note", `[]`, nil, 0, `{}`},
	} {
		res, err := tx.Exec(`INSERT INTO records (drive, lane, kind, at, text, recipients, also_resolves, resolves, refs, source, hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'post', ?)`,
			row.drive, row.lane, row.kind, at, fmt.Sprintf("fixture %d", i+1), row.recipients, row.also, row.resolves, row.refs, fmt.Sprintf("fixture-%d", i+1))
		if err != nil {
			t.Fatal(err)
		}
		if seq, err := res.LastInsertId(); err != nil || seq != int64(i+1) {
			t.Fatalf("fixture seq = %d, %v; want %d", seq, err, i+1)
		}
	}
	if _, err := tx.Exec("UPDATE records SET origin = 'feedfacefeedface', origin_seq = seq WHERE seq >= 12"); err != nil {
		t.Fatal(err)
	}
}

func nativeTailForbidWrites(t *testing.T, fixture nativeTailFixture) {
	t.Helper()
	rows, err := fixture.db.QueryContext(t.Context(), "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	for i, name := range names {
		for _, operation := range []string{"INSERT", "UPDATE", "DELETE"} {
			query := fmt.Sprintf("CREATE TRIGGER native_write_%d_%s BEFORE %s ON %q BEGIN SELECT RAISE(FAIL,'native tail attempted a state write'); END", i, operation, operation, name)
			if _, err := fixture.db.ExecContext(t.Context(), query); err != nil {
				t.Fatal(err)
			}
		}
	}
}
