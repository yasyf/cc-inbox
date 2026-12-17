package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/yasyf/cc-inbox/internal/kinds"
)

// Pointer names a record by its identity on every node: the node that wrote
// it and that node's seq for it.
type Pointer struct {
	Origin string `json:"origin"`
	Seq    int64  `json:"seq"`
}

// Row is a record as it travels between nodes. Its re, resolves and also_resolves are
// pointers; Apply rewrites them to the receiving store's seqs. PathBody carries the
// text file its refs.path names, and PathFile and PathExt a binary one such as a
// PNG, byte for byte; Apply writes either to the receiving node's blobs, since
// that path exists only on the node that wrote the record.
type Row struct {
	Origin       string          `json:"origin"`
	OriginSeq    int64           `json:"origin_seq"`
	ID           string          `json:"id,omitempty"`
	Drive        string          `json:"drive"`
	Lane         string          `json:"lane"`
	Kind         kinds.Kind      `json:"kind"`
	At           time.Time       `json:"at"`
	Text         string          `json:"text"`
	Topic        string          `json:"topic,omitempty"`
	To           []string        `json:"to,omitempty"`
	Re           *Pointer        `json:"re,omitempty"`
	Resolves     *Pointer        `json:"resolves,omitempty"`
	AlsoResolves []Pointer       `json:"also_resolves,omitempty"`
	Refs         Refs            `json:"refs"`
	Fields       Fields          `json:"fields"`
	ExpiresAt    *time.Time      `json:"expires_at,omitempty"`
	Source       string          `json:"source"`
	Session      string          `json:"session,omitempty"`
	Body         json.RawMessage `json:"body,omitempty"`
	PathBody     string          `json:"path_body,omitempty"`
	PathFile     []byte          `json:"path_file,omitempty"`
	PathExt      string          `json:"path_ext,omitempty"`
}

func (r Row) carriesBody() bool {
	return r.PathBody != "" || r.PathFile != nil
}

// Receipt is the last change a transport channel applied completely from
// one origin, stored in the same transaction as that change's rows.
type Receipt struct {
	Channel  string `json:"channel"`
	Origin   string `json:"origin"`
	ChangeID string `json:"change_id"`
	Revision string `json:"revision"`
	Digest   string `json:"digest"`
}

// Applied counts what one Apply did: rows inserted, rows already present,
// replies held for a target that has not arrived, and held replies released.
type Applied struct {
	Inserted  int `json:"inserted"`
	Duplicate int `json:"duplicate"`
	Buffered  int `json:"buffered"`
	Released  int `json:"released"`
}

func (a *Applied) add(b Applied) {
	a.Inserted += b.Inserted
	a.Duplicate += b.Duplicate
	a.Buffered += b.Buffered
	a.Released += b.Released
}

const exportColumns = columns + ", re_origin, re_origin_seq, resolves_origin, resolves_origin_seq, COALESCE(also_resolves_origin, '')"

// Export returns origin's rows with origin_seq above since, oldest first,
// leaving out the digests compaction writes; limit 0 returns them all.
func (s *Store) Export(ctx context.Context, origin string, since int64, limit int) ([]Row, error) {
	q := "SELECT " + exportColumns + " FROM records WHERE origin = ? AND origin_seq > ? AND kind != ? ORDER BY origin_seq"
	if limit > 0 {
		q += fmt.Sprintf(" LIMIT %d", limit)
	}
	rows, err := s.db.QueryContext(ctx, q, origin, since, string(kinds.Digest))
	if err != nil {
		return nil, fmt.Errorf("export %s: %w", origin, err)
	}
	defer func() { _ = rows.Close() }()
	var out []Row
	for rows.Next() {
		row, err := s.scanExportRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// VisitDriveExports visits drive's non-digest rows in this store's order from
// the first record it took written at or after since; the zero since visits
// every row. A lane adds, at any age, the rows posted by or addressed to it,
// its stem, or the stem's generations, so a successor holds its predecessors'.
func (s *Store) VisitDriveExports(ctx context.Context, drive string, since time.Time, lane string, visit func(Row) error) error {
	from := "seq >= (SELECT MIN(seq) FROM records WHERE at >= ?)"
	params := []any{drive, string(kinds.Digest), string(kinds.Presence), since.UnixMilli()}
	if lane != "" {
		family, err := s.lanesAnswering(ctx, drive, slices.Compact([]string{lane, Stem(lane)}))
		if err != nil {
			return err
		}
		family = slices.Compact(slices.Sorted(slices.Values(family)))
		marks := placeholders(len(family))
		from = "seq IN (SELECT seq FROM records WHERE " + from + " UNION ALL SELECT seq FROM records WHERE drive = ? AND lane IN (" + marks + ") UNION ALL SELECT source_seq FROM record_recipients WHERE address IN (" + marks + "))"
		params = append(append(append(params, drive), toAny(family)...), toAny(family)...)
	}
	rows, err := s.db.QueryContext(ctx, "SELECT "+exportColumns+" FROM records WHERE drive = ? AND kind NOT IN (?, ?) AND "+from+" ORDER BY seq", params...)
	if err != nil {
		return fmt.Errorf("export %s: %w", drive, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		row, err := s.scanExportRow(rows)
		if err != nil {
			return err
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (s *Store) scanExportRow(row scanner) (Row, error) {
	var re, resolves Pointer
	var alsoOrigins string
	extra := exportScanner{row: row, tail: []any{&re.Origin, &re.Seq, &resolves.Origin, &resolves.Seq, &alsoOrigins}}
	r, err := s.scan(extra)
	if err != nil {
		return Row{}, err
	}
	var also []Pointer
	if alsoOrigins != "" {
		if err := json.Unmarshal([]byte(alsoOrigins), &also); err != nil {
			return Row{}, fmt.Errorf("decode also_resolves_origin of #%d: %w", r.Seq, err)
		}
	}
	body, file, err := pathBody(r.Refs.Path)
	if err != nil {
		return Row{}, err
	}
	var ext string
	if file != nil {
		ext = filepath.Ext(r.Refs.Path)
	}
	return Row{
		Origin: s.origin(r.Origin), OriginSeq: originSeq(r), ID: r.ID,
		Drive: r.Drive, Lane: r.Lane, Kind: r.Kind, At: r.At, Text: r.Text, Topic: r.Topic, To: r.To,
		Re: pointer(re), Resolves: pointer(resolves), AlsoResolves: also,
		Refs: r.Refs, Fields: r.Fields, ExpiresAt: r.ExpiresAt, Source: r.Source, Session: r.Session, Body: r.Body, PathBody: body, PathFile: file, PathExt: ext,
	}, nil
}

func pathBody(path string) (string, []byte, error) {
	if path == "" {
		return "", nil, nil
	}
	file, err := os.Open(path) //nolint:gosec // G304: the record names its own body file.
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, fmt.Errorf("read body file %s: %w", path, err)
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return "", nil, fmt.Errorf("read body file %s: %w", path, err)
	}
	if info.IsDir() {
		return "", nil, nil
	}
	raw, err := io.ReadAll(io.LimitReader(file, MaxFile+1))
	if err != nil {
		return "", nil, fmt.Errorf("read body file %s: %w", path, err)
	}
	if !utf8.Valid(raw) && len(raw) <= MaxFile {
		return "", raw, nil
	}
	if !utf8.Valid(raw) {
		return fmt.Sprintf("a %d KiB binary file, over the %d MiB a record carries; the whole file is %s on the node that wrote this record\n", info.Size()>>10, MaxFile>>20, path), nil, nil
	}
	if len(raw) <= MaxBody {
		return string(raw), nil, nil
	}
	cut := raw[:MaxBody]
	if line := bytes.LastIndexByte(cut, '\n'); line > 0 {
		cut = cut[:line+1]
	}
	for !utf8.Valid(cut) {
		cut = cut[:len(cut)-1]
	}
	return fmt.Sprintf("%s… cut at %d KiB of %d KiB; the whole file is %s on the node that wrote this record\n", cut, len(cut)>>10, info.Size()>>10, path), nil, nil
}

type exportScanner struct {
	row  scanner
	tail []any
}

func (e exportScanner) Scan(dest ...any) error {
	return e.row.Scan(append(dest, e.tail...)...)
}

func originSeq(r Record) int64 {
	if r.Origin == "" {
		return r.Seq
	}
	return r.OriginSeq
}

func pointer(p Pointer) *Pointer {
	if p.Origin == "" {
		return nil
	}
	return &p
}

// Apply ingests rows from other nodes in one transaction, after writing their
// bodies to this node's blobs. A row whose (origin, origin_seq) is already
// stored, or whose origin is this node, is a duplicate. A row whose re or
// resolves target has not arrived waits in pending until it does. The caller
// has already verified each row's provenance; Apply stores what it is given,
// keeping its time and source.
func (s *Store) Apply(ctx context.Context, rows []Row, receipt *Receipt) (Applied, error) {
	rows, err := s.blobbed(rows)
	if err != nil {
		return Applied{}, err
	}
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return Applied{}, fmt.Errorf("begin apply: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	ctx, closeStmts := withTxStmts(ctx, tx)
	defer closeStmts()
	a, err := s.applyRows(ctx, tx, rows, receipt)
	if err != nil {
		return Applied{}, err
	}
	closeStmts()
	if err := tx.Commit(); err != nil {
		return Applied{}, fmt.Errorf("commit apply: %w", err)
	}
	return a, nil
}

func (s *Store) applyRows(ctx context.Context, tx *sql.Tx, rows []Row, receipt *Receipt) (Applied, error) {
	var a Applied
	for _, row := range rows {
		if err := s.apply(ctx, tx, row, &a, false, nil, nil); err != nil {
			return Applied{}, err
		}
	}
	if receipt != nil {
		if _, err := tx.ExecContext(ctx, `INSERT INTO receipts (channel, origin, change_id, revision, digest) VALUES (?, ?, ?, ?, ?)
ON CONFLICT (channel, origin) DO UPDATE SET change_id = excluded.change_id, revision = excluded.revision, digest = excluded.digest`,
			receipt.Channel, receipt.Origin, receipt.ChangeID, receipt.Revision, receipt.Digest); err != nil {
			return Applied{}, fmt.Errorf("store receipt: %w", err)
		}
	}
	return a, nil
}

// Settle stores every row pending holds for a record in absent, which no node
// will send. A pointer to an absent record that this store neither holds nor
// holds in pending is stored unresolved: the row keeps the pointer's origin
// and origin_seq, and its re or resolves stays 0. A row waiting on an absent
// record still in pending is stored once that record is. Each transaction
// stores a page of held rows, and a row it stores releases the rows waiting on
// it in a later page; a Settle that stops partway keeps the pages it committed.
func (s *Store) Settle(ctx context.Context, absent []Pointer) (Applied, error) {
	gone := make(map[Pointer]bool, len(absent))
	for _, p := range absent {
		gone[p] = true
	}
	var a Applied
	for waiting := slices.Clone(absent); len(waiting) > 0; {
		var err error
		if waiting, err = s.settle(ctx, waiting, gone, &a); err != nil {
			return a, err
		}
	}
	return a, nil
}

func (s *Store) settle(ctx context.Context, waiting []Pointer, gone map[Pointer]bool, a *Applied) ([]Pointer, error) {
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin settle: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	ctx, closeStmts := withTxStmts(ctx, tx)
	defer closeStmts()
	settled := *a
	waiting, err = s.settlePage(ctx, tx, waiting, gone, &settled)
	if err != nil {
		return nil, err
	}
	closeStmts()
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit settle: %w", err)
	}
	*a = settled
	return waiting, nil
}

func (s *Store) settlePage(ctx context.Context, tx *sql.Tx, waiting []Pointer, gone map[Pointer]bool, a *Applied) ([]Pointer, error) {
	for budget := WritePage; budget > 0 && len(waiting) > 0; {
		held, err := s.releasePage(ctx, tx, waiting[0], budget)
		if err != nil {
			return nil, err
		}
		if len(held) < budget {
			waiting = waiting[1:]
		}
		budget -= max(1, len(held))
		var arrivals []Pointer
		for _, row := range held {
			if err := s.apply(ctx, tx, row, a, true, gone, &arrivals); err != nil {
				return nil, err
			}
		}
		waiting = append(waiting, arrivals...)
	}
	return waiting, nil
}

func (s *Store) releasePage(ctx context.Context, tx *sql.Tx, arrived Pointer, limit int) ([]Row, error) {
	rows, err := tx.QueryContext(ctx, "DELETE FROM pending WHERE rowid IN (SELECT rowid FROM pending WHERE wait_origin = ? AND wait_seq = ? LIMIT ?) RETURNING row", arrived.Origin, arrived.Seq, limit)
	if err != nil {
		return nil, fmt.Errorf("release replies to %s/%d: %w", arrived.Origin, arrived.Seq, err)
	}
	var held []Row
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("release replies to %s/%d: %w", arrived.Origin, arrived.Seq, err)
		}
		var row Row
		if err := json.Unmarshal([]byte(raw), &row); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("decode held reply: %w", err)
		}
		held = append(held, row)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("release replies to %s/%d: %w", arrived.Origin, arrived.Seq, err)
	}
	return held, nil
}

// Backfill ingests rows as Apply does and makes moves, in one transaction. The
// records it stores are backfill: a lane bound before them reads none stamped
// before it started as mail. A row it releases from pending is stored after
// them, so it reaches the lane as a row Apply stores does. A Backfill that
// starts where the last one ended extends that one's span.
func (s *Store) Backfill(ctx context.Context, rows []Row, moves []CursorMove) (Applied, error) {
	rows, err := s.blobbed(rows)
	if err != nil {
		return Applied{}, err
	}
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return Applied{}, fmt.Errorf("begin apply: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	ctx, closeStmts := withTxStmts(ctx, tx)
	defer closeStmts()
	a, span, err := s.backfillRows(ctx, tx, rows)
	if err != nil {
		return Applied{}, err
	}
	if _, err := s.write(ctx, tx, Write{Cursors: append(moves, span...)}); err != nil {
		return Applied{}, err
	}
	closeStmts()
	if err := tx.Commit(); err != nil {
		return Applied{}, fmt.Errorf("commit apply: %w", err)
	}
	return a, nil
}

func (s *Store) backfillRows(ctx context.Context, tx *sql.Tx, rows []Row) (Applied, []CursorMove, error) {
	var before int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) FROM records").Scan(&before); err != nil {
		return Applied{}, nil, fmt.Errorf("read the head before a backfill: %w", err)
	}
	var (
		a        Applied
		arrivals []Pointer
		span     []CursorMove
	)
	for _, row := range rows {
		if err := s.apply(ctx, tx, row, &a, false, nil, &arrivals); err != nil {
			return Applied{}, nil, err
		}
	}
	var after int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(seq), 0) FROM records").Scan(&after); err != nil {
		return Applied{}, nil, fmt.Errorf("read the head after a backfill: %w", err)
	}
	if after > before {
		extended, err := tx.ExecContext(ctx, "UPDATE cursors SET seq = ? WHERE name GLOB '"+backfillPrefix+"*' AND drive = '' AND seq = ?", after, before)
		if err != nil {
			return Applied{}, nil, fmt.Errorf("extend a backfill: %w", err)
		}
		n, err := extended.RowsAffected()
		if err != nil {
			return Applied{}, nil, fmt.Errorf("extend a backfill: %w", err)
		}
		if n == 0 {
			span = append(span, CursorMove{Name: backfillCursor(before), Seq: after, Exact: true})
		}
	}
	for _, p := range arrivals {
		if err := s.release(ctx, tx, p, &a, nil); err != nil {
			return Applied{}, nil, err
		}
	}
	return a, span, nil
}

func (s *Store) blobbed(rows []Row) ([]Row, error) {
	if !slices.ContainsFunc(rows, Row.carriesBody) {
		return rows, nil
	}
	out := slices.Clone(rows)
	for i, row := range out {
		if !row.carriesBody() {
			continue
		}
		path, err := s.rowBlob(row)
		if err != nil {
			return nil, fmt.Errorf("apply %s/%d: %w", row.Origin, row.OriginSeq, err)
		}
		out[i].Refs.Path, out[i].PathBody, out[i].PathFile, out[i].PathExt = path, "", nil, ""
	}
	return out, nil
}

func (s *Store) apply(ctx context.Context, tx *sql.Tx, row Row, a *Applied, released bool, absent map[Pointer]bool, arrivals *[]Pointer) error {
	if row.Origin == "" || row.OriginSeq <= 0 {
		return fmt.Errorf("apply: row has no origin identity (%q, %d)", row.Origin, row.OriginSeq)
	}
	if row.Origin == s.Self() {
		a.Duplicate++
		return nil
	}
	var known int
	if err := txQueryRow(ctx, tx, "SELECT (SELECT COUNT(*) FROM records WHERE origin = ? AND origin_seq = ?) + (SELECT COUNT(*) FROM pending WHERE origin = ? AND origin_seq = ?) + (SELECT COUNT(*) FROM aliases WHERE origin = ? AND origin_seq = ?) + (SELECT COUNT(*) FROM folded WHERE origin = ? AND origin_seq = ?)",
		row.Origin, row.OriginSeq, row.Origin, row.OriginSeq, row.Origin, row.OriginSeq, row.Origin, row.OriginSeq).Scan(&known); err != nil {
		return fmt.Errorf("apply %s/%d: %w", row.Origin, row.OriginSeq, err)
	}
	if known > 0 {
		a.Duplicate++
		return nil
	}
	if row.ID != "" {
		var same int64
		err := tx.QueryRowContext(ctx, "SELECT seq FROM records WHERE drive = ? AND id = ?", row.Drive, row.ID).Scan(&same)
		switch {
		case err == nil:
			if _, err := tx.ExecContext(ctx, "INSERT INTO aliases (origin, origin_seq, seq) VALUES (?, ?, ?)", row.Origin, row.OriginSeq, same); err != nil {
				return fmt.Errorf("alias %s/%d: %w", row.Origin, row.OriginSeq, err)
			}
			a.Duplicate++
			return s.arrive(ctx, tx, Pointer{Origin: row.Origin, Seq: row.OriginSeq}, a, absent, arrivals)
		case !errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("apply %s/%d: %w", row.Origin, row.OriginSeq, err)
		}
	}
	re, waiting, err := s.target(ctx, tx, row.Re, absent)
	if err != nil {
		return err
	}
	resolves, waitingResolves, err := s.target(ctx, tx, row.Resolves, absent)
	if err != nil {
		return err
	}
	if waiting == nil {
		waiting = waitingResolves
	}
	also := make([]int64, 0, len(row.AlsoResolves))
	for _, p := range row.AlsoResolves {
		seq, waitingAlso, err := s.target(ctx, tx, &p, absent)
		if err != nil {
			return err
		}
		if waiting == nil {
			waiting = waitingAlso
		}
		also = append(also, seq)
	}
	if waiting != nil {
		raw, _ := json.Marshal(row)
		if _, err := tx.ExecContext(ctx, "INSERT INTO pending (origin, origin_seq, wait_origin, wait_seq, row) VALUES (?, ?, ?, ?, ?)",
			row.Origin, row.OriginSeq, waiting.Origin, waiting.Seq, string(raw)); err != nil {
			return fmt.Errorf("buffer %s/%d: %w", row.Origin, row.OriginSeq, err)
		}
		if !released {
			a.Buffered++
		}
		return nil
	}
	refs := row.Refs
	if row.carriesBody() {
		path, err := s.rowBlob(row)
		if err != nil {
			return fmt.Errorf("apply %s/%d: %w", row.Origin, row.OriginSeq, err)
		}
		refs.Path = path
	}
	r := Record{
		Origin: row.Origin, OriginSeq: row.OriginSeq, ID: row.ID,
		Drive: row.Drive, Lane: row.Lane, Kind: row.Kind, At: row.At, Text: row.Text, Topic: row.Topic, To: row.To,
		Re: re, Resolves: resolves, Refs: refs, Fields: row.Fields, ExpiresAt: row.ExpiresAt, Source: row.Source, Session: row.Session, Body: row.Body,
		reOrigin: row.Re, resolvesOrigin: row.Resolves,
	}
	if len(also) > 0 {
		r.AlsoResolves, r.alsoOrigins = also, row.AlsoResolves
	}
	if _, err := s.insert(ctx, tx, r, Hash(r), nil); err != nil {
		return err
	}
	if row.Kind == kinds.Presence {
		var newer int
		if err := txQueryRow(ctx, tx, "SELECT COUNT(*) FROM records WHERE origin = ? AND kind = ? AND origin_seq > ?", row.Origin, string(kinds.Presence), row.OriginSeq).Scan(&newer); err != nil {
			return fmt.Errorf("check newer presence from %s: %w", row.Origin, err)
		}
		if newer == 0 {
			var p Presence
			if err := json.Unmarshal(row.Body, &p); err != nil {
				return fmt.Errorf("decode presence %s/%d: %w", row.Origin, row.OriginSeq, err)
			}
			p.Origin = row.Origin
			if err := s.applyPresence(ctx, tx, p); err != nil {
				return err
			}
		}
	}
	if released {
		a.Released++
	} else {
		a.Inserted++
	}
	return s.arrive(ctx, tx, Pointer{Origin: row.Origin, Seq: row.OriginSeq}, a, absent, arrivals)
}

func (s *Store) arrive(ctx context.Context, tx *sql.Tx, arrived Pointer, a *Applied, absent map[Pointer]bool, arrivals *[]Pointer) error {
	if arrivals != nil {
		*arrivals = append(*arrivals, arrived)
		return nil
	}
	return s.release(ctx, tx, arrived, a, absent)
}

func (s *Store) release(ctx context.Context, tx *sql.Tx, arrived Pointer, a *Applied, absent map[Pointer]bool) error {
	rows, err := tx.QueryContext(ctx, "DELETE FROM pending WHERE wait_origin = ? AND wait_seq = ? RETURNING row", arrived.Origin, arrived.Seq)
	if err != nil {
		return fmt.Errorf("release replies to %s/%d: %w", arrived.Origin, arrived.Seq, err)
	}
	var held []Row
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			_ = rows.Close()
			return fmt.Errorf("release replies to %s/%d: %w", arrived.Origin, arrived.Seq, err)
		}
		var row Row
		if err := json.Unmarshal([]byte(raw), &row); err != nil {
			_ = rows.Close()
			return fmt.Errorf("decode held reply: %w", err)
		}
		held = append(held, row)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("release replies to %s/%d: %w", arrived.Origin, arrived.Seq, err)
	}
	for _, row := range held {
		if err := s.apply(ctx, tx, row, a, true, absent, nil); err != nil {
			return err
		}
	}
	return nil
}

// Wait names a record a held row needs before it can be stored, and the
// drive the held row is on.
type Wait struct {
	Drive string
	Pointer
}

// Awaiting returns the records the rows Apply holds in pending still wait for.
func (s *Store) Awaiting(ctx context.Context) ([]Wait, error) {
	held, err := s.db.QueryContext(ctx, "SELECT DISTINCT json_extract(row, '$.drive'), wait_origin, wait_seq FROM pending")
	if err != nil {
		return nil, fmt.Errorf("read held rows: %w", err)
	}
	defer func() { _ = held.Close() }()
	var out []Wait
	for held.Next() {
		var w Wait
		if err := held.Scan(&w.Drive, &w.Origin, &w.Seq); err != nil {
			return nil, fmt.Errorf("scan held row: %w", err)
		}
		out = append(out, w)
	}
	return out, held.Err()
}

func (s *Store) target(ctx context.Context, tx *sql.Tx, p *Pointer, absent map[Pointer]bool) (int64, *Pointer, error) {
	if p == nil || p.Seq < 1 {
		return 0, nil, nil
	}
	if p.Origin == s.Self() {
		return p.Seq, nil, nil
	}
	var seq int64
	err := tx.QueryRowContext(ctx, "SELECT seq FROM records WHERE origin = ? AND origin_seq = ? UNION ALL SELECT seq FROM aliases WHERE origin = ? AND origin_seq = ? LIMIT 1", p.Origin, p.Seq, p.Origin, p.Seq).Scan(&seq)
	switch {
	case err == nil:
		return seq, nil, nil
	case !errors.Is(err, sql.ErrNoRows):
		return 0, nil, fmt.Errorf("resolve %s/%d: %w", p.Origin, p.Seq, err)
	case !absent[*p]:
		return 0, p, nil
	}
	var held int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM pending WHERE origin = ? AND origin_seq = ?", p.Origin, p.Seq).Scan(&held); err != nil {
		return 0, nil, fmt.Errorf("resolve %s/%d: %w", p.Origin, p.Seq, err)
	}
	if held > 0 {
		return 0, p, nil
	}
	return 0, nil, nil
}

func pointerOrigin(p *Pointer) string {
	if p == nil {
		return ""
	}
	return p.Origin
}

func pointerSeq(p *Pointer) int64 {
	if p == nil {
		return 0
	}
	return p.Seq
}

// Receipt reads the receipt channel last stored for origin.
func (s *Store) Receipt(ctx context.Context, channel, origin string) (Receipt, bool, error) {
	r := Receipt{Channel: channel, Origin: origin}
	err := s.db.QueryRowContext(ctx, "SELECT change_id, revision, digest FROM receipts WHERE channel = ? AND origin = ?", channel, origin).Scan(&r.ChangeID, &r.Revision, &r.Digest)
	if errors.Is(err, sql.ErrNoRows) {
		return Receipt{}, false, nil
	}
	if err != nil {
		return Receipt{}, false, fmt.Errorf("read receipt %s/%s: %w", channel, origin, err)
	}
	return r, true, nil
}

// Ack records that peer holds this node's rows through originSeq. A
// watermark only rises.
func (s *Store) Ack(ctx context.Context, peer string, originSeq int64) error {
	if _, err := s.rw.ExecContext(ctx, `INSERT INTO watermarks (peer, origin_seq) VALUES (?, ?)
ON CONFLICT (peer) DO UPDATE SET origin_seq = MAX(origin_seq, excluded.origin_seq)`, peer, originSeq); err != nil {
		return fmt.Errorf("ack %s: %w", peer, err)
	}
	return nil
}

// Watermarks maps each peer to the highest of this node's origin_seqs it acked.
func (s *Store) Watermarks(ctx context.Context) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT peer, origin_seq FROM watermarks")
	if err != nil {
		return nil, fmt.Errorf("read watermarks: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]int64{}
	for rows.Next() {
		var (
			peer string
			seq  int64
		)
		if err := rows.Scan(&peer, &seq); err != nil {
			return nil, fmt.Errorf("scan watermark: %w", err)
		}
		out[peer] = seq
	}
	return out, rows.Err()
}

// ForgetPeer drops what this node holds for a peer that left: its watermark,
// so compaction no longer waits on it, and its replicated sessions and claims.
func (s *Store) ForgetPeer(ctx context.Context, peer string) error {
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("forget %s: %w", peer, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := forget(ctx, tx, peer); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("forget %s: %w", peer, err)
	}
	return nil
}

func forget(ctx context.Context, tx *sql.Tx, peer string) error {
	for _, q := range []string{"DELETE FROM watermarks WHERE peer = ?", "DELETE FROM sessions WHERE origin = ?", "DELETE FROM claims WHERE origin = ?"} {
		if _, err := tx.ExecContext(ctx, q, peer); err != nil {
			return fmt.Errorf("forget %s: %w", peer, err)
		}
	}
	return nil
}

// CompactedThrough is the highest of this node's origin_seqs compaction has
// folded; an Export from below it cannot be complete, so a peer that far
// behind needs a snapshot.
func (s *Store) CompactedThrough(ctx context.Context) (int64, error) {
	var seq int64
	err := s.db.QueryRowContext(ctx, "SELECT value FROM meta WHERE key = 'compacted_through'").Scan(&seq)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("read compacted-through: %w", err)
	}
	return seq, nil
}

func (s *Store) compactionFloor(ctx context.Context) (int64, bool, error) {
	var floor sql.NullInt64
	if err := s.db.QueryRowContext(ctx, "SELECT MIN(origin_seq) FROM watermarks").Scan(&floor); err != nil {
		return 0, false, fmt.Errorf("read compaction floor: %w", err)
	}
	return floor.Int64, floor.Valid, nil
}
