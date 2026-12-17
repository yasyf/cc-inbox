package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/version"
)

const (
	MaxText     = 400
	MaxBody     = 64 << 10
	MaxFile     = 8 << 20
	DedupWindow = 10 * time.Minute
	wordSlack   = 40
	DBFile      = "inbox.db"
)

// WireFormat versions the JSON encoding of the rows and presence a mesh change
// carries; SchemaFingerprint folds it in so a peer encoding them differently is refused.
const WireFormat = 4

var migrations = []string{
	`CREATE TABLE IF NOT EXISTS records (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	drive TEXT NOT NULL,
	lane TEXT NOT NULL,
	kind TEXT NOT NULL,
	at INTEGER NOT NULL,
	text TEXT NOT NULL,
	topic TEXT NOT NULL DEFAULT '',
	recipients TEXT NOT NULL DEFAULT '[]',
	re INTEGER NOT NULL DEFAULT 0,
	refs TEXT NOT NULL DEFAULT '{}',
	fields TEXT NOT NULL DEFAULT '{}',
	expires_at INTEGER,
	source TEXT NOT NULL,
	hash TEXT NOT NULL,
	line_hash TEXT
);
CREATE INDEX IF NOT EXISTS records_drive_seq ON records(drive, seq);
CREATE INDEX IF NOT EXISTS records_drive_kind ON records(drive, kind, seq);
CREATE INDEX IF NOT EXISTS records_hash ON records(hash, at);
CREATE UNIQUE INDEX IF NOT EXISTS records_line_hash ON records(line_hash) WHERE line_hash IS NOT NULL;
CREATE TABLE IF NOT EXISTS cursors (
	name TEXT NOT NULL,
	drive TEXT NOT NULL,
	seq INTEGER NOT NULL,
	PRIMARY KEY (name, drive)
);
CREATE TABLE IF NOT EXISTS sessions (
	session TEXT PRIMARY KEY,
	drive TEXT NOT NULL,
	root INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS imports (
	path TEXT PRIMARY KEY,
	drive TEXT NOT NULL,
	lane TEXT NOT NULL,
	offset INTEGER NOT NULL
);`,
	`ALTER TABLE imports ADD COLUMN inode INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE records ADD COLUMN resolves INTEGER NOT NULL DEFAULT 0;
CREATE INDEX records_resolves ON records(drive, resolves) WHERE resolves != 0;
UPDATE records SET refs = json_set(json_remove(refs, '$.pr'), '$.prs', json_array(json_extract(refs, '$.pr'))) WHERE json_extract(refs, '$.pr') IS NOT NULL;
UPDATE records SET refs = json_set(json_remove(refs, '$.build'), '$.builds', json_array(json_extract(refs, '$.build'))) WHERE json_extract(refs, '$.build') IS NOT NULL;
UPDATE records SET refs = json_set(refs, '$.prs', (SELECT json_group_array(value) FROM (SELECT value FROM json_each(records.refs, '$.prs') UNION SELECT value FROM json_each(records.fields, '$.stack') ORDER BY value))), fields = json_remove(fields, '$.stack') WHERE json_extract(fields, '$.stack') IS NOT NULL;
UPDATE records SET fields = json_set(json_remove(fields, '$.env'), '$.envs', json_array(json_extract(fields, '$.env'))) WHERE json_extract(fields, '$.env') IS NOT NULL`,
	`ALTER TABLE imports ADD COLUMN parser INTEGER NOT NULL DEFAULT 0`,
	`ALTER TABLE sessions ADD COLUMN lane TEXT NOT NULL DEFAULT ''`,
	`CREATE TABLE lines (hash TEXT PRIMARY KEY) WITHOUT ROWID;
INSERT INTO lines SELECT line_hash FROM records WHERE line_hash IS NOT NULL`,
	`ALTER TABLE sessions ADD COLUMN role TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN description TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN tags TEXT NOT NULL DEFAULT '[]';
ALTER TABLE sessions ADD COLUMN cwd TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN repo TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN worktree TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN branch TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN remote TEXT NOT NULL DEFAULT '';
ALTER TABLE sessions ADD COLUMN pid INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN pid_started INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN env TEXT NOT NULL DEFAULT '{}';
ALTER TABLE sessions ADD COLUMN announced_at INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN seen_at INTEGER NOT NULL DEFAULT 0`,
	`CREATE TABLE claims (
	session TEXT NOT NULL,
	rel TEXT NOT NULL,
	kind TEXT NOT NULL,
	key TEXT NOT NULL,
	at INTEGER NOT NULL,
	PRIMARY KEY (session, rel, kind, key)
);
CREATE INDEX claims_ref ON claims(kind, key)`,
	`ALTER TABLE sessions ADD COLUMN superseded INTEGER NOT NULL DEFAULT 0`,
	`CREATE TABLE sessions_by_agent (
	session TEXT NOT NULL,
	agent TEXT NOT NULL DEFAULT '',
	agent_name TEXT NOT NULL DEFAULT '',
	drive TEXT NOT NULL,
	root INTEGER NOT NULL,
	lane TEXT NOT NULL DEFAULT '',
	role TEXT NOT NULL DEFAULT '',
	description TEXT NOT NULL DEFAULT '',
	tags TEXT NOT NULL DEFAULT '[]',
	cwd TEXT NOT NULL DEFAULT '',
	repo TEXT NOT NULL DEFAULT '',
	worktree TEXT NOT NULL DEFAULT '',
	branch TEXT NOT NULL DEFAULT '',
	remote TEXT NOT NULL DEFAULT '',
	pid INTEGER NOT NULL DEFAULT 0,
	pid_started INTEGER NOT NULL DEFAULT 0,
	env TEXT NOT NULL DEFAULT '{}',
	announced_at INTEGER NOT NULL DEFAULT 0,
	seen_at INTEGER NOT NULL DEFAULT 0,
	superseded INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (session, agent)
);
INSERT INTO sessions_by_agent (session, drive, root, lane, role, description, tags, cwd, repo, worktree, branch, remote, pid, pid_started, env, announced_at, seen_at, superseded)
SELECT session, drive, root, lane, role, description, tags, cwd, repo, worktree, branch, remote, pid, pid_started, env, announced_at, seen_at, superseded FROM sessions;
DROP TABLE sessions;
ALTER TABLE sessions_by_agent RENAME TO sessions;
CREATE TABLE claims_by_agent (
	session TEXT NOT NULL,
	agent TEXT NOT NULL DEFAULT '',
	rel TEXT NOT NULL,
	kind TEXT NOT NULL,
	key TEXT NOT NULL,
	at INTEGER NOT NULL,
	PRIMARY KEY (session, agent, rel, kind, key)
);
INSERT INTO claims_by_agent (session, rel, kind, key, at) SELECT session, rel, kind, key, at FROM claims;
DROP TABLE claims;
ALTER TABLE claims_by_agent RENAME TO claims;
CREATE INDEX claims_ref ON claims(kind, key)`,
	`ALTER TABLE records ADD COLUMN origin TEXT NOT NULL DEFAULT '';
ALTER TABLE records ADD COLUMN origin_seq INTEGER NOT NULL DEFAULT 0;
ALTER TABLE records ADD COLUMN id TEXT;
ALTER TABLE records ADD COLUMN body TEXT;
ALTER TABLE records ADD COLUMN re_origin TEXT NOT NULL DEFAULT '';
ALTER TABLE records ADD COLUMN re_origin_seq INTEGER NOT NULL DEFAULT 0;
ALTER TABLE records ADD COLUMN resolves_origin TEXT NOT NULL DEFAULT '';
ALTER TABLE records ADD COLUMN resolves_origin_seq INTEGER NOT NULL DEFAULT 0;
UPDATE records SET origin = {self}, origin_seq = seq,
	re_origin = CASE WHEN re = 0 THEN '' ELSE {self} END, re_origin_seq = re,
	resolves_origin = CASE WHEN resolves = 0 THEN '' ELSE {self} END, resolves_origin_seq = resolves;
CREATE UNIQUE INDEX records_origin ON records(origin, origin_seq);
CREATE UNIQUE INDEX records_id ON records(drive, id) WHERE id IS NOT NULL;
CREATE TRIGGER records_identity AFTER INSERT ON records
WHEN NEW.origin_seq = 0 OR (NEW.re != 0 AND NEW.re_origin = '') OR (NEW.resolves != 0 AND NEW.resolves_origin = '')
BEGIN
UPDATE records SET
	origin_seq = CASE WHEN NEW.origin_seq = 0 THEN NEW.seq ELSE NEW.origin_seq END,
	re_origin = CASE WHEN NEW.re = 0 OR NEW.re_origin != '' THEN NEW.re_origin ELSE COALESCE((SELECT t.origin FROM records t WHERE t.seq = NEW.re), NEW.origin) END,
	re_origin_seq = CASE WHEN NEW.re = 0 OR NEW.re_origin != '' THEN NEW.re_origin_seq ELSE COALESCE((SELECT t.origin_seq FROM records t WHERE t.seq = NEW.re), NEW.re) END,
	resolves_origin = CASE WHEN NEW.resolves = 0 OR NEW.resolves_origin != '' THEN NEW.resolves_origin ELSE COALESCE((SELECT t.origin FROM records t WHERE t.seq = NEW.resolves), NEW.origin) END,
	resolves_origin_seq = CASE WHEN NEW.resolves = 0 OR NEW.resolves_origin != '' THEN NEW.resolves_origin_seq ELSE COALESCE((SELECT t.origin_seq FROM records t WHERE t.seq = NEW.resolves), NEW.resolves) END
WHERE seq = NEW.seq;
END;
ALTER TABLE sessions ADD COLUMN origin TEXT NOT NULL DEFAULT '';
UPDATE sessions SET origin = {self};
ALTER TABLE claims ADD COLUMN origin TEXT NOT NULL DEFAULT '';
UPDATE claims SET origin = {self};
CREATE TABLE receipts (
	channel TEXT NOT NULL,
	origin TEXT NOT NULL,
	change_id TEXT NOT NULL,
	revision TEXT NOT NULL,
	digest TEXT NOT NULL,
	PRIMARY KEY (channel, origin)
);
CREATE TABLE watermarks (peer TEXT PRIMARY KEY, origin_seq INTEGER NOT NULL);
CREATE TABLE members (
	node TEXT PRIMARY KEY,
	public_key BLOB NOT NULL,
	tier TEXT NOT NULL,
	via TEXT NOT NULL,
	host TEXT NOT NULL DEFAULT '',
	by TEXT NOT NULL,
	at INTEGER NOT NULL
);
CREATE TABLE pending (
	origin TEXT NOT NULL,
	origin_seq INTEGER NOT NULL,
	wait_origin TEXT NOT NULL,
	wait_seq INTEGER NOT NULL,
	row TEXT NOT NULL,
	PRIMARY KEY (origin, origin_seq)
);
CREATE INDEX pending_wait ON pending(wait_origin, wait_seq);
CREATE TABLE aliases (origin TEXT NOT NULL, origin_seq INTEGER NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (origin, origin_seq));
CREATE TABLE folded (origin TEXT NOT NULL, origin_seq INTEGER NOT NULL, PRIMARY KEY (origin, origin_seq)) WITHOUT ROWID;
CREATE TABLE meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
INSERT INTO meta (key, value) SELECT 'compacted_through', MAX(seq) FROM records WHERE kind = 'digest' HAVING MAX(seq) IS NOT NULL`,
	`ALTER TABLE records ADD COLUMN also_resolves TEXT;
ALTER TABLE records ADD COLUMN also_resolves_origin TEXT`,
	`CREATE INDEX sessions_lane ON sessions(origin, drive, lane)`,
	`ALTER TABLE sessions ADD COLUMN parent TEXT NOT NULL DEFAULT ''`,
	`CREATE TABLE members_v15 (
	node TEXT PRIMARY KEY,
	public_key BLOB NOT NULL,
	name TEXT NOT NULL DEFAULT ''
);
INSERT INTO members_v15 (node, public_key, name)
SELECT node, public_key, '' FROM members;
CREATE TABLE mesh_members (
	mesh TEXT NOT NULL,
	node TEXT NOT NULL,
	tier TEXT NOT NULL,
	via TEXT NOT NULL,
	by TEXT NOT NULL,
	at INTEGER NOT NULL,
	PRIMARY KEY (mesh, node)
);
CREATE INDEX mesh_members_node ON mesh_members(node);
INSERT INTO mesh_members (mesh, node, tier, via, by, at)
SELECT 'default', node, tier, via, by, at FROM members;
DROP TABLE members;
ALTER TABLE members_v15 RENAME TO members;
ALTER TABLE records ADD COLUMN session TEXT NOT NULL DEFAULT ''`,
}

var (
	ErrTextTooLong = errors.New("text exceeds 400 characters; write the body to a file and run `cci post --lane <lane> --kind <kind> --path <file>`, which posts the file's first line as the text")
	ErrNoDrive     = errors.New("no drive: pass --drive or run `cci drive use <drive>`")
)

type Refs struct {
	Path    string   `json:"path,omitempty"`
	CCN     string   `json:"ccn,omitempty"`
	URL     string   `json:"url,omitempty"`
	Board   string   `json:"board,omitempty"`
	PRs     []PR     `json:"prs,omitempty"`
	Builds  []string `json:"builds,omitempty"`
	Stacks  []string `json:"stacks,omitempty"`
	Targets []string `json:"targets,omitempty"`
	Lanes   []string `json:"lanes,omitempty"`
}

type Census struct {
	N           int      `json:"n"`
	Denominator int      `json:"denominator"`
	Head        string   `json:"head,omitempty"`
	Drift       int      `json:"drift"`
	StacksClean []string `json:"stacks_clean,omitempty"`
}

type Fields struct {
	Attrs   map[string]string `json:"attrs,omitempty"`
	Envs    []string          `json:"envs,omitempty"`
	Mode    string            `json:"mode,omitempty"`
	Outcome string            `json:"outcome,omitempty"`
	Commit  string            `json:"commit,omitempty"`
	Census  *Census           `json:"census,omitempty"`
	Counts  map[string]int    `json:"counts,omitempty"`
}

type Record struct {
	Seq          int64           `json:"seq"`
	Origin       string          `json:"origin,omitempty"`
	OriginSeq    int64           `json:"origin_seq,omitempty"`
	ID           string          `json:"id,omitempty"`
	Drive        string          `json:"drive"`
	Lane         string          `json:"lane"`
	Kind         kinds.Kind      `json:"kind"`
	At           time.Time       `json:"at"`
	Text         string          `json:"text"`
	Topic        string          `json:"topic,omitempty"`
	To           []string        `json:"to,omitempty"`
	Re           int64           `json:"re,omitempty"`
	Resolves     int64           `json:"resolves,omitempty"`
	AlsoResolves []int64         `json:"also_resolves,omitempty"`
	Refs         Refs            `json:"refs"`
	Fields       Fields          `json:"fields"`
	ExpiresAt    *time.Time      `json:"expires_at,omitempty"`
	Source       string          `json:"source"`
	Session      string          `json:"session,omitempty"`
	Body         json.RawMessage `json:"body,omitempty"`
	Status       string          `json:"status,omitempty"`
	Stem         string          `json:"stem,omitempty"`
	Num          string          `json:"num,omitempty"`
	ReNum        string          `json:"-"`
	CloseNums    []string        `json:"-"`

	alsoOrigins              []Pointer
	reOrigin, resolvesOrigin *Pointer
}

// Name is how every node names r, or its local seq for a record no store numbered.
func (r Record) Name() string {
	if r.Num == "" {
		return fmt.Sprintf("#%d", r.Seq)
	}
	return r.Num
}

// ReName names the record r answers, followed by the alias it was given as.
func (r Record) ReName() string {
	name := r.ReNum
	if name == "" {
		name = fmt.Sprintf("#%d", r.Re)
	}
	return withAlias(name, r.Fields.Attrs[ReAliasAttr])
}

// CloseNames names the records r resolves, each followed by the alias it was given as.
func (r Record) CloseNames() []string {
	closes := r.Closes()
	out := make([]string, len(closes))
	for i, seq := range closes {
		out[i] = fmt.Sprintf("#%d", seq)
		if r.CloseNums != nil {
			out[i] = r.CloseNums[i]
		}
		out[i] = withAlias(out[i], r.Fields.Attrs[ResolvesAliasAttr(i)])
	}
	return out
}

func (r Record) Closes() []int64 {
	if r.Resolves == 0 {
		return nil
	}
	return append([]int64{r.Resolves}, r.AlsoResolves...)
}

func (r Record) Tracked() bool {
	return !strings.HasPrefix(r.Source, "import:") || len(r.Refs.Stacks) > 0 || len(r.Refs.Targets) > 0
}

// BeforeCursorMove runs fn before any cursor moves. A daemon that runs a client's
// command uses it so a cursor never passes output the client has not written.
func (s *Store) BeforeCursorMove(fn func(context.Context) error) {
	s.beforeCursorMove = fn
}

type Store struct {
	beforeCursorMove func(context.Context) error

	db     *sql.DB
	rw     *sql.DB
	home   string
	node   node.Node
	owner  bool
	writer Writer
	feed   Feed
	moved  *Migration
	Now    func() time.Time
	floors *sinceFloors
	reads  *servedModel
}

// Migration is the schema upgrade an initializer ran on a store that already
// held data, and how long it held the store's writer.
type Migration struct {
	From int
	To   int
	Took time.Duration
}

func Home() (string, error) {
	if h := os.Getenv("CCI_HOME"); h != "" {
		return h, nil
	}
	dir, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home: %w", err)
	}
	return filepath.Join(dir, ".cc-inbox"), nil
}

const busyTimeout = time.Minute

// ClientBudget bounds how long Connect waits on a store whose caller set no deadline.
const ClientBudget = 30 * time.Second

var (
	// ErrNeedsInit reports a store whose schema an initializer must bring
	// current before a client can use it; Connect never migrates.
	ErrNeedsInit = errors.New("cci store needs initialization")
	// ErrBusy reports a store another process held past the caller's deadline.
	ErrBusy = errors.New("cci store is busy")
	// ErrFailed reports a write SQLite failed in the store itself, such as on a
	// corrupt or full file, rather than for anything the write holds.
	ErrFailed = errors.New("cci store failed the write")
)

// Open opens home as its initializer: it migrates a store that is not current
// in one immediate transaction that rereads the schema version first, so a
// concurrent initializer waits on SQLite's writer and then finds it current.
func Open(ctx context.Context, home string) (*Store, error) {
	s, err := openDB(home, busyTimeout)
	if err != nil {
		return nil, err
	}
	err = s.initialize(ctx)
	for _, pause := range openRetries {
		if !Busy(err) {
			break
		}
		if err = sleep(ctx, pause); err == nil {
			err = s.initialize(ctx)
		}
	}
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

// Connect opens home as a client: it reads the last committed schema, waits
// for SQLite's writer only until ctx's deadline, or ClientBudget when ctx
// has none, then fails with ErrBusy, and returns ErrNeedsInit for a store an
// initializer has not brought current. Its reads run on a read-only handle,
// so a client that only reads never checkpoints the log or takes the
// database's exclusive lock when it closes.
func Connect(ctx context.Context, home string) (*Store, error) {
	if _, err := os.Stat(filepath.Join(home, DBFile)); errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNeedsInit
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, ClientBudget)
		defer cancel()
	}
	deadline, _ := ctx.Deadline()
	busy := min(time.Until(deadline), busyTimeout)
	s, err := openDB(home, busy)
	if err != nil {
		return nil, err
	}
	if s.db, err = sql.Open("sqlite", storeDSN(home, int(busy.Milliseconds()))+"&mode=ro"); err != nil {
		_ = s.rw.Close()
		return nil, fmt.Errorf("open store reader: %w", err)
	}
	if err := s.connect(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func openDB(home string, busy time.Duration) (*Store, error) {
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, fmt.Errorf("create %s: %w", home, err)
	}
	n, err := node.Load(home)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", storeDSN(home, int(busy.Milliseconds())))
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	return &Store{db: db, rw: db, home: home, node: n, owner: true, Now: time.Now, floors: &sinceFloors{}, reads: &servedModel{}}, nil
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

var openRetries = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}

// Busy reports whether err is ErrBusy or SQLite's busy error: another process
// held the store past the caller's wait.
func Busy(err error) bool {
	var locked *sqlite.Error
	return errors.Is(err, ErrBusy) || errors.As(err, &locked) && locked.Code()&0xff == sqlite3.SQLITE_BUSY
}

// Unstored reports whether err means the store did not take a write that a
// later try can store: another process held it, SQLite failed in the store
// itself, its writer did not confirm the write, or the caller's deadline
// passed. A write SQLite refused for what it holds, such as a constraint it
// breaks, fails the same way on every try, so it is not unstored.
func Unstored(err error) bool {
	var failed *sqlite.Error
	if errors.As(err, &failed) {
		switch failed.Code() & 0xff {
		case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_NOMEM, sqlite3.SQLITE_READONLY, sqlite3.SQLITE_INTERRUPT, sqlite3.SQLITE_IOERR,
			sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_FULL, sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_PROTOCOL, sqlite3.SQLITE_NOTADB:
			return true
		}
	}
	return errors.Is(err, ErrBusy) || errors.Is(err, ErrFailed) || errors.Is(err, ErrUnconfirmed) || errors.Is(err, context.DeadlineExceeded)
}

func storeDSN(home string, timeoutMS int) string {
	return fmt.Sprintf("file:%s?_pragma=page_size(1024)&_pragma=busy_timeout(%d)&_pragma=synchronous(NORMAL)&_pragma=mmap_size(2147418112)&_pragma=cache_size(-16384)&_pragma=journal_size_limit(16777216)&_txlock=immediate", filepath.Join(home, DBFile), timeoutMS)
}

func (s *Store) connect(ctx context.Context) error {
	schema, current, err := s.current(ctx)
	switch {
	case Busy(err) || err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
		return fmt.Errorf("%w: %w", ErrBusy, err)
	case err != nil:
		return err
	case current:
		return nil
	case schema > len(migrations):
		return newerSchema(schema)
	}
	return ErrNeedsInit
}

func (s *Store) initialize(ctx context.Context) error {
	schema, current, err := s.current(ctx)
	if err != nil || current {
		return err
	}
	started := time.Now()
	if _, err := s.rw.ExecContext(ctx, "PRAGMA journal_mode = WAL"); err != nil {
		return fmt.Errorf("set journal mode: %w", err)
	}
	migrated, err := s.migrate(ctx)
	if err != nil {
		return err
	}
	if migrated && schema > 0 {
		s.moved = &Migration{From: schema, To: len(migrations), Took: time.Since(started)}
	}
	return nil
}

// Migrated reports the migration Open ran on this store, if it ran one on a
// store that already held data.
func (s *Store) Migrated() (Migration, bool) {
	if s.moved == nil {
		return Migration{}, false
	}
	return *s.moved, true
}

func (s *Store) current(ctx context.Context) (int, bool, error) {
	var schema int
	if err := s.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&schema); err != nil {
		return 0, false, fmt.Errorf("read schema version: %w", err)
	}
	var journal string
	if err := s.db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&journal); err != nil {
		return schema, false, fmt.Errorf("read journal mode: %w", err)
	}
	if schema != len(migrations) || journal != "wal" {
		return schema, false, nil
	}
	present, err := queryIndexesPresent(ctx, s.db)
	return schema, present, err
}

func newerSchema(schema int) error {
	return fmt.Errorf("store schema %d is newer than this cci %s (schema %d); upgrade it with: %s", schema, version.String(), len(migrations), version.UpgradeCommand())
}

func (s *Store) Close() error {
	var errs []error
	if w, ok := s.writer.(io.Closer); ok {
		errs = append(errs, w.Close())
	}
	if s.rw != s.db {
		errs = append(errs, s.rw.Close())
	}
	return errors.Join(append(errs, s.db.Close())...)
}

func (s *Store) HomeDir() string {
	return s.home
}

// SchemaFingerprint names the store schema and wire format this binary
// writes: the hex SHA-256 of its migrations and WireFormat, so two nodes
// replicate only when both match.
func (s *Store) SchemaFingerprint() string {
	return fingerprint(migrations, WireFormat)
}

func fingerprint(migrations []string, wire int) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00wire %d", strings.Join(migrations, "\x00"), wire))
	return hex.EncodeToString(sum[:])
}

// Self is this node's id, the origin of every record Post writes.
func (s *Store) Self() string {
	return s.node.ID()
}

func (s *Store) Node() node.Node {
	return s.node
}

func (s *Store) local(origin string) string {
	if origin == s.Self() {
		return ""
	}
	return origin
}

func (s *Store) origin(local string) string {
	if local == "" {
		return s.Self()
	}
	return local
}

func (s *Store) migrate(ctx context.Context) (bool, error) {
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin migration: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var schema int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&schema); err != nil {
		return false, fmt.Errorf("read schema version: %w", err)
	}
	if schema == len(migrations) {
		created, err := createQueryIndexes(ctx, tx)
		if err != nil || !created {
			return false, err
		}
		if err := tx.Commit(); err != nil {
			return false, fmt.Errorf("commit query indexes: %w", err)
		}
		return true, nil
	}
	if schema > len(migrations) {
		return false, newerSchema(schema)
	}
	var empty bool
	if schema == 0 {
		if err := tx.QueryRowContext(ctx, "SELECT NOT EXISTS (SELECT 1 FROM sqlite_schema)").Scan(&empty); err != nil {
			return false, fmt.Errorf("inspect empty store: %w", err)
		}
	}
	for i, step := range migrations[schema:] {
		if _, err := tx.ExecContext(ctx, strings.ReplaceAll(step, "{self}", "'"+s.Self()+"'")); err != nil {
			return false, fmt.Errorf("migrate store to schema %d: %w", schema+i+1, err)
		}
	}
	if schema > 0 && schema < 15 {
		if err := s.migrateMembersMeshes(ctx, tx); err != nil {
			return false, err
		}
	}
	if empty {
		indexes := make([]int, len(physicalIndexes))
		for i := range indexes {
			indexes[i] = i
		}
		if err := createPhysicalIndexes(ctx, tx, indexes); err != nil {
			return false, err
		}
		if err := installProjection(ctx, tx, rootAudienceObjects[:], "root audience"); err != nil {
			return false, err
		}
	}
	installed, err := membershipsInstalled(ctx, tx)
	if err != nil {
		return false, err
	}
	if !installed {
		if err := installMemberships(ctx, tx); err != nil {
			return false, err
		}
	}
	if err := ensureProjection(ctx, tx, closerMemberships[:], "closer membership"); err != nil {
		return false, err
	}
	if err := ensureProjection(ctx, tx, refKeyObjects[:], "alias index"); err != nil {
		return false, err
	}
	if err := ensureProjection(ctx, tx, commitPRObjects[:], "commit index"); err != nil {
		return false, err
	}
	if err := ensureProjection(ctx, tx, recordMutationObjects[:], "record mutation"); err != nil {
		return false, err
	}
	if err := ensureProjection(ctx, tx, laneHoldObjects[:], "lane registry"); err != nil {
		return false, err
	}
	if err := ensureProjection(ctx, tx, laneHoldChangeObjects[:], "lane hold change"); err != nil {
		return false, err
	}
	if _, err := createQueryIndexes(ctx, tx); err != nil {
		return false, err
	}
	if err := createIncidentOwnerLock(s.home); err != nil {
		return false, err
	}
	if err := upgradeIncidentProjection(ctx, tx); err != nil {
		return false, err
	}
	installed, err = incidentProjectionInstalled(ctx, tx)
	if err != nil {
		return false, err
	}
	if !installed {
		if err := installIncidentProjection(ctx, tx); err != nil {
			return false, err
		}
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", len(migrations))); err != nil {
		return false, fmt.Errorf("record schema version: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit migration: %w", err)
	}
	return true, nil
}

func Hash(r Record) string {
	parts := []any{r.Drive, r.Lane, r.Kind, r.Topic, slices.Sorted(slices.Values(r.To)), r.Re, r.Resolves, strings.Fields(r.Text)}
	if r.Refs.Path != "" {
		parts = append(parts, r.Refs.Path)
	}
	if len(r.AlsoResolves) > 0 {
		parts = append(parts, r.AlsoResolves)
	}
	if r.ID != "" {
		parts = append(parts, r.ID)
	}
	refs := r.Refs
	refs.Path = ""
	for _, structured := range []any{refs, r.Fields} {
		if key, _ := json.Marshal(structured); string(key) != "{}" {
			parts = append(parts, json.RawMessage(key))
		}
	}
	if len(r.Body) > 0 {
		parts = append(parts, r.Body)
	}
	key, _ := json.Marshal(parts)
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:])
}

func Validate(r Record) error {
	if r.Drive == "" {
		return ErrNoDrive
	}
	if r.Lane == "" {
		return errors.New("lane is required")
	}
	if strings.TrimSpace(r.Text) == "" {
		return errors.New("text is required")
	}
	if utf8.RuneCountInString(r.Text) > MaxText {
		return ErrTextTooLong
	}
	spec := r.Kind.Spec()
	if spec.NeedsPR && len(r.Refs.PRs) == 0 {
		return fmt.Errorf("kind %s requires --pr", r.Kind)
	}
	if spec.NeedsMentionedPRs && len(r.Refs.PRs) == 0 {
		if missing := UnboundPRs(r); len(missing) > 0 {
			named := make([]string, len(missing))
			for i, n := range missing {
				named[i] = fmt.Sprintf("#%d", n)
			}
			return fmt.Errorf("%s names %s without --pr, and a hold holds only its --pr targets: add --pr for each pull request this hold stops, such as --pr %d, and leave one it names as context in the text unheld (write a record seq without its #)",
				r.Kind, strings.Join(named, ", "), missing[0])
		}
	}
	if len(r.AlsoResolves) > 0 && r.Resolves == 0 {
		return errors.New("also_resolves needs resolves")
	}
	if spec.NeedsRef && r.Re == 0 && r.Topic == "" && r.Resolves == 0 {
		return fmt.Errorf("kind %s requires --re, --resolves or --topic", r.Kind)
	}
	if err := validateFields(r.Kind, r.Fields); err != nil {
		return err
	}
	if until, ok := r.Fields.Attrs["until"]; r.Kind == kinds.Blocked && ok {
		if span, err := time.ParseDuration(until); err != nil || span <= 0 {
			return fmt.Errorf("blocked --attr until=%q is not a span such as 45m", until)
		}
	}
	if r.Kind == kinds.Spawn && (len(r.Refs.Lanes) != 1 || !strings.HasPrefix(r.Fields.Attrs["brief"], "/") || r.Fields.Attrs["model"] == "") {
		return errors.New("kind spawn names one lane, its brief and its model: --lane-ref <lane> --attr brief=<absolute path> --attr model=<model>, with --attr effort=<effort> and --attr task=<task id> when known")
	}
	if len(r.Body) > MaxBody {
		return fmt.Errorf("body is %d bytes; the limit is %d", len(r.Body), MaxBody)
	}
	if len(r.Body) > 0 && !json.Valid(r.Body) {
		return errors.New("body is not valid JSON")
	}
	if err := kinds.CheckBody(r.Kind, r.Body, r.To); err != nil {
		return err
	}
	for _, stack := range r.Refs.Stacks {
		if project, env, ok := strings.Cut(stack, "/"); !ok || project == "" || env == "" || strings.Contains(env, "/") {
			return fmt.Errorf("stack %q is not <project>/<env>", stack)
		}
	}
	for _, to := range r.To {
		if lane, drive, ok := strings.Cut(to, "@"); ok && (lane == "" || drive == "" || strings.Contains(drive, "@")) {
			return fmt.Errorf("recipient %q is not <lane>@<drive>", to)
		}
	}
	return nil
}

var (
	modes          = []string{"platy", "cli", "manual", "walker"}
	outcomes       = []string{"passed", "failed", "pending", "cancelled"}
	kindOutcomes   = map[kinds.Kind][]string{kinds.Release: {"held", "converged", "applied"}}
	sourceOutcomes = []kinds.Kind{kinds.Github, kinds.Queue, kinds.Ejected}
)

func validateFields(k kinds.Kind, f Fields) error {
	if f.Mode != "" && !slices.Contains(modes, f.Mode) {
		return fmt.Errorf("mode %q is not one of %s", f.Mode, strings.Join(modes, ", "))
	}
	if f.Outcome == "" || slices.Contains(sourceOutcomes, k) {
		return nil
	}
	if allowed := slices.Concat(outcomes, kindOutcomes[k]); !slices.Contains(allowed, f.Outcome) {
		return fmt.Errorf("outcome %q is not one of %s", f.Outcome, strings.Join(allowed, ", "))
	}
	return nil
}

func (s *Store) Post(ctx context.Context, r Record, ttl time.Duration) (Record, bool, error) {
	return s.PostAt(ctx, r, ttl, s.Now())
}

// PostAt posts r as written at the given time, for a caller that already
// read the clock to put that same time in the record's text.
func (s *Store) PostAt(ctx context.Context, r Record, ttl time.Duration, at time.Time) (Record, bool, error) {
	posted, err := s.PostAll(ctx, nil, []Record{r}, ttl, at)
	if err != nil {
		return Record{}, false, err
	}
	return posted[0].Record, posted[0].Duplicate, nil
}

// LaneBinding is the lane a post binds its thread to before its records land,
// as BindLane binds it, or, Explicit, the lane ClaimLane names.
type LaneBinding struct {
	Key      PeerKey
	Drive    string
	Lane     string
	Started  time.Time
	Explicit bool
}

// Posted is one record a post stored, or the stored record it duplicated.
type Posted struct {
	Record    Record
	Duplicate bool
}

// PostAll makes bind, when it is not nil, then posts records in order as
// written at the given time, all in one commit. Each record is checked and
// deduplicated as PostAt checks it: a duplicate returns the stored record and
// the others still land, while any error stores nothing, the binding included.
func (s *Store) PostAll(ctx context.Context, bind *LaneBinding, records []Record, ttl time.Duration, at time.Time) ([]Posted, error) {
	done, err := s.Commit(ctx, Write{Bind: bind, Records: records, TTL: ttl, At: at})
	return done.Posted, err
}

func (s *Store) post(ctx context.Context, tx *sql.Tx, r Record, ttl time.Duration, at time.Time) (Record, bool, error) {
	r.alsoOrigins = nil
	for i, seq := range r.Closes() {
		target, err := s.get(ctx, tx, seq)
		if errors.Is(err, sql.ErrNoRows) || err == nil && target.Drive != r.Drive && !CrossDrive(target.To) {
			return Record{}, false, fmt.Errorf("--resolves #%d names no record in drive %s", seq, r.Drive)
		}
		if err != nil {
			return Record{}, false, err
		}
		if i > 0 {
			r.alsoOrigins = append(r.alsoOrigins, Pointer{Origin: s.origin(target.Origin), Seq: originSeq(target)})
		}
	}
	if r.Kind == kinds.Withdraw && r.Re != 0 {
		target, err := s.get(ctx, tx, r.Re)
		if errors.Is(err, sql.ErrNoRows) || err == nil && target.Drive != r.Drive && !CrossDrive(target.To) {
			return Record{}, false, fmt.Errorf("withdraw --re #%d names no record in drive %s: a withdraw takes back one of its drive's records by that record's seq, never by a PR number", r.Re, r.Drive)
		}
		if err != nil {
			return Record{}, false, err
		}
	}
	r.Origin, r.OriginSeq = "", 0
	r.At = at.UTC()
	r.ExpiresAt = expiry(r, ttl)
	hash := Hash(r)
	var (
		existing int64
		err      error
	)
	if r.ID != "" {
		err = tx.QueryRowContext(ctx, "SELECT seq FROM records WHERE drive = ? AND id = ?", r.Drive, r.ID).Scan(&existing)
	} else {
		err = sql.ErrNoRows
	}
	if errors.Is(err, sql.ErrNoRows) {
		err = txQueryRow(ctx, tx, `SELECT seq FROM records t WHERE hash = ? AND at >= ? AND origin = ?
AND NOT EXISTS (SELECT 1 FROM records c WHERE c.resolves = t.seq AND c.resolves != 0)
AND NOT EXISTS (SELECT 1 FROM record_also_resolves a WHERE a.target = t.seq)
ORDER BY seq DESC LIMIT 1`,
			hash, r.At.Add(-DedupWindow).UnixMilli(), s.Self()).Scan(&existing)
	}
	switch {
	case err == nil:
		got, err := s.get(ctx, tx, existing)
		return got, true, err
	case !errors.Is(err, sql.ErrNoRows):
		return Record{}, false, fmt.Errorf("check duplicate: %w", err)
	}
	seq, err := s.insert(ctx, tx, r, hash, nil)
	if err != nil {
		return Record{}, false, err
	}
	r.Seq = seq
	return r, false, nil
}

type Ingestion struct {
	Record   Record
	LineHash string
	Line     string
}

// IngestAll stores each item's record once, keyed by its line hash, a page of
// items per transaction; an IngestAll that stops partway keeps the pages it
// committed, and running it again stores only the rest.
func (s *Store) IngestAll(ctx context.Context, items []Ingestion) (int, error) {
	inserted := 0
	for page := range slices.Chunk(items, WritePage) {
		n, err := s.ingest(ctx, page)
		if err != nil {
			return inserted, err
		}
		inserted += n
	}
	return inserted, nil
}

func (s *Store) ingest(ctx context.Context, items []Ingestion) (int, error) {
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin ingest: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	ctx, closeStmts := withTxStmts(ctx, tx)
	defer closeStmts()
	inserted, err := s.ingestPage(ctx, tx, items)
	if err != nil {
		return 0, err
	}
	closeStmts()
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit ingest: %w", err)
	}
	return inserted, nil
}

func (s *Store) ingestPage(ctx context.Context, tx *sql.Tx, items []Ingestion) (int, error) {
	inserted := 0
	for _, it := range items {
		unseen, err := consume(ctx, tx, it.LineHash)
		if err != nil {
			return 0, err
		}
		if !unseen {
			continue
		}
		r := it.Record
		r.ExpiresAt = expiry(r, 0)
		res, err := txExec(ctx, tx, insertSQL+" ON CONFLICT DO NOTHING", s.args(r, Hash(r), &it.LineHash)...)
		if err != nil {
			return 0, fmt.Errorf("ingest record: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("ingest record: %w", err)
		}
		inserted += int(n)
	}
	return inserted, nil
}

// Reparsing is how far a Reparse has come: what it rewrote and stored, and
// the record the next split line takes its time from.
type Reparsing struct {
	Updated    int       `json:"updated"`
	Inserted   int       `json:"inserted"`
	ParentAt   time.Time `json:"parent_at,omitzero"`
	ParentText string    `json:"parent_text,omitempty"`
}

// Reparse rewrites each item's record from its line, or stores it when the
// line is new, a page of items per transaction. A page ends only where no split
// line still takes its time from a record the page rewrote, so a parent and its
// split lines commit together.
func (s *Store) Reparse(ctx context.Context, items []Ingestion, fresh bool) (updated, inserted int, err error) {
	var done Reparsing
	for len(items) > 0 {
		n, err := s.reparse(ctx, items, fresh, &done)
		if err != nil {
			return done.Updated, done.Inserted, err
		}
		items = items[n:]
	}
	return done.Updated, done.Inserted, nil
}

func (s *Store) reparse(ctx context.Context, items []Ingestion, fresh bool, done *Reparsing) (int, error) {
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("begin reparse: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	ctx, closeStmts := withTxStmts(ctx, tx)
	defer closeStmts()
	progress := *done
	n, err := s.reparsePage(ctx, tx, items, fresh, &progress)
	if err != nil {
		return 0, err
	}
	closeStmts()
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit reparse: %w", err)
	}
	*done = progress
	return n, nil
}

func (s *Store) reparsePage(ctx context.Context, tx *sql.Tx, items []Ingestion, fresh bool, progress *Reparsing) (int, error) {
	n := 0
	for _, it := range items {
		var (
			at  int64
			old string
		)
		err := tx.QueryRowContext(ctx, "SELECT at, text FROM records WHERE line_hash = ?", it.LineHash).Scan(&at, &old)
		found := err == nil
		if !found && !errors.Is(err, sql.ErrNoRows) {
			return 0, fmt.Errorf("reparse record: %w", err)
		}
		if n >= WritePage && (fresh || found || progress.ParentText == "") {
			break
		}
		n++
		r := it.Record
		unseen, err := consume(ctx, tx, it.LineHash)
		if err != nil {
			return 0, err
		}
		if found {
			if _, err := tx.ExecContext(ctx, reparseSQL, reparseArgs(r, it.LineHash)...); err != nil {
				return 0, fmt.Errorf("reparse record: %w", err)
			}
			progress.ParentAt, progress.ParentText = time.UnixMilli(at).UTC(), old
			progress.Updated++
			continue
		}
		switch {
		case unseen && fresh:
		case unseen && progress.ParentText != "" && strings.Contains(progress.ParentText, strings.Join(strings.Fields(it.Line), " ")):
			r.At = progress.ParentAt
		default:
			progress.ParentText = ""
			continue
		}
		r.ExpiresAt = expiry(r, 0)
		res, err := txExec(ctx, tx, insertSQL+" ON CONFLICT DO NOTHING", s.args(r, Hash(r), &it.LineHash)...)
		if err != nil {
			return 0, fmt.Errorf("reparse record: %w", err)
		}
		inserted, err := res.RowsAffected()
		if err != nil {
			return 0, fmt.Errorf("reparse record: %w", err)
		}
		progress.Inserted += int(inserted)
	}
	return n, nil
}

func consume(ctx context.Context, tx *sql.Tx, lineHash string) (bool, error) {
	res, err := txExec(ctx, tx, "INSERT INTO lines (hash) VALUES (?) ON CONFLICT DO NOTHING", lineHash)
	if err != nil {
		return false, fmt.Errorf("record consumed line: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("record consumed line: %w", err)
	}
	return n == 1, nil
}

func reparseArgs(r Record, lineHash string) []any {
	to := r.To
	if to == nil {
		to = []string{}
	}
	recipients, _ := json.Marshal(to)
	refs, _ := json.Marshal(r.Refs)
	var ttl any
	if t := r.Kind.Spec().TTL; t > 0 {
		ttl = t.Milliseconds()
	}
	return []any{r.Lane, string(r.Kind), redact(r.Text), redact(r.Topic), string(recipients), redact(string(refs)), Hash(r), ttl, lineHash}
}

func expiry(r Record, ttl time.Duration) *time.Time {
	if ttl == 0 {
		ttl = r.Kind.Spec().TTL
	}
	if ttl == 0 {
		return nil
	}
	t := r.At.Add(ttl)
	return &t
}

const insertSQL = `INSERT INTO records (origin, origin_seq, id, drive, lane, kind, at, text, topic, recipients, re, resolves, refs, fields, expires_at, source, hash, line_hash, body, also_resolves, also_resolves_origin, re_origin, re_origin_seq, resolves_origin, resolves_origin_seq, session)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`

const reparseSQL = `UPDATE records SET lane = ?, kind = ?, text = ?, topic = ?, recipients = ?, refs = ?, hash = ?, expires_at = at + ?
WHERE line_hash = ?`

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type txStmtsKey struct{}

type txStmts struct {
	tx    *sql.Tx
	stmts map[string]*sql.Stmt
}

func withTxStmts(ctx context.Context, tx *sql.Tx) (context.Context, func()) {
	c := &txStmts{tx: tx}
	return context.WithValue(ctx, txStmtsKey{}, c), c.close
}

func (c *txStmts) close() {
	for query, stmt := range c.stmts {
		_ = stmt.Close()
		delete(c.stmts, query)
	}
}

func (c *txStmts) prepare(ctx context.Context, query string) (*sql.Stmt, error) {
	if stmt := c.stmts[query]; stmt != nil {
		return stmt, nil
	}
	stmt, err := c.tx.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	if c.stmts == nil {
		c.stmts = make(map[string]*sql.Stmt, 4)
	}
	c.stmts[query] = stmt
	return stmt, nil
}

func txExec(ctx context.Context, x execer, query string, args ...any) (sql.Result, error) {
	if tx, ok := x.(*sql.Tx); ok {
		if c, ok := ctx.Value(txStmtsKey{}).(*txStmts); ok && c.tx == tx {
			stmt, err := c.prepare(ctx, query)
			if err != nil {
				return nil, err
			}
			return stmt.ExecContext(ctx, args...)
		}
	}
	return x.ExecContext(ctx, query, args...)
}

func txQueryRow(ctx context.Context, tx *sql.Tx, query string, args ...any) *sql.Row {
	if c, ok := ctx.Value(txStmtsKey{}).(*txStmts); ok && c.tx == tx {
		if stmt, err := c.prepare(ctx, query); err == nil {
			return stmt.QueryRowContext(ctx, args...)
		}
	}
	return tx.QueryRowContext(ctx, query, args...)
}

func (s *Store) insert(ctx context.Context, x execer, r Record, hash string, lineHash *string) (int64, error) {
	res, err := txExec(ctx, x, insertSQL, s.args(r, hash, lineHash)...)
	if err != nil {
		return 0, fmt.Errorf("insert record: %w", err)
	}
	seq, err := res.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("insert record: %w", err)
	}
	return seq, nil
}

func (s *Store) args(r Record, hash string, lineHash *string) []any {
	to := r.To
	if to == nil {
		to = []string{}
	}
	recipients, _ := json.Marshal(to)
	refs, _ := json.Marshal(r.Refs)
	fields, _ := json.Marshal(r.Fields)
	var expires any
	if r.ExpiresAt != nil {
		expires = r.ExpiresAt.UnixMilli()
	}
	var line any
	if lineHash != nil {
		line = *lineHash
	}
	var id, body any
	if r.ID != "" {
		id = r.ID
	}
	if len(r.Body) > 0 {
		body = redact(string(r.Body))
	}
	var also, alsoOrigins any
	if len(r.AlsoResolves) > 0 {
		raw, _ := json.Marshal(r.AlsoResolves)
		also = string(raw)
		raw, _ = json.Marshal(r.alsoOrigins)
		alsoOrigins = string(raw)
	}
	return []any{
		s.origin(r.Origin), r.OriginSeq, id, r.Drive, r.Lane, string(r.Kind), r.At.UnixMilli(), redact(r.Text), redact(r.Topic), string(recipients), r.Re, r.Resolves, redact(string(refs)), redact(string(fields)), expires, r.Source, hash, line, body, also, alsoOrigins,
		pointerOrigin(r.reOrigin), pointerSeq(r.reOrigin), pointerOrigin(r.resolvesOrigin), pointerSeq(r.resolvesOrigin), r.Session,
	}
}

const recordColumns = "seq, origin, origin_seq, COALESCE(id, ''), drive, lane, kind, at, text, topic, recipients, re, resolves, refs, fields, expires_at, source, session"

const columns = recordColumns + ", COALESCE(body, ''), COALESCE(also_resolves, '')"

const textColumns = recordColumns + ", '', COALESCE(also_resolves, '')"

type scanner interface {
	Scan(dest ...any) error
}

type rawRecord struct {
	record                         Record
	kind, recipients, refs, fields string
	body, also                     string
	at                             int64
	expires                        sql.NullInt64
}

func (s *Store) scan(row scanner) (Record, error) {
	var raw rawRecord
	r := &raw.record
	if err := row.Scan(&r.Seq, &r.Origin, &r.OriginSeq, &r.ID, &r.Drive, &r.Lane, &raw.kind, &raw.at, &r.Text, &r.Topic, &raw.recipients, &r.Re, &r.Resolves, &raw.refs, &raw.fields, &raw.expires, &r.Source, &r.Session, &raw.body, &raw.also); err != nil {
		return Record{}, fmt.Errorf("scan record: %w", err)
	}
	return s.decoded(raw)
}

func (s *Store) decoded(raw rawRecord) (Record, error) {
	r := raw.record
	if raw.also != "" {
		if err := json.Unmarshal([]byte(raw.also), &r.AlsoResolves); err != nil {
			return Record{}, fmt.Errorf("decode also_resolves of #%d: %w", r.Seq, err)
		}
	}
	if r.Origin = s.local(r.Origin); r.Origin == "" {
		r.OriginSeq = 0
	}
	if raw.body != "" {
		r.Body = json.RawMessage(raw.body)
	}
	r.Kind = kinds.Kind(raw.kind)
	r.At = time.UnixMilli(raw.at).UTC()
	if raw.expires.Valid {
		t := time.UnixMilli(raw.expires.Int64).UTC()
		r.ExpiresAt = &t
	}
	if raw.recipients != "[]" {
		if err := json.Unmarshal([]byte(raw.recipients), &r.To); err != nil {
			return Record{}, fmt.Errorf("decode recipients of #%d: %w", r.Seq, err)
		}
		if len(r.To) == 0 {
			r.To = nil
		}
	}
	if raw.refs != "{}" {
		if err := json.Unmarshal([]byte(raw.refs), &r.Refs); err != nil {
			return Record{}, fmt.Errorf("decode refs of #%d: %w", r.Seq, err)
		}
	}
	if raw.fields != "{}" {
		if err := json.Unmarshal([]byte(raw.fields), &r.Fields); err != nil {
			return Record{}, fmt.Errorf("decode fields of #%d: %w", r.Seq, err)
		}
	}
	return r, nil
}

type querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (s *Store) get(ctx context.Context, q querier, seq int64) (Record, error) {
	return s.scan(q.QueryRowContext(ctx, "SELECT "+columns+" FROM records WHERE seq = ?", seq))
}

func (s *Store) Get(ctx context.Context, seq int64) (Record, error) {
	r, err := s.get(ctx, s.db, seq)
	if err != nil {
		return Record{}, err
	}
	records := []Record{r}
	if err := s.numbered(ctx, records); err != nil {
		return Record{}, err
	}
	return records[0], nil
}

func (s *Store) MaxSeq(ctx context.Context) (int64, error) {
	var seq sql.NullInt64
	if err := s.db.QueryRowContext(ctx, "SELECT MAX(seq) FROM records").Scan(&seq); err != nil {
		return 0, fmt.Errorf("read max seq: %w", err)
	}
	return seq.Int64, nil
}

type DriveInfo struct {
	Drive   string    `json:"drive"`
	Records int       `json:"records"`
	Last    time.Time `json:"last"`
}

func (s *Store) Drives(ctx context.Context) ([]DriveInfo, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT drive, COUNT(*), MAX(at) FROM records GROUP BY drive ORDER BY MAX(at) DESC")
	if err != nil {
		return nil, fmt.Errorf("list drives: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []DriveInfo
	for rows.Next() {
		var (
			d    DriveInfo
			last int64
		)
		if err := rows.Scan(&d.Drive, &d.Records, &last); err != nil {
			return nil, fmt.Errorf("scan drive: %w", err)
		}
		d.Last = time.UnixMilli(last).UTC()
		out = append(out, d)
	}
	return out, rows.Err()
}

func Clip(text string) string {
	if r := []rune(text); len(r) > MaxText {
		return string(r[:MaxText-1]) + "…"
	}
	return text
}

func (s *Store) Fit(text string) (string, string, error) {
	text = redact(text)
	if utf8.RuneCountInString(text) <= MaxText {
		return text, "", nil
	}
	path, err := s.Blob(text + "\n")
	if err != nil {
		return "", "", err
	}
	return Excerpt(text), path, nil
}

func Excerpt(text string) string {
	text = strings.Join(strings.Fields(text), " ")
	r := []rune(text)
	if len(r) <= MaxText {
		return text
	}
	cut := r[:MaxText-1]
	if r[MaxText-1] != ' ' {
		for i := len(cut) - 1; i > 0 && i >= len(cut)-wordSlack; i-- {
			if cut[i] == ' ' {
				cut = cut[:i]
				break
			}
		}
	}
	return string(cut) + "…"
}

func (s *Store) rowBlob(row Row) (string, error) {
	if row.PathFile == nil {
		return s.Blob(row.PathBody)
	}
	sum := sha256.Sum256(row.PathFile)
	dir := filepath.Join(s.home, "blobs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create blob dir: %w", err)
	}
	path := filepath.Join(dir, hex.EncodeToString(sum[:8])+row.PathExt)
	if err := os.WriteFile(path, row.PathFile, 0o600); err != nil {
		return "", fmt.Errorf("write blob: %w", err)
	}
	return path, nil
}

func (s *Store) Blob(body string) (string, error) {
	body = redact(body)
	sum := sha256.Sum256([]byte(body))
	dir := filepath.Join(s.home, "blobs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", fmt.Errorf("create blob dir: %w", err)
	}
	path := filepath.Join(dir, hex.EncodeToString(sum[:8])+".txt")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		return "", fmt.Errorf("write blob: %w", err)
	}
	return path, nil
}
