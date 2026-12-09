package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/yasyf/cc-inbox/internal/kinds"
)

var generation = regexp.MustCompile(`^(.+)-\d+$`)

// Stem is the alias a lane answers under: the lane without a trailing -<n>,
// so signal-valkey-3 answers under signal-valkey, or the lane itself.
func Stem(lane string) string {
	if m := generation.FindStringSubmatch(lane); m != nil {
		return m[1]
	}
	return lane
}

func AnswersTo(lane, name string) bool {
	return lane == name || Stem(lane) == name
}

func stemSQL(lane string) string {
	trimmed := "rtrim(" + lane + ", '0123456789')"
	return "CASE WHEN " + trimmed + " != " + lane + " AND " + trimmed + " GLOB '?*-' THEN substr(" + trimmed + ", 1, length(" + trimmed + ") - 1) ELSE " + lane + " END"
}

func ownStem(table string) string {
	return table + ".stem = " + stemSQL(table+".lane")
}

func holdableSQL(lane string) string {
	return lane + " IS NOT NULL AND " + lane + " NOT IN ('', 'root', 'main', 'owner', 'all') AND " + lane + " NOT GLOB 'peer:*' AND instr(" + lane + ", '@') = 0"
}

func spawnedSQL(record string) string {
	return "CASE WHEN " + record + ".kind = 'spawn' AND json_valid(" + record + ".refs) THEN json_extract(" + record + ".refs, '$.lanes[0]') WHEN " + record + ".kind = 'state' AND " + record + ".topic GLOB 'spawn:?*' THEN substr(" + record + ".topic, 7) END"
}

func unstamped(table string) string {
	return table + ".seen = 0 AND " + table + ".down = 0"
}

func writtenOrder(seq string) string {
	return "COALESCE((SELECT at * 1000000 + seq FROM records WHERE seq <= " + seq + " ORDER BY seq DESC LIMIT 1), 0)"
}

func writtenLater(a, b string) string {
	return writtenOrder(a) + " > " + writtenOrder(b)
}

func goneSQL(table string) string {
	return "SELECT 1 FROM lane_holds gone WHERE gone.drive = " + table + ".drive AND gone.lane = " + table + ".lane AND gone.down > 0 AND NOT " + writtenLater("gone.seen", "gone.down")
}

func liveOf(table string) string {
	return "CASE WHEN " + unstamped(table) + " THEN NOT EXISTS (" + goneSQL(table) + ") ELSE " + table + ".down = 0 OR " + writtenLater(table+".seen", table+".down") + " END"
}

func holdsFill() string {
	return `INSERT INTO lane_holds (drive, stem, lane, held, seen)
SELECT drive, ` + stemSQL("lane") + `, lane, MIN(seq), MAX(CASE WHEN kind != 'stand-down' THEN seq ELSE 0 END) FROM records
WHERE drive != '' AND ` + holdableSQL("lane") + ` GROUP BY drive, lane;
INSERT INTO lane_holds (drive, stem, lane, held, seen)
SELECT drive, ` + stemSQL("l") + `, l, MAX(seq), MAX(seq) FROM (SELECT drive, seq, ` + spawnedSQL("records") + ` AS l FROM records WHERE kind IN ('spawn', 'state') AND drive != '')
WHERE ` + holdableSQL("l") + ` GROUP BY drive, l
ON CONFLICT (drive, lane, stem) DO UPDATE SET held = max(held, excluded.held), seen = max(seen, excluded.seen);
INSERT INTO lane_holds (drive, stem, lane, held, seen)
SELECT DISTINCT drive, ` + stemSQL("lane") + `, lane, (SELECT COALESCE(MAX(seq), 0) FROM records), (SELECT COALESCE(MAX(seq), 0) FROM records) FROM sessions
WHERE drive != '' AND ` + holdableSQL("lane") + `
ON CONFLICT (drive, lane, stem) DO NOTHING;
WITH downs AS (SELECT drive, json_extract(recipients, '$[0]') AS l, seq, COALESCE(json_extract(fields, '$.attrs.successor'), '') AS successor FROM records
	WHERE kind = 'stand-down' AND drive != '' AND json_valid(recipients) AND json_type(recipients, '$[0]') = 'text'),
newest AS (SELECT * FROM downs d WHERE seq = (SELECT MAX(seq) FROM downs o WHERE o.drive = d.drive AND o.l = d.l))
INSERT INTO lane_holds (drive, stem, lane, held, down, successor)
SELECT drive, ` + stemSQL("l") + `, l, seq, seq, successor FROM newest WHERE ` + holdableSQL("l") + `
ON CONFLICT (drive, lane, stem) DO UPDATE SET down = excluded.down, successor = excluded.successor;
INSERT INTO lane_holds (drive, stem, lane, held)
SELECT drive, stem, successor, down FROM lane_holds WHERE successor != '' AND ` + holdableSQL("successor") + `
ON CONFLICT (drive, lane, stem) DO UPDATE SET held = max(held, excluded.held)`
}

var laneHoldObjects = [...]physicalObject{
	{"table", "lane_holds", "CREATE TABLE lane_holds (drive TEXT NOT NULL, stem TEXT NOT NULL, lane TEXT NOT NULL, held INTEGER NOT NULL, seen INTEGER NOT NULL DEFAULT 0, down INTEGER NOT NULL DEFAULT 0, successor TEXT NOT NULL DEFAULT '', PRIMARY KEY (drive, lane, stem)) WITHOUT ROWID", holdsFill()},
	{"index", "lane_holds_stem", "CREATE INDEX lane_holds_stem ON lane_holds(drive, stem, held)", ""},
	{"index", "lane_holds_successor", "CREATE INDEX lane_holds_successor ON lane_holds(drive, successor) WHERE successor != ''", ""},
	{"trigger", "lane_holds_post", `CREATE TRIGGER lane_holds_post AFTER INSERT ON records
WHEN NEW.drive != '' AND ` + holdableSQL("NEW.lane") + `
BEGIN
INSERT INTO lane_holds (drive, stem, lane, held, seen) VALUES (NEW.drive, ` + stemSQL("NEW.lane") + `, NEW.lane, NEW.seq, CASE WHEN NEW.kind = 'stand-down' THEN 0 ELSE NEW.seq END)
ON CONFLICT (drive, lane, stem) DO NOTHING;
UPDATE lane_holds SET seen = NEW.seq WHERE drive = NEW.drive AND lane = NEW.lane AND down > seen AND NEW.kind != 'stand-down';
END`, ""},
	{"trigger", "lane_holds_spawn", `CREATE TRIGGER lane_holds_spawn AFTER INSERT ON records
WHEN NEW.kind IN ('spawn', 'state') AND NEW.drive != '' AND ` + holdableSQL(spawnedSQL("NEW")) + `
BEGIN
INSERT INTO lane_holds (drive, stem, lane, held, seen)
VALUES (NEW.drive, ` + stemSQL(spawnedSQL("NEW")) + `, ` + spawnedSQL("NEW") + `, NEW.seq, NEW.seq)
ON CONFLICT (drive, lane, stem) DO UPDATE SET held = excluded.held, seen = excluded.seen;
END`, ""},
	{"trigger", "lane_holds_stand_down", `CREATE TRIGGER lane_holds_stand_down AFTER INSERT ON records
WHEN NEW.kind = 'stand-down' AND NEW.drive != '' AND json_valid(NEW.recipients) AND json_type(NEW.recipients, '$[0]') = 'text' AND ` + holdableSQL("json_extract(NEW.recipients, '$[0]')") + `
BEGIN
INSERT INTO lane_holds (drive, stem, lane, held)
VALUES (NEW.drive, ` + stemSQL("json_extract(NEW.recipients, '$[0]')") + `, json_extract(NEW.recipients, '$[0]'), NEW.seq)
ON CONFLICT (drive, lane, stem) DO NOTHING;
UPDATE lane_holds SET down = NEW.seq, successor = COALESCE(json_extract(NEW.fields, '$.attrs.successor'), '')
WHERE drive = NEW.drive AND lane = json_extract(NEW.recipients, '$[0]');
INSERT INTO lane_holds (drive, stem, lane, held)
SELECT drive, stem, successor, NEW.seq FROM lane_holds
WHERE drive = NEW.drive AND lane = json_extract(NEW.recipients, '$[0]') AND ` + holdableSQL("successor") + `
ON CONFLICT (drive, lane, stem) DO UPDATE SET held = max(held, excluded.held);
END`, ""},
	{"trigger", "lane_holds_bind", `CREATE TRIGGER lane_holds_bind AFTER INSERT ON sessions
WHEN NEW.drive != '' AND ` + holdableSQL("NEW.lane") + `
BEGIN
INSERT INTO lane_holds (drive, stem, lane, held, seen)
VALUES (NEW.drive, ` + stemSQL("NEW.lane") + `, NEW.lane, (SELECT COALESCE(MAX(seq), 0) FROM records), (SELECT COALESCE(MAX(seq), 0) FROM records))
ON CONFLICT (drive, lane, stem) DO UPDATE SET seen = max(seen, excluded.seen);
END`, ""},
	{"trigger", "lane_holds_rebind", `CREATE TRIGGER lane_holds_rebind AFTER UPDATE OF drive, lane ON sessions
WHEN (NEW.drive IS NOT OLD.drive OR NEW.lane IS NOT OLD.lane) AND NEW.drive != '' AND ` + holdableSQL("NEW.lane") + `
BEGIN
INSERT INTO lane_holds (drive, stem, lane, held, seen)
VALUES (NEW.drive, ` + stemSQL("NEW.lane") + `, NEW.lane, (SELECT COALESCE(MAX(seq), 0) FROM records), (SELECT COALESCE(MAX(seq), 0) FROM records))
ON CONFLICT (drive, lane, stem) DO UPDATE SET seen = max(seen, excluded.seen);
END`, ""},
}

const laneHoldChangesKey = "lane_hold_changes"

func laneHoldChangeTrigger(name, event string) physicalObject {
	return physicalObject{
		"trigger", name,
		"CREATE TRIGGER " + name + " AFTER " + event + " ON lane_holds\nBEGIN\n" +
			"INSERT INTO meta (key, value) VALUES ('" + laneHoldChangesKey + "', 1) ON CONFLICT (key) DO UPDATE SET value = value + 1;\nEND",
		"",
	}
}

var laneHoldChangeObjects = [...]physicalObject{
	laneHoldChangeTrigger("lane_hold_changes_insert", "INSERT"),
	laneHoldChangeTrigger("lane_hold_changes_update", "UPDATE"),
	laneHoldChangeTrigger("lane_hold_changes_delete", "DELETE"),
}

type aliasKey struct {
	drive, lane string
}

type aliasMemo struct {
	mu      sync.Mutex
	exact   bool
	mark    modelMark
	changes [2]int64
	lanes   map[aliasKey][]string
	holding map[aliasKey]bool
	unheard map[string]map[string]bool
	heardAt modelMark
}

// ErrNoLaneRegistry is what a registry read returns on a store whose lane
// registry cci maintain-indexes has not installed yet.
var ErrNoLaneRegistry = errors.New("this store has no lane registry yet; cci maintain-indexes installs it")

func (s *Store) laneRegistry(ctx context.Context) error {
	memo := &s.reads.aliases
	memo.mu.Lock()
	exact := memo.exact
	memo.mu.Unlock()
	if exact {
		return nil
	}
	var installed bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'lane_holds')").Scan(&installed); err != nil {
		return fmt.Errorf("look for the lane registry: %w", err)
	}
	if !installed {
		return ErrNoLaneRegistry
	}
	return nil
}

// Reach says who reads mail addressed to one lane name on a drive.
type Reach struct {
	Stem string
	// Started reports whether the name is a lane that registered on the drive:
	// it posted, bound a thread, was launched by a spawn record, or stood down.
	Started bool
	// Down reports whether the name stood down and has posted nothing since.
	Down bool
	// Lane is the lane the mail reaches now, "" when no lane does.
	Lane string
	// Holders are the stem's live lanes, the stem itself and its <stem>-<n>
	// lanes, newest registration first; the first holds the stem.
	Holders []string
}

type hold struct {
	lane, stem, successor string
	live                  bool
}

// Reach resolves name on drive through the lane registry: a live numbered lane
// reads its own mail; a stood-down one passes it to the successor it named, else
// to its stem's holder; a stem reaches the newest live of itself and its
// <stem>-<n> lanes, never a successor from another stem. An unregistered
// numbered name keeps its mail until it registers. Each hop is one indexed lookup.
func (s *Store) Reach(ctx context.Context, drive, name string) (Reach, error) {
	if err := s.laneRegistry(ctx); err != nil {
		return Reach{}, err
	}
	out := Reach{Stem: Stem(name)}
	for cur, visited := name, []string{}; ; {
		rows, err := s.holds(ctx, drive, cur, Stem(cur))
		if err != nil {
			return Reach{}, err
		}
		own := slices.IndexFunc(rows, func(h hold) bool { return h.lane == cur })
		var holders []string
		for _, h := range rows {
			if h.live && h.stem == Stem(cur) && !slices.Contains(holders, h.lane) {
				holders = append(holders, h.lane)
			}
		}
		if len(visited) == 0 {
			out.Started, out.Holders = own >= 0, holders
			out.Down = out.Started && !rows[own].live
		}
		visited = append(visited, cur)
		switch {
		case own >= 0 && rows[own].live && cur == Stem(cur) && len(holders) > 0:
			out.Lane = holders[0]
			return out, nil
		case own >= 0 && rows[own].live:
			out.Lane = cur
			return out, nil
		case own >= 0 && rows[own].successor != "" && !slices.Contains(visited, rows[own].successor):
			cur = rows[own].successor
		case own >= 0 || cur == Stem(cur):
			if own >= 0 && rows[own].stem != Stem(cur) {
				handed, err := s.holds(ctx, drive, cur, rows[own].stem)
				if err != nil {
					return Reach{}, err
				}
				rows = append(handed, rows...)
			}
			if i := slices.IndexFunc(rows, func(h hold) bool { return h.live && !slices.Contains(visited, h.lane) }); i >= 0 {
				out.Lane = rows[i].lane
			}
			return out, nil
		default:
			return out, nil
		}
	}
}

func (s *Store) holds(ctx context.Context, drive, lane, stem string) ([]hold, error) {
	columns := `lane, stem, CASE WHEN ` + unstamped("lane_holds") + ` THEN (SELECT MAX(named.successor) FROM lane_holds named WHERE named.drive = lane_holds.drive AND named.lane = lane_holds.lane) ELSE successor END, ` + liveOf("lane_holds") + `, ` + writtenOrder("lane_holds.held")
	rows, err := s.db.QueryContext(ctx, `SELECT `+columns+` FROM lane_holds WHERE drive = ? AND lane = ?
UNION SELECT `+columns+` FROM lane_holds INDEXED BY lane_holds_stem WHERE drive = ? AND stem = ? AND `+ownStem("lane_holds")+` AND `+liveOf("lane_holds")+`
ORDER BY 5 DESC, lane`, drive, lane, drive, stem)
	if err != nil {
		return nil, fmt.Errorf("read the lane registry for %s on %s: %w", lane, drive, err)
	}
	defer func() { _ = rows.Close() }()
	var out []hold
	for rows.Next() {
		var h hold
		var held int64
		if err := rows.Scan(&h.lane, &h.stem, &h.successor, &h.live, &held); err != nil {
			return nil, fmt.Errorf("scan the lane registry for %s on %s: %w", lane, drive, err)
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

type rowsQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Aliases lists the other names whose mail reaches lane on drive: its own stem
// when it is the stem's newest live registration, the stem's lanes that stood
// down naming no successor, and every stood-down lane whose successor chain
// ends at one of those. The query walks indexes from lane, so its cost does not
// grow with the drive's other lanes.
func (s *Store) Aliases(ctx context.Context, drive, lane string) ([]string, error) {
	if RootName(lane) {
		return nil, nil
	}
	changes, exact, err := s.aliasChanges(ctx)
	if err != nil {
		return nil, err
	}
	if !exact {
		switch err := s.laneRegistry(ctx); {
		case errors.Is(err, ErrNoLaneRegistry):
			return nil, nil
		case err != nil:
			return nil, err
		}
		return aliases(ctx, s.db, drive, lane)
	}
	memo, key := &s.reads.aliases, aliasKey{drive, lane}
	memo.mu.Lock()
	names, held := memo.lanes[key]
	memo.mu.Unlock()
	if held {
		return slices.Clone(names), nil
	}
	if names, err = aliases(ctx, s.db, drive, lane); err != nil {
		return nil, err
	}
	memo.mu.Lock()
	defer memo.mu.Unlock()
	if memo.changes == changes {
		if memo.lanes == nil {
			memo.lanes = map[aliasKey][]string{}
		}
		memo.lanes[key] = names
	}
	return slices.Clone(names), nil
}

func readAliasChanges(ctx context.Context, q querier) ([2]int64, error) {
	var changes [2]int64
	if err := q.QueryRowContext(ctx, "SELECT COALESCE((SELECT value FROM meta WHERE key = ?1), 0), COALESCE((SELECT value FROM meta WHERE key = ?2), 0)", laneHoldChangesKey, recordMutationsKey).Scan(&changes[0], &changes[1]); err != nil {
		return changes, fmt.Errorf("read lane hold changes: %w", err)
	}
	return changes, nil
}

func (s *Store) aliasChanges(ctx context.Context) ([2]int64, bool, error) {
	memo := &s.reads.aliases
	var (
		mark modelMark
		live bool
	)
	if model := s.reads.model.Load(); model != nil {
		mark, live = model.mark(ctx)
	}
	memo.mu.Lock()
	exact, held, known := memo.exact, memo.changes, memo.exact && live && memo.mark == mark
	memo.mu.Unlock()
	if known {
		return held, true, nil
	}
	if !exact {
		installed, err := projectionInstalled(ctx, s.db, laneHoldChangeObjects[:], "lane hold change")
		if err != nil || !installed {
			return held, false, err
		}
	}
	changes, err := readAliasChanges(ctx, s.db)
	if err != nil {
		return changes, false, err
	}
	memo.mu.Lock()
	defer memo.mu.Unlock()
	if memo.changes != changes {
		clear(memo.lanes)
		clear(memo.holding)
	}
	memo.exact, memo.mark, memo.changes = true, mark, changes
	return changes, true, nil
}

func (s *Store) ReaderAliases(ctx context.Context, drive, reader string) ([]string, error) {
	return s.readerAliases(ctx, Filter{Drive: drive, LaneAliases: true}, reader)
}

func (s *Store) readerAliases(ctx context.Context, f Filter, reader string) ([]string, error) {
	names, err := s.Aliases(ctx, f.Drive, reader)
	if err != nil || !f.LaneAliases || Stem(reader) != reader || RootName(reader) {
		return names, err
	}
	reach, err := s.Reach(ctx, f.Drive, reader)
	if errors.Is(err, ErrNoLaneRegistry) {
		return names, nil
	}
	if err != nil || reach.Lane == "" || reach.Lane == reader {
		return names, err
	}
	held, err := s.Aliases(ctx, f.Drive, reach.Lane)
	return slices.DeleteFunc(slices.Concat(names, []string{reach.Lane}, held), func(name string) bool { return name == reader }), err
}

func aliases(ctx context.Context, q rowsQuerier, drive, lane string) ([]string, error) {
	if RootName(lane) {
		return nil, nil
	}
	rows, err := q.QueryContext(ctx, `WITH RECURSIVE
held(stem) AS (SELECT h.stem FROM lane_holds h WHERE h.drive = ?1 AND h.lane = ?2 AND `+ownStem("h")+` AND `+liveOf("h")+`
	AND NOT EXISTS (SELECT 1 FROM lane_holds o INDEXED BY lane_holds_stem WHERE o.drive = ?1 AND o.stem = h.stem AND o.lane != h.lane AND `+ownStem("o")+` AND `+liveOf("o")+` AND (`+writtenLater("o.held", "h.held")+` OR o.held = h.held AND o.lane < h.lane))),
reach(name) AS (
	SELECT ?2
	UNION SELECT stem FROM held
	UNION SELECT r.lane FROM held CROSS JOIN lane_holds r INDEXED BY lane_holds_stem ON r.drive = ?1 AND r.stem = held.stem WHERE r.down > 0 AND NOT `+writtenLater("r.seen", "r.down")+` AND r.successor = '' OR `+unstamped("r")+` AND EXISTS (`+goneSQL("r")+` AND gone.successor = '')
	UNION SELECT r.lane FROM reach CROSS JOIN lane_holds r INDEXED BY lane_holds_successor ON r.drive = ?1 AND r.successor = reach.name WHERE r.successor != '' AND r.down > 0 AND NOT `+writtenLater("r.seen", "r.down")+`
)
SELECT name FROM reach WHERE name != ?2 ORDER BY name`, drive, lane)
	if err != nil {
		return nil, fmt.Errorf("read the aliases of %s on %s: %w", lane, drive, err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan the aliases of %s on %s: %w", lane, drive, err)
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

// Successors follows the stand-down records of drive from lane, each naming the
// lane that took the last one over; standDown is the seq of lane's own newest
// stand-down, 0 when it never stood down. A stand-down is its first --to lane's
// own: the lanes it copies, a successor it names included, did not stand down.
// Each step is one indexed registry lookup.
func (s *Store) Successors(ctx context.Context, drive, lane string) (chain []string, standDown int64, err error) {
	if err := s.laneRegistry(ctx); errors.Is(err, ErrNoLaneRegistry) {
		downs, err := s.StandDowns(ctx, drive)
		return downs.Chain(lane), downs[lane].Seq, err
	} else if err != nil {
		return nil, 0, err
	}
	for cur := lane; ; {
		var successor string
		var down int64
		err := s.db.QueryRowContext(ctx, "SELECT down, successor FROM lane_holds WHERE drive = ? AND lane = ? ORDER BY down DESC LIMIT 1", drive, cur).Scan(&down, &successor)
		if errors.Is(err, sql.ErrNoRows) {
			return chain, standDown, nil
		}
		if err != nil {
			return nil, 0, fmt.Errorf("read the successor of %s on %s: %w", cur, drive, err)
		}
		if cur == lane {
			standDown = down
		}
		if successor == "" || successor == lane || slices.Contains(chain, successor) {
			return chain, standDown, nil
		}
		chain, cur = append(chain, successor), successor
	}
}

// LastDown names the lane behind name on drive that stood down last and the
// seq of that stand-down: name itself when it carries a number, else the
// newest stood-down lane of the stem name. Seq is 0 when none stood down.
func (s *Store) LastDown(ctx context.Context, drive, name string) (lane string, seq int64, err error) {
	err = s.db.QueryRowContext(ctx, "SELECT lane, down FROM lane_holds WHERE drive = ?1 AND (lane = ?2 OR ?3 AND stem = ?2 AND "+ownStem("lane_holds")+") AND down > 0 ORDER BY down DESC LIMIT 1", drive, name, Stem(name) == name).Scan(&lane, &seq)
	if errors.Is(err, sql.ErrNoRows) {
		return "", 0, nil
	}
	if err != nil {
		return "", 0, fmt.Errorf("read the last stand-down under %s on %s: %w", name, drive, err)
	}
	return lane, seq, nil
}

// Generations lists every lane registered under stem on drive, live or stood
// down, oldest name first: the names a launch numbers past, so none is reused.
// The query reads the stem's own rows through its index.
func (s *Store) Generations(ctx context.Context, drive, stem string) ([]string, error) {
	if err := s.laneRegistry(ctx); err != nil {
		return nil, err
	}
	return generations(ctx, s.db, drive, stem)
}

func generations(ctx context.Context, q rowsQuerier, drive, stem string) ([]string, error) {
	rows, err := q.QueryContext(ctx, "SELECT lane FROM lane_holds INDEXED BY lane_holds_stem WHERE drive = ? AND stem = ? ORDER BY lane", drive, stem)
	if err != nil {
		return nil, fmt.Errorf("read the generations of %s on %s: %w", stem, drive, err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var lane string
		if err := rows.Scan(&lane); err != nil {
			return nil, fmt.Errorf("scan the generations of %s on %s: %w", stem, drive, err)
		}
		out = append(out, lane)
	}
	return out, rows.Err()
}

func (s *Store) lanesAnswering(ctx context.Context, drive string, names []string) ([]string, error) {
	switch err := s.laneRegistry(ctx); {
	case errors.Is(err, ErrNoLaneRegistry):
		return names, nil
	case err != nil:
		return nil, err
	}
	return lanesAnswering(ctx, s.db, drive, names)
}

func lanesAnswering(ctx context.Context, q rowsQuerier, drive string, names []string) ([]string, error) {
	out := slices.Clone(names)
	for _, name := range names {
		if Stem(name) != name {
			continue
		}
		held, err := generations(ctx, q, drive, name)
		if err != nil {
			return nil, err
		}
		out = append(out, held...)
	}
	return out, nil
}

// Holding returns which of lanes on drive hold their stem: a numbered lane that
// is the stem's newest live registration, so mail to the stem reaches it. One
// query reads every lane's own row and its stem's index, whatever the drive's
// other lanes.
func (s *Store) Holding(ctx context.Context, drive string, lanes []string) ([]string, error) {
	switch err := s.laneRegistry(ctx); {
	case errors.Is(err, ErrNoLaneRegistry) || len(lanes) == 0:
		return nil, nil
	case err != nil:
		return nil, err
	}
	changes, exact, err := s.aliasChanges(ctx)
	if err != nil {
		return nil, err
	}
	if !exact {
		return s.holdingOf(ctx, drive, lanes)
	}
	memo := &s.reads.aliases
	var out, missing []string
	memo.mu.Lock()
	for _, lane := range lanes {
		held, known := memo.holding[aliasKey{drive, lane}]
		switch {
		case !known:
			missing = append(missing, lane)
		case held:
			out = append(out, lane)
		}
	}
	memo.mu.Unlock()
	if len(missing) > 0 {
		found, err := s.holdingOf(ctx, drive, missing)
		if err != nil {
			return nil, err
		}
		out = append(out, found...)
		memo.mu.Lock()
		if memo.changes == changes {
			if memo.holding == nil {
				memo.holding = map[aliasKey]bool{}
			}
			for _, lane := range missing {
				memo.holding[aliasKey{drive, lane}] = slices.Contains(found, lane)
			}
		}
		memo.mu.Unlock()
	}
	slices.Sort(out)
	return out, nil
}

func (s *Store) holdingOf(ctx context.Context, drive string, lanes []string) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT h.lane FROM lane_holds h WHERE h.drive = ? AND h.lane IN (`+strings.Repeat("?,", len(lanes)-1)+`?) AND h.stem != h.lane AND `+ownStem("h")+` AND `+liveOf("h")+`
	AND NOT EXISTS (SELECT 1 FROM lane_holds o INDEXED BY lane_holds_stem WHERE o.drive = h.drive AND o.stem = h.stem AND o.lane != h.lane AND `+ownStem("o")+` AND `+liveOf("o")+` AND (`+writtenLater("o.held", "h.held")+` OR o.held = h.held AND o.lane < h.lane))
	ORDER BY h.lane`, append([]any{drive}, toAny(lanes)...)...)
	if err != nil {
		return nil, fmt.Errorf("read which lanes hold their stem on %s: %w", drive, err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var lane string
		if err := rows.Scan(&lane); err != nil {
			return nil, fmt.Errorf("scan which lanes hold their stem on %s: %w", drive, err)
		}
		out = append(out, lane)
	}
	return out, rows.Err()
}

const refusedOnly = `down = 0 AND EXISTS (SELECT 1 FROM records r WHERE r.seq = lane_holds.held AND r.topic = ?1)
	AND NOT EXISTS (SELECT 1 FROM records r WHERE r.drive = lane_holds.drive AND r.lane = lane_holds.lane AND r.topic != ?1)
	AND NOT EXISTS (SELECT 1 FROM sessions t WHERE t.drive = lane_holds.drive AND t.lane = lane_holds.lane)`

// dropRefusedLanes removes the registry row an older cci's refused post left: its
// blocker named the refused lane as its writer, so the name counted as a live
// lane and, being newest, took the stem from the lane really holding it. A cci
// on an older pin still writes that blocker, and the relay carries it here.
func (s *Store) dropRefusedLanes(ctx context.Context) error {
	var found bool
	if err := s.db.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM lane_holds WHERE "+refusedOnly+")", RefusedPostTopic).Scan(&found); err != nil {
		return fmt.Errorf("look for lanes only a refused post registered: %w", err)
	}
	if !found {
		return nil
	}
	if _, err := s.rw.ExecContext(ctx, "DELETE FROM lane_holds WHERE "+refusedOnly, RefusedPostTopic); err != nil {
		return fmt.Errorf("drop lanes only a refused post registered: %w", err)
	}
	return nil
}

func (s *Store) waitingAliases(ctx context.Context, tx *sql.Tx, drive, lane string) (string, []any, error) {
	switch err := s.laneRegistry(ctx); {
	case errors.Is(err, ErrNoLaneRegistry):
		return "", nil, nil
	case err != nil:
		return "", nil, err
	}
	names, err := aliases(ctx, tx, drive, lane)
	if err != nil || len(names) == 0 {
		return "", nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT o.lane, o.held, o.down, `+liveOf("o")+` FROM lane_holds h CROSS JOIN lane_holds o INDEXED BY lane_holds_stem ON o.drive = h.drive AND o.stem = h.stem WHERE h.drive = ? AND h.lane = ? AND `+ownStem("h")+` AND `+ownStem("o")+`
UNION SELECT lane, held, down, `+liveOf("lane_holds")+` FROM lane_holds WHERE drive = ? AND lane IN (`+placeholders(len(names))+`)`,
		append([]any{drive, lane, drive}, toAny(names)...)...)
	if err != nil {
		return "", nil, fmt.Errorf("read the registry around %s on %s: %w", lane, drive, err)
	}
	defer func() { _ = rows.Close() }()
	downs := map[string]int64{}
	var held, lastDown int64
	otherLive := false
	for rows.Next() {
		var name string
		var at, down int64
		var live bool
		if err := rows.Scan(&name, &at, &down, &live); err != nil {
			return "", nil, fmt.Errorf("scan the registry around %s on %s: %w", lane, drive, err)
		}
		switch {
		case name == lane:
			held = at
		case live:
			otherLive = true
		default:
			downs[name] = max(downs[name], down)
			lastDown = max(lastDown, down)
		}
	}
	if err := rows.Err(); err != nil {
		return "", nil, err
	}
	floor := min(held, lastDown)
	if otherLive {
		floor = held
	}
	var arms []string
	var params []any
	for _, name := range names {
		arms = append(arms, "(a.address = ? AND a.source_seq > ?)")
		params = append(params, name, max(floor, downs[name]))
	}
	return " OR " + strings.Join(arms, " OR "), params, nil
}

func (s *Store) heardAsks(ctx context.Context, q rowsQuerier, drive string, open []Record) ([]Record, error) {
	var askers []string
	for _, o := range open {
		if o.Kind == kinds.Ask && !slices.Contains(askers, o.Lane) {
			askers = append(askers, o.Lane)
		}
	}
	if len(askers) == 0 {
		return open, nil
	}
	switch err := s.laneRegistry(ctx); {
	case errors.Is(err, ErrNoLaneRegistry):
		return open, nil
	case err != nil:
		return nil, err
	}
	gone, err := s.unheardNow(ctx, q, drive, askers)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(open, func(o Record) bool { return o.Kind == kinds.Ask && gone[o.Lane] }), nil
}

func (s *Store) unheardNow(ctx context.Context, q rowsQuerier, drive string, lanes []string) (map[string]bool, error) {
	model := s.reads.model.Load()
	if model == nil || q != rowsQuerier(s.db) {
		return unheard(ctx, q, drive, lanes)
	}
	mark, live := model.mark(ctx)
	if !live {
		return unheard(ctx, q, drive, lanes)
	}
	memo, key := &s.reads.aliases, drive+"\x00"+strings.Join(lanes, "\x00")
	memo.mu.Lock()
	if memo.heardAt != mark {
		clear(memo.unheard)
		memo.heardAt = mark
	}
	gone, known := memo.unheard[key]
	memo.mu.Unlock()
	if known {
		return gone, nil
	}
	gone, err := unheard(ctx, q, drive, lanes)
	if err != nil {
		return nil, err
	}
	memo.mu.Lock()
	defer memo.mu.Unlock()
	if memo.heardAt == mark {
		if memo.unheard == nil {
			memo.unheard = map[string]map[string]bool{}
		}
		memo.unheard[key] = gone
	}
	return gone, nil
}

func unheard(ctx context.Context, q rowsQuerier, drive string, lanes []string) (map[string]bool, error) {
	names, _ := json.Marshal(lanes)
	rows, err := q.QueryContext(ctx, `WITH RECURSIVE
asker(lane) AS (SELECT value FROM json_each(?2)),
chain(asker, lane) AS (
	SELECT lane, lane FROM asker
	UNION SELECT chain.asker, h.successor FROM chain JOIN lane_holds h ON h.drive = ?1 AND h.lane = chain.lane WHERE h.successor != ''
),
stems(asker, stem) AS (SELECT DISTINCT chain.asker, h.stem FROM chain JOIN lane_holds h ON h.drive = ?1 AND h.lane = chain.lane)
SELECT a.lane FROM asker a WHERE EXISTS (SELECT 1 FROM lane_holds h WHERE h.drive = ?1 AND h.lane = a.lane)
	AND NOT EXISTS (SELECT 1 FROM stems CROSS JOIN lane_holds h INDEXED BY lane_holds_stem ON h.drive = ?1 AND h.stem = stems.stem WHERE stems.asker = a.lane AND `+liveOf("h")+` AND NOT `+endedSQL("h")+`)`, drive, string(names))
	if err != nil {
		return nil, fmt.Errorf("read which askers on %s no lane hears: %w", drive, err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]bool{}
	for rows.Next() {
		var lane string
		if err := rows.Scan(&lane); err != nil {
			return nil, fmt.Errorf("scan an asker on %s no lane hears: %w", drive, err)
		}
		out[lane] = true
	}
	return out, rows.Err()
}

func endedSQL(table string) string {
	return "COALESCE((SELECT kind FROM records r WHERE r.drive = " + table + ".drive AND r.lane = " + table + ".lane AND r.kind NOT IN ('claim', 'peer', 'digest') AND NOT (r.kind = 'handoff' AND json_extract(r.refs, '$.ccn') IS NOT NULL) ORDER BY r.at * 1000000 + r.seq DESC LIMIT 1) IN ('done', 'stopped', 'handoff', 'stand-down'), 0)"
}

func toAny(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}
