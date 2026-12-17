package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/yasyf/cc-inbox/internal/node"
)

type Member struct {
	Mesh      string    `json:"mesh"`
	Node      string    `json:"node"`
	PublicKey []byte    `json:"public_key"`
	Name      string    `json:"name,omitempty"`
	Tier      node.Tier `json:"tier"`
	Via       string    `json:"via"`
	By        string    `json:"by"`
	At        time.Time `json:"at"`
}

var (
	tiers = []node.Tier{node.TierOwner, node.TierService, node.TierPaired}
	vias  = []string{"mesh", "relay", "pair"}
)

const memberSelect = `SELECT mm.mesh, m.node, m.public_key, m.name, mm.tier, mm.via, mm.by, mm.at
FROM mesh_members mm JOIN members m ON m.node = mm.node`

func (s *Store) PutMember(ctx context.Context, m Member) error {
	if m.Mesh == "" {
		return fmt.Errorf("member %s: mesh is required", m.Node)
	}
	if m.Node != node.IDOf(m.PublicKey) {
		return fmt.Errorf("member %s does not match its public key (%s)", m.Node, node.IDOf(m.PublicKey))
	}
	if !slices.Contains(tiers, m.Tier) {
		return fmt.Errorf("member %s: tier %q is not owner, service or paired", m.Node, m.Tier)
	}
	if !slices.Contains(vias, m.Via) {
		return fmt.Errorf("member %s: via %q is not mesh, relay or pair", m.Node, m.Via)
	}
	if m.At.IsZero() {
		m.At = s.Now().UTC()
	}
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pin member %s: %w", m.Node, err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `INSERT INTO members (node, public_key, name) VALUES (?, ?, ?)
ON CONFLICT (node) DO UPDATE SET public_key = excluded.public_key, name = CASE WHEN excluded.name != '' THEN excluded.name ELSE members.name END`,
		m.Node, m.PublicKey, m.Name); err != nil {
		return fmt.Errorf("pin member %s: %w", m.Node, err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mesh_members (mesh, node, tier, via, by, at) VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (mesh, node) DO UPDATE SET tier = excluded.tier, via = excluded.via, by = excluded.by, at = excluded.at`,
		m.Mesh, m.Node, string(m.Tier), m.Via, m.By, m.At.UnixMilli()); err != nil {
		return fmt.Errorf("pin member %s on mesh %s: %w", m.Node, m.Mesh, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("pin member %s: %w", m.Node, err)
	}
	return nil
}

func (s *Store) Member(ctx context.Context, mesh, id string) (Member, error) {
	m, err := scanMember(s.db.QueryRowContext(ctx, memberSelect+" WHERE mm.mesh = ? AND mm.node = ?", mesh, id))
	if errors.Is(err, sql.ErrNoRows) {
		return Member{}, err
	}
	if err != nil {
		return Member{}, fmt.Errorf("read member %s on mesh %s: %w", id, mesh, err)
	}
	return m, nil
}

func (s *Store) Members(ctx context.Context, mesh string) ([]Member, error) {
	var (
		rows *sql.Rows
		err  error
	)
	if mesh != "" {
		rows, err = s.db.QueryContext(ctx, memberSelect+" WHERE mm.mesh = ? ORDER BY mm.node", mesh)
	} else {
		rows, err = s.db.QueryContext(ctx, memberSelect+" ORDER BY mm.mesh, mm.node")
	}
	if err != nil {
		return nil, fmt.Errorf("list members: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []Member
	for rows.Next() {
		m, err := scanMember(rows)
		if err != nil {
			return nil, fmt.Errorf("scan member: %w", err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) MemberMeshes(ctx context.Context, id string) ([]Member, error) {
	rows, err := s.db.QueryContext(ctx, memberSelect+" WHERE mm.node = ? ORDER BY mm.mesh", id)
	if err != nil {
		return nil, fmt.Errorf("list meshes for member %s: %w", id, err)
	}
	defer func() { _ = rows.Close() }()
	var out []Member
	for rows.Next() {
		m, err := scanMember(rows)
		if err != nil {
			return nil, fmt.Errorf("scan member: %w", err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) MemberNodesByName(ctx context.Context, name string) ([]string, error) {
	if name == "" {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, "SELECT node FROM members WHERE name = ? ORDER BY node", name)
	if err != nil {
		return nil, fmt.Errorf("find members named %q: %w", name, err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan member node: %w", err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

func (s *Store) MemberNames(ctx context.Context) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT node, name FROM members WHERE name != ''")
	if err != nil {
		return nil, fmt.Errorf("read member names: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]string{}
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			return nil, fmt.Errorf("scan member name: %w", err)
		}
		out[id] = name
	}
	return out, rows.Err()
}

func (s *Store) SetMemberName(ctx context.Context, id, name string) error {
	if name == "" {
		return nil
	}
	if _, err := s.rw.ExecContext(ctx, "UPDATE members SET name = ? WHERE node = ?", name, id); err != nil {
		return fmt.Errorf("set member name for %s: %w", id, err)
	}
	return nil
}

func (s *Store) DropMember(ctx context.Context, mesh, id string) (bool, error) {
	tx, err := s.rw.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("drop member %s: %w", id, err)
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, "DELETE FROM mesh_members WHERE mesh = ? AND node = ?", mesh, id)
	if err != nil {
		return false, fmt.Errorf("drop member %s from mesh %s: %w", id, mesh, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("drop member %s from mesh %s: %w", id, mesh, err)
	}
	var remaining int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM mesh_members WHERE node = ?", id).Scan(&remaining); err != nil {
		return false, fmt.Errorf("count remaining meshes for %s: %w", id, err)
	}
	if remaining == 0 {
		if _, err := tx.ExecContext(ctx, "DELETE FROM members WHERE node = ?", id); err != nil {
			return false, fmt.Errorf("drop member %s: %w", id, err)
		}
		if err := forget(ctx, tx, id); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("drop member %s: %w", id, err)
	}
	return n > 0, nil
}

func (s *Store) migrateMembersMeshes(ctx context.Context, tx *sql.Tx) error {
	dir := filepath.Join(s.home, "relay")
	root, err := os.OpenRoot(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open relay dir for member migration: %w", err)
	}
	defer func() { _ = root.Close() }()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read relay dir for member migration: %w", err)
	}
	var meshes []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		raw, err := root.ReadFile(filepath.Join(e.Name(), "config.json"))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("read relay config %s: %w", e.Name(), err)
		}
		var cfg struct {
			Mesh string `json:"mesh"`
		}
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return fmt.Errorf("decode relay config %s: %w", e.Name(), err)
		}
		mesh := cfg.Mesh
		if mesh == "" {
			mesh = e.Name()
		}
		if !slices.Contains(meshes, mesh) {
			meshes = append(meshes, mesh)
		}
	}
	if len(meshes) == 0 {
		return nil
	}
	hasDefault := false
	for _, mesh := range meshes {
		if mesh == "default" {
			hasDefault = true
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO mesh_members (mesh, node, tier, via, by, at)
SELECT ?, node, tier, via, by, at FROM mesh_members WHERE mesh = 'default'`, mesh); err != nil {
			return fmt.Errorf("copy migrated members into mesh %s: %w", mesh, err)
		}
	}
	if !hasDefault {
		if _, err := tx.ExecContext(ctx, "DELETE FROM mesh_members WHERE mesh = 'default'"); err != nil {
			return fmt.Errorf("drop default member migration placeholder: %w", err)
		}
	}
	return nil
}

func scanMember(row scanner) (Member, error) {
	var (
		m    Member
		tier string
		at   int64
	)
	if err := row.Scan(&m.Mesh, &m.Node, &m.PublicKey, &m.Name, &tier, &m.Via, &m.By, &at); err != nil {
		return Member{}, err
	}
	m.Tier, m.At = node.Tier(tier), time.UnixMilli(at).UTC()
	return m, nil
}
