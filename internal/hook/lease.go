package hook

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// DefaultLeaseTTL is how long a Cursor hook session lease stays valid when
	// it carries no explicit ExpiresAt timestamp.
	DefaultLeaseTTL = 24 * time.Hour

	leaseDirName = "cursor-leases"
)

// Lease records the active Cursor conversation for a workspace so cci mcp-stdio
// can resolve the session without headersHelper or ~/.claude/sessions lookup.
type Lease struct {
	SessionID string    `json:"session_id"`
	Workspace string    `json:"workspace"`
	Drive     string    `json:"drive,omitempty"`
	Lane      string    `json:"lane,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}

// Expired reports whether l is past its expiry at now.
func (l Lease) Expired(now time.Time) bool {
	if !l.ExpiresAt.IsZero() {
		return !now.Before(l.ExpiresAt)
	}
	if l.UpdatedAt.IsZero() {
		return false
	}
	return now.Sub(l.UpdatedAt) >= DefaultLeaseTTL
}

// CanonicalWorkspace normalizes dir for stable workspace-keyed lease lookup.
func CanonicalWorkspace(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return ""
	}
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	if resolved, err := filepath.EvalSymlinks(dir); err == nil {
		dir = resolved
	}
	return filepath.Clean(dir)
}

// LeasePath returns the workspace-keyed lease file path under home.
func LeasePath(home, workspace string) string {
	sum := sha256.Sum256([]byte(CanonicalWorkspace(workspace)))
	return filepath.Join(home, leaseDirName, hex.EncodeToString(sum[:8])+".json")
}

// WriteLease atomically stores a workspace lease under home.
func WriteLease(home string, lease Lease) error {
	if home == "" {
		return errors.New("cci home is empty")
	}
	lease.SessionID = strings.TrimSpace(lease.SessionID)
	lease.Workspace = CanonicalWorkspace(lease.Workspace)
	if lease.SessionID == "" || lease.Workspace == "" {
		return errors.New("lease requires session_id and workspace")
	}
	if lease.UpdatedAt.IsZero() {
		lease.UpdatedAt = time.Now().UTC()
	}
	if lease.ExpiresAt.IsZero() {
		lease.ExpiresAt = lease.UpdatedAt.Add(DefaultLeaseTTL)
	}
	dir := filepath.Join(home, leaseDirName)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create cursor lease dir: %w", err)
	}
	raw, err := json.Marshal(lease)
	if err != nil {
		return fmt.Errorf("encode cursor lease: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".lease-*.tmp")
	if err != nil {
		return fmt.Errorf("create cursor lease temp file: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write cursor lease: %w", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("chmod cursor lease: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close cursor lease: %w", err)
	}
	target := LeasePath(home, lease.Workspace)
	if err := os.Rename(tmpPath, target); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("install cursor lease: %w", err)
	}
	return nil
}

// ReadLease loads the workspace lease under home, returning ok=false when absent or expired.
func ReadLease(home, workspace string, now time.Time) (Lease, bool, error) {
	if home == "" || strings.TrimSpace(workspace) == "" {
		return Lease{}, false, nil
	}
	return ReadLeaseFile(LeasePath(home, workspace), now)
}

// ReadLeaseFile loads a lease from path, returning ok=false when absent or expired.
func ReadLeaseFile(path string, now time.Time) (Lease, bool, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // G304: lease path is caller-configured or derived from CCI_HOME.
	if errors.Is(err, fs.ErrNotExist) {
		return Lease{}, false, nil
	}
	if err != nil {
		return Lease{}, false, fmt.Errorf("read cursor lease: %w", err)
	}
	var lease Lease
	if err := json.Unmarshal(raw, &lease); err != nil {
		return Lease{}, false, fmt.Errorf("decode cursor lease: %w", err)
	}
	if lease.SessionID == "" || lease.Expired(now) {
		return Lease{}, false, nil
	}
	return lease, true, nil
}
