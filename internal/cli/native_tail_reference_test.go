package cli_test

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/yasyf/cc-inbox/internal/cli"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/store"
)

type nativeTailCall struct {
	claude, codex, agent string
	args                 []string
	tier                 string
}

type nativeTailResult struct {
	Code int    `json:"returncode"`
	Out  []byte `json:"stdout_b64"`
	Err  []byte `json:"stderr_b64"`
}

type nativeTailSeedCalls struct {
	begins  int
	commits int
}

type nativeTailFixture struct {
	home string
	node string
	st   *store.Store
	db   *sql.DB
	seed nativeTailSeedCalls
}

func newNativeTailFixture(t *testing.T, call nativeTailCall, sets []nativeTailSet) nativeTailFixture {
	t.Helper()
	home := t.TempDir()
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CODE_SESSION_ID", call.claude)
	t.Setenv("CODEX_THREAD_ID", call.codex)
	t.Setenv("CCI_AGENT_ID", call.agent)
	st, err := store.Open(t.Context(), home)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	db, err := sql.Open("sqlite", filepath.Join(home, store.DBFile))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	node := st.Self()
	var seedCalls nativeTailSeedCalls
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	seedCalls.begins++
	defer func() { _ = tx.Rollback() }()
	seedNativeTailFixture(t, tx, node)
	if call.tier != "" {
		if err := relay.SaveConfig(home, relay.Config{Mesh: "native", URL: "https://relay.invalid", Tier: call.tier}); err != nil {
			t.Fatal(err)
		}
	}
	address, err := json.Marshal([]string{store.PeerAddressOn(node, store.PeerKey{Session: "reader", Agent: "worker"}.String())})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(t.Context(), `INSERT INTO records(drive,lane,kind,at,text,recipients,source,hash)
VALUES('f','worker','note',4102444800000,'worker mail',?,'post','native-mail')`, string(address)); err != nil {
		t.Fatal(err)
	}
	refs, err := json.Marshal(store.Refs{PRs: []store.PR{{Number: 29020}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(t.Context(), `INSERT INTO records(drive,lane,kind,at,text,topic,refs,source,hash)
VALUES('d','held','hold',4102444800000,'hold #29020','#29020',?,'post','native-hold')`, string(refs)); err != nil {
		t.Fatal(err)
	}
	for _, set := range sets {
		if _, err := tx.ExecContext(t.Context(), "UPDATE records SET "+set.set+" WHERE seq = ?", set.seq); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	seedCalls.commits++
	return nativeTailFixture{home: home, node: node, st: st, db: db, seed: seedCalls}
}

func runNativeTailReference(t *testing.T, args []string) nativeTailResult {
	t.Helper()
	var out, stderr bytes.Buffer
	cmd := cli.NewRootCmd()
	cmd.SetArgs(args)
	cmd.SetOut(&out)
	cmd.SetErr(&stderr)
	code := 0
	if err := cmd.ExecuteContext(t.Context()); err != nil {
		_, _ = fmt.Fprintln(&stderr, "cci:", err)
		code = 1
	}
	return nativeTailResult{Code: code, Out: out.Bytes(), Err: stderr.Bytes()}
}
