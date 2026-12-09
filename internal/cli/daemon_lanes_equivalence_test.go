package cli_test

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/server"
	"github.com/yasyf/cc-inbox/internal/store"
)

func TestDaemonLaneScoreTieIsNotMaximumSequence(t *testing.T) {
	home := t.TempDir()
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
	if _, err := db.ExecContext(t.Context(), `INSERT INTO records(seq,drive,lane,kind,at,text,source,hash) VALUES(1,'d','one','note',2,'first','post','a'),(1000001,'d','one','note',1,'tie','post','b')`); err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	server.New(st, time.Second).Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/v1/lanes?drive=d", nil).WithContext(t.Context()))
	var rows []store.Record
	if err := json.Unmarshal(response.Body.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	if response.Code != http.StatusOK || len(rows) != 1 || rows[0].Seq != 1 {
		t.Fatalf("score tie changed: status=%d rows=%v", response.Code, rows)
	}
	t.Logf("actual_http_lanes equal_score_first_seq=%d later_seq=1000001", rows[0].Seq)
}
