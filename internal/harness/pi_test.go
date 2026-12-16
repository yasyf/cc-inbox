package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPiSessionRegistryAndLiveness(t *testing.T) {
	dir := t.TempDir()
	sessionID := "01a27e11-1111-7000-8000-000000000001"
	transcript := filepath.Join(dir, "session.jsonl")
	if err := os.WriteFile(transcript, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	entry := PiSession{
		ID:            sessionID,
		PID:           os.Getpid(),
		Cwd:           dir,
		SessionFile:   transcript,
		StartedAt:     time.Now().UTC().Format(time.RFC3339Nano),
		ChannelSocket: filepath.Join(dir, sessionID+".sock"),
	}
	raw, _ := json.Marshal(entry)
	if err := os.WriteFile(filepath.Join(dir, sessionID+".json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx := WithPiDir(context.Background(), dir)
	got, ok, err := PiSessionByID(ctx, sessionID)
	if err != nil || !ok {
		t.Fatalf("PiSessionByID = (%+v, %v, %v)", got, ok, err)
	}
	if got.PID != os.Getpid() || got.ChannelSocket != entry.ChannelSocket {
		t.Fatalf("unexpected entry: %+v", got)
	}
	byPID, ok, err := PiSessionByPID(ctx, os.Getpid())
	if err != nil || !ok || byPID.ID != sessionID {
		t.Fatalf("PiSessionByPID = (%+v, %v, %v)", byPID, ok, err)
	}
	sess := got.Session()
	if !sess.Alive(Procs{}) {
		t.Fatal("expected current process PiSession to be alive")
	}
	if sess.Address() != "pi:"+entry.ChannelSocket {
		t.Fatalf("Address = %q, want %q", sess.Address(), "pi:"+entry.ChannelSocket)
	}
	gotTranscript, err := Transcript(ctx, sessionID)
	if err != nil || gotTranscript != transcript {
		t.Fatalf("Transcript = (%q, %v), want %q", gotTranscript, err, transcript)
	}
	running, ok, err := Running(ctx, sessionID)
	if err != nil || !ok || running.SessionID != sessionID {
		t.Fatalf("Running = (%+v, %v, %v)", running, ok, err)
	}
}
