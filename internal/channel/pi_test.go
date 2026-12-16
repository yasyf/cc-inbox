package channel

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yasyf/cc-interact/delivery"

	"github.com/yasyf/cc-inbox/internal/daemon"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/server"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func TestServePiDeliversAndAdvancesCursor(t *testing.T) {
	st, _ := testutil.Store(t)
	feed := server.New(st, time.Millisecond)
	httpSrv := httptest.NewServer(feed.Handler())
	defer httpSrv.Close()
	defer feed.Close()
	st.FollowThrough(daemon.Follows(st.HomeDir(), httpSrv.Listener.Addr().String()))

	sockDir, err := os.MkdirTemp("", "ccipi")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "pi.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	delivered := make(chan delivery.PiDeliveryRequest, 4)
	var failFirst atomic.Bool
	failFirst.Store(true)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /deliver", func(w http.ResponseWriter, r *http.Request) {
		var req delivery.PiDeliveryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if failFirst.Swap(false) {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		delivered <- req
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(delivery.PiDeliveryResult{
			OK:          true,
			DeliveredAs: delivery.PiDeliverFollowUp,
			Idle:        true,
			SessionID:   "pi-sess-1",
		})
	})
	udsSrv := &http.Server{Handler: mux}
	go func() { _ = udsSrv.Serve(ln) }()
	defer func() { _ = udsSrv.Close() }()

	prevIdle := idle
	idle = 20 * time.Millisecond
	t.Cleanup(func() { idle = prevIdle })

	window := store.Window{PID: os.Getpid(), Started: 12345}
	proc := store.Window{PID: os.Getpid(), Started: 12346}
	sub := store.PeerMail("pi-sess-1", window)
	if _, err := st.Subscribe(t.Context(), sub); err != nil {
		t.Fatal(err)
	}

	sink, err := delivery.NewPiChannelSink(delivery.PiChannelConfig{
		Source:     Source,
		SocketPath: sock,
	})
	if err != nil {
		t.Fatal(err)
	}

	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- ServePi(ctx, st, window, proc, sink, pr)
	}()

	time.Sleep(50 * time.Millisecond)
	rec := testutil.Post(t, st, store.Record{
		Drive: "d",
		Lane:  "sender",
		Kind:  kinds.Ask,
		To:    []string{store.PeerAddress("pi-sess-1")},
		Text:  "wake up pi",
	})

	select {
	case req := <-delivered:
		if req.Seq != rec.Seq || req.Type != string(kinds.Ask) || req.Source != Source {
			t.Fatalf("unexpected delivery: %+v", req)
		}
		if req.Meta["seq"] != "1" || req.Meta["kind"] != "ask" || req.Meta["lane"] != "sender" {
			t.Fatalf("unexpected meta: %+v", req.Meta)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Pi delivery after transient error retry")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		cur, _, _ := st.Cursor(t.Context(), sub.Cursor, sub.Drive)
		sent, _, _ := st.Cursor(t.Context(), sub.SentCursor(), sub.Drive)
		if cur == rec.Seq && sent == rec.Seq {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cur, _, _ := st.Cursor(t.Context(), sub.Cursor, sub.Drive)
	sent, _, _ := st.Cursor(t.Context(), sub.SentCursor(), sub.Drive)
	if cur != rec.Seq || sent != rec.Seq {
		t.Fatalf("cursors = (%d, %d), want (%d, %d)", cur, sent, rec.Seq, rec.Seq)
	}

	_ = pw.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServePi = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServePi did not exit on stdin EOF")
	}
}

func TestServePiDaemonFollowLatency(t *testing.T) {
	st, _ := testutil.Store(t)
	feed := server.New(st, 5*time.Millisecond)
	httpSrv := httptest.NewServer(feed.Handler())
	defer httpSrv.Close()
	defer feed.Close()
	st.FollowThrough(daemon.Follows(st.HomeDir(), httpSrv.Listener.Addr().String()))

	sockDir, err := os.MkdirTemp("", "ccipilat")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "pi.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	type arrival struct {
		seq int64
		at  time.Time
	}
	arrived := make(chan arrival, 64)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /deliver", func(w http.ResponseWriter, r *http.Request) {
		var req delivery.PiDeliveryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		arrived <- arrival{seq: req.Seq, at: time.Now()}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(delivery.PiDeliveryResult{
			OK:          true,
			DeliveredAs: delivery.PiDeliverFollowUp,
			Idle:        true,
			SessionID:   "pi-lat-1",
		})
	})
	udsSrv := &http.Server{Handler: mux}
	go func() { _ = udsSrv.Serve(ln) }()
	defer func() { _ = udsSrv.Close() }()

	sink, err := delivery.NewPiChannelSink(delivery.PiChannelConfig{
		Source:     Source,
		SocketPath: sock,
	})
	if err != nil {
		t.Fatal(err)
	}

	const n = 20
	rawDurations := make([]time.Duration, 0, n)
	for i := range n {
		start := time.Now()
		if _, err := sink.DeliverRaw(t.Context(), delivery.PiDeliveryRequest{
			Source:  Source,
			Seq:     int64(i + 1),
			Type:    "note",
			Content: "ping",
		}); err != nil {
			t.Fatal(err)
		}
		rawDurations = append(rawDurations, time.Since(start))
		<-arrived
	}

	window := store.Window{PID: os.Getpid(), Started: 22345}
	proc := store.Window{PID: os.Getpid(), Started: 22346}
	sub := store.PeerMail("pi-lat-1", window)
	if _, err := st.Subscribe(t.Context(), sub); err != nil {
		t.Fatal(err)
	}

	pr, pw := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- ServePi(ctx, st, window, proc, sink, pr)
	}()

	time.Sleep(100 * time.Millisecond)

	e2eDurations := make([]time.Duration, 0, n)
	for i := range n {
		start := time.Now()
		rec := testutil.Post(t, st, store.Record{
			Drive: "d",
			Lane:  "sender",
			Kind:  kinds.Note,
			To:    []string{store.PeerAddress("pi-lat-1")},
			Text:  fmt.Sprintf("latency probe %d", i+1),
		})
		feed.Kick()
		select {
		case got := <-arrived:
			if got.seq != rec.Seq {
				t.Fatalf("got seq %d, want %d", got.seq, rec.Seq)
			}
			e2eDurations = append(e2eDurations, got.at.Sub(start))
		case err := <-done:
			t.Fatalf("ServePi exited early before seq %d: %v", rec.Seq, err)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for seq %d", rec.Seq)
		}
	}

	slices.Sort(rawDurations)
	slices.Sort(e2eDurations)
	t.Logf("raw_uds_hop (n=%d): min=%s p50=%s p95=%s max=%s",
		n, rawDurations[0], rawDurations[n/2], rawDurations[(n*95)/100], rawDurations[n-1])
	t.Logf("cci_daemon_follow_to_uds (n=%d, pace=5ms): min=%s p50=%s p95=%s max=%s",
		n, e2eDurations[0], e2eDurations[n/2], e2eDurations[(n*95)/100], e2eDurations[n-1])

	_ = pw.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServePi = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServePi did not exit on stdin EOF")
	}
}
