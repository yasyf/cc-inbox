package channel

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yasyf/cc-interact/delivery"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/store"
)

func TestServeV1DeliversAndAdvancesCursorOnlyOnAck(t *testing.T) {
	oldInterval, oldIdle := interval, idle
	interval, idle = 25*time.Millisecond, 25*time.Millisecond
	t.Cleanup(func() { interval, idle = oldInterval, oldIdle })

	st, err := store.Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	window := store.Window{PID: os.Getpid(), Started: 12345}
	proc := store.Window{PID: os.Getpid(), Started: 12345}
	sessionID := "pi-chan-1"
	sub := store.Subscription{
		Session: sessionID,
		Window:  window,
		Drive:   "demo",
		Reader:  "worker",
		Cursor:  "channel-" + sessionID,
	}
	if _, err := st.Subscribe(context.Background(), sub); err != nil {
		t.Fatal(err)
	}

	sockDir, err := os.MkdirTemp("", "ac-cci-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "pi.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var attempts atomic.Int32
	var mu sync.Mutex
	var delivered []delivery.MessageDeliver
	firstErrSeen := make(chan struct{})
	acked := make(chan struct{})

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				line, err := bufio.NewReader(c).ReadBytes('\n')
				if err != nil {
					return
				}
				var req delivery.MessageDeliver
				if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
					return
				}
				n := attempts.Add(1)
				if n == 1 {
					resp, _ := json.Marshal(delivery.ProtocolError{
						V:         1,
						Type:      "error",
						ID:        req.ID,
						Code:      "delivery_failed",
						Message:   "retry me",
						Retryable: true,
					})
					_, _ = c.Write(append(resp, '\n'))
					select {
					case <-firstErrSeen:
					default:
						close(firstErrSeen)
					}
					return
				}
				mu.Lock()
				delivered = append(delivered, req)
				mu.Unlock()
				resp, _ := json.Marshal(delivery.MessageAck{
					V:            1,
					Type:         "message.ack",
					ID:           req.ID,
					OK:           true,
					DeliveredAs:  delivery.DeliverFollowUp,
					Idle:         true,
					SessionID:    sessionID,
					ReceivedAtMs: time.Now().UnixMilli(),
				})
				_, _ = c.Write(append(resp, '\n'))
				select {
				case <-acked:
				default:
					close(acked)
				}
			}(conn)
		}
	}()

	sink, err := delivery.NewAgentCoreSink(delivery.AgentCoreConfig{
		Source:     Source,
		SessionID:  sessionID,
		SocketPath: sock,
	})
	if err != nil {
		t.Fatal(err)
	}

	inR, inW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- ServeV1(ctx, st, window, proc, false, sink, inR)
	}()

	time.Sleep(80 * time.Millisecond)

	rec, _, err := st.Post(context.Background(), store.Record{
		Drive: "demo",
		Lane:  "sender",
		Kind:  kinds.Ask,
		To:    []string{"worker"},
		Text:  "wake up pi",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	seq := rec.Seq

	select {
	case <-firstErrSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first delivery attempt")
	}

	cursorAfterErr, _, err := st.Cursor(context.Background(), sub.Cursor, sub.Drive)
	if err != nil {
		t.Fatal(err)
	}
	if cursorAfterErr >= seq {
		t.Fatalf("cursor advanced to %d before message.ack (seq=%d)", cursorAfterErr, seq)
	}

	select {
	case <-acked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for redelivery and message.ack")
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		cur, _, err := st.Cursor(context.Background(), sub.Cursor, sub.Drive)
		if err != nil {
			t.Fatal(err)
		}
		if cur >= seq {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cursor = %d, want >= %d after message.ack", cur, seq)
		}
		time.Sleep(15 * time.Millisecond)
	}

	_ = inW.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ServeV1 returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeV1 did not stop on stdin EOF")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(delivered) != 1 {
		t.Fatalf("delivered count = %d, want 1", len(delivered))
	}
	req := delivered[0]
	if req.Source != Source || req.SubjectID != "demo" || req.Seq == nil || *req.Seq != seq ||
		req.EventType != string(kinds.Ask) || req.SessionID != sessionID || !strings.Contains(req.Content, "wake up pi") {
		t.Fatalf("unexpected delivered frame: %+v", req)
	}
}

type dedupMockServer struct {
	sock       string
	mu         sync.Mutex
	seen       map[string]bool
	accepted   []delivery.MessageDeliver
	duplicates []delivery.MessageDeliver
	onAccept   func(delivery.MessageDeliver)
}

func startDedupMockServer(t *testing.T, sessionID string, onAccept func(delivery.MessageDeliver)) *dedupMockServer {
	t.Helper()
	sockDir, err := os.MkdirTemp("", "ac-cci-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "pi.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	srv := &dedupMockServer{
		sock:     sock,
		seen:     map[string]bool{},
		onAccept: onAccept,
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				line, err := bufio.NewReader(c).ReadBytes('\n')
				if err != nil {
					return
				}
				var req delivery.MessageDeliver
				if err := json.Unmarshal(bytes.TrimSpace(line), &req); err != nil {
					return
				}
				var dup bool
				srv.mu.Lock()
				if req.Seq != nil {
					key := fmt.Sprintf("%s\x00%s\x00%d", req.Source, req.SubjectID, *req.Seq)
					if srv.seen[key] {
						dup = true
						srv.duplicates = append(srv.duplicates, req)
					} else {
						srv.seen[key] = true
						srv.accepted = append(srv.accepted, req)
					}
				} else {
					srv.accepted = append(srv.accepted, req)
				}
				srv.mu.Unlock()
				resp, _ := json.Marshal(delivery.MessageAck{
					V:            1,
					Type:         "message.ack",
					ID:           req.ID,
					OK:           true,
					DeliveredAs:  delivery.DeliverFollowUp,
					Idle:         true,
					SessionID:    sessionID,
					ReceivedAtMs: time.Now().UnixMilli(),
					Duplicate:    dup,
				})
				_, _ = c.Write(append(resp, '\n'))
				if !dup && srv.onAccept != nil {
					srv.onAccept(req)
				}
			}(conn)
		}
	}()
	return srv
}

func TestServeV1ResumedDeliversPendingWithoutSkip(t *testing.T) {
	oldInterval, oldIdle := interval, idle
	interval, idle = 25*time.Millisecond, 25*time.Millisecond
	t.Cleanup(func() { interval, idle = oldInterval, oldIdle })

	st, err := store.Open(context.Background(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	window := store.Window{PID: os.Getpid(), Started: 12345}
	proc := store.Window{PID: os.Getpid(), Started: 12345}
	sessionID := "pi-resume-1"
	sub := store.Subscription{
		Session: sessionID,
		Window:  window,
		Drive:   "demo",
		Reader:  "worker",
		Cursor:  "channel-" + sessionID,
	}
	if _, err := st.Subscribe(context.Background(), sub); err != nil {
		t.Fatal(err)
	}

	r1, _, err := st.Post(context.Background(), store.Record{
		Drive: "demo",
		Lane:  "sender",
		Kind:  kinds.Ask,
		To:    []string{"worker"},
		Text:  "pending one",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	r2, _, err := st.Post(context.Background(), store.Record{
		Drive: "demo",
		Lane:  "sender",
		Kind:  kinds.Ask,
		To:    []string{"worker"},
		Text:  "pending two",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}

	both := make(chan struct{})
	var count atomic.Int32
	srv := startDedupMockServer(t, sessionID, func(delivery.MessageDeliver) {
		if count.Add(1) == 2 {
			close(both)
		}
	})
	sink, err := delivery.NewAgentCoreSink(delivery.AgentCoreConfig{
		Source:     Source,
		SessionID:  sessionID,
		SocketPath: srv.sock,
	})
	if err != nil {
		t.Fatal(err)
	}

	inR, inW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- ServeV1(ctx, st, window, proc, true, sink, inR)
	}()

	select {
	case <-both:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for resumed pending records")
	}

	deadline := time.Now().Add(3 * time.Second)
	for {
		cur, _, err := st.Cursor(context.Background(), sub.Cursor, sub.Drive)
		if err != nil {
			t.Fatal(err)
		}
		if cur >= r2.Seq {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cursor = %d, want >= %d", cur, r2.Seq)
		}
		time.Sleep(15 * time.Millisecond)
	}

	_ = inW.Close()
	if err := <-done; err != nil {
		t.Fatalf("ServeV1(resumed=true) returned %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.accepted) != 2 {
		t.Fatalf("accepted = %d, want 2: %+v", len(srv.accepted), srv.accepted)
	}
	if srv.accepted[0].EventType == skippedKind || srv.accepted[1].EventType == skippedKind {
		t.Fatalf("resumed ServeV1 emitted skipped notice: %+v", srv.accepted)
	}
	if srv.accepted[0].Seq == nil || *srv.accepted[0].Seq != r1.Seq || !strings.Contains(srv.accepted[0].Content, "pending one") {
		t.Fatalf("first delivered = %+v, want seq %d pending one", srv.accepted[0], r1.Seq)
	}
	if srv.accepted[1].Seq == nil || *srv.accepted[1].Seq != r2.Seq || !strings.Contains(srv.accepted[1].Content, "pending two") {
		t.Fatalf("second delivered = %+v, want seq %d pending two", srv.accepted[1], r2.Seq)
	}
}

func TestDeliverV1DistinctSyntheticIdentities(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	sessionID := "pi-dedup-1"
	srv := startDedupMockServer(t, sessionID, nil)
	sink, err := delivery.NewAgentCoreSink(delivery.AgentCoreConfig{
		Source:     Source,
		SessionID:  sessionID,
		SocketPath: srv.sock,
	})
	if err != nil {
		t.Fatal(err)
	}

	r1, _, err := st.Post(ctx, store.Record{
		Drive: "demo",
		Lane:  "sender",
		Kind:  kinds.Report,
		To:    []string{"worker"},
		Text:  "first report",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	r2, _, err := st.Post(ctx, store.Record{
		Drive: "demo",
		Lane:  "sender",
		Kind:  kinds.Report,
		To:    []string{"worker"},
		Text:  "second report",
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	head := r2.Seq

	skipSub := store.Subscription{
		Session: sessionID,
		Drive:   "demo",
		Reader:  "worker",
		Cursor:  "skip-cur",
	}
	if err := startLiveV1(ctx, st, skipSub, head, nil, sink); err != nil {
		t.Fatalf("startLiveV1: %v", err)
	}

	replaySub := store.Subscription{
		Session: sessionID,
		Drive:   "demo",
		Reader:  "worker",
		Cursor:  "replay-cur",
		Alias:   "worker-alias",
	}
	if err := replayV1(ctx, st, replaySub, 0, head, nil, sink); err != nil {
		t.Fatalf("replayV1: %v", err)
	}

	batchSub := store.Subscription{
		Session: sessionID,
		Drive:   "demo",
		Reader:  "worker",
		Cursor:  "batch-cur",
		Batch:   []kinds.Kind{kinds.Report},
	}
	held := &batchV1{
		st:     st,
		sub:    batchSub,
		filter: batchSub.BatchFilter(),
		cursor: batchSub.BatchCursor(),
		sink:   sink,
		tick:   time.NewTicker(time.Hour),
	}
	defer held.tick.Stop()
	if err := held.flush(ctx); err != nil {
		t.Fatalf("batchV1.flush: %v", err)
	}

	if err := deliverV1(ctx, nil, sink, skipSub, skipSub.Drive, r2.Seq, string(r2.Kind), "real record", tagMeta(r2)); err != nil {
		t.Fatalf("deliverV1(real): %v", err)
	}

	srv.mu.Lock()
	if len(srv.duplicates) != 0 {
		t.Fatalf("synthetic/real deliveries collided as duplicates: %+v", srv.duplicates)
	}
	if len(srv.accepted) != 4 {
		t.Fatalf("accepted count = %d, want 4: %+v", len(srv.accepted), srv.accepted)
	}
	subjects := map[string]bool{}
	for _, req := range srv.accepted {
		if req.Seq == nil || *req.Seq != head {
			t.Fatalf("expected all 4 frames at seq %d (r1=%d), got %+v", head, r1.Seq, req)
		}
		if subjects[req.SubjectID] {
			t.Fatalf("duplicate SubjectID %q across delivery classes: %+v", req.SubjectID, srv.accepted)
		}
		subjects[req.SubjectID] = true
	}
	skipSubject := srv.accepted[0].SubjectID
	srv.mu.Unlock()

	if err := deliverV1(ctx, nil, sink, skipSub, skipSubject, head, skippedKind, "retry skip", map[string]string{"kind": skippedKind}); err != nil {
		t.Fatalf("retry skip: %v", err)
	}
	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.duplicates) != 1 {
		t.Fatalf("retry duplicates = %d, want 1", len(srv.duplicates))
	}
}
