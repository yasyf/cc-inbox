package channel

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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
		done <- ServeV1(ctx, st, window, proc, sink, inR)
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
