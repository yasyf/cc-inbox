package server_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/inbox"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/peers"
	"github.com/yasyf/cc-inbox/internal/server"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func get(t *testing.T, srv *httptest.Server, path string, want int, into any) {
	t.Helper()
	resp, err := http.Get(srv.URL + path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != want {
		t.Fatalf("GET %s = %d, want %d", path, resp.StatusCode, want)
	}
	if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
}

func TestReadEndpoints(t *testing.T) {
	st, _ := testutil.Store(t)
	first := testutil.Post(t, st, store.Record{Kind: kinds.Opened, Text: "opened", Refs: store.Refs{PRs: []store.PR{{Number: 30431}}}})
	testutil.Post(t, st, store.Record{Lane: "lane-b", Kind: kinds.Hold, Text: "hold", Topic: "#30431", Refs: store.Refs{PRs: []store.PR{{Number: 30431}}}})
	srv := httptest.NewServer(server.New(st, 10*time.Millisecond).Handler())
	defer srv.Close()

	var records []store.Record
	get(t, srv, "/v1/records?drive=d&kind=hold", http.StatusOK, &records)
	if len(records) != 1 || records[0].Lane != "lane-b" || records[0].Topic != "#30431" {
		t.Fatalf("records = %+v", records)
	}
	get(t, srv, "/v1/records?drive=d&since=1&limit=1", http.StatusOK, &records)
	if len(records) != 1 || records[0].Seq != first.Seq+1 {
		t.Fatalf("records after #1 = %+v", records)
	}
	get(t, srv, "/v1/records?drive=nope", http.StatusOK, &records)
	if len(records) != 0 {
		t.Fatalf("unknown drive returned %+v", records)
	}
	var digest inbox.DigestView
	get(t, srv, "/v1/digest?drive=d", http.StatusOK, &digest)
	if digest.Total != 2 || len(digest.Holds) != 1 {
		t.Fatalf("digest = %+v", digest)
	}
	var drives []store.DriveInfo
	get(t, srv, "/v1/drives", http.StatusOK, &drives)
	if len(drives) != 1 || drives[0].Drive != "d" || drives[0].Records != 2 {
		t.Fatalf("drives = %+v", drives)
	}
	var bad map[string]string
	get(t, srv, "/v1/records", http.StatusBadRequest, &bad)
	get(t, srv, "/v1/records?drive=d&kind=bogus", http.StatusBadRequest, &bad)
	if !strings.Contains(bad["error"], "unknown kind") {
		t.Fatalf("error = %v", bad)
	}
}

func TestStream(t *testing.T) {
	st, _ := testutil.Store(t)
	testutil.Post(t, st, store.Record{Kind: kinds.Go, Text: "before"})
	srv := httptest.NewServer(server.New(st, 5*time.Millisecond).Handler())
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/v1/stream?drive=d", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	want := testutil.Post(t, st, store.Record{Kind: kinds.Go, Text: "after"})
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		data, ok := strings.CutPrefix(scanner.Text(), "data: ")
		if !ok {
			continue
		}
		var r store.Record
		if err := json.Unmarshal([]byte(data), &r); err != nil {
			t.Fatal(err)
		}
		if r.Seq != want.Seq || r.Text != "after" {
			t.Fatalf("first streamed record = %+v, want #%d", r, want.Seq)
		}
		return
	}
	t.Fatalf("stream ended without a record: %v", scanner.Err())
}

func TestLanesEndpoint(t *testing.T) {
	st, c := testutil.Store(t)
	testutil.Post(t, st, store.Record{Lane: "a", Kind: kinds.State, Text: "old"})
	c.Advance(time.Minute)
	testutil.Post(t, st, store.Record{Lane: "b", Kind: kinds.State, Text: "b"})
	c.Advance(time.Minute)
	testutil.Post(t, st, store.Record{Lane: "a", Kind: kinds.State, Text: "new"})
	srv := httptest.NewServer(server.New(st, 10*time.Millisecond).Handler())
	defer srv.Close()
	var lanes []store.Record
	get(t, srv, "/v1/lanes?drive=d", http.StatusOK, &lanes)
	if len(lanes) != 2 || lanes[0].Lane != "a" || lanes[0].Text != "new" || lanes[1].Lane != "b" {
		t.Fatalf("lanes = %+v", lanes)
	}
}

func TestPeersEndpoint(t *testing.T) {
	st, _ := testutil.Store(t)
	t.Setenv("CLAUDE_CONFIG_DIR", t.TempDir())
	ctx := context.Background()
	if err := st.Bind(ctx, store.PeerKey{Session: "s1"}, "d", true); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Announce(ctx, store.Peer{Session: "s1", Role: "root", Tags: []string{"release"}}); err != nil {
		t.Fatal(err)
	}
	testutil.Post(t, st, store.Record{Lane: "root", Kind: kinds.Opened, Text: "opened", Refs: store.Refs{PRs: []store.PR{{Number: 30431}}}})
	srv := httptest.NewServer(server.New(st, 10*time.Millisecond).Handler())
	defer srv.Close()
	var views []peers.View
	get(t, srv, "/v1/peers?all=1&tag=release", http.StatusOK, &views)
	if len(views) != 1 || views[0].Session != "s1" || views[0].Role != "root" || views[0].Claims != nil {
		t.Fatalf("peers = %+v", views)
	}
	get(t, srv, "/v1/peers?all=1&pr=30431", http.StatusOK, &views)
	if len(views) != 1 || len(views[0].Claims) != 1 || views[0].Claims[0].Rel != "opened" {
		t.Fatalf("peers by pr = %+v", views)
	}
	get(t, srv, "/v1/peers?all=1&pr=9", http.StatusOK, &views)
	if len(views) != 0 {
		t.Fatalf("peers by unknown pr = %+v", views)
	}
	get(t, srv, "/v1/peers?all=1&pr=00030431", http.StatusOK, &views)
	if len(views) != 1 {
		t.Fatalf("peers by zero-padded pr = %+v", views)
	}
	var bad map[string]string
	get(t, srv, "/v1/peers?pr=x", http.StatusBadRequest, &bad)
	get(t, srv, "/v1/peers?ref=nokey", http.StatusBadRequest, &bad)
	get(t, srv, "/v1/peers?pr=30431&build=9", http.StatusBadRequest, &bad)
	get(t, srv, "/v1/peers?pr=30431&ref=nokey", http.StatusBadRequest, &bad)
}

func TestPeerEndpoints(t *testing.T) {
	st, _ := testutil.Store(t)
	first := testutil.Post(t, st, store.Record{Drive: "d1", Kind: kinds.Note, To: []string{"peer:s1"}, Text: "hi"})
	second := testutil.Post(t, st, store.Record{Drive: "d2", Kind: kinds.Ask, To: []string{"peer:s1"}, Text: "need check"})
	testutil.Post(t, st, store.Record{Drive: "d2", Kind: kinds.Note, To: []string{"peer:other"}, Text: "skip"})
	s := server.New(st, 10*time.Millisecond)
	t.Cleanup(s.Close)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	var records []store.Record
	get(t, srv, "/v1/records?peer=s1", http.StatusOK, &records)
	if len(records) != 2 || records[0].Seq != first.Seq || records[1].Seq != second.Seq || records[1].Status != "open" {
		t.Fatalf("peer records = %+v", records)
	}
	var bad map[string]string
	get(t, srv, "/v1/lanes?peer=s1", http.StatusBadRequest, &bad)
	get(t, srv, "/v1/digest?peer=s1", http.StatusBadRequest, &bad)
}

func TestStreamPeerAndLane(t *testing.T) {
	st, _ := testutil.Store(t)
	testutil.Post(t, st, store.Record{Drive: "d1", Kind: kinds.Note, To: []string{"peer:s1"}, Text: "before"})
	s := server.New(st, 5*time.Millisecond)
	t.Cleanup(s.Close)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	readStream := func(t *testing.T, path string, want int, post func()) []store.Record {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want %d", path, resp.StatusCode, http.StatusOK)
		}
		post()
		s.Kick()
		got := make([]store.Record, 0, want)
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			data, ok := strings.CutPrefix(scanner.Text(), "data: ")
			if !ok {
				continue
			}
			var r store.Record
			if err := json.Unmarshal([]byte(data), &r); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
			if len(got) == want {
				return got
			}
		}
		t.Fatalf("stream %s ended with %d/%d records: %v", path, len(got), want, scanner.Err())
		return nil
	}

	var wantPeer store.Record
	peerGot := readStream(t, "/v1/stream?peer=s1", 1, func() {
		testutil.Post(t, st, store.Record{Drive: "d1", Kind: kinds.Note, To: []string{"peer:other"}, Text: "ignore"})
		wantPeer = testutil.Post(t, st, store.Record{Drive: "d2", Kind: kinds.Ask, To: []string{"peer:s1"}, Text: "wake"})
	})
	if peerGot[0].Seq != wantPeer.Seq || peerGot[0].Drive != "d2" || peerGot[0].Text != "wake" {
		t.Fatalf("peer stream = %+v, want #%d", peerGot, wantPeer.Seq)
	}

	var wantLane, wantCross store.Record
	boundGot := readStream(t, "/v1/stream?drive=d1&to=worker&peer=s1", 2, func() {
		testutil.Post(t, st, store.Record{Drive: "d1", Kind: kinds.Note, To: []string{"other"}, Text: "ignore"})
		wantLane = testutil.Post(t, st, store.Record{Drive: "d1", Kind: kinds.Go, To: []string{"worker"}, Text: "start"})
		wantCross = testutil.Post(t, st, store.Record{Drive: "d2", Kind: kinds.Ask, To: []string{"peer:s1"}, Text: "direct"})
	})
	if boundGot[0].Seq != wantLane.Seq || boundGot[1].Seq != wantCross.Seq {
		t.Fatalf("bound stream = %+v, want #%d and #%d", boundGot, wantLane.Seq, wantCross.Seq)
	}
}

func TestStreamHeadAndZeroSince(t *testing.T) {
	st, _ := testutil.Store(t)
	s := server.New(st, 5*time.Millisecond)
	t.Cleanup(s.Close)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	open := func(t *testing.T, path string) *http.Response {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		t.Cleanup(cancel)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			_ = resp.Body.Close()
			t.Fatalf("GET %s = %d, want %d", path, resp.StatusCode, http.StatusOK)
		}
		return resp
	}

	firstRecord := func(t *testing.T, resp *http.Response) store.Record {
		t.Helper()
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			data, ok := strings.CutPrefix(scanner.Text(), "data: ")
			if !ok {
				continue
			}
			var r store.Record
			if err := json.Unmarshal([]byte(data), &r); err != nil {
				t.Fatal(err)
			}
			return r
		}
		t.Fatalf("stream ended without a record: %v", scanner.Err())
		return store.Record{}
	}

	emptyResp := open(t, "/v1/stream?peer=s1")
	if got := emptyResp.Header.Get("X-CCI-Head"); got != "0" {
		_ = emptyResp.Body.Close()
		t.Fatalf("empty stream X-CCI-Head = %q, want %q", got, "0")
	}
	_ = emptyResp.Body.Close()

	first := testutil.Post(t, st, store.Record{Drive: "d1", Kind: kinds.Ask, To: []string{"peer:s1"}, Text: "during gap"})
	s.Kick()

	resumeZero := open(t, "/v1/stream?peer=s1&since=0")
	defer func() { _ = resumeZero.Body.Close() }()
	if got := resumeZero.Header.Get("X-CCI-Head"); got != strconv.FormatInt(first.Seq, 10) {
		t.Fatalf("resume zero X-CCI-Head = %q, want %d", got, first.Seq)
	}
	if got := firstRecord(t, resumeZero); got.Seq != first.Seq || got.Text != "during gap" {
		t.Fatalf("resume zero record = %+v, want #%d", got, first.Seq)
	}

	headResp := open(t, "/v1/stream?peer=s1")
	head := headResp.Header.Get("X-CCI-Head")
	_ = headResp.Body.Close()
	if head != strconv.FormatInt(first.Seq, 10) {
		t.Fatalf("head stream X-CCI-Head = %q, want %d", head, first.Seq)
	}

	second := testutil.Post(t, st, store.Record{Drive: "d1", Kind: kinds.Note, To: []string{"peer:s1"}, Text: "after head"})
	s.Kick()

	resumeHead := open(t, "/v1/stream?peer=s1&since="+head)
	defer func() { _ = resumeHead.Body.Close() }()
	if got := firstRecord(t, resumeHead); got.Seq != second.Seq || got.Text != "after head" {
		t.Fatalf("resume head record = %+v, want #%d", got, second.Seq)
	}
}
