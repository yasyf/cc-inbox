package cli_test

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/daemonkit"

	"github.com/yasyf/cc-inbox/internal/cli"
	"github.com/yasyf/cc-inbox/internal/daemon"
	"github.com/yasyf/cc-inbox/internal/store"
)

func startWriteThroughDaemon(t *testing.T, home string) string {
	t.Helper()
	kit, err := os.MkdirTemp("/tmp", "cci-wt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(kit) })
	t.Setenv("DAEMONKIT_HOME", kit)

	d, err := daemon.Definition()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := daemon.Listen(home, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	rt := daemon.New(home, ln, func(ctx context.Context, st *store.Store) (daemon.ReadAPI, error) {
		return cli.NativeReadHandler(ctx, st, home)
	})

	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() {
		defer close(served)
		_, err := daemonkit.Serve(ctx, d, rt.Start)
		served <- err
	}()
	t.Cleanup(func() {
		cancel()
		if err, ok := <-served; ok && err != nil {
			t.Errorf("daemon Serve = %v", err)
		}
	})

	client, err := daemonkit.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	readyCtx, readyCancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer readyCancel()
	if _, err := client.WaitReady(readyCtx); err != nil {
		t.Fatalf("WaitReady: %v", err)
	}
	closeCtx, closeCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer closeCancel()
	_ = client.Close(closeCtx)
	return addr
}

func TestWriteThroughMatchingDaemonKicksStream(t *testing.T) {
	home := t.TempDir()
	assertWriteThroughKicksStream(t, home, home)
}

func TestWriteThroughResolvesSymlinkedHome(t *testing.T) {
	home := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(home, link); err != nil {
		t.Fatal(err)
	}
	assertWriteThroughKicksStream(t, home, link)
}

func assertWriteThroughKicksStream(t *testing.T, daemonHome, cciHome string) {
	t.Helper()
	addr := startWriteThroughDaemon(t, daemonHome)
	t.Setenv("CCI_HOME", cciHome)
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CCI_SESSION_ID", "")

	streamCtx, cancelStream := context.WithCancel(t.Context())
	defer cancelStream()
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, "http://"+addr+"/v1/stream?drive=demo", nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/stream = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	records := make(chan store.Record, 8)
	scanErr := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			data, ok := strings.CutPrefix(scanner.Text(), "data: ")
			if !ok {
				continue
			}
			var r store.Record
			if err := json.Unmarshal([]byte(data), &r); err != nil {
				scanErr <- err
				return
			}
			records <- r
		}
		scanErr <- scanner.Err()
	}()

	awaitText := func(want string, since time.Time, bound time.Duration) {
		t.Helper()
		timer := time.NewTimer(time.Until(since.Add(bound)))
		defer timer.Stop()
		for {
			select {
			case r := <-records:
				if r.Text == want {
					if elapsed := time.Since(since); elapsed >= bound {
						t.Fatalf("stream wake for %q took %v, want < %v", want, elapsed, bound)
					}
					return
				}
			case err := <-scanErr:
				t.Fatalf("stream ended waiting for %q: %v", want, err)
			case <-timer.C:
				t.Fatalf("timed out after %v waiting for %q on /v1/stream", bound, want)
			}
		}
	}

	warmStart := time.Now()
	if out, err := run(t, "post", "--drive", "demo", "--lane", "writer", "--kind", "note", "warm"); err != nil {
		t.Fatalf("warm post: %v (%s)", err, out)
	}
	awaitText("warm", warmStart, 3*time.Second)

	for _, text := range []string{"kick-1", "kick-2"} {
		time.Sleep(150 * time.Millisecond)
		before := time.Now()
		if out, err := run(t, "post", "--drive", "demo", "--lane", "writer", "--kind", "note", text); err != nil {
			t.Fatalf("post %s: %v (%s)", text, err, out)
		}
		awaitText(text, before, 450*time.Millisecond)
	}
}

func TestWriteThroughSkipsDaemonServingAnotherStore(t *testing.T) {
	daemonHome := t.TempDir()
	otherHome := t.TempDir()
	startWriteThroughDaemon(t, daemonHome)
	t.Setenv("CCI_HOME", otherHome)
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CCI_SESSION_ID", "")

	if out, err := run(t, "post", "--drive", "demo", "--lane", "writer", "--kind", "note", "direct-other"); err != nil {
		t.Fatalf("post to other store: %v (%s)", err, out)
	}

	otherStore, err := store.Open(t.Context(), otherHome)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = otherStore.Close() }()
	got, err := otherStore.Query(t.Context(), store.Filter{Drive: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Text != "direct-other" {
		t.Fatalf("other store records = %+v, want one record %q", got, "direct-other")
	}

	daemonStore, err := store.Open(t.Context(), daemonHome)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = daemonStore.Close() }()
	leaked, err := daemonStore.Query(t.Context(), store.Filter{Drive: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	if len(leaked) != 0 {
		t.Fatalf("daemon store records = %+v, want none", leaked)
	}
}

func TestWriteThroughWritesDirectlyWithNoDaemon(t *testing.T) {
	home := t.TempDir()
	kit, err := os.MkdirTemp("/tmp", "cci-wt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(kit) })
	t.Setenv("DAEMONKIT_HOME", kit)
	t.Setenv("CCI_HOME", home)
	t.Setenv("CLAUDE_CODE_SESSION_ID", "")
	t.Setenv("CCI_SESSION_ID", "")

	if out, err := run(t, "post", "--drive", "demo", "--lane", "writer", "--kind", "note", "direct-none"); err != nil {
		t.Fatalf("post with no daemon: %v (%s)", err, out)
	}

	st, err := store.Open(t.Context(), home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	got, err := st.Query(t.Context(), store.Filter{Drive: "demo"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Text != "direct-none" {
		t.Fatalf("store records = %+v, want one record %q", got, "direct-none")
	}
}
