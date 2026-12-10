package service_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/e2e"
	"github.com/yasyf/cc-inbox/e2e/e2etest"
	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/relay"
	"github.com/yasyf/cc-inbox/internal/relay/relaytest"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/service"
)

func serviceKey(t *testing.T) e2e.Identity {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	id, err := e2e.ParseKey(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func writer(srv *relaytest.Server, key e2e.Identity, owners ...[]byte) service.Writer {
	return service.Writer{URL: srv.URL, Mesh: relay.DefaultMesh, Key: key, Owners: owners, Lane: "trunk", HTTP: srv.Client(), Now: time.Now}
}

func TestPostReachesAnOwnerSealed(t *testing.T) {
	srv := relaytest.NewServer(t)
	svc := serviceKey(t)
	st, owner := relaytest.JoinOwner(t, srv, svc)
	at := time.Date(2026, 10, 30, 14, 33, 0, 0, time.UTC)
	err := writer(srv, svc, owner.Identity.PublicKey()).Post(context.Background(), service.Record{
		ID: "trunk:msg_1", Drive: "trunk", Kind: "queue", At: at, Text: "acme/app#7 failed in Trunk's merge queue",
		PRs: []string{"acme/app#7"}, URL: "https://app.trunk.io/acme/merge/app/7", Outcome: "failed", Attrs: map[string]string{"reason": "TEST_RUN_REQUIRED_STATUS_FAILED"},
	})
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	if got, err := owner.Pull(context.Background(), 0, nil); err != nil || got.Inserted != 1 {
		t.Fatalf("owner pull = %+v, %v; want 1 inserted", got, err)
	}
	recs, err := st.Query(context.Background(), store.Filter{Drive: "trunk", Kinds: []kinds.Kind{kinds.Queue}})
	if err != nil || len(recs) != 1 {
		t.Fatalf("owner holds %d queue records, %v; want 1", len(recs), err)
	}
	r := recs[0]
	if r.Lane != "trunk" || r.Fields.Outcome != "failed" || r.Refs.URL != "https://app.trunk.io/acme/merge/app/7" ||
		len(r.Refs.PRs) != 1 || r.Refs.PRs[0] != (store.PR{Repo: "acme/app", Number: 7}) || !r.At.Equal(at) ||
		r.Fields.Attrs["reason"] != "TEST_RUN_REQUIRED_STATUS_FAILED" {
		t.Fatalf("owner read %+v", r)
	}
	for _, body := range srv.Pushes {
		if bytes.Contains(body, []byte("acme/app")) {
			t.Fatalf("push carried plaintext: %s", body)
		}
	}
}

func TestAReleaseReachesTheSessionThatClaimsItsBuild(t *testing.T) {
	srv := relaytest.NewServer(t)
	svc := serviceKey(t)
	st, owner := relaytest.JoinOwner(t, srv, svc)
	ctx := context.Background()
	launcher := "https://buildkite.com/forge/release-launcher/builds/88"
	if _, err := st.Claim(ctx, store.Claim{Session: "starter", Rel: "started", Kind: "build", Key: launcher}); err != nil {
		t.Fatal(err)
	}
	err := writer(srv, svc, owner.Identity.PublicKey()).Post(ctx, service.Record{
		ID: "release:19053:converged", Drive: "release", Kind: "release", At: time.Now(), Text: "release 19053 converged",
		Builds: []string{"https://buildkite.com/forge/release/builds/19053", launcher}, Outcome: "converged",
	})
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	if got, err := owner.Pull(ctx, 0, nil); err != nil || got.Inserted != 1 {
		t.Fatalf("owner pull = %+v, %v; want 1 inserted", got, err)
	}
	for session, want := range map[string]int{"starter": 1, "bystander": 0} {
		recs, err := st.Query(ctx, store.Subscription{Session: session, Drive: "d", Reader: "worker"}.Filter())
		if err != nil || len(recs) != want {
			t.Fatalf("%s heard %d records, %v; want %d", session, len(recs), err, want)
		}
		if want == 1 && (recs[0].Kind != kinds.Release || len(recs[0].Refs.Builds) != 2 || recs[0].Fields.Outcome != "converged") {
			t.Fatalf("%s heard %+v", session, recs[0])
		}
	}
}

func TestAReleaseReachesTheSessionThatClaimsItsStack(t *testing.T) {
	srv := relaytest.NewServer(t)
	svc := serviceKey(t)
	st, owner := relaytest.JoinOwner(t, srv, svc)
	ctx := context.Background()
	stack := "sandsql/plat-usw2-staging"
	if _, err := st.Claim(ctx, store.Claim{Session: "waiter", Rel: "watches", Kind: "stack", Key: stack}); err != nil {
		t.Fatal(err)
	}
	err := writer(srv, svc, owner.Identity.PublicKey()).Post(ctx, service.Record{
		ID: "release:19053:sandsql", Drive: "release", Kind: "release", At: time.Now(), Text: stack + " applied",
		Stacks: []string{stack}, Outcome: "applied",
	})
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	if got, err := owner.Pull(ctx, 0, nil); err != nil || got.Inserted != 1 {
		t.Fatalf("owner pull = %+v, %v; want 1 inserted", got, err)
	}
	recs, err := st.Query(ctx, store.Subscription{Session: "waiter", Drive: "d", Reader: "worker"}.Filter())
	if err != nil || len(recs) != 1 || recs[0].Kind != kinds.Release || !slices.Equal(recs[0].Refs.Stacks, []string{stack}) || recs[0].Fields.Outcome != "applied" {
		t.Fatalf("waiter heard %+v, %v", recs, err)
	}
	broadcast, err := st.Query(ctx, store.Subscription{Session: "bystander", Drive: "release", Reader: "watcher", Kinds: []kinds.Kind{kinds.Release}}.Filter())
	if err != nil || len(broadcast) != 0 {
		t.Fatalf("broadcast subscriber heard %+v, %v; want none for applied", broadcast, err)
	}
	tailed, err := st.Query(ctx, store.Filter{Drive: "release", Kinds: []kinds.Kind{kinds.Release}})
	if err != nil || len(tailed) != 1 {
		t.Fatalf("plain tail read %+v, %v; want 1", tailed, err)
	}
}

func TestPostRefusesAGroupKeyFromAnUnpinnedOwner(t *testing.T) {
	srv := relaytest.NewServer(t)
	svc := serviceKey(t)
	relaytest.JoinOwner(t, srv, svc)
	stranger := e2etest.NewIdentity(t)
	err := writer(srv, svc, stranger.PublicKey()).Post(context.Background(), service.Record{Drive: "trunk", Kind: "queue", At: time.Now(), Text: "x", PRs: []string{"acme/app#7"}})
	if !errors.Is(err, e2e.ErrNoGroupKey) {
		t.Fatalf("post = %v, want ErrNoGroupKey", err)
	}
	if len(srv.Pushes) != 0 {
		t.Fatalf("relay saw %d pushes, want none", len(srv.Pushes))
	}
}

func TestPostRefusesAnUnknownKind(t *testing.T) {
	srv := relaytest.NewServer(t)
	svc := serviceKey(t)
	_, owner := relaytest.JoinOwner(t, srv, svc)
	if err := writer(srv, svc, owner.Identity.PublicKey()).Post(context.Background(), service.Record{Drive: "trunk", Kind: "queued", At: time.Now(), Text: "x"}); err == nil {
		t.Fatal("post of kind queued succeeded")
	}
}

type counted struct {
	next  http.RoundTripper
	calls int
}

func (c *counted) RoundTrip(req *http.Request) (*http.Response, error) {
	c.calls++
	return c.next.RoundTrip(req)
}

func TestABatchCostsOneKeyReadAndOnePush(t *testing.T) {
	for _, n := range []int{1, 10} {
		srv := relaytest.NewServer(t)
		svc := serviceKey(t)
		st, owner := relaytest.JoinOwner(t, srv, svc)
		w := writer(srv, svc, owner.Identity.PublicKey())
		calls := &counted{next: srv.Client().Transport}
		w.HTTP = &http.Client{Transport: calls}
		records := make([]service.Record, n)
		for i := range records {
			records[i] = service.Record{ID: fmt.Sprintf("trunk:msg_%d", i), Drive: "trunk", Kind: "queue", At: time.Now(), Text: fmt.Sprintf("record %d", i), PRs: []string{"acme/app#7"}}
		}
		if err := w.Post(context.Background(), records...); err != nil {
			t.Fatalf("post %d: %v", n, err)
		}
		if calls.calls != 2 {
			t.Fatalf("a batch of %d made %d relay calls, want 2", n, calls.calls)
		}
		for {
			got, err := owner.Pull(context.Background(), 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			if got.Inserted == 0 {
				break
			}
		}
		recs, err := st.Query(context.Background(), store.Filter{Drive: "trunk", Kinds: []kinds.Kind{kinds.Queue}})
		if err != nil || len(recs) != n {
			t.Fatalf("owner holds %d of %d records, %v", len(recs), n, err)
		}
	}
}
