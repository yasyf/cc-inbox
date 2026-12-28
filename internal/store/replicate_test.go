package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yasyf/cc-inbox/internal/kinds"
	"github.com/yasyf/cc-inbox/internal/node"
	"github.com/yasyf/cc-inbox/internal/store"
	"github.com/yasyf/cc-inbox/internal/testutil"
)

func TestApplyBuffersAReplyUntilItsTargetArrives(t *testing.T) {
	ctx := context.Background()
	a, _ := testutil.Store(t)
	b, _ := testutil.Store(t)
	c, _ := testutil.Store(t)
	ask := testutil.Post(t, a, store.Record{Lane: "root", Kind: kinds.Ask, Text: "who owns the relay?"})
	asks, err := a.Export(ctx, a.Self(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, asks, nil); err != nil {
		t.Fatal(err)
	}
	local, err := b.Query(ctx, store.Filter{Drive: "d", Origin: a.Self()})
	if err != nil || len(local) != 1 {
		t.Fatalf("b holds %+v, %v", local, err)
	}
	testutil.Post(t, b, store.Record{Lane: "p3", Kind: kinds.Answer, Text: "p3 does", Re: local[0].Seq, Resolves: local[0].Seq})
	answers, err := b.Export(ctx, b.Self(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(answers) != 1 || *answers[0].Re != (store.Pointer{Origin: a.Self(), Seq: ask.Seq}) {
		t.Fatalf("b exports %+v; want a pointer at a's #%d", answers, ask.Seq)
	}
	got, err := c.Apply(ctx, answers, nil)
	if err != nil || got != (store.Applied{Buffered: 1}) {
		t.Fatalf("Apply(answer before ask) = %+v, %v", got, err)
	}
	if rows, err := c.Query(ctx, store.Filter{Drive: "d"}); err != nil || len(rows) != 0 {
		t.Fatalf("c shows %+v, %v before the ask arrives", rows, err)
	}
	if again, err := c.Apply(ctx, answers, nil); err != nil || again != (store.Applied{Duplicate: 1}) {
		t.Fatalf("re-Apply(buffered) = %+v, %v", again, err)
	}
	receipt := store.Receipt{Channel: "mesh", Origin: a.Self(), ChangeID: "c1", Revision: "1", Digest: "abc"}
	got, err = c.Apply(ctx, asks, &receipt)
	if err != nil || got != (store.Applied{Inserted: 1, Released: 1}) {
		t.Fatalf("Apply(ask) = %+v, %v", got, err)
	}
	rows, err := c.Query(ctx, store.Filter{Drive: "d"})
	if err != nil || len(rows) != 2 || rows[1].Re != rows[0].Seq || rows[1].Resolves != rows[0].Seq || rows[1].Origin != b.Self() {
		t.Fatalf("c after release = %+v, %v", rows, err)
	}
	if held, ok, err := c.Receipt(ctx, "mesh", a.Self()); err != nil || !ok || held != receipt {
		t.Fatalf("Receipt() = %+v %v %v", held, ok, err)
	}
	if _, ok, err := c.Receipt(ctx, "relay", a.Self()); err != nil || ok {
		t.Fatalf("relay receipt = %v %v, want none", ok, err)
	}
	if echo, err := a.Apply(ctx, asks, nil); err != nil || echo != (store.Applied{Duplicate: 1}) {
		t.Fatalf("Apply(own rows) = %+v, %v", echo, err)
	}
}

func TestCompactionHoldsUnackedRows(t *testing.T) {
	ctx := context.Background()
	st, clock := testutil.Store(t)
	first := testutil.Post(t, st, store.Record{Kind: kinds.Note, Text: "acked by both"})
	testutil.Post(t, st, store.Record{Kind: kinds.Note, Text: "acked by peer-a only"})
	if err := st.Ack(ctx, "peer-a", first.Seq+1); err != nil {
		t.Fatal(err)
	}
	if err := st.Ack(ctx, "relay", first.Seq); err != nil {
		t.Fatal(err)
	}
	if err := st.Ack(ctx, "peer-a", first.Seq); err != nil {
		t.Fatal(err)
	}
	if marks, err := st.Watermarks(ctx); err != nil || marks["peer-a"] != first.Seq+1 || marks["relay"] != first.Seq {
		t.Fatalf("Watermarks() = %v, %v; an ack must never lower one", marks, err)
	}
	clock.Advance(72 * time.Hour)
	res, err := st.Compact(ctx, "d", 48*time.Hour)
	if err != nil || res != (store.CompactResult{Folded: 1, Digests: 1}) {
		t.Fatalf("Compact() = %+v, %v; want only the row every peer acked folded", res, err)
	}
	if err := st.ForgetPeer(ctx, "relay"); err != nil {
		t.Fatal(err)
	}
	if res, err = st.Compact(ctx, "d", 48*time.Hour); err != nil || res.Folded != 1 {
		t.Fatalf("Compact() after forgetting relay = %+v, %v", res, err)
	}
}

func TestMembers(t *testing.T) {
	ctx := context.Background()
	st, _ := testutil.Store(t)
	peer, _ := testutil.Store(t)
	pub := peer.Node().PublicKey()
	if err := st.PutMember(ctx, store.Member{Node: peer.Self(), PublicKey: pub, Tier: node.TierOwner, Via: "mesh"}); err == nil {
		t.Fatal("PutMember() accepted an empty mesh")
	}
	if err := st.PutMember(ctx, store.Member{Mesh: "m", Node: "0123456789abcdef", PublicKey: pub, Tier: node.TierOwner, Via: "mesh"}); err == nil {
		t.Fatal("PutMember() accepted an id that is not the key's")
	}
	if err := st.PutMember(ctx, store.Member{Mesh: "m", Node: peer.Self(), PublicKey: pub, Tier: "admin", Via: "pair"}); err == nil {
		t.Fatal("PutMember() accepted an unknown tier")
	}
	if err := st.PutMember(ctx, store.Member{Mesh: "m", Node: peer.Self(), PublicKey: pub, Tier: node.TierPaired, Via: "carrier-pigeon"}); err == nil {
		t.Fatal("PutMember() accepted an unknown via")
	}
	if err := st.PutMember(ctx, store.Member{Mesh: "m1", Node: peer.Self(), PublicKey: pub, Name: "alice", Tier: node.TierOwner, Via: "mesh", By: "owner"}); err != nil {
		t.Fatal(err)
	}
	if err := st.PutMember(ctx, store.Member{Mesh: "m2", Node: peer.Self(), PublicKey: pub, Tier: node.TierPaired, Via: "relay", By: "owner"}); err != nil {
		t.Fatal(err)
	}
	m, err := st.Member(ctx, "m1", peer.Self())
	if err != nil || m.Mesh != "m1" || m.Tier != node.TierOwner || m.Via != "mesh" || m.Name != "alice" || string(m.PublicKey) != string(pub) {
		t.Fatalf("Member(m1) = %+v, %v", m, err)
	}
	m2, err := st.Member(ctx, "m2", peer.Self())
	if err != nil || m2.Mesh != "m2" || m2.Tier != node.TierPaired || m2.Name != "alice" {
		t.Fatalf("Member(m2) = %+v, %v", m2, err)
	}
	if dropped, err := st.DropMember(ctx, "m1", peer.Self()); err != nil || !dropped {
		t.Fatalf("DropMember(m1) = %v, %v", dropped, err)
	}
	if _, err := st.Member(ctx, "m1", peer.Self()); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("dropped m1 member = %v", err)
	}
	if _, err := st.Member(ctx, "m2", peer.Self()); err != nil {
		t.Fatalf("remaining m2 member = %v", err)
	}
	if dropped, err := st.DropMember(ctx, "m2", peer.Self()); err != nil || !dropped {
		t.Fatalf("DropMember(m2) = %v, %v", dropped, err)
	}
	if _, err := st.Member(ctx, "m2", peer.Self()); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("dropped m2 member = %v", err)
	}
}

func TestPeerAddressOnAnotherNode(t *testing.T) {
	ctx := context.Background()
	st, _ := testutil.Store(t)
	testutil.Post(t, st, store.Record{Drive: "other", Lane: "root", Kind: kinds.Go, Text: "remote go", To: []string{store.PeerAddressOn(st.Self(), "sess-api")}})
	testutil.Post(t, st, store.Record{Drive: "other", Lane: "root", Kind: kinds.Go, Text: "elsewhere", To: []string{store.PeerAddressOn("ffffffffffffffff", "sess-api")}})
	got, err := st.Query(ctx, store.Filter{Drive: "d", Peer: "sess-api", To: "api"})
	if err != nil || len(got) != 1 || got[0].Text != "remote go" {
		t.Fatalf("Query() = %+v, %v", got, err)
	}
}

func TestServiceRecordsTravelWithBodyAttrsAndID(t *testing.T) {
	ctx := context.Background()
	deployer, _ := testutil.Store(t)
	mac, clock := testutil.Store(t)
	r := store.Record{
		Drive: "page:1", Lane: "deployer", Kind: "oncall.fix.status", Text: "fix deployed", ID: "env-1",
		Fields: store.Fields{Attrs: map[string]string{"actor": "deployer", "epoch": "3"}}, Body: []byte(`{"status":"live"}`),
	}
	first := testutil.Post(t, deployer, r)
	if first.ExpiresAt == nil || first.ExpiresAt.Sub(first.At) != kinds.ServiceTTL {
		t.Fatalf("service record expires %v, want after %v", first.ExpiresAt, kinds.ServiceTTL)
	}
	r.Text = "a retried envelope"
	again, dup, err := deployer.Post(ctx, r, 0)
	if err != nil || !dup || again.Seq != first.Seq {
		t.Fatalf("Post(same id) = #%d dup=%v %v; want #%d as a duplicate", again.Seq, dup, err, first.Seq)
	}
	if _, _, err := deployer.Post(ctx, store.Record{Drive: "d", Lane: "x", Kind: kinds.Note, Text: "big", Body: []byte(`"` + strings.Repeat("x", store.MaxBody) + `"`)}, 0); err == nil {
		t.Fatal("Post() accepted a body over the limit")
	}
	rows, err := deployer.Export(ctx, deployer.Self(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := mac.Apply(ctx, rows, nil); err != nil || got.Inserted != 1 {
		t.Fatalf("Apply() = %+v, %v", got, err)
	}
	clock.Advance(time.Hour)
	held, err := mac.Query(ctx, store.Filter{Drive: "page:1"})
	if err != nil || len(held) != 1 || held[0].ID != "env-1" || string(held[0].Body) != `{"status":"live"}` || held[0].Fields.Attrs["epoch"] != "3" {
		t.Fatalf("mac holds %+v, %v", held, err)
	}
	other := "ffffffffffffffff"
	replay := store.Row{Origin: other, OriginSeq: 9, ID: "env-1", Drive: "page:1", Lane: "deployer", Kind: "oncall.fix.status", Text: "replay", At: clock.Now()}
	reply := store.Row{Origin: other, OriginSeq: 10, Drive: "page:1", Lane: "ic", Kind: kinds.Note, Text: "ack", At: clock.Now(), Re: &store.Pointer{Origin: other, Seq: 9}}
	if got, err := mac.Apply(ctx, []store.Row{reply, replay}, nil); err != nil || got != (store.Applied{Duplicate: 1, Buffered: 1, Released: 1}) {
		t.Fatalf("Apply(reply, same id from another origin) = %+v, %v", got, err)
	}
	acked, err := mac.Query(ctx, store.Filter{Drive: "page:1", Lanes: []string{"ic"}})
	if err != nil || len(acked) != 1 || acked[0].Re != held[0].Seq {
		t.Fatalf("reply to the aliased row = %+v, %v; want re #%d", acked, err, held[0].Seq)
	}
}

func TestCompactedThroughAndSchemaFingerprint(t *testing.T) {
	ctx := context.Background()
	st, clock := testutil.Store(t)
	if through, err := st.CompactedThrough(ctx); err != nil || through != 0 {
		t.Fatalf("fresh CompactedThrough() = %d, %v", through, err)
	}
	old := testutil.Post(t, st, store.Record{Kind: kinds.Note, Text: "old"})
	clock.Advance(72 * time.Hour)
	if _, err := st.Compact(ctx, "d", 48*time.Hour); err != nil {
		t.Fatal(err)
	}
	if through, err := st.CompactedThrough(ctx); err != nil || through != old.Seq {
		t.Fatalf("CompactedThrough() = %d, %v; want #%d", through, err, old.Seq)
	}
	other, _ := testutil.Store(t)
	if fp := st.SchemaFingerprint(); len(fp) != 64 || fp != other.SchemaFingerprint() {
		t.Fatalf("SchemaFingerprint() = %q / %q", fp, other.SchemaFingerprint())
	}
}

func TestSplitPeer(t *testing.T) {
	for _, tt := range []struct{ in, node, rest string }{
		{"0123456789abcdef/3785cb11-d400", "0123456789abcdef", "3785cb11-d400"},
		{"3785cb11-d400-486b", "", "3785cb11-d400-486b"},
		{"3785cb11/agent-1", "", "3785cb11/agent-1"},
		{"0123456789ABCDEF/s", "", "0123456789ABCDEF/s"},
	} {
		if node, rest := store.SplitPeer(tt.in); node != tt.node || rest != tt.rest {
			t.Errorf("SplitPeer(%q) = %q, %q; want %q, %q", tt.in, node, rest, tt.node, tt.rest)
		}
	}
}

func TestCompactionKeepsTheResolverOfAHeldRow(t *testing.T) {
	ctx := context.Background()
	a, clock := testutil.Store(t)
	b, _ := testutil.Store(t)
	if err := a.Ack(ctx, "peer-a", 0); err != nil {
		t.Fatal(err)
	}
	ask := testutil.Post(t, a, store.Record{Lane: "root", Kind: kinds.Ask, Text: "ship it?"})
	rows, err := a.Export(ctx, a.Self(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, rows, nil); err != nil {
		t.Fatal(err)
	}
	asked, err := b.Query(ctx, store.Filter{Drive: "d"})
	if err != nil || len(asked) != 1 {
		t.Fatalf("b holds %+v, %v", asked, err)
	}
	testutil.Post(t, b, store.Record{Lane: "api", Kind: kinds.Answer, Text: "yes", Resolves: asked[0].Seq})
	answers, err := b.Export(ctx, b.Self(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Apply(ctx, answers, nil); err != nil {
		t.Fatal(err)
	}
	clock.Advance(72 * time.Hour)
	if _, err := a.Compact(ctx, "d", 48*time.Hour); err != nil {
		t.Fatal(err)
	}
	if open, err := a.OpenItems(ctx, "d"); err != nil || len(open) != 0 {
		t.Fatalf("after compaction a reopens %+v (ask #%d), %v", open, ask.Seq, err)
	}
}

func TestApplyRefusesAFoldedRow(t *testing.T) {
	ctx := context.Background()
	a, _ := testutil.Store(t)
	b, clock := testutil.Store(t)
	testutil.Post(t, a, store.Record{Kind: kinds.Note, Text: "old news"})
	rows, err := a.Export(ctx, a.Self(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, rows, nil); err != nil {
		t.Fatal(err)
	}
	clock.Advance(72 * time.Hour)
	if res, err := b.Compact(ctx, "d", 48*time.Hour); err != nil || res.Folded != 1 {
		t.Fatalf("Compact() = %+v, %v", res, err)
	}
	if got, err := b.Apply(ctx, rows, nil); err != nil || got != (store.Applied{Duplicate: 1}) {
		t.Fatalf("replayed folded row = %+v, %v", got, err)
	}
}

func TestOneRecordClosingSeveralSeqsReplicatesEveryClosure(t *testing.T) {
	ctx := context.Background()
	a, _ := testutil.Store(t)
	b, _ := testutil.Store(t)
	first := testutil.Post(t, a, store.Record{Kind: kinds.Ask, Text: "first?"})
	second := testutil.Post(t, a, store.Record{Kind: kinds.Ask, Text: "second?"})
	testutil.Post(t, b, store.Record{Kind: kinds.Note, Text: "moves b's seqs off a's"})
	closer := testutil.Post(t, a, store.Record{Lane: "root", Kind: kinds.Note, Text: "both stale", Resolves: first.Seq, AlsoResolves: []int64{second.Seq}})
	rows, err := a.Export(ctx, a.Self(), 0, 0)
	if err != nil || len(rows) != 3 {
		t.Fatalf("a exports %+v, %v", rows, err)
	}
	if got := rows[2].AlsoResolves; len(got) != 1 || got[0] != (store.Pointer{Origin: a.Self(), Seq: second.Seq}) {
		t.Fatalf("closer #%d exports also_resolves %+v; want a pointer at a's #%d", closer.Seq, got, second.Seq)
	}
	if got, err := b.Apply(ctx, []store.Row{rows[0], rows[2]}, nil); err != nil || got != (store.Applied{Inserted: 1, Buffered: 1}) {
		t.Fatalf("Apply(closer before its second target) = %+v, %v", got, err)
	}
	if got, err := b.Apply(ctx, rows[1:2], nil); err != nil || got != (store.Applied{Inserted: 1, Released: 1}) {
		t.Fatalf("Apply(second target) = %+v, %v", got, err)
	}
	local, err := b.Query(ctx, store.Filter{Drive: "d", Origin: a.Self()})
	if err != nil || len(local) != 3 {
		t.Fatalf("b holds %+v, %v", local, err)
	}
	asks := map[string]int64{local[0].Text: local[0].Seq, local[1].Text: local[1].Seq}
	got := local[2]
	if got.Resolves != asks["first?"] || len(got.AlsoResolves) != 1 || got.AlsoResolves[0] != asks["second?"] {
		t.Fatalf("closer on b = resolves %d also %v; want %d and [%d]", got.Resolves, got.AlsoResolves, asks["first?"], asks["second?"])
	}
	resolved, err := b.Resolvers(ctx, "d")
	if err != nil || resolved[asks["first?"]] != got.Seq || resolved[asks["second?"]] != got.Seq {
		t.Fatalf("Resolvers(d) = %v, %v; want both asks resolved by #%d", resolved, err, got.Seq)
	}
}

func TestARecordsBodyFileTravelsWithItIntoTheReceiversBlobs(t *testing.T) {
	ctx := context.Background()
	sprite, _ := testutil.Store(t)
	mac, _ := testutil.Store(t)
	dir := t.TempDir()
	short := filepath.Join(dir, "short.md")
	if err := os.WriteFile(short, []byte("fidelity: ok at the head\nevery row graded\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	long := filepath.Join(dir, "long.md")
	line := strings.Repeat("x", 99) + "\n"
	if err := os.WriteFile(long, []byte(strings.Repeat(line, store.MaxBody/len(line)+50)), 0o600); err != nil {
		t.Fatal(err)
	}
	gone := filepath.Join(dir, "gone.md")
	for _, path := range []string{short, long, gone} {
		testutil.Post(t, sprite, store.Record{Lane: "fidelity-desk", Kind: kinds.Review, Text: "graded " + filepath.Base(path), Refs: store.Refs{Path: path}})
	}
	rows, err := sprite.Export(ctx, sprite.Self(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := mac.Apply(ctx, rows, nil); err != nil || got.Inserted != 3 {
		t.Fatalf("Apply() = %+v, %v", got, err)
	}
	held, err := mac.Query(ctx, store.Filter{Drive: "d"})
	if err != nil || len(held) != 3 {
		t.Fatalf("mac holds %+v, %v", held, err)
	}
	read := func(r store.Record) string {
		t.Helper()
		if r.Refs.Path == short || r.Refs.Path == long || filepath.Base(filepath.Dir(r.Refs.Path)) != "blobs" {
			t.Fatalf("record %q names %s, want a file in the receiver's blobs", r.Text, r.Refs.Path)
		}
		body, err := os.ReadFile(r.Refs.Path)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	if body := read(held[0]); body != "fidelity: ok at the head\nevery row graded\n" {
		t.Fatalf("short body = %q", body)
	}
	cut := read(held[1])
	if len(cut) > store.MaxBody+300 || !strings.HasPrefix(cut, line) || !strings.Contains(cut, "\n… cut at 63 KiB of 68 KiB; the whole file is "+long+" on the node that wrote this record\n") {
		t.Fatalf("long body is %d bytes ending %q", len(cut), cut[len(cut)-200:])
	}
	if held[2].Refs.Path != gone {
		t.Fatalf("a record whose file is gone names %s, want %s", held[2].Refs.Path, gone)
	}
}

func TestAPictureBodyFileReachesTheReceiverByteForByteUnderItsOwnExtension(t *testing.T) {
	ctx := context.Background()
	sprite, _ := testutil.Store(t)
	mac, _ := testutil.Store(t)
	dir := t.TempDir()
	picture := append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{0xff, 0x00, 0xd8, 0x0a}, 30<<10)...)
	png := filepath.Join(dir, "49907.png")
	if err := os.WriteFile(png, picture, 0o600); err != nil {
		t.Fatal(err)
	}
	huge := filepath.Join(dir, "huge.png")
	if err := os.WriteFile(huge, bytes.Repeat([]byte{0xff}, store.MaxFile+1), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{png, huge} {
		testutil.Post(t, sprite, store.Record{Lane: "agents-app", Kind: kinds.Report, Text: "show-me " + filepath.Base(path), Refs: store.Refs{Path: path}})
	}
	exported, err := sprite.Export(ctx, sprite.Self(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := json.Marshal(exported)
	if err != nil {
		t.Fatal(err)
	}
	var rows []store.Row
	if err := json.Unmarshal(wire, &rows); err != nil {
		t.Fatal(err)
	}
	if got, err := mac.Apply(ctx, rows, nil); err != nil || got.Inserted != 2 {
		t.Fatalf("Apply() = %+v, %v", got, err)
	}
	held, err := mac.Query(ctx, store.Filter{Drive: "d"})
	if err != nil || len(held) != 2 {
		t.Fatalf("mac holds %+v, %v", held, err)
	}
	if filepath.Ext(held[0].Refs.Path) != ".png" || filepath.Base(filepath.Dir(held[0].Refs.Path)) != "blobs" {
		t.Fatalf("picture record names %s, want a .png in the receiver's blobs", held[0].Refs.Path)
	}
	if got, err := os.ReadFile(held[0].Refs.Path); err != nil || !bytes.Equal(got, picture) {
		t.Fatalf("picture arrived as %d bytes (%v), want the %d sent", len(got), err, len(picture))
	}
	note, err := os.ReadFile(held[1].Refs.Path)
	if err != nil || !strings.Contains(string(note), "binary file, over the 8 MiB a record carries; the whole file is "+huge) {
		t.Fatalf("an oversized picture arrived as %q, %v", note, err)
	}
}
