package storetest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/bsv-blockchain/broadcaster/store"
)

// SVPeerBackend is the slice of store.Store the sv_peers suite drives.
type SVPeerBackend interface {
	UpsertSVPeer(ctx context.Context, p store.SVPeer) error
	ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error)
	DeleteSVPeers(ctx context.Context, addrs []string) error
}

// RunSVPeerSuite asserts the sv_peers contract the svnode tracker and relay
// pool rely on: every field round-trips (timestamps at millisecond
// precision and zero times stay zero; edge-value numerics; a non-ASCII user
// agent), upsert is a full replace — optional fields clear to their zero
// value rather than merging with the previous row — list filters by
// network, delete removes only the named rows, ignores unknown ones and
// tolerates a nil list, and invalid rows (a malformed addr, a services
// value overflowing storable range) are refused with store.ErrInvalidSVPeer
// and never show up in a later list.
//
// Networks and addresses are unique per run so the suite can share a live
// database with other runs.
func RunSVPeerSuite(t *testing.T, newBackend func(t *testing.T) SVPeerBackend) {
	t.Helper()
	b := newBackend(t)
	ctx := context.Background()
	run := time.Now().UnixNano()
	network := fmt.Sprintf("svtest-%d", run)
	other := network + "-other"
	now := time.Now().Truncate(time.Millisecond).UTC()
	addr := func(last int) string {
		return fmt.Sprintf("10.%d.%d.%d:8333", run%200, (run/200)%200, last)
	}

	full := store.SVPeer{
		Addr: addr(1), Network: network, Source: store.SVPeerSourceGossip, State: store.SVPeerStateReachable,
		UserAgent: "/Bitcoin SV:1.1.0/ü/", ProtocolVersion: math.MaxUint32, Services: math.MaxInt64, StartHeight: -1,
		FirstSeen: now.Add(-time.Hour), LastAttempt: now, LastSuccess: now, NextAttemptAt: now.Add(30 * time.Minute),
		HandshakeLatencyMs: 42,
	}
	minimal := store.SVPeer{Addr: addr(2), Network: network, Source: store.SVPeerSourceSeed, State: store.SVPeerStateUnverified, FirstSeen: now}
	elsewhere := store.SVPeer{Addr: addr(3), Network: other, Source: store.SVPeerSourceStatic, State: store.SVPeerStateUnverified, FirstSeen: now}

	t.Cleanup(func() { _ = b.DeleteSVPeers(context.Background(), []string{full.Addr, minimal.Addr, elsewhere.Addr}) })
	for _, p := range []store.SVPeer{full, minimal, elsewhere} {
		if err := b.UpsertSVPeer(ctx, p); err != nil {
			t.Fatalf("upsert %s: %v", p.Addr, err)
		}
	}

	got := listByAddr(t, b, network)
	if len(got) != 2 {
		t.Fatalf("list %s returned %d rows, want 2: %+v", network, len(got), got)
	}
	requireSVPeer(t, got, full)
	requireSVPeer(t, got, minimal)

	// Upsert is a full replace. Build the replacement from minimal — every
	// optional field at its zero value — rather than by mutating full, so a
	// backend that merges fields instead of overwriting the whole row fails
	// this assertion. Later assertions use repl, not full: full's row no
	// longer exists once this upsert lands.
	repl := minimal
	repl.Addr = full.Addr
	repl.State = store.SVPeerStateUnreachable
	repl.ConsecutiveFailures = 3
	if err := b.UpsertSVPeer(ctx, repl); err != nil {
		t.Fatalf("replace: %v", err)
	}
	requireSVPeer(t, listByAddr(t, b, network), repl)

	if err := b.DeleteSVPeers(ctx, []string{minimal.Addr, "10.255.255.255:1"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	got = listByAddr(t, b, network)
	if _, ok := got[minimal.Addr]; ok || len(got) != 1 {
		t.Fatalf("after delete got %+v, want only %s", got, repl.Addr)
	}

	o := listByAddr(t, b, other)
	if _, ok := o[elsewhere.Addr]; !ok {
		t.Fatalf("row %s missing from %+v", elsewhere.Addr, o)
	}
	if len(o) != 1 {
		t.Fatalf("list %s = %+v, want only %s", other, o, elsewhere.Addr)
	}

	bad := store.SVPeer{Addr: "no-port", Network: network, Source: store.SVPeerSourceSeed, State: store.SVPeerStateUnverified}
	if err := b.UpsertSVPeer(ctx, bad); !errors.Is(err, store.ErrInvalidSVPeer) {
		t.Fatalf("invalid upsert error = %v, want ErrInvalidSVPeer", err)
	}

	// A services value that overflows the signed-storage backends' range is
	// refused the same way, even with an otherwise well-formed addr. Held in
	// a uint64 var (not a bare Services: math.MaxInt64+1 literal) so the
	// overflow is a runtime uint64 value, not untyped-constant arithmetic.
	var overflowServices uint64 = math.MaxInt64 + 1
	bad2 := store.SVPeer{Addr: addr(4), Network: network, Source: store.SVPeerSourceSeed, State: store.SVPeerStateUnverified, Services: overflowServices}
	t.Cleanup(func() { _ = b.DeleteSVPeers(context.Background(), []string{bad2.Addr}) })
	if err := b.UpsertSVPeer(ctx, bad2); !errors.Is(err, store.ErrInvalidSVPeer) {
		t.Fatalf("invalid upsert (services overflow) error = %v, want ErrInvalidSVPeer", err)
	}

	final := listByAddr(t, b, network)
	if _, ok := final[bad.Addr]; ok {
		t.Fatalf("invalid row %s was listed: %+v", bad.Addr, final[bad.Addr])
	}
	if _, ok := final[bad2.Addr]; ok {
		t.Fatalf("invalid row %s was listed: %+v", bad2.Addr, final[bad2.Addr])
	}

	if err := b.DeleteSVPeers(ctx, nil); err != nil {
		t.Fatalf("delete nil = %v, want nil", err)
	}
}

func listByAddr(t *testing.T, b SVPeerBackend, network string) map[string]store.SVPeer {
	t.Helper()
	rows, err := b.ListSVPeers(context.Background(), network)
	if err != nil {
		t.Fatalf("list %s: %v", network, err)
	}
	out := make(map[string]store.SVPeer, len(rows))
	for _, r := range rows {
		out[r.Addr] = r
	}
	return out
}

// requireSVPeer asserts want.Addr is present in got before comparing fields.
// Without this, a missing row compares against the zero-value SVPeer{} and
// fails with a confusing field-by-field mismatch instead of a clear
// "missing" error.
func requireSVPeer(t *testing.T, got map[string]store.SVPeer, want store.SVPeer) {
	t.Helper()
	row, ok := got[want.Addr]
	if !ok {
		t.Fatalf("row %s missing from %+v", want.Addr, got)
	}
	assertSVPeerEqual(t, row, want)
}

func assertSVPeerEqual(t *testing.T, got, want store.SVPeer) {
	t.Helper()
	times := [][3]any{
		{"FirstSeen", got.FirstSeen, want.FirstSeen},
		{"LastAttempt", got.LastAttempt, want.LastAttempt},
		{"LastSuccess", got.LastSuccess, want.LastSuccess},
		{"NextAttemptAt", got.NextAttemptAt, want.NextAttemptAt},
	}
	for _, tc := range times {
		g, w := tc[1].(time.Time), tc[2].(time.Time)
		if g.IsZero() != w.IsZero() || !g.Equal(w) {
			t.Errorf("%s %s = %v, want %v", want.Addr, tc[0], g, w)
		}
	}
	got.FirstSeen, got.LastAttempt, got.LastSuccess, got.NextAttemptAt = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	want.FirstSeen, want.LastAttempt, want.LastSuccess, want.NextAttemptAt = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	if got != want {
		t.Errorf("row mismatch:\n got  %+v\n want %+v", got, want)
	}
}
