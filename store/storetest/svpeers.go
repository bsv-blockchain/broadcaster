package storetest

import (
	"context"
	"errors"
	"fmt"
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
// precision, zero times stay zero), upsert is a full replace, list filters
// by network, delete removes only the named rows and ignores unknown ones,
// and invalid rows are refused with store.ErrInvalidSVPeer.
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
		UserAgent: "/Bitcoin SV:1.1.0/", ProtocolVersion: 70016, Services: 0x25, StartHeight: 900000,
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
	assertSVPeerEqual(t, got[full.Addr], full)
	assertSVPeerEqual(t, got[minimal.Addr], minimal)

	// Upsert is a full replace: cleared fields must come back cleared.
	full.State = store.SVPeerStateUnreachable
	full.ConsecutiveFailures = 3
	full.UserAgent = ""
	full.LastSuccess = time.Time{}
	if err := b.UpsertSVPeer(ctx, full); err != nil {
		t.Fatalf("replace: %v", err)
	}
	assertSVPeerEqual(t, listByAddr(t, b, network)[full.Addr], full)

	if err := b.DeleteSVPeers(ctx, []string{minimal.Addr, "10.255.255.255:1"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	got = listByAddr(t, b, network)
	if _, ok := got[minimal.Addr]; ok || len(got) != 1 {
		t.Fatalf("after delete got %+v, want only %s", got, full.Addr)
	}

	if o := listByAddr(t, b, other); len(o) != 1 || o[elsewhere.Addr].Addr == "" {
		t.Fatalf("list %s = %+v, want only %s", other, o, elsewhere.Addr)
	}

	bad := store.SVPeer{Addr: "no-port", Network: network, Source: store.SVPeerSourceSeed, State: store.SVPeerStateUnverified}
	if err := b.UpsertSVPeer(ctx, bad); !errors.Is(err, store.ErrInvalidSVPeer) {
		t.Fatalf("invalid upsert error = %v, want ErrInvalidSVPeer", err)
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
