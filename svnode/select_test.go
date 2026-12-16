package svnode

import (
	"math/rand/v2"
	"testing"

	"github.com/bsv-blockchain/broadcaster/store"
)

func TestPickCandidates_SpreadsAcrossGroups(t *testing.T) {
	rows := []store.SVPeer{
		{Addr: "8.8.1.1:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 10},
		{Addr: "8.8.2.2:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 11}, // same /16 as above
		{Addr: "9.9.1.1:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 500},
		{Addr: "7.7.7.7:8333", State: store.SVPeerStateUnreachable, HandshakeLatencyMs: 1},
	}
	got := pickCandidates(rows, nil, nil, 2, rand.New(rand.NewPCG(1, 2))) //nolint:gosec // deterministic test seed
	if len(got) != 2 {
		t.Fatalf("got %v", got)
	}
	if netGroup(got[0]) == netGroup(got[1]) {
		t.Fatalf("picked two peers from one /16: %v", got)
	}
	for _, a := range got {
		if a == "7.7.7.7:8333" {
			t.Fatal("picked an unreachable peer")
		}
	}
}

func TestPickCandidates_SkipsAndFallsBackToStatic(t *testing.T) {
	rows := []store.SVPeer{{Addr: "8.8.1.1:8333", State: store.SVPeerStateReachable}}
	got := pickCandidates(rows, []string{"sv.example:8333"}, map[string]bool{"8.8.1.1:8333": true}, 3, rand.New(rand.NewPCG(1, 2))) //nolint:gosec // deterministic test seed
	if len(got) != 1 || got[0] != "sv.example:8333" {
		t.Fatalf("got %v, want static fallback", got)
	}
}

// TestPickCandidates_PrefersUnpickedGroupBeforeDoublingUp: A and B are in
// 8.8.x, C is in 9.9.x; skip holds D (8.8.x) and E (9.9.x), already
// connected or pending — so pass 0 (which also avoids skip's groups) can
// pick nothing. want=2 must still come back with one peer from each of the
// two candidate groups (so C) rather than doubling up on 8.8.x once skip's
// group restriction is dropped in pass 1.
func TestPickCandidates_PrefersUnpickedGroupBeforeDoublingUp(t *testing.T) {
	rows := []store.SVPeer{
		{Addr: "8.8.1.1:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 10},
		{Addr: "8.8.2.2:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 11},
		{Addr: "9.9.1.1:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 500},
	}
	skip := map[string]bool{"8.8.9.9:8333": true, "9.9.9.9:8333": true}
	got := pickCandidates(rows, nil, skip, 2, rand.New(rand.NewPCG(1, 2))) //nolint:gosec // deterministic test seed
	if len(got) != 2 {
		t.Fatalf("got %v, want 2 picks", got)
	}
	found := false
	for _, a := range got {
		if a == "9.9.1.1:8333" {
			found = true
		}
	}
	if !found {
		t.Fatalf("got %v, want the 9.9.x candidate instead of doubling up on 8.8.x", got)
	}
}

// TestPickCandidates_DoublesUpWhenOneGroup: every candidate shares one /16,
// so only the last pass can fill want beyond the first pick.
func TestPickCandidates_DoublesUpWhenOneGroup(t *testing.T) {
	rows := []store.SVPeer{
		{Addr: "8.8.1.1:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 10},
		{Addr: "8.8.2.2:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 11},
		{Addr: "8.8.3.3:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 12},
	}
	got := pickCandidates(rows, nil, nil, 2, rand.New(rand.NewPCG(1, 2))) //nolint:gosec // deterministic test seed
	if len(got) != 2 || got[0] == got[1] {
		t.Fatalf("got %v, want 2 distinct picks from the single group", got)
	}
}
