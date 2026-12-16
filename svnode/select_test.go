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
