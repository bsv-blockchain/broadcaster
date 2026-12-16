package svnode

import (
	"errors"
	"sort"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/bsv-blockchain/go-wire"

	"github.com/bsv-blockchain/broadcaster/store"
)

var testPolicy = crawlPolicy{
	reprobe:    30 * time.Minute,
	minBackoff: 5 * time.Minute,
	maxBackoff: 24 * time.Hour,
	pruneAfter: 7 * 24 * time.Hour,
	maxTracked: 3,
}

func TestApplyProbe_Success(t *testing.T) {
	now := time.Now()
	p := newPeer("8.8.8.8:8333", "mainnet", store.SVPeerSourceGossip, now.Add(-time.Hour))
	p.ConsecutiveFailures = 4
	res := ProbeResult{UserAgent: "/Bitcoin SV:1.1.0/", ProtocolVersion: 70016, Services: uint64(wire.SFNodeNetwork), StartHeight: 900000, Latency: 120 * time.Millisecond}
	got := applyProbe(p, res, nil, now, testPolicy)
	if got.State != store.SVPeerStateReachable || got.ConsecutiveFailures != 0 || !got.LastSuccess.Equal(now) ||
		!got.NextAttemptAt.Equal(now.Add(30*time.Minute)) || got.HandshakeLatencyMs != 120 || got.UserAgent != res.UserAgent {
		t.Fatalf("applyProbe success = %+v", got)
	}
}

func TestApplyProbe_Incompatible(t *testing.T) {
	now := time.Now()
	p := newPeer("8.8.8.8:8333", "mainnet", store.SVPeerSourceGossip, now)
	got := applyProbe(p, ProbeResult{UserAgent: "/crawler:0.1/", Services: 0}, nil, now, testPolicy)
	if got.State != store.SVPeerStateIncompatible || !got.NextAttemptAt.Equal(now.Add(24*time.Hour)) {
		t.Fatalf("no NODE_NETWORK should be incompatible: %+v", got)
	}
	got = applyProbe(p, ProbeResult{Services: uint64(wire.SFNodeNetwork)}, nil, now, testPolicy)
	if got.State != store.SVPeerStateIncompatible {
		t.Fatalf("empty user agent should be incompatible: %+v", got)
	}
}

// The user agent comes off an unauthenticated version message; applyProbe
// must sanitize it so the row passes Validate (and so persists), and judge
// compatibility on what is actually stored.
func TestApplyProbe_SanitizesUserAgent(t *testing.T) {
	now := time.Now()
	p := newPeer("8.8.8.8:8333", "mainnet", store.SVPeerSourceGossip, now)
	full := uint64(wire.SFNodeNetwork)

	got := applyProbe(p, ProbeResult{UserAgent: "/Bitcoin\xffSV\x00:1/", Services: full}, nil, now, testPolicy)
	if strings.ContainsRune(got.UserAgent, 0) || !utf8.ValidString(got.UserAgent) {
		t.Fatalf("user agent not sanitized: %q", got.UserAgent)
	}
	if got.State != store.SVPeerStateReachable {
		t.Fatalf("sanitized non-empty user agent should stay reachable: %+v", got)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("sanitized row fails Validate: %v", err)
	}

	got = applyProbe(p, ProbeResult{UserAgent: "\x00\x00", Services: full}, nil, now, testPolicy)
	if got.UserAgent != "" || got.State != store.SVPeerStateIncompatible {
		t.Fatalf("all-NUL user agent should store empty and be incompatible: %+v", got)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("all-NUL row fails Validate: %v", err)
	}
}

// Services also comes off the unauthenticated version message; a top bit
// set would exceed what backends can store, so it is masked off.
func TestApplyProbe_MasksTopServiceBit(t *testing.T) {
	now := time.Now()
	p := newPeer("8.8.8.8:8333", "mainnet", store.SVPeerSourceGossip, now)
	res := ProbeResult{UserAgent: "/Bitcoin SV:1.1.0/", Services: uint64(wire.SFNodeNetwork) | 1<<63}
	got := applyProbe(p, res, nil, now, testPolicy)
	if got.Services != uint64(wire.SFNodeNetwork) || got.State != store.SVPeerStateReachable {
		t.Fatalf("top service bit not masked: %+v", got)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("masked row fails Validate: %v", err)
	}
}

func TestApplyProbe_FailureBacksOff(t *testing.T) {
	now := time.Now()
	p := newPeer("8.8.8.8:8333", "mainnet", store.SVPeerSourceGossip, now)
	p.State = store.SVPeerStateReachable
	p.LastSuccess = now.Add(-time.Hour)
	want := []time.Duration{5 * time.Minute, 10 * time.Minute, 20 * time.Minute}
	for i, w := range want {
		p = applyProbe(p, ProbeResult{}, errors.New("refused"), now, testPolicy)
		if p.State != store.SVPeerStateUnreachable || p.ConsecutiveFailures != i+1 || !p.NextAttemptAt.Equal(now.Add(w)) {
			t.Fatalf("failure %d: %+v", i+1, p)
		}
	}
	if !p.LastSuccess.Equal(now.Add(-time.Hour)) {
		t.Error("failure must not touch LastSuccess")
	}
}

func TestBackoffCaps(t *testing.T) {
	if got := backoff(30, 5*time.Minute, 24*time.Hour); got != 24*time.Hour {
		t.Fatalf("backoff(30) = %v, want cap", got)
	}
}

func TestPruneVictims(t *testing.T) {
	now := time.Now()
	old := now.Add(-8 * 24 * time.Hour)
	mk := func(addr, source, state string, lastSuccess, firstSeen time.Time) store.SVPeer {
		return store.SVPeer{Addr: addr, Network: "mainnet", Source: source, State: state, LastSuccess: lastSuccess, FirstSeen: firstSeen}
	}
	peers := []store.SVPeer{
		mk("1.1.1.1:8333", store.SVPeerSourceGossip, store.SVPeerStateUnreachable, old, old),                        // stale: pruned
		mk("2.2.2.2:8333", store.SVPeerSourceStatic, store.SVPeerStateUnreachable, old, old),                        // static: kept
		mk("3.3.3.3:8333", store.SVPeerSourceGossip, store.SVPeerStateReachable, now, old),                          // reachable: kept
		mk("4.4.4.4:8333", store.SVPeerSourceGossip, store.SVPeerStateUnverified, time.Time{}, now),                 // fresh: kept unless over cap
		mk("5.5.5.5:8333", store.SVPeerSourceGossip, store.SVPeerStateUnverified, time.Time{}, now.Add(-time.Hour)), // older unverified: evicted for cap
	}
	got := pruneVictims(peers, len(peers), now, testPolicy)
	sort.Strings(got)
	want := []string{"1.1.1.1:8333", "5.5.5.5:8333"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("pruneVictims = %v, want %v", got, want)
	}

	// Rows held back as inflight still count toward max_tracked: with one
	// more row in the table than in the candidate set, the fresh unverified
	// row goes too.
	got = pruneVictims(peers, len(peers)+1, now, testPolicy)
	sort.Strings(got)
	want = []string{"1.1.1.1:8333", "4.4.4.4:8333", "5.5.5.5:8333"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("pruneVictims with inflight rows = %v, want %v", got, want)
	}
}

// Incompatible rows age out like unreachable ones. Their handshakes succeed,
// so LastSuccess keeps refreshing; age is measured from FirstSeen instead.
func TestPruneVictims_IncompatibleAgesOut(t *testing.T) {
	now := time.Now()
	old := now.Add(-8 * 24 * time.Hour)
	peers := []store.SVPeer{
		{Addr: "1.1.1.1:8333", Network: "mainnet", Source: store.SVPeerSourceGossip, State: store.SVPeerStateIncompatible, LastSuccess: now, FirstSeen: old},
		{Addr: "2.2.2.2:8333", Network: "mainnet", Source: store.SVPeerSourceGossip, State: store.SVPeerStateIncompatible, LastSuccess: now, FirstSeen: now.Add(-time.Hour)},
	}
	got := pruneVictims(peers, len(peers), now, testPolicy)
	if len(got) != 1 || got[0] != "1.1.1.1:8333" {
		t.Fatalf("pruneVictims = %v, want only the old incompatible row", got)
	}
}
