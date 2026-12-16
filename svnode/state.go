package svnode

import (
	"sort"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-wire"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/store"
)

// crawlPolicy is the timing the tracker applies to probe outcomes.
type crawlPolicy struct {
	reprobe    time.Duration
	minBackoff time.Duration
	maxBackoff time.Duration
	pruneAfter time.Duration
	maxTracked int
}

func policyFrom(c config.SVCrawlerConfig) crawlPolicy {
	return crawlPolicy{
		reprobe:    time.Duration(c.ReprobeIntervalSeconds) * time.Second,
		minBackoff: 5 * time.Minute,
		maxBackoff: time.Duration(c.MaxBackoffSeconds) * time.Second,
		pruneAfter: time.Duration(c.PruneAfterHours) * time.Hour,
		maxTracked: c.MaxTracked,
	}
}

// newPeer is a freshly learned address, due for its first probe now.
func newPeer(addr, network, source string, now time.Time) store.SVPeer {
	return store.SVPeer{Addr: addr, Network: network, Source: source, State: store.SVPeerStateUnverified, FirstSeen: now, NextAttemptAt: now}
}

// applyProbe folds one probe outcome into a row and schedules the next probe.
func applyProbe(p store.SVPeer, res ProbeResult, err error, now time.Time, pol crawlPolicy) store.SVPeer {
	p.LastAttempt = now
	if err != nil {
		p.ConsecutiveFailures++
		p.State = store.SVPeerStateUnreachable
		p.NextAttemptAt = now.Add(backoff(p.ConsecutiveFailures, pol.minBackoff, pol.maxBackoff))
		return p
	}
	p.ConsecutiveFailures = 0
	p.LastSuccess = now
	// The user agent is attacker-controlled; sanitize it so the row passes
	// Validate, and judge compatibility on what is actually stored.
	p.UserAgent = store.SanitizeUserAgent(res.UserAgent)
	p.ProtocolVersion = res.ProtocolVersion
	// Real service flags are low bits. The top bit is attacker-controlled
	// and would make Validate refuse the row (backends store Services
	// signed) on every reprobe, so it is masked off.
	p.Services = res.Services &^ (1 << 63)
	p.StartHeight = res.StartHeight
	p.HandshakeLatencyMs = res.Latency.Milliseconds()
	if compatible(p.Services, p.UserAgent) {
		p.State = store.SVPeerStateReachable
		p.NextAttemptAt = now.Add(pol.reprobe)
	} else {
		p.State = store.SVPeerStateIncompatible
		p.NextAttemptAt = now.Add(pol.maxBackoff)
	}
	return p
}

// compatible: a peer worth relaying to serves the full network and
// identifies itself. Crawlers and SPV clients typically fail one of the two.
func compatible(services uint64, userAgent string) bool {
	return wire.ServiceFlag(services)&wire.SFNodeNetwork != 0 && strings.TrimSpace(userAgent) != ""
}

// backoff doubles from minB per consecutive failure, capped at maxB.
func backoff(fails int, minB, maxB time.Duration) time.Duration {
	d := minB
	for i := 1; i < fails && d < maxB; i++ {
		d *= 2
	}
	return min(d, maxB)
}

// pruneVictims picks rows to delete from the candidates in peers:
// unreachable non-static rows whose last success (or first sighting, if
// never reached) is older than pruneAfter, and incompatible non-static rows
// first seen longer ago than pruneAfter (their handshakes succeed, so
// LastSuccess keeps refreshing and can't age them). Then, while the table
// is over maxTracked, the oldest remaining non-reachable non-static rows.
// total is the whole table's size, which can exceed len(peers) when the
// caller holds some rows back (inflight); they still count toward the cap.
// Reachable and static rows are never evicted.
func pruneVictims(peers []store.SVPeer, total int, now time.Time, pol crawlPolicy) []string {
	ref := func(p store.SVPeer) time.Time {
		if !p.LastSuccess.IsZero() {
			return p.LastSuccess
		}
		return p.FirstSeen
	}
	var victims []string
	var evictable []store.SVPeer
	for _, p := range peers {
		if p.Source == store.SVPeerSourceStatic || p.State == store.SVPeerStateReachable {
			continue
		}
		stale := (p.State == store.SVPeerStateUnreachable && now.Sub(ref(p)) > pol.pruneAfter) ||
			(p.State == store.SVPeerStateIncompatible && now.Sub(p.FirstSeen) > pol.pruneAfter)
		if stale {
			victims = append(victims, p.Addr)
			continue
		}
		evictable = append(evictable, p)
	}
	over := total - len(victims) - pol.maxTracked
	if over <= 0 {
		return victims
	}
	sort.Slice(evictable, func(i, j int) bool { return ref(evictable[i]).Before(ref(evictable[j])) })
	for i := 0; i < over && i < len(evictable); i++ {
		victims = append(victims, evictable[i].Addr)
	}
	return victims
}
