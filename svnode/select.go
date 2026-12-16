package svnode

import (
	"fmt"
	"math/rand/v2"
	"net"
	"sort"

	"github.com/bsv-blockchain/broadcaster/store"
)

// pickCandidates chooses up to want peers to connect to: reachable rows not
// in skip, lowest handshake latency first with ±50% jitter so pods don't all
// pick the same peers, one per network group before doubling up. With no
// reachable rows it falls back to the configured static peers.
func pickCandidates(rows []store.SVPeer, static []string, skip map[string]bool, want int, rnd *rand.Rand) []string {
	if want <= 0 {
		return nil
	}
	type cand struct {
		addr  string
		score float64
	}
	var cands []cand
	for _, r := range rows {
		if r.State == store.SVPeerStateReachable && !skip[r.Addr] {
			cands = append(cands, cand{r.Addr, float64(r.HandshakeLatencyMs+1) * (0.5 + rnd.Float64())})
		}
	}
	if len(cands) == 0 {
		for _, a := range static {
			if !skip[a] {
				cands = append(cands, cand{a, rnd.Float64()})
			}
		}
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].score < cands[j].score })

	used := map[string]bool{}
	for a := range skip {
		used[netGroup(a)] = true
	}
	var picked []string
	taken := map[string]bool{}
	for pass := 0; pass < 2 && len(picked) < want; pass++ {
		for _, c := range cands {
			if len(picked) == want {
				break
			}
			g := netGroup(c.addr)
			if taken[c.addr] || (pass == 0 && used[g]) {
				continue
			}
			picked = append(picked, c.addr)
			taken[c.addr] = true
			used[g] = true
		}
	}
	return picked
}

// netGroup is the /16 of an IPv4 address or the /32 of an IPv6 one; a
// hostname is its own group.
func netGroup(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return host
	}
	if v4 := ip.To4(); v4 != nil {
		return fmt.Sprintf("%d.%d", v4[0], v4[1])
	}
	return ip.Mask(net.CIDRMask(32, 128)).String()
}
