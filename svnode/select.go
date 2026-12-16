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
// pick the same peers. Peers are chosen one per network group in three
// passes of increasing permissiveness: first avoiding any group that is
// already picked or already connected/pending (skip), then avoiding only
// groups already picked (a group skip merely connects to is fair game once
// every fresh group is exhausted), and finally, once every group has one
// pick, doubling up within an already-picked group to fill the remaining
// slots. With no reachable, non-skipped candidate it falls back to the
// configured static peers.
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

	skipGroups := map[string]bool{}
	for a := range skip {
		skipGroups[netGroup(a)] = true
	}
	pickedGroups := map[string]bool{}
	taken := map[string]bool{}
	var picked []string
	for pass := 0; pass < 3 && len(picked) < want; pass++ {
		for _, c := range cands {
			if len(picked) == want {
				break
			}
			if taken[c.addr] {
				continue
			}
			g := netGroup(c.addr)
			switch pass {
			case 0:
				if skipGroups[g] || pickedGroups[g] {
					continue
				}
			case 1:
				if pickedGroups[g] {
					continue
				}
			}
			picked = append(picked, c.addr)
			taken[c.addr] = true
			pickedGroups[g] = true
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
