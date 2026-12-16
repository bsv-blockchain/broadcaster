package api_server

import (
	"net"
	"net/url"
	"sort"
	"strings"

	"golang.org/x/net/publicsuffix"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/models"
)

// unknownMinerLabel names the blocks whose coinbase carries no miner tag.
const unknownMinerLabel = "unknown"

// minMinerKeyLen is the shortest normalized miner tag that the automatic
// URL-host match uses. A shorter key ("sv", "bt") is a substring of too many
// host names to identify an operator. An explicit config mapping has no limit.
const minMinerKeyLen = 3

// recentBlock is one block in the miner window: its height, hash and the
// coinbase miner tag that an upstream Teranode reported for it.
type recentBlock struct {
	Height uint32
	Hash   string
	Miner  string
}

// genericMinerKeys are tags that name software, not an operator. Teranode's
// default coinbase text is "/teranode/", so without this list every node
// whose host contains "teranode" would link to that miner.
var genericMinerKeys = map[string]bool{
	"teranode":  true,
	"svnode":    true,
	"bitcoinsv": true,
}

// minerKey reduces a coinbase miner tag to a comparable token. Teranode
// reports the tag as the coinbase text cut after the second slash, so the
// common forms are "/TAAL/", "/GorillaPool.com/" and, from Teranode's
// operator settings, "/<clientName>-euw/". The key is lowercase, cut at the
// first '/', '.' or '-', and holds only [a-z0-9]: "/TAAL/" -> "taal",
// "/GorillaPool.com/" -> "gorillapool", "/bsva-euw/" -> "bsva".
func minerKey(tag string) string {
	t := strings.ToLower(strings.TrimSpace(tag))
	t = strings.TrimLeft(t, "/ ")
	if i := strings.IndexAny(t, "/.-"); i > 0 {
		t = t[:i]
	} else if i == 0 {
		t = ""
	}
	return alnumOnly(t)
}

// alnumOnly keeps the ASCII letters and digits of s.
func alnumOnly(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// hostOwnerKeys returns the tokens that name the owner of rawURL's host:
// the registrable label (the label just left of the public suffix), and the
// first '-' part of it. "https://teranode-eu-1.taal.com/api/v1" gives
// ["taal"]; "https://tn-3.bsva-ovh.io" gives ["bsvaovh", "bsva"].
// A subdomain never counts, so "taal.evil.com" gives only ["evil"].
//
// A host whose public suffix is not ICANN-managed gives no key. The public
// suffix list also holds private suffixes such as github.io, netlify.app and
// herokuapp.com, where anyone can claim a free subdomain: without this rule
// "taal.github.io" would give ["taal"] and link to TAAL. The rule also drops
// hosts under a TLD that the list does not know.
func hostOwnerKeys(rawURL string) []string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return nil
	}
	host := strings.ToLower(u.Hostname())
	if host == "" || net.ParseIP(host) != nil {
		return nil
	}
	if _, icann := publicsuffix.PublicSuffix(host); !icann {
		return nil
	}
	etld1, err := publicsuffix.EffectiveTLDPlusOne(host)
	if err != nil {
		return nil
	}
	label := etld1
	if i := strings.IndexByte(label, '.'); i > 0 {
		label = label[:i]
	}
	keys := []string{alnumOnly(label)}
	if i := strings.IndexByte(label, '-'); i > 0 {
		keys = append(keys, alnumOnly(label[:i]))
	}
	return keys
}

// minerAggregate collects one miner's blocks and linked nodes.
type minerAggregate struct {
	key      string
	display  string
	blocks   int
	nodes    []string
	feePerKB uint64
	hasFee   bool
}

// urlHost returns the lowercase host of rawURL without a trailing dot, or ""
// when it does not parse.
func urlHost(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
}

// hostMatches reports whether host is want or a subdomain of it. Matching on
// the parsed host, never on a substring of the URL, is what keeps
// "taal.com.example.net" and "example.net/taal.com" from passing as TAAL's.
func hostMatches(host, want string) bool {
	want = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(want)), ".")
	if host == "" || want == "" {
		return false
	}
	return host == want || strings.HasSuffix(host, "."+want)
}

// nodeLinksToMiner reports whether the upstream node at nodeURL belongs to
// the miner with key. An explicit mapping wins: the URL host is one of the
// mapping's hosts or a subdomain of one. Else the key must equal the owner
// label of the URL host (see hostOwnerKeys), and must be long enough and not
// a generic software tag.
//
// The automatic link is a heuristic on unauthenticated input: anyone can
// register a domain that reads like a miner's name. A mapping is trusted only
// as far as the URL is: a node_status announcement can name any URL, so even
// a mapped node's advertised policy is bounded by the fee ceiling (see
// computeMinerQuorum).
func nodeLinksToMiner(key, nodeURL string, mappings []config.MinerNodeMapping) bool {
	host := urlHost(nodeURL)
	for _, m := range mappings {
		if minerKey(m.Name) != key {
			continue
		}
		for _, h := range m.Hosts {
			if hostMatches(host, h) {
				return true
			}
		}
	}
	if len(key) < minMinerKeyLen || genericMinerKeys[key] {
		return false
	}
	for _, k := range hostOwnerKeys(nodeURL) {
		if k == key {
			return true
		}
	}
	return false
}

// computeMinerQuorum finds the lowest fee rate that the miners of
// thresholdPercent of the observed blocks accept.
//
// Each block counts once, so a miner weighs as much as the blocks it mined.
// A miner accepts a rate when every upstream node linked to it accepts the
// rate, so its rate is the highest among its nodes. Blocks with no linked
// node count in the denominator but never toward the threshold: the result
// does not assume anything about a miner whose policy is unknown.
//
// When those known miners cannot reach the threshold, or fewer than half
// of windowBlocks were observed, the function falls back to the rate that
// thresholdPercent of the upstream nodes accept, and sets Basis to say so.
// It also returns the miner tag linked to each node URL, for the nodes array.
//
// Node policies are unauthenticated, so a node advertising more than
// maxFeePerKB takes no part: it is still linked and listed, but its rate
// counts neither toward its miner's rate nor toward the node fallback. Both
// results are therefore at most maxFeePerKB, whatever is announced.
//
// The result is never below minFeePerKB, the rate intake enforces
// (policy.miningFee): a client paying a lower rate would be rejected by this
// broadcaster before any miner saw the transaction. When minFeePerKB is above
// maxFeePerKB, the result is minFeePerKB.
//
// nodes must hold only entries with a non-zero MiningFee.Bytes.
func computeMinerQuorum(blocks []recentBlock, nodes []models.UpstreamNodePolicy,
	mappings []config.MinerNodeMapping, windowBlocks, thresholdPercent int, maxFeePerKB, minFeePerKB uint64,
) (models.MinerQuorum, map[string]string) {
	q := models.MinerQuorum{
		ThresholdPercent: thresholdPercent,
		WindowBlocks:     windowBlocks,
		BlocksObserved:   len(blocks),
		FeeCeiling:       &models.FeeAmount{Satoshis: maxFeePerKB, Bytes: miningFeeBytesBasis},
		Miners:           []models.MinerShare{},
	}

	nodeFee := make(map[string]uint64, len(nodes))
	for _, n := range nodes {
		f := ceilFeePerKB(n.MiningFee.Satoshis, n.MiningFee.Bytes)
		if f > maxFeePerKB {
			q.NodesAboveCeiling++
			continue
		}
		nodeFee[n.URL] = f
	}
	q.NodesTotal = len(nodeFee)

	// Group the blocks by miner.
	byKey := make(map[string]*minerAggregate)
	var order []*minerAggregate
	for _, b := range blocks {
		if b.Height > q.TipHeight {
			q.TipHeight = b.Height
		}
		key := minerKey(b.Miner)
		agg, ok := byKey[key]
		if !ok {
			display := strings.TrimSpace(b.Miner)
			if key == "" {
				display = unknownMinerLabel
			}
			agg = &minerAggregate{key: key, display: display}
			byKey[key] = agg
			order = append(order, agg)
		}
		agg.blocks++
	}

	// Most blocks first, so a node shared by two miners is labelled with
	// the larger one. Name breaks ties for a stable order.
	sort.SliceStable(order, func(i, j int) bool {
		if order[i].blocks != order[j].blocks {
			return order[i].blocks > order[j].blocks
		}
		return order[i].display < order[j].display
	})

	nodeMiner := make(map[string]string)
	for _, agg := range order {
		if agg.key == "" {
			continue // an untagged block cannot be linked to a node
		}
		for _, n := range nodes {
			if !nodeLinksToMiner(agg.key, n.URL, mappings) {
				continue
			}
			agg.nodes = append(agg.nodes, n.URL)
			if _, taken := nodeMiner[n.URL]; !taken {
				nodeMiner[n.URL] = agg.display
			}
			f, counted := nodeFee[n.URL]
			if !counted {
				continue // above the ceiling: listed, not counted
			}
			if !agg.hasFee || f > agg.feePerKB {
				agg.feePerKB = f
				agg.hasFee = true
			}
		}
		if agg.hasFee {
			q.AttributedBlocks += agg.blocks
		}
	}

	for _, agg := range order {
		share := models.MinerShare{Miner: agg.display, Blocks: agg.blocks, Nodes: agg.nodes}
		if agg.hasFee {
			share.MiningFee = &models.FeeAmount{Satoshis: agg.feePerKB, Bytes: miningFeeBytesBasis}
		}
		q.Miners = append(q.Miners, share)
	}

	var (
		fee   uint64
		basis string
		ok    bool
	)
	// A window much thinner than configured (a capped or lagging upstream,
	// or a split vote) is too little evidence for a "blocks" result.
	if len(blocks)*2 >= windowBlocks {
		fee, basis, ok = blockQuorumFee(order, len(blocks), thresholdPercent)
	}
	if !ok {
		fee, basis, ok = nodeQuorumFee(nodeFee, thresholdPercent)
	}
	if !ok {
		q.Basis = models.MinerQuorumBasisUnavailable
		return q, nodeMiner
	}

	q.Basis = basis
	fee = max(fee, minFeePerKB)
	q.MiningFee = &models.FeeAmount{Satoshis: fee, Bytes: miningFeeBytesBasis}
	for _, agg := range order {
		if agg.hasFee && agg.feePerKB <= fee {
			q.CoveredBlocks += agg.blocks
		}
	}
	for _, f := range nodeFee {
		if f <= fee {
			q.NodesCovered++
		}
	}
	return q, nodeMiner
}

// meetsThreshold reports part/total >= percent/100 in integer arithmetic.
func meetsThreshold(part, total, percent int) bool {
	return total > 0 && part*100 >= percent*total
}

// blockQuorumFee walks the miners with a known rate from the cheapest up,
// and returns the first rate at which the miners that accept it mined
// thresholdPercent of the observed blocks. ok is false when the known miners
// together cannot reach the threshold.
func blockQuorumFee(miners []*minerAggregate, observed, thresholdPercent int) (uint64, string, bool) {
	known := make([]*minerAggregate, 0, len(miners))
	for _, m := range miners {
		if m.hasFee {
			known = append(known, m)
		}
	}
	sort.SliceStable(known, func(i, j int) bool { return known[i].feePerKB < known[j].feePerKB })

	covered := 0
	for i, m := range known {
		covered += m.blocks
		// Add every miner at the same rate before the test: the rate covers
		// all of them, not only the first.
		if i+1 < len(known) && known[i+1].feePerKB == m.feePerKB {
			continue
		}
		if meetsThreshold(covered, observed, thresholdPercent) {
			return m.feePerKB, models.MinerQuorumBasisBlocks, true
		}
	}
	return 0, "", false
}

// nodeQuorumFee returns the lowest rate that thresholdPercent of the
// upstream nodes accept, each node counted once. ok is false with no nodes.
func nodeQuorumFee(nodeFee map[string]uint64, thresholdPercent int) (uint64, string, bool) {
	if len(nodeFee) == 0 {
		return 0, "", false
	}
	fees := make([]uint64, 0, len(nodeFee))
	for _, f := range nodeFee {
		fees = append(fees, f)
	}
	sort.Slice(fees, func(i, j int) bool { return fees[i] < fees[j] })
	for i, f := range fees {
		if i+1 < len(fees) && fees[i+1] == f {
			continue
		}
		if meetsThreshold(i+1, len(fees), thresholdPercent) {
			return f, models.MinerQuorumBasisNodes, true
		}
	}
	return fees[len(fees)-1], models.MinerQuorumBasisNodes, true
}
