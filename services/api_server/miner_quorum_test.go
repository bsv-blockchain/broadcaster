package api_server

import (
	"fmt"
	"testing"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/models"
)

// minerTAAL is a common coinbase miner tag form.
const (
	minerTAAL    = "/TAAL/"
	minerGorilla = "/GorillaPool.com/"
	// keyTAAL is minerTAAL as minerKey reduces it.
	keyTAAL = "taal"
)

// minerRun is a run of consecutive blocks by one miner.
type minerRun struct {
	miner string
	count int
}

// blocksFor builds a window from miner runs, tallest block first.
func blocksFor(runs ...minerRun) []recentBlock {
	var out []recentBlock
	h := uint32(1000)
	for _, r := range runs {
		for j := 0; j < r.count; j++ {
			out = append(out, recentBlock{Height: h, Hash: fmt.Sprintf("%064d", h), Miner: r.miner})
			h--
		}
	}
	return out
}

func node(url string, satPerKB uint64) models.UpstreamNodePolicy {
	return models.UpstreamNodePolicy{URL: url, MiningFee: models.FeeAmount{Satoshis: satPerKB, Bytes: 1000}}
}

func TestMinerKey(t *testing.T) {
	cases := map[string]string{
		minerTAAL:          "taal",
		minerGorilla:       "gorillapool",
		"  /qdlnk/ ":       "qdlnk",
		"/SA100/extra":     "sa100",
		"/bsva-euw/":       "bsva",
		"/teranode/":       "teranode",
		"":                 "",
		"///":              "",
		"-x/":              "",
		"Mined by AntPool": "minedbyantpool",
	}
	for in, want := range cases {
		if got := minerKey(in); got != want {
			t.Errorf("minerKey(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNodeLinksToMiner(t *testing.T) {
	maps := []config.MinerNodeMapping{{Name: "/AntPool/", Hosts: []string{"tn.example.org"}}}
	cases := []struct {
		key, url string
		want     bool
	}{
		{keyTAAL, "https://teranode-eu-1.taal.com/api/v1", true},
		{"gorillapool", "https://tn.gorillapool.io/api/v1", true},
		{keyTAAL, "https://tn.gorillapool.io/api/v1", false},
		{"bsva", "https://tn-eu-3.bsva-ovh.io/api/v1", true},   // first '-' part of the owner label
		{"bsva", "https://bsva-tn-3.example.io/api/v1", false}, // the owner here is "example"
		{keyTAAL, "https://taal.evil.example/api/v1", false},   // a subdomain is not the owner
		{keyTAAL, "https://taal.evil.com/api/v1", false},       // a subdomain is not the owner
		{keyTAAL, "https://taal.github.io/api/v1", false},      // free subdomain of a private suffix
		{keyTAAL, "https://taal.netlify.app/api/v1", false},    // free subdomain of a private suffix
		{keyTAAL, "https://tn.taal.herokuapp.com/api/v1", false},
		{keyTAAL, "https://teranode.taal.co.uk/api/v1", true},  // multi-part public suffix
		{"teranode", "https://teranode.example/api/v1", false}, // generic software tag
		{"bt", "https://bt-node.example/api/v1", false},        // key below minMinerKeyLen
		{"antpool", "https://TN.example.org/api/v1", true},     // explicit mapping, case-insensitive
		{"antpool", "https://other.example.org/api/v1", false},
		{"antpool", "https://edge.tn.example.org/api/v1", true},                // a subdomain of a mapped host
		{"antpool", "https://tn.example.org.attacker.example/api/v1", false},   // mapped host as a prefix of another host
		{"antpool", "https://attacker.example/tn.example.org/api/v1", false},   // mapped host in the path
		{"antpool", "https://attacker.example/api/v1?h=tn.example.org", false}, // mapped host in the query
		{"antpool", "https://xtn.example.org/api/v1", false},                   // suffix without a dot boundary
		{keyTAAL, "https://example.com/taal/api/v1", false},                    // path is not the host
		{keyTAAL, "http://10.0.0.1:8080/api/v1", false},                        // an IP has no owner label
	}
	for _, c := range cases {
		if got := nodeLinksToMiner(c.key, c.url, maps); got != c.want {
			t.Errorf("nodeLinksToMiner(%q, %q) = %v, want %v", c.key, c.url, got, c.want)
		}
	}
}

func TestComputeMinerQuorum(t *testing.T) {
	taal := node("https://tn.taal.com/api/v1", 100)
	taal2 := node("https://tn2.taal.com/api/v1", 50)
	gp := node("https://tn.gorillapool.io/api/v1", 10)
	other := node("https://tn.other.net/api/v1", 1)

	cases := []struct {
		name         string
		blocks       []recentBlock
		nodes        []models.UpstreamNodePolicy
		threshold    int
		wantBasis    string
		wantFee      uint64 // ignored for unavailable
		wantCovered  int
		wantAttrib   int
		wantNodesCov int
	}{
		{
			name:   "cheapest miner alone below 51, so the next rate up",
			blocks: blocksFor(minerRun{minerGorilla, 50}, minerRun{minerTAAL, 50}),
			nodes:  []models.UpstreamNodePolicy{gp, taal},
			// 10 sat/kB covers 50/100 < 51; 100 sat/kB covers 100/100.
			threshold: 51, wantBasis: models.MinerQuorumBasisBlocks, wantFee: 100,
			wantCovered: 100, wantAttrib: 100, wantNodesCov: 2,
		},
		{
			name:      "cheapest miner at exactly 51 is enough",
			blocks:    blocksFor(minerRun{minerGorilla, 51}, minerRun{minerTAAL, 49}),
			nodes:     []models.UpstreamNodePolicy{gp, taal},
			threshold: 51, wantBasis: models.MinerQuorumBasisBlocks, wantFee: 10,
			wantCovered: 51, wantAttrib: 100, wantNodesCov: 1,
		},
		{
			name:   "a miner with two nodes needs the higher rate",
			blocks: blocksFor(minerRun{minerTAAL, 60}, minerRun{minerGorilla, 40}),
			nodes:  []models.UpstreamNodePolicy{gp, taal, taal2},
			// TAAL's rate is max(100, 50) = 100.
			threshold: 51, wantBasis: models.MinerQuorumBasisBlocks, wantFee: 100,
			wantCovered: 100, wantAttrib: 100, wantNodesCov: 3,
		},
		{
			name:   "unlinked blocks count against the threshold",
			blocks: blocksFor(minerRun{minerGorilla, 30}, minerRun{minerTAAL, 30}, minerRun{"/Unknown Miner/", 40}),
			nodes:  []models.UpstreamNodePolicy{gp, taal},
			// Known miners hold 60/100. 10 covers 30 (<51); 100 covers 60.
			threshold: 51, wantBasis: models.MinerQuorumBasisBlocks, wantFee: 100,
			wantCovered: 60, wantAttrib: 60, wantNodesCov: 2,
		},
		{
			name:   "attribution below threshold falls back to nodes",
			blocks: blocksFor(minerRun{minerTAAL, 20}, minerRun{"/Unknown Miner/", 80}),
			nodes:  []models.UpstreamNodePolicy{gp, taal, other},
			// 3 nodes, 51% => 2 nodes: fees sorted 1,10,100 -> 10.
			threshold: 51, wantBasis: models.MinerQuorumBasisNodes, wantFee: 10,
			wantCovered: 0, wantAttrib: 20, wantNodesCov: 2,
		},
		{
			name:      "no blocks observed falls back to nodes",
			blocks:    nil,
			nodes:     []models.UpstreamNodePolicy{gp, taal},
			threshold: 51, wantBasis: models.MinerQuorumBasisNodes, wantFee: 100,
			wantCovered: 0, wantAttrib: 0, wantNodesCov: 2,
		},
		{
			name:   "a window under half the configured size falls back to nodes",
			blocks: blocksFor(minerRun{minerGorilla, 49}),
			nodes:  []models.UpstreamNodePolicy{gp, taal},
			// 49 of 100 configured: too thin for blocks; 51% of 2 nodes => 100.
			threshold: 51, wantBasis: models.MinerQuorumBasisNodes, wantFee: 100,
			wantCovered: 49, wantAttrib: 49, wantNodesCov: 2,
		},
		{
			name:      "no nodes is unavailable",
			blocks:    blocksFor(minerRun{minerTAAL, 10}),
			nodes:     nil,
			threshold: 51, wantBasis: models.MinerQuorumBasisUnavailable,
		},
		{
			name:   "ties at one rate are added together",
			blocks: blocksFor(minerRun{minerGorilla, 30}, minerRun{"/Other/", 30}, minerRun{minerTAAL, 40}),
			nodes: []models.UpstreamNodePolicy{
				gp, node("https://tn.other.net/api/v1", 10), taal,
			},
			threshold: 51, wantBasis: models.MinerQuorumBasisBlocks, wantFee: 10,
			wantCovered: 60, wantAttrib: 100, wantNodesCov: 2,
		},
		{
			name:      "untagged blocks are never linked",
			blocks:    blocksFor(minerRun{"", 60}, minerRun{minerTAAL, 40}),
			nodes:     []models.UpstreamNodePolicy{taal},
			threshold: 51, wantBasis: models.MinerQuorumBasisNodes, wantFee: 100,
			wantCovered: 40, wantAttrib: 40, wantNodesCov: 1,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			q, _ := computeMinerQuorum(c.blocks, c.nodes, nil, 100, c.threshold, testFeeCeiling, 0)
			if q.Basis != c.wantBasis {
				t.Fatalf("basis = %q, want %q (%+v)", q.Basis, c.wantBasis, q)
			}
			if c.wantBasis == models.MinerQuorumBasisUnavailable {
				if q.MiningFee != nil {
					t.Errorf("miningFee = %+v, want nil", q.MiningFee)
				}
				return
			}
			if q.MiningFee == nil || *q.MiningFee != (models.FeeAmount{Satoshis: c.wantFee, Bytes: 1000}) {
				t.Errorf("miningFee = %+v, want {%d 1000}", q.MiningFee, c.wantFee)
			}
			if q.CoveredBlocks != c.wantCovered {
				t.Errorf("coveredBlocks = %d, want %d", q.CoveredBlocks, c.wantCovered)
			}
			if q.AttributedBlocks != c.wantAttrib {
				t.Errorf("attributedBlocks = %d, want %d", q.AttributedBlocks, c.wantAttrib)
			}
			if q.NodesCovered != c.wantNodesCov {
				t.Errorf("nodesCovered = %d, want %d", q.NodesCovered, c.wantNodesCov)
			}
			if q.BlocksObserved != len(c.blocks) || q.NodesTotal != len(c.nodes) {
				t.Errorf("counts = {%d %d}, want {%d %d}", q.BlocksObserved, q.NodesTotal, len(c.blocks), len(c.nodes))
			}
		})
	}
}

func TestComputeMinerQuorum_MinersAndNodeLabels(t *testing.T) {
	blocks := blocksFor(minerRun{minerTAAL, 3}, minerRun{"/AntPool/", 2}, minerRun{"", 1})
	nodes := []models.UpstreamNodePolicy{
		node("https://tn.taal.com/api/v1", 100),
		node("https://edge.example.org/api/v1", 5),
		node("https://lonely.example.net/api/v1", 1),
	}
	maps := []config.MinerNodeMapping{{Name: "antpool", Hosts: []string{"edge.example.org"}}}

	q, labels := computeMinerQuorum(blocks, nodes, maps, len(blocks), 51, testFeeCeiling, 0)

	if q.TipHeight != 1000 {
		t.Errorf("tipHeight = %d, want 1000", q.TipHeight)
	}
	want := []struct {
		miner  string
		blocks int
		fee    *uint64
	}{
		{minerTAAL, 3, ptrU64(100)},
		{"/AntPool/", 2, ptrU64(5)},
		{unknownMinerLabel, 1, nil},
	}
	if len(q.Miners) != len(want) {
		t.Fatalf("miners = %+v, want %d entries", q.Miners, len(want))
	}
	for i, w := range want {
		m := q.Miners[i]
		if m.Miner != w.miner || m.Blocks != w.blocks {
			t.Errorf("miners[%d] = {%q %d}, want {%q %d}", i, m.Miner, m.Blocks, w.miner, w.blocks)
		}
		switch {
		case w.fee == nil && m.MiningFee != nil:
			t.Errorf("miners[%d].miningFee = %+v, want nil", i, m.MiningFee)
		case w.fee != nil && (m.MiningFee == nil || m.MiningFee.Satoshis != *w.fee):
			t.Errorf("miners[%d].miningFee = %+v, want %d", i, m.MiningFee, *w.fee)
		}
	}
	if labels["https://tn.taal.com/api/v1"] != minerTAAL || labels["https://edge.example.org/api/v1"] != "/AntPool/" {
		t.Errorf("labels = %v", labels)
	}
	if _, ok := labels["https://lonely.example.net/api/v1"]; ok {
		t.Errorf("unlinked node got a miner label: %v", labels)
	}
	// TAAL 3/6 = 50% at 100 is below 51; AntPool+TAAL = 5/6 at 100.
	if q.Basis != models.MinerQuorumBasisBlocks || q.MiningFee.Satoshis != 100 {
		t.Errorf("quorum = %s %+v, want blocks 100", q.Basis, q.MiningFee)
	}
}

func ptrU64(v uint64) *uint64 { return &v }

func TestMeetsThreshold(t *testing.T) {
	cases := []struct {
		part, total, pct int
		want             bool
	}{
		{51, 100, 51, true},
		{50, 100, 51, false},
		{1, 2, 51, false},
		{2, 3, 51, true},
		{0, 0, 51, false},
		{1, 1, 100, true},
	}
	for _, c := range cases {
		if got := meetsThreshold(c.part, c.total, c.pct); got != c.want {
			t.Errorf("meetsThreshold(%d, %d, %d) = %v, want %v", c.part, c.total, c.pct, got, c.want)
		}
	}
}

// testFeeCeiling is high enough that no test node above is excluded.
const testFeeCeiling = 1_000_000

// TestComputeMinerQuorum_FeeCeiling is the #457 review's fee inflation: one
// look-alike node ("tn.taal-fast.com" links to TAAL through the first-'-'
// rule) announces an absurd rate. A miner's rate is the max over its nodes,
// so without a ceiling that node would set TAAL's rate and the recommended
// one. Above the ceiling it is listed and linked, but not counted.
func TestComputeMinerQuorum_FeeCeiling(t *testing.T) {
	blocks := blocksFor(minerRun{minerTAAL, 60}, minerRun{"/GorillaPool.com/", 40})
	nodes := []models.UpstreamNodePolicy{
		node("https://tn.taal.com/api/v1", 100),
		node("https://tn.taal-fast.com/api/v1", 9_000_000_000_000_000_000/1000),
		node("https://tn.gorillapool.io/api/v1", 50),
	}
	q, labels := computeMinerQuorum(blocks, nodes, nil, 100, 51, 1000, 0)
	if q.Basis != models.MinerQuorumBasisBlocks || q.MiningFee == nil || q.MiningFee.Satoshis != 100 {
		t.Fatalf("quorum = %+v %+v, want basis blocks at 100 sat/kB", q.Basis, q.MiningFee)
	}
	if q.NodesAboveCeiling != 1 || q.NodesTotal != 2 {
		t.Errorf("nodesAboveCeiling = %d, nodesTotal = %d, want 1 and 2", q.NodesAboveCeiling, q.NodesTotal)
	}
	if q.FeeCeiling == nil || q.FeeCeiling.Satoshis != 1000 {
		t.Errorf("feeCeiling = %+v, want 1000", q.FeeCeiling)
	}
	if labels["https://tn.taal-fast.com/api/v1"] != minerTAAL {
		t.Errorf("the node above the ceiling is still linked and listed, got label %q", labels["https://tn.taal-fast.com/api/v1"])
	}

	// A Sybil set of nodes above the ceiling cannot move the node fallback.
	sybils := make([]models.UpstreamNodePolicy, 0, 11)
	sybils = append(sybils, node("https://a.example/api/v1", 10))
	for i := range 10 {
		sybils = append(sybils, node(fmt.Sprintf("https://s%d.example/api/v1", i), 5000))
	}
	q, _ = computeMinerQuorum(nil, sybils, nil, 100, 51, 1000, 0)
	if q.Basis != models.MinerQuorumBasisNodes || q.MiningFee == nil || q.MiningFee.Satoshis != 10 {
		t.Errorf("node fallback = %+v %+v, want 10 sat/kB from the one node under the ceiling", q.Basis, q.MiningFee)
	}

	// Only nodes above the ceiling: nothing to recommend.
	q, _ = computeMinerQuorum(nil, sybils[1:], nil, 100, 51, 1000, 0)
	if q.Basis != models.MinerQuorumBasisUnavailable || q.MiningFee != nil {
		t.Errorf("all nodes above the ceiling: %+v %+v, want unavailable", q.Basis, q.MiningFee)
	}
}

// TestComputeMinerQuorum_FloorAtEnforcedFee: the recommended rate is never
// below the rate intake enforces. Upstream nodes that advertise less (a pinned
// min_fee_per_kb above the network, or Teranodes advertising 0) would
// otherwise recommend a rate that this broadcaster rejects.
func TestComputeMinerQuorum_FloorAtEnforcedFee(t *testing.T) {
	blocks := blocksFor(minerRun{minerTAAL, 60}, minerRun{minerGorilla, 40})
	nodes := []models.UpstreamNodePolicy{
		node("https://tn.taal.com/api/v1", 0),
		node("https://tn.gorillapool.io/api/v1", 50),
	}

	q, _ := computeMinerQuorum(blocks, nodes, nil, 100, 51, 1000, 100)
	if q.Basis != models.MinerQuorumBasisBlocks || q.MiningFee == nil || q.MiningFee.Satoshis != 100 {
		t.Fatalf("quorum = %+v %+v, want basis blocks raised to the enforced 100 sat/kB", q.Basis, q.MiningFee)
	}
	if q.CoveredBlocks != 100 || q.NodesCovered != 2 {
		t.Errorf("coveredBlocks = %d, nodesCovered = %d, want 100 and 2 at the raised rate", q.CoveredBlocks, q.NodesCovered)
	}

	// The node fallback is floored the same way.
	q, _ = computeMinerQuorum(nil, nodes, nil, 100, 51, 1000, 100)
	if q.Basis != models.MinerQuorumBasisNodes || q.MiningFee == nil || q.MiningFee.Satoshis != 100 {
		t.Errorf("node fallback = %+v %+v, want 100 sat/kB", q.Basis, q.MiningFee)
	}

	// An enforced fee above the ceiling still wins: anything lower is rejected.
	q, _ = computeMinerQuorum(blocks, nodes, nil, 100, 51, 1000, 2000)
	if q.MiningFee == nil || q.MiningFee.Satoshis != 2000 {
		t.Errorf("enforced fee above the ceiling: miningFee = %+v, want 2000", q.MiningFee)
	}

	// Upstream rates above the enforced fee are left alone.
	q, _ = computeMinerQuorum(blocks, nodes, nil, 100, 51, 1000, 1)
	if q.MiningFee == nil || q.MiningFee.Satoshis != 1 {
		t.Errorf("enforced 1 sat/kB: miningFee = %+v, want TAAL's 0 raised to 1", q.MiningFee)
	}
}
