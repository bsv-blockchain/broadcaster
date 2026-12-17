package api_server

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	teranodemodel "github.com/bsv-blockchain/teranode/model"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/models"
	"github.com/bsv-blockchain/broadcaster/store"
	"github.com/bsv-blockchain/broadcaster/teranode"
	"github.com/bsv-blockchain/broadcaster/validator"
)

const minerA = "/A/"

// writeJSON encodes v to w from an httptest handler. It uses t.Errorf, not
// t.Fatal, because a handler runs outside the test goroutine.
func writeJSON(t *testing.T, w io.Writer, v any) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode test response: %v", err)
	}
}

func TestMergeBlockReports(t *testing.T) {
	a := []recentBlock{{Height: 3, Hash: "c", Miner: minerA}, {Height: 2, Hash: "b", Miner: minerA}, {Height: 1, Hash: "a", Miner: minerA}}
	// The second node agrees on 1-2 but reports a different block at 3.
	b := []recentBlock{{Height: 3, Hash: "x", Miner: "/B/"}, {Height: 2, Hash: "b", Miner: minerA}, {Height: 1, Hash: "a", Miner: minerA}}
	// The third node agrees with the first, and invents a height above the tip.
	c := []recentBlock{{Height: 9, Hash: "z", Miner: "/EVIL/"}, {Height: 3, Hash: "c", Miner: minerA}, {Height: 2, Hash: "b", Miner: minerA}}

	got := mergeBlockReports([][]recentBlock{a, b, c}, 100)
	want := []recentBlock{{Height: 3, Hash: "c", Miner: minerA}, {Height: 2, Hash: "b", Miner: minerA}, {Height: 1, Hash: "a", Miner: minerA}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("merge = %v, want %v", got, want)
	}

	// The window keeps the highest heights only.
	got = mergeBlockReports([][]recentBlock{a, a}, 2)
	if len(got) != 2 || got[0].Height != 3 || got[1].Height != 2 {
		t.Errorf("windowed merge = %v, want heights 3,2", got)
	}

	// One responder is not enough, whatever it reports: it would be its own
	// majority and set the whole window. Failed (nil) reports do not vote.
	got = mergeBlockReports([][]recentBlock{nil, a, nil}, 100)
	if len(got) != 0 {
		t.Errorf("single-responder merge = %v, want none", got)
	}
	got = mergeBlockReports([][]recentBlock{nil, a, a}, 100)
	if len(got) != 3 {
		t.Errorf("two-responder merge = %v, want 3 blocks", got)
	}

	if got := mergeBlockReports(nil, 100); len(got) != 0 {
		t.Errorf("empty merge = %v, want none", got)
	}
}

// TestMergeBlockReportsMinerTagNeedsMajority checks that a node which agrees
// on every hash but relabels the miner cannot set the miner of a block, even
// when its report comes first.
func TestMergeBlockReportsMinerTagNeedsMajority(t *testing.T) {
	liar := []recentBlock{{Height: 2, Hash: "b", Miner: "/EVIL/"}, {Height: 1, Hash: "a", Miner: "/EVIL/"}}
	honest := []recentBlock{{Height: 2, Hash: "b", Miner: minerA}, {Height: 1, Hash: "a", Miner: minerA}}

	got := mergeBlockReports([][]recentBlock{liar, honest, honest}, 100)
	want := []recentBlock{{Height: 2, Hash: "b", Miner: minerA}, {Height: 1, Hash: "a", Miner: minerA}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("merge = %v, want %v", got, want)
	}

	// Two nodes that agree on the hash but not the tag: no majority for
	// either block, so the height is dropped rather than guessed.
	if got := mergeBlockReports([][]recentBlock{liar, honest}, 100); len(got) != 0 {
		t.Errorf("split-tag merge = %v, want none", got)
	}
}

// TestMergeBlockReportsTagRenderingsAgree: Teranode versions that render the
// same coinbase tag differently ("/TAAL/", "TAAL", "/taal/") still agree on
// the block, so a mixed fleet keeps its window. The lowest raw tag is kept.
func TestMergeBlockReportsTagRenderingsAgree(t *testing.T) {
	one := []recentBlock{{Height: 2, Hash: "b", Miner: minerTAAL}, {Height: 1, Hash: "a", Miner: minerTAAL}}
	two := []recentBlock{{Height: 2, Hash: "b", Miner: "TAAL"}, {Height: 1, Hash: "a", Miner: "taal"}}

	got := mergeBlockReports([][]recentBlock{one, two}, 100)
	want := []recentBlock{{Height: 2, Hash: "b", Miner: minerTAAL}, {Height: 1, Hash: "a", Miner: minerTAAL}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("merge = %v, want %v", got, want)
	}
}

func TestClampMinerTag(t *testing.T) {
	if got := clampMinerTag(" " + minerTAAL + "\x00\n "); got != minerTAAL {
		t.Errorf("clampMinerTag = %q, want /TAAL/", got)
	}
	long := strings.Repeat("é", 40) // 80 bytes
	got := clampMinerTag(long)
	if len(got) > maxMinerTagLen || !strings.HasPrefix(long, got) || len(got)%2 != 0 {
		t.Errorf("clampMinerTag cut a rune or exceeded cap: %d bytes", len(got))
	}
}

// lastBlocksServer serves a Teranode-style /api/v1/lastblocks and counts calls.
func lastBlocksServer(t *testing.T, blocks []lastBlocksEntry, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/api/v1/lastblocks" || r.URL.Query().Get("n") != "100" {
			http.NotFound(w, r)
			return
		}
		writeJSON(t, w, blocks)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestRefreshUpstreamPolicy_EndToEnd(t *testing.T) {
	var calls atomic.Int32
	var entries []lastBlocksEntry
	for i := 0; i < 100; i++ {
		miner := minerTAAL
		if i%2 == 0 {
			miner = minerGorilla
		}
		entries = append(entries, lastBlocksEntry{Height: uint32(900000 - i), Hash: fmt.Sprintf("%064d", i), Miner: miner})
	}
	// Two upstreams: one alone cannot set the window (minBlockVotes).
	dh := lastBlocksServer(t, entries, &calls).URL + "/api/v1"
	dh2 := lastBlocksServer(t, entries, &calls).URL + "/api/v1"

	now := time.Now()
	ms := &mockStore{datahubEndpoints: []store.DatahubEndpoint{
		{
			URL: "https://tn.taal.com/api/v1/", Source: "discovered", LastSeen: now, PolicySeenAt: now,
			Policy: &store.EndpointPolicy{MiningFeeSatoshis: 100, MiningFeeBytes: 1000, MaxTxSizePolicy: 10},
		},
		{
			URL: "https://tn.gorillapool.io/api/v1", Source: "discovered", LastSeen: now, PolicySeenAt: now,
			Policy: &store.EndpointPolicy{MiningFeeSatoshis: 1, MiningFeeBytes: 100},
		}, // 10 sat/kB
		{
			URL: "https://stale.example/api/v1", Source: "discovered", LastSeen: now.Add(-24 * time.Hour),
			PolicySeenAt: now.Add(-24 * time.Hour),
			Policy:       &store.EndpointPolicy{MiningFeeSatoshis: 1, MiningFeeBytes: 1000},
		},
		{
			// The restart case: the configured-URL seed refreshed LastSeen, but
			// the policy was last announced a day ago. Not listed.
			URL: "https://restarted.example/api/v1", Source: "configured", LastSeen: now,
			PolicySeenAt: now.Add(-24 * time.Hour),
			Policy:       &store.EndpointPolicy{MiningFeeSatoshis: 7, MiningFeeBytes: 1000},
		},
		{
			// A policy with no timestamp predates PolicySeenAt: stale until the
			// node announces again.
			URL: "https://legacy.example/api/v1", Source: "discovered", LastSeen: now,
			Policy: &store.EndpointPolicy{MiningFeeSatoshis: 7, MiningFeeBytes: 1000},
		},
		{URL: dh, Source: "configured"}, // no policy: listed by /health, not here
	}}

	srv, router := setupPolicyServer(ms, config.ValidatorConfig{}, validator.NewValidator(nil))
	srv.teranode = teranode.NewClient([]string{dh, dh2}, "", teranode.HealthConfig{})

	// No snapshot yet: the ARC document has no upstream section.
	if resp := getPolicy(t, router, "/policy"); resp.Upstream != nil {
		t.Fatalf("upstream before first snapshot = %+v, want nil", resp.Upstream)
	}

	srv.refreshUpstreamPolicy(t.Context())
	resp := getPolicy(t, router, "/policy")
	upstream := resp.Upstream
	if upstream == nil {
		t.Fatal("upstream missing after snapshot")
	}
	if resp.Policy.MiningFee != (models.FeeAmount{Satoshis: 100, Bytes: 1000}) {
		t.Errorf("enforced miningFee changed to %+v", resp.Policy.MiningFee)
	}

	if len(upstream.Nodes) != 2 {
		t.Fatalf("nodes = %+v, want the 2 fresh nodes with a policy", upstream.Nodes)
	}
	if upstream.Nodes[0].URL != "https://tn.gorillapool.io/api/v1" || upstream.Nodes[0].Miner != minerGorilla {
		t.Errorf("nodes[0] = %+v", upstream.Nodes[0])
	}
	if upstream.Nodes[1].URL != "https://tn.taal.com/api/v1" || upstream.Nodes[1].Miner != minerTAAL || upstream.Nodes[1].MaxTxSizePolicy != 10 {
		t.Errorf("nodes[1] = %+v", upstream.Nodes[1])
	}

	q := upstream.MinerQuorum
	// 50/50 split: 10 sat/kB covers only 50% < 51%, so 100 sat/kB.
	if q.Basis != models.MinerQuorumBasisBlocks || q.MiningFee == nil || q.MiningFee.Satoshis != 100 {
		t.Errorf("quorum = %s %+v, want blocks 100", q.Basis, q.MiningFee)
	}
	if q.BlocksObserved != 100 || q.TipHeight != 900000 || q.CoveredBlocks != 100 {
		t.Errorf("quorum counts = %+v", q)
	}

	// A second refresh inside blocks_refresh_ms reuses the cached window.
	srv.refreshUpstreamPolicy(t.Context())
	if n := calls.Load(); n != 2 {
		t.Errorf("lastblocks calls = %d, want 2 (one per upstream, then cached)", n)
	}
}

func TestRefreshUpstreamPolicy_KeepsSnapshotOnStoreError(t *testing.T) {
	ms := &mockStore{datahubEndpoints: []store.DatahubEndpoint{
		{
			URL: "https://tn.taal.com/api/v1", LastSeen: time.Now(), PolicySeenAt: time.Now(),
			Policy: &store.EndpointPolicy{MiningFeeSatoshis: 50, MiningFeeBytes: 1000},
		},
	}}
	// Enforce 1 sat/kB so the upstream 50 sat/kB is not raised to the floor.
	srv, router := setupPolicyServer(ms, config.ValidatorConfig{MinFeePerKB: 1}, nil)

	srv.refreshUpstreamPolicy(t.Context())
	first := srv.upstreamPolicy.Load()
	if first == nil || first.MinerQuorum.Basis != models.MinerQuorumBasisNodes || first.MinerQuorum.MiningFee.Satoshis != 50 {
		t.Fatalf("first snapshot = %+v, want nodes basis at 50", first)
	}

	ms.mu.Lock()
	ms.datahubErr = errTest
	ms.mu.Unlock()
	srv.refreshUpstreamPolicy(t.Context())
	if srv.upstreamPolicy.Load() != first {
		t.Error("store error replaced the snapshot; want the previous one kept")
	}
	if resp := getPolicy(t, router, "/v1/policy"); resp.Upstream == nil {
		t.Error("/v1/policy lost the upstream section")
	}
}

// blockWindowServer serves one block from /lastblocks, or 503 while fail is
// set, and counts calls.
func blockWindowServer(t *testing.T, fail *atomic.Bool, calls *atomic.Int32) string {
	t.Helper()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		if fail.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		writeJSON(t, w, []lastBlocksEntry{{Height: 5, Hash: "h5", Miner: minerTAAL}})
	}))
	t.Cleanup(up.Close)
	return up.URL
}

func TestRecentBlockWindow_KeepsLastGoodWindow(t *testing.T) {
	var calls atomic.Int32
	var fail atomic.Bool
	urls := []string{blockWindowServer(t, &fail, &calls), blockWindowServer(t, &fail, &calls)}
	srv := &Server{
		cfg: &config.Config{Validator: config.ValidatorConfig{
			MinerQuorum: config.MinerQuorumConfig{BlocksRefreshMs: 20},
		}},
		logger:   zap.NewNop(),
		teranode: teranode.NewClient(urls, "", teranode.HealthConfig{}),
	}

	if got := srv.recentBlockWindow(t.Context()); len(got) != 1 {
		t.Fatalf("first window = %v, want 1 block", got)
	}
	fail.Store(true)
	time.Sleep(25 * time.Millisecond) // past one refresh, well inside the max age
	if got := srv.recentBlockWindow(t.Context()); len(got) != 1 || got[0].Hash != "h5" {
		t.Errorf("window after failure = %v, want the last good one", got)
	}
	if calls.Load() != 4 {
		t.Errorf("calls = %d, want 4 (two upstreams, two reads)", calls.Load())
	}
}

// TestRecentBlockWindow_DropsStaleWindow: a window no read has confirmed for
// blockWindowMaxAgeRefreshes intervals is dropped, so the quorum falls back
// to the "nodes" basis instead of reporting "blocks" from an old miner mix.
func TestRecentBlockWindow_DropsStaleWindow(t *testing.T) {
	var calls atomic.Int32
	var fail atomic.Bool
	urls := []string{blockWindowServer(t, &fail, &calls), blockWindowServer(t, &fail, &calls)}
	srv := &Server{
		cfg: &config.Config{Validator: config.ValidatorConfig{
			MinerQuorum: config.MinerQuorumConfig{BlocksRefreshMs: 10},
		}},
		logger:   zap.NewNop(),
		teranode: teranode.NewClient(urls, "", teranode.HealthConfig{}),
	}
	if got := srv.recentBlockWindow(t.Context()); len(got) != 1 {
		t.Fatalf("first window = %v, want 1 block", got)
	}
	fail.Store(true)
	time.Sleep(blockWindowMaxAgeRefreshes*10*time.Millisecond + 20*time.Millisecond)
	if got := srv.recentBlockWindow(t.Context()); len(got) != 0 {
		t.Errorf("window after %d failed refresh intervals = %v, want it dropped", blockWindowMaxAgeRefreshes, got)
	}
}

// TestFetchLastBlocks_TeranodeContract serves the bytes Teranode's own
// encoder (model.BlockInfo.MarshalJSON, what GET /api/v1/lastblocks returns)
// produces, so a change to that shape fails here and not in production.
func TestFetchLastBlocks_TeranodeContract(t *testing.T) {
	miners := []string{minerTAAL, minerGorilla}
	infos := make([]*teranodemodel.BlockInfo, 0, len(miners))
	wantHashes := make([]string, 0, len(miners))
	for i, miner := range miners {
		prev := chainhash.Hash{byte(i + 1)}
		root := chainhash.Hash{byte(i + 9)}
		hdr := &teranodemodel.BlockHeader{
			Version:        0x20000000,
			HashPrevBlock:  &prev,
			HashMerkleRoot: &root,
			Timestamp:      1_765_000_000 + uint32(i),
			Nonce:          uint32(i),
		}
		infos = append(infos, &teranodemodel.BlockInfo{
			Height:      uint32(900_000 - i),
			BlockHeader: hdr.Bytes(),
			Miner:       miner,
		})
		wantHashes = append(wantHashes, hdr.Hash().String())
	}
	body, err := json.Marshal(infos)
	if err != nil {
		t.Fatalf("marshal teranode BlockInfo: %v", err)
	}

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/lastblocks" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(up.Close)

	got, err := fetchLastBlocks(t.Context(), up.URL+"/api/v1", 100)
	if err != nil {
		t.Fatalf("fetchLastBlocks: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("blocks = %+v, want 2", got)
	}
	if got[0].Height != 900_000 || got[0].Hash != wantHashes[0] || got[0].Miner != minerTAAL {
		t.Errorf("blocks[0] = %+v, want {900000 %s %s}", got[0], wantHashes[0], minerTAAL)
	}
	if got[1].Height != 899_999 || got[1].Hash != wantHashes[1] || got[1].Miner != minerGorilla {
		t.Errorf("blocks[1] = %+v", got[1])
	}
}

// TestFetchLastBlocksDoesNotFollowRedirects checks that an upstream cannot
// bounce the read to another address, which ssrfguard never validated.
func TestFetchLastBlocksDoesNotFollowRedirects(t *testing.T) {
	var targetCalls atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetCalls.Add(1)
		_, _ = w.Write([]byte(`[{"height":1,"hash":"h1","miner":"/TAAL/"}]`))
	}))
	t.Cleanup(target.Close)
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/internal", http.StatusFound)
	}))
	t.Cleanup(redirector.Close)

	got, err := fetchLastBlocks(t.Context(), redirector.URL+"/api/v1", 100)
	if err == nil {
		t.Errorf("fetchLastBlocks = %v, want an error for the redirect", got)
	}
	if targetCalls.Load() != 0 {
		t.Errorf("redirect target was called %d times, want 0", targetCalls.Load())
	}
}

func TestRecentBlockWindow_SkipsDeadEndpoints(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusBadGateway)
	}))
	t.Cleanup(dead.Close)
	var calls atomic.Int32
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		writeJSON(t, w, []lastBlocksEntry{{Height: 7, Hash: "h7", Miner: minerTAAL}})
	}))
	t.Cleanup(live.Close)

	// Three dead endpoints first: the old code asked only these and gave up.
	// Two live ones after them: one alone cannot set the window.
	urls := []string{dead.URL + "/a", dead.URL + "/b", dead.URL + "/c", live.URL + "/x", live.URL + "/y"}
	srv := &Server{
		cfg:      &config.Config{},
		logger:   zap.NewNop(),
		teranode: teranode.NewClient(urls, "", teranode.HealthConfig{}),
	}
	got := srv.recentBlockWindow(t.Context())
	if len(got) != 1 || got[0].Hash != "h7" || calls.Load() != 2 {
		t.Errorf("window = %v (live calls %d), want the live endpoint's block", got, calls.Load())
	}
}

// TestDedupEndpointsByURL: the same node under two spellings keeps the row
// whose policy was announced most recently, not whichever the store lists
// first, and a row with a policy beats one without.
func TestDedupEndpointsByURL(t *testing.T) {
	now := time.Now()
	stale := &store.EndpointPolicy{MiningFeeSatoshis: 500, MiningFeeBytes: 1000}
	fresh := &store.EndpointPolicy{MiningFeeSatoshis: 50, MiningFeeBytes: 1000}
	got := dedupEndpointsByURL([]store.DatahubEndpoint{
		{URL: "https://x/api/v1/", Source: "configured", LastSeen: now, PolicySeenAt: now.Add(-time.Hour), Policy: stale},
		{URL: "https://x/api/v1", Source: "discovered", LastSeen: now, PolicySeenAt: now, Policy: fresh},
		{URL: "https://y/api/v1", Source: "configured", LastSeen: now},
		{URL: " https://y/api/v1/", Source: "discovered", LastSeen: now, PolicySeenAt: now, Policy: fresh},
	})
	if len(got) != 2 {
		t.Fatalf("dedup = %+v, want 2 rows", got)
	}
	for _, ep := range got {
		if ep.Policy != fresh {
			t.Errorf("%s kept policy %+v, want the freshest", ep.URL, ep.Policy)
		}
		if strings.HasSuffix(ep.URL, "/") || strings.HasPrefix(ep.URL, " ") {
			t.Errorf("URL %q not normalized", ep.URL)
		}
	}
}
