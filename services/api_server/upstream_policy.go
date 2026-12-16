package api_server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/models"
	"github.com/bsv-blockchain/broadcaster/store"
)

const (
	// lastBlocksSources is how many upstream Teranodes each lastblocks read
	// asks. More than one lets the merge outvote a single node that reports
	// a wrong chain; three bounds the load on the upstream fleet.
	lastBlocksSources = 3
	// lastBlocksMaxAttempts bounds how far down the healthy endpoint list one
	// read goes when endpoints fail.
	lastBlocksMaxAttempts = 9
	// lastBlocksTimeout bounds one lastblocks request.
	lastBlocksTimeout = 5 * time.Second
	// lastBlocksMaxBody caps a lastblocks response. 100 blocks of JSON are
	// about 30 KiB; the cap only stops a hostile node from filling memory.
	lastBlocksMaxBody = 2 << 20
	// maxMinerTagLen caps a reported miner tag. The tag is upstream input
	// and goes into every /policy response.
	maxMinerTagLen = 64
	// upstreamSnapshotTimeout bounds one snapshot build.
	upstreamSnapshotTimeout = 30 * time.Second
	// blockWindowMaxAgeRefreshes is how many blocks_refresh_ms a merged window
	// stays usable without a successful read. Past it the window is dropped
	// and the quorum falls back to the "nodes" basis, rather than report a
	// "blocks" result from a miner mix that no upstream confirms any more.
	blockWindowMaxAgeRefreshes = 5
	// minBlockVotes is the fewest upstream nodes that must agree on a block
	// before it enters the window, whatever the number of responders. With
	// one responder its majority would be one, and that node — possibly a
	// peer-discovered one — would set the whole window alone.
	minBlockVotes = 2
)

// lastBlocksHTTPClient reads the upstream lastblocks endpoint. The per-call
// context carries the deadline; the client timeout is a second guard.
// Redirects are not followed: a discovered endpoint passed ssrfguard, but the
// address it redirects to did not, so following it could reach an internal
// host. A redirect answers with its 3xx status, which reads as a failure.
var lastBlocksHTTPClient = &http.Client{
	Timeout:       2 * lastBlocksTimeout,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// blockWindowCache holds the last merged block window. The api-server reads
// lastblocks at most once per blocks_refresh_ms, whatever the /policy load,
// and keeps the last good window when a read fails, for at most
// blockWindowMaxAgeRefreshes intervals. It has no lock: the snapshotter
// goroutine (runUpstreamPolicySnapshotter) is its only user.
type blockWindowCache struct {
	blocks    []recentBlock
	fetchedAt time.Time // when blocks was last read successfully
	attempted time.Time
}

func (s *Server) minerQuorumWindow() int {
	w := s.cfg.Validator.MinerQuorum.WindowBlocks
	switch {
	case w <= 0:
		return config.DefaultMinerQuorumWindowBlocks
	case w > config.MaxMinerQuorumWindowBlocks:
		return config.MaxMinerQuorumWindowBlocks // config validation rejects this; belt and braces
	default:
		return w
	}
}

func (s *Server) minerQuorumThreshold() int {
	t := s.cfg.Validator.MinerQuorum.ThresholdPercent
	switch {
	case t <= 0:
		return config.DefaultMinerQuorumThresholdPercent
	case t > 100:
		return 100
	default:
		return t
	}
}

func (s *Server) minerQuorumMaxFeePerKB() uint64 {
	if f := s.cfg.Validator.MinerQuorum.MaxFeePerKB; f > 0 {
		return f
	}
	return config.DefaultMinerQuorumMaxFeePerKB
}

func (s *Server) minerQuorumBlocksRefresh() time.Duration {
	ms := s.cfg.Validator.MinerQuorum.BlocksRefreshMs
	if ms == 0 {
		ms = config.DefaultMinerQuorumBlocksRefreshMs
	}
	return time.Duration(ms) * time.Millisecond
}

// runUpstreamPolicySnapshotter rebuilds the upstream section of GET /policy
// on the observed-policy refresh interval. The handler only loads the last
// snapshot, so the cost of /policy does not grow with its request rate.
// Bound to the server lifetime ctx.
func (s *Server) runUpstreamPolicySnapshotter(ctx context.Context) {
	s.refreshUpstreamPolicy(ctx)

	ticker := time.NewTicker(time.Duration(s.observedFeeRefreshMs()) * time.Millisecond) //nolint:gosec // refresh interval in ms fits int64
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.refreshUpstreamPolicy(ctx)
		}
	}
}

// refreshUpstreamPolicy builds one snapshot and publishes it. A store read
// failure keeps the previous snapshot rather than publishing an empty one.
func (s *Server) refreshUpstreamPolicy(ctx context.Context) {
	rctx, cancel := context.WithTimeout(ctx, upstreamSnapshotTimeout)
	defer cancel()

	nodes, err := s.upstreamNodePolicies(rctx)
	if err != nil {
		s.logger.Warn("upstream policy snapshot: list datahub endpoints failed, keeping previous snapshot", zap.Error(err))
		return
	}
	blocks := s.recentBlockWindow(rctx)

	quorum, nodeMiner := computeMinerQuorum(blocks, nodes, s.cfg.Validator.MinerQuorum.Miners,
		s.minerQuorumWindow(), s.minerQuorumThreshold(), s.minerQuorumMaxFeePerKB(), s.resolveMiningFee().Satoshis)
	for i := range nodes {
		nodes[i].Miner = nodeMiner[nodes[i].URL]
	}

	s.upstreamPolicy.Store(&models.UpstreamPolicy{
		UpdatedAt:   time.Now().UTC(),
		Nodes:       nodes,
		MinerQuorum: quorum,
	})
}

// upstreamNodePolicies lists every registered upstream Teranode whose policy
// was announced within the observed-policy TTL, sorted by URL.
//
// Freshness is the policy's own timestamp (PolicySeenAt), not LastSeen: the
// configured-URL seed refreshes LastSeen on every process start without a
// policy, which would otherwise make a policy announced a week ago look new.
// A policy with no timestamp (written before it existed) counts as stale
// until the node announces again.
func (s *Server) upstreamNodePolicies(ctx context.Context) ([]models.UpstreamNodePolicy, error) {
	eps, err := s.store.ListDatahubEndpoints(ctx, s.cfg.Network)
	if err != nil {
		return nil, err
	}
	cutoff := time.Now().Add(-time.Duration(s.observedFeeTTLMs()) * time.Millisecond) //nolint:gosec // TTL in ms fits int64

	deduped := dedupEndpointsByURL(eps)
	nodes := make([]models.UpstreamNodePolicy, 0, len(deduped))
	for _, ep := range deduped {
		if ep.Policy == nil || ep.Policy.MiningFeeBytes == 0 {
			continue // no policy announced, or a byte basis no rate can use
		}
		if ep.PolicySeenAt.IsZero() || ep.PolicySeenAt.Before(cutoff) {
			continue // policy not re-announced within the TTL
		}
		nodes = append(nodes, models.UpstreamNodePolicy{
			URL:                     ep.URL,
			Source:                  ep.Source,
			LastSeen:                ep.PolicySeenAt.UTC(),
			MiningFee:               models.FeeAmount{Satoshis: ep.Policy.MiningFeeSatoshis, Bytes: ep.Policy.MiningFeeBytes},
			MaxTxSizePolicy:         ep.Policy.MaxTxSizePolicy,
			MaxScriptSizePolicy:     ep.Policy.MaxScriptSizePolicy,
			MaxTxSigopsCountsPolicy: ep.Policy.MaxTxSigopsCountsPolicy,
		})
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].URL < nodes[j].URL })
	return nodes, nil
}

// dedupEndpointsByURL keys eps by normalized URL (see normalizeEndpointURL)
// and keeps one row per URL: the one whose policy was announced most
// recently, a row with a policy over one without. The store can hold the
// same node under two spellings (a configured "https://x/" and a discovered
// "https://x"), and keeping whichever it lists first could hide the fresh
// policy behind a stale one. The URL of each returned row is normalized.
func dedupEndpointsByURL(eps []store.DatahubEndpoint) []store.DatahubEndpoint {
	byURL := make(map[string]int, len(eps))
	out := make([]store.DatahubEndpoint, 0, len(eps))
	for _, ep := range eps {
		ep.URL = normalizeEndpointURL(ep.URL)
		i, seen := byURL[ep.URL]
		if !seen {
			byURL[ep.URL] = len(out)
			out = append(out, ep)
			continue
		}
		cur := out[i]
		if (cur.Policy == nil && ep.Policy != nil) ||
			(ep.Policy != nil && ep.PolicySeenAt.After(cur.PolicySeenAt)) {
			out[i] = ep
		}
	}
	return out
}

// recentBlockWindow returns the cached block window, and reads a new one
// from the upstream Teranodes when the last attempt is older than
// blocks_refresh_ms. The gate is on the attempt, not the success, so an
// unreachable fleet is asked once per interval and not on every tick. A
// window that no read has confirmed for blockWindowMaxAgeRefreshes intervals
// is dropped.
func (s *Server) recentBlockWindow(ctx context.Context) []recentBlock {
	c := &s.blockWindow
	refresh := s.minerQuorumBlocksRefresh()

	if c.attempted.IsZero() || time.Since(c.attempted) >= refresh {
		c.attempted = time.Now()
		if merged := s.readBlockWindow(ctx); len(merged) > 0 {
			c.blocks = merged
			c.fetchedAt = c.attempted
		}
	}
	if len(c.blocks) > 0 && time.Since(c.fetchedAt) > blockWindowMaxAgeRefreshes*refresh {
		s.logger.Warn("upstream block window is stale, dropping it",
			zap.Time("fetched_at", c.fetchedAt), zap.Duration("max_age", blockWindowMaxAgeRefreshes*refresh))
		c.blocks = nil
	}
	return c.blocks
}

// readBlockWindow asks up to lastBlocksSources healthy upstream endpoints for
// their last blocks and merges the answers. It returns nil when too few
// answered or agreed.
func (s *Server) readBlockWindow(ctx context.Context) []recentBlock {
	var endpoints []string
	if s.teranode != nil {
		endpoints = s.teranode.GetHealthyEndpoints()
	}
	if len(endpoints) > lastBlocksMaxAttempts {
		endpoints = endpoints[:lastBlocksMaxAttempts]
	}

	// Ask lastBlocksSources endpoints at a time, and move down the list
	// only while fewer than lastBlocksSources have answered, so a few dead
	// nodes at the head of the list do not leave the window empty.
	window := s.minerQuorumWindow()
	var reports [][]recentBlock
	for start := 0; start < len(endpoints) && len(reports) < lastBlocksSources; {
		end := min(start+lastBlocksSources-len(reports), len(endpoints))
		batch := make([][]recentBlock, end-start)
		var wg sync.WaitGroup
		for i, ep := range endpoints[start:end] {
			wg.Add(1)
			go func(i int, ep string) {
				defer wg.Done()
				blocks, err := fetchLastBlocks(ctx, ep, window)
				if err != nil {
					s.logger.Debug("lastblocks read failed", zap.String("url", ep), zap.Error(err))
					return
				}
				batch[i] = blocks
			}(i, ep)
		}
		wg.Wait()
		for _, b := range batch {
			if len(b) > 0 {
				reports = append(reports, b)
			}
		}
		start = end
	}
	return mergeBlockReports(reports, window)
}

// lastBlocksEntry is the part of a Teranode GET /lastblocks item that the
// miner window uses (model.BlockInfo's JSON form).
type lastBlocksEntry struct {
	Height uint32 `json:"height"`
	Hash   string `json:"hash"`
	Miner  string `json:"miner"`
}

// fetchLastBlocks reads the last n main-chain blocks from one upstream
// Teranode. baseURL is a datahub URL as registered, which already ends in the
// asset API prefix (/api/v1), the same base the BUMP builder appends /block/
// to.
func fetchLastBlocks(ctx context.Context, baseURL string, n int) ([]recentBlock, error) {
	ctx, cancel := context.WithTimeout(ctx, lastBlocksTimeout)
	defer cancel()

	u := fmt.Sprintf("%s/lastblocks?n=%d", strings.TrimSuffix(baseURL, "/"), n)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := lastBlocksHTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("GET %s: status %d", u, resp.StatusCode)
	}

	var entries []lastBlocksEntry
	if err := json.NewDecoder(io.LimitReader(resp.Body, lastBlocksMaxBody)).Decode(&entries); err != nil {
		return nil, fmt.Errorf("GET %s: decode: %w", u, err)
	}

	out := make([]recentBlock, 0, len(entries))
	for _, e := range entries {
		if e.Hash == "" || e.Height == 0 {
			continue
		}
		out = append(out, recentBlock{Height: e.Height, Hash: e.Hash, Miner: clampMinerTag(e.Miner)})
	}
	return out, nil
}

// clampMinerTag makes an upstream miner tag safe to echo: valid UTF-8, no
// control characters, and at most maxMinerTagLen bytes.
func clampMinerTag(tag string) string {
	tag = strings.ToValidUTF8(tag, "")
	tag = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, tag)
	tag = strings.TrimSpace(tag)
	if len(tag) <= maxMinerTagLen {
		return tag
	}
	cut := maxMinerTagLen
	for cut > 0 && !utf8RuneStart(tag[cut]) {
		cut--
	}
	return tag[:cut]
}

// utf8RuneStart reports whether b starts a UTF-8 sequence.
func utf8RuneStart(b byte) bool { return b&0xC0 != 0x80 }

// mergeBlockReports joins the windows that several upstream nodes reported.
// For each height it keeps the block (hash and miner) that the most nodes
// reported (the lower hash, then the lower tag, on a tie, for a stable
// result). A height is kept only when a majority of the nodes that answered,
// and at least minBlockVotes of them, report that same hash and miner, so one
// node on a wrong chain, one that invents heights above the tip, or one that
// relabels the miner of a block it agrees on, cannot change the window — nor
// can a node that is the only one to answer. The miner is compared as its
// minerKey, so Teranode versions that render the same coinbase tag
// differently ("/TAAL/", "TAAL") still agree; the lowest raw tag is kept for
// display. It returns the highest window heights, highest first.
func mergeBlockReports(reports [][]recentBlock, window int) []recentBlock {
	type vote struct {
		block recentBlock
		count int
	}
	responders := 0
	for _, rep := range reports {
		if len(rep) > 0 {
			responders++
		}
	}
	majority := max(responders/2+1, minBlockVotes)

	byHeight := make(map[uint32]map[string]*vote)
	for _, rep := range reports {
		seen := make(map[uint32]bool, len(rep))
		for _, b := range rep {
			if seen[b.Height] {
				continue // one vote for each node and height
			}
			seen[b.Height] = true
			hv, ok := byHeight[b.Height]
			if !ok {
				hv = make(map[string]*vote)
				byHeight[b.Height] = hv
			}
			// The miner is part of the vote: it decides which miner the block
			// counts for. clampMinerTag strips control characters, so the NUL
			// separator cannot occur in either part.
			key := b.Hash + "\x00" + minerKey(b.Miner)
			if v, ok := hv[key]; ok {
				v.count++
				if b.Miner < v.block.Miner {
					v.block.Miner = b.Miner
				}
			} else {
				hv[key] = &vote{block: b, count: 1}
			}
		}
	}

	out := make([]recentBlock, 0, len(byHeight))
	for _, hv := range byHeight {
		var best *vote
		for _, v := range hv {
			if best == nil || v.count > best.count ||
				(v.count == best.count && (v.block.Hash < best.block.Hash ||
					(v.block.Hash == best.block.Hash && v.block.Miner < best.block.Miner))) {
				best = v
			}
		}
		if best.count >= majority {
			out = append(out, best.block)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Height > out[j].Height })
	if window > 0 && len(out) > window {
		out = out[:window]
	}
	return out
}
