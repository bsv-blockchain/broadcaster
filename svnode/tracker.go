package svnode

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/metrics"
	"github.com/bsv-blockchain/broadcaster/services"
	"github.com/bsv-blockchain/broadcaster/store"
)

// PeerStore is the slice of store.Store svnode uses.
type PeerStore interface {
	UpsertSVPeer(ctx context.Context, p store.SVPeer) error
	ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error)
	DeleteSVPeers(ctx context.Context, addrs []string) error
}

const storeOpTimeout = 5 * time.Second

// Tracker discovers SV nodes (DNS seeds, static peers, addr gossip), probes
// them on a schedule and keeps the shared sv_peers table current. It runs in
// p2p-client mode. Its in-memory map mirrors the table; the table is what
// other pods read. Several replicas only duplicate some probing.
//
// inflight marks addresses with a probe or an initial persist outstanding.
// Only the owner of the mark writes that row to the store, so two writes for
// one row never race and a stale upsert can't land after a newer one.
type Tracker struct {
	services.ReadyHook

	cfg     config.SVNodesConfig
	network string
	params  *chaincfg.Params
	logger  *zap.Logger
	store   PeerStore
	prober  Prober
	lookup  lookupFunc
	now     func() time.Time
	pol     crawlPolicy

	tick           time.Duration
	bootstrapEvery time.Duration

	mu       sync.Mutex
	peers    map[string]store.SVPeer
	inflight map[string]bool
	// stopped is set by Stop under mu; dispatch checks it under the same lock
	// before wg.Add, so no Add can race Stop's wg.Wait.
	stopped bool
	wg      sync.WaitGroup
}

// NewTracker builds the tracker for cfg.Network.
func NewTracker(cfg *config.Config, logger *zap.Logger, st PeerStore) (*Tracker, error) {
	params, err := chaincfg.GetChainParams(cfg.Network)
	if err != nil {
		return nil, fmt.Errorf("sv tracker: %w", err)
	}
	l := logger.Named("sv-tracker")
	return newTracker(cfg.SVNodes, cfg.Network, params, l, st, newWireProber(params, l.Named("probe"), cfg.SVNodes.AllowPrivate)), nil
}

func newTracker(cfg config.SVNodesConfig, network string, params *chaincfg.Params, logger *zap.Logger, st PeerStore, prober Prober) *Tracker {
	return &Tracker{
		cfg: cfg, network: network, params: params, logger: logger, store: st, prober: prober,
		lookup: defaultLookup, now: time.Now, pol: policyFrom(cfg.Crawler),
		tick: 5 * time.Second, bootstrapEvery: time.Hour,
		peers: map[string]store.SVPeer{}, inflight: map[string]bool{},
	}
}

func (t *Tracker) Name() string { return "sv-tracker" }

func (t *Tracker) Start(ctx context.Context) error {
	t.load(ctx)
	if len(seedHosts(t.cfg, t.params)) == 0 && len(t.cfg.StaticPeers) == 0 && t.count() == 0 {
		t.logger.Info("no SV seeds or static peers for this network; sv tracker idle", zap.String("network", t.network))
		t.SignalReady()
		<-ctx.Done()
		return nil
	}
	t.bootstrap(ctx)
	t.SignalReady()

	sem := make(chan struct{}, t.cfg.Crawler.Workers)
	ticker := time.NewTicker(t.tick)
	defer ticker.Stop()
	lastBoot := t.now()
	for {
		select {
		case <-ctx.Done():
			t.wg.Wait()
			return nil
		case <-ticker.C:
			if t.now().Sub(lastBoot) >= t.bootstrapEvery {
				t.bootstrap(ctx)
				t.prune(ctx)
				lastBoot = t.now()
			}
			t.dispatch(ctx, sem)
			t.reportGauges()
		}
	}
}

// Stop waits for in-flight probes. Callers cancel Start's context first;
// probes honor it, so the wait is short.
func (t *Tracker) Stop() error {
	t.mu.Lock()
	t.stopped = true
	t.mu.Unlock()
	t.wg.Wait()
	return nil
}

// load seeds the in-memory map from the table. A read failure is not fatal:
// the crawl rebuilds the table from seeds.
func (t *Tracker) load(ctx context.Context) {
	lctx, cancel := context.WithTimeout(ctx, storeOpTimeout)
	defer cancel()
	rows, err := t.store.ListSVPeers(lctx, t.network)
	if err != nil {
		t.logger.Warn("loading sv peers failed; starting from seeds", zap.Error(err))
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, r := range rows {
		t.peers[r.Addr] = r
	}
}

func (t *Tracker) count() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.peers)
}

// bootstrap adds static peers (always, re-marking them static) and resolved
// DNS seed addresses (within max_tracked).
func (t *Tracker) bootstrap(ctx context.Context) {
	now := t.now()
	for _, addr := range t.cfg.StaticPeers {
		t.mu.Lock()
		p, ok := t.peers[addr]
		if !ok {
			p = newPeer(addr, t.network, store.SVPeerSourceStatic, now)
		}
		changed := !ok || p.Source != store.SVPeerSourceStatic
		p.Source = store.SVPeerSourceStatic
		t.peers[addr] = p
		// A probe or initial persist in flight owns the row's next write. A
		// probe reads the updated Source from the map and persists it; an
		// initial gossip/seed persist may still write the old Source, which
		// the row's first probe (due immediately) corrects.
		own := changed && !t.inflight[addr]
		if own {
			t.inflight[addr] = true
		}
		t.mu.Unlock()
		if own {
			t.persist(ctx, p)
			t.release(addr)
		}
	}
	seeds := resolveHosts(ctx, seedHosts(t.cfg, t.params), t.params.DefaultPort, t.lookup)
	t.addDiscovered(ctx, seeds, store.SVPeerSourceSeed)
}

// addDiscovered inserts unknown, dialable addresses as unverified rows while
// the table is under max_tracked. New rows stay inflight until their initial
// upsert lands, so a probe can't be dispatched (and persist a newer row)
// ahead of it.
func (t *Tracker) addDiscovered(ctx context.Context, addrs []string, source string) {
	now := t.now()
	var added []store.SVPeer
	t.mu.Lock()
	for _, a := range addrs {
		if len(t.peers) >= t.pol.maxTracked {
			break
		}
		if _, known := t.peers[a]; known || !routable(a, t.cfg.AllowPrivate) {
			continue
		}
		p := newPeer(a, t.network, source, now)
		t.peers[a] = p
		t.inflight[a] = true
		added = append(added, p)
	}
	t.mu.Unlock()
	for _, p := range added {
		t.persist(ctx, p)
		t.release(p.Addr)
	}
}

func (t *Tracker) release(addr string) {
	t.mu.Lock()
	delete(t.inflight, addr)
	t.mu.Unlock()
}

// dispatch starts probes for due rows, earliest first, up to the free
// worker slots in sem. Only the Start loop (or a test) calls it, and only
// probe goroutines drain sem, so the sends below never block.
func (t *Tracker) dispatch(ctx context.Context, sem chan struct{}) {
	free := cap(sem) - len(sem)
	if free <= 0 || ctx.Err() != nil {
		return
	}
	now := t.now()
	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return
	}
	due := make([]store.SVPeer, 0)
	for addr, p := range t.peers {
		if !t.inflight[addr] && !p.NextAttemptAt.After(now) {
			due = append(due, p)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i].NextAttemptAt.Before(due[j].NextAttemptAt) })
	if len(due) > free {
		due = due[:free]
	}
	for _, p := range due {
		t.inflight[p.Addr] = true
	}
	t.wg.Add(len(due))
	t.mu.Unlock()

	for _, p := range due {
		sem <- struct{}{}
		go func(addr string) {
			defer t.wg.Done()
			defer func() { <-sem }()
			t.probeOne(ctx, addr)
		}(p.Addr)
	}
}

func (t *Tracker) probeOne(ctx context.Context, addr string) {
	res, err := t.prober.Probe(ctx, addr)
	if ctx.Err() != nil {
		// Shutting down: the probe says nothing about the peer.
		t.release(addr)
		return
	}
	t.mu.Lock()
	// prune skips inflight rows, so the row is still here; the check guards
	// against that invariant changing.
	p, ok := t.peers[addr]
	if ok {
		p = applyProbe(p, res, err, t.now(), t.pol)
		t.peers[addr] = p
	}
	t.mu.Unlock()
	if !ok {
		t.release(addr)
		return
	}
	switch {
	case err != nil:
		metrics.SVCrawlerProbesTotal.WithLabelValues("failed").Inc()
		t.logger.Debug("sv peer probe failed", zap.String("peer", addr), zap.Error(err))
	default:
		metrics.SVCrawlerProbesTotal.WithLabelValues(p.State).Inc()
	}
	t.persist(ctx, p)
	t.release(addr)
	if err == nil {
		t.addDiscovered(ctx, res.Addrs, store.SVPeerSourceGossip)
	}
}

func (t *Tracker) prune(ctx context.Context) {
	t.mu.Lock()
	rows := make([]store.SVPeer, 0, len(t.peers))
	for _, p := range t.peers {
		if !t.inflight[p.Addr] {
			rows = append(rows, p)
		}
	}
	victims := pruneVictims(rows, t.now(), t.pol)
	for _, a := range victims {
		delete(t.peers, a)
	}
	t.mu.Unlock()
	if len(victims) == 0 {
		return
	}
	dctx, cancel := context.WithTimeout(ctx, storeOpTimeout)
	defer cancel()
	if err := t.store.DeleteSVPeers(dctx, victims); err != nil {
		t.logger.Warn("pruning sv peers failed", zap.Int("count", len(victims)), zap.Error(err))
	}
}

func (t *Tracker) persist(ctx context.Context, p store.SVPeer) {
	pctx, cancel := context.WithTimeout(ctx, storeOpTimeout)
	defer cancel()
	if err := t.store.UpsertSVPeer(pctx, p); err != nil {
		t.logger.Warn("persisting sv peer failed", zap.String("peer", p.Addr), zap.Error(err))
	}
}

func (t *Tracker) reportGauges() {
	counts := map[string]int{
		store.SVPeerStateUnverified: 0, store.SVPeerStateReachable: 0,
		store.SVPeerStateUnreachable: 0, store.SVPeerStateIncompatible: 0,
	}
	t.mu.Lock()
	for _, p := range t.peers {
		counts[p.State]++
	}
	t.mu.Unlock()
	for state, n := range counts {
		metrics.SVPeers.WithLabelValues(state).Set(float64(n))
	}
}
