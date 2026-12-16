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

const (
	storeOpTimeout = 5 * time.Second
	// maxNewPerProbe caps how many unknown addresses one probe's gossip may
	// add, so a single peer can't fill the table with addresses it made up.
	maxNewPerProbe = 100
	// persistWarnEvery rate-limits persist-failure warnings: a store outage
	// fails every write, and one line per row per probe would flood the log.
	persistWarnEvery = time.Minute
)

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
	// bootstrapRetry replaces bootstrapEvery after a bootstrap that found no
	// seed addresses while nothing live is tracked (e.g. DNS was down at
	// start), so the tracker doesn't sit empty for an hour.
	bootstrapRetry time.Duration

	// kick wakes Start's loop when a probe finishes, so its worker slot is
	// refilled at once rather than on the next tick.
	kick chan struct{}

	// lastBoot and bootEmpty are only touched by the Start goroutine.
	lastBoot  time.Time
	bootEmpty bool

	warnMu         sync.Mutex
	lastWarn       time.Time
	suppressedFail int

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
		tick: 5 * time.Second, bootstrapEvery: time.Hour, bootstrapRetry: time.Minute,
		kick:  make(chan struct{}, 1),
		peers: map[string]store.SVPeer{}, inflight: map[string]bool{},
	}
}

func (t *Tracker) Name() string { return "sv-tracker" }

// Start signals ready as soon as the table is loaded: relay and the rest of
// the pod must not wait on DNS seeds or probes, which are best-effort.
func (t *Tracker) Start(ctx context.Context) error {
	t.load(ctx)
	t.SignalReady()
	t.reportGauges()
	if len(seedHosts(t.cfg, t.params)) == 0 && len(t.cfg.StaticPeers) == 0 && t.count() == 0 {
		t.logger.Info("no SV seeds or static peers for this network; sv tracker idle", zap.String("network", t.network))
		<-ctx.Done()
		return nil
	}
	// Prune what was loaded before adding to it, so a table bloated by an
	// earlier run (or a lowered max_tracked) shrinks at once.
	t.prune(ctx)
	t.runBootstrap(ctx)

	sem := make(chan struct{}, t.cfg.Crawler.Workers)
	ticker := time.NewTicker(t.tick)
	defer ticker.Stop()
	t.dispatch(ctx, sem)
	for {
		select {
		case <-ctx.Done():
			t.wg.Wait()
			return nil
		case <-t.kick:
			t.dispatch(ctx, sem)
		case <-ticker.C:
			if ctx.Err() != nil {
				// select picks among ready cases at random; don't start a
				// bootstrap or probes that would only fail on shutdown.
				continue
			}
			if t.bootstrapDue() {
				t.runBootstrap(ctx)
				t.prune(ctx)
			}
			t.dispatch(ctx, sem)
			t.reportGauges()
		}
	}
}

// runBootstrap bootstraps and records whether it came up empty, which
// shortens the wait before the next attempt.
func (t *Tracker) runBootstrap(ctx context.Context) {
	added := t.bootstrap(ctx)
	t.lastBoot = t.now()
	t.bootEmpty = added == 0 && !t.hasLive()
}

func (t *Tracker) bootstrapDue() bool {
	every := t.bootstrapEvery
	if t.bootEmpty {
		every = t.bootstrapRetry
	}
	return t.now().Sub(t.lastBoot) >= every
}

// hasLive reports whether any row is reachable or still to be probed.
func (t *Tracker) hasLive() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range t.peers {
		if p.State == store.SVPeerStateReachable || p.State == store.SVPeerStateUnverified {
			return true
		}
	}
	return false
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

// bootstrap adds static peers (always, re-marking them static), demotes
// rows that were static but are no longer configured, and adds resolved DNS
// seed addresses (within max_tracked). It returns how many seed addresses
// it added.
func (t *Tracker) bootstrap(ctx context.Context) int {
	now := t.now()
	static := make(map[string]bool, len(t.cfg.StaticPeers))
	var writes []store.SVPeer
	t.mu.Lock()
	for _, addr := range t.cfg.StaticPeers {
		static[addr] = true
		p, ok := t.peers[addr]
		if !ok {
			p = newPeer(addr, t.network, store.SVPeerSourceStatic, now)
		}
		changed := !ok || p.Source != store.SVPeerSourceStatic
		p.Source = store.SVPeerSourceStatic
		t.peers[addr] = p
		if changed {
			writes = append(writes, p)
		}
	}
	// A static peer removed from config becomes an ordinary gossip row, so
	// it ages out through prune like any other.
	for addr, p := range t.peers {
		if p.Source == store.SVPeerSourceStatic && !static[addr] {
			p.Source = store.SVPeerSourceGossip
			t.peers[addr] = p
			writes = append(writes, p)
		}
	}
	// A probe or initial persist in flight owns the row's next write. A
	// probe reads the updated Source from the map and persists it; an
	// initial gossip/seed persist may still write the old Source, which the
	// row's first probe (due immediately) corrects.
	owned := writes[:0]
	for _, p := range writes {
		if !t.inflight[p.Addr] {
			t.inflight[p.Addr] = true
			owned = append(owned, p)
		}
	}
	t.mu.Unlock()
	t.persistOwned(ctx, owned)

	// Static peers are stored and dialed as written (host:port); only DNS
	// seeds are resolved here.
	seeds := resolveHosts(ctx, seedHosts(t.cfg, t.params), t.params.DefaultPort, t.lookup)
	return t.addDiscovered(ctx, seeds, store.SVPeerSourceSeed, 0)
}

// persistOwned persists rows whose inflight marks the caller took, releasing
// each mark. Once ctx ends it stops writing but still releases every mark.
func (t *Tracker) persistOwned(ctx context.Context, rows []store.SVPeer) {
	for _, p := range rows {
		if ctx.Err() == nil {
			t.persist(ctx, p)
		}
		t.release(p.Addr)
	}
}

// addDiscovered inserts unknown, dialable addresses as unverified rows while
// the table is under max_tracked, at most limit of them (0: no limit). New
// rows stay inflight until their initial upsert lands, so a probe can't be
// dispatched (and persist a newer row) ahead of it. It returns how many rows
// it added.
func (t *Tracker) addDiscovered(ctx context.Context, addrs []string, source string, limit int) int {
	now := t.now()
	var added []store.SVPeer
	t.mu.Lock()
	for _, a := range addrs {
		if len(t.peers) >= t.pol.maxTracked || (limit > 0 && len(added) >= limit) {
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
	t.persistOwned(ctx, added)
	return len(added)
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
			t.probeOne(ctx, addr)
			<-sem
			// Wake Start to refill the slot; a pending kick already will.
			select {
			case t.kick <- struct{}{}:
			default:
			}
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
		t.addDiscovered(ctx, res.Addrs, store.SVPeerSourceGossip, maxNewPerProbe)
	}
}

// prune deletes pruneVictims from the map, then the table. A race remains
// and is accepted: between the two, a probe's gossip can re-add a victim
// and persist it, and the delete may then remove that new row from the
// table while the map keeps it. The row's next probe upserts it again.
func (t *Tracker) prune(ctx context.Context) {
	t.mu.Lock()
	rows := make([]store.SVPeer, 0, len(t.peers))
	for _, p := range t.peers {
		if !t.inflight[p.Addr] {
			rows = append(rows, p)
		}
	}
	victims := pruneVictims(rows, len(t.peers), t.now(), t.pol)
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
	err := t.store.UpsertSVPeer(pctx, p)
	if err == nil || ctx.Err() != nil {
		// A failure on shutdown says nothing about the store.
		return
	}
	now := t.now()
	t.warnMu.Lock()
	if !t.lastWarn.IsZero() && now.Sub(t.lastWarn) < persistWarnEvery {
		t.suppressedFail++
		t.warnMu.Unlock()
		t.logger.Debug("persisting sv peer failed", zap.String("peer", p.Addr), zap.Error(err))
		return
	}
	count := t.suppressedFail + 1
	t.suppressedFail = 0
	t.lastWarn = now
	t.warnMu.Unlock()
	t.logger.Warn("persisting sv peers failed",
		zap.Int("count", count), zap.String("last_peer", p.Addr), zap.Error(err))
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
