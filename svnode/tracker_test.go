package svnode

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-wire"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/metrics"
	"github.com/bsv-blockchain/broadcaster/store"
)

// memPeerStore is an in-memory PeerStore.
type memPeerStore struct {
	mu   sync.Mutex
	rows map[string]store.SVPeer
}

func newMemPeerStore() *memPeerStore { return &memPeerStore{rows: map[string]store.SVPeer{}} }

func (m *memPeerStore) UpsertSVPeer(_ context.Context, p store.SVPeer) error {
	if err := p.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rows[p.Addr] = p
	return nil
}

func (m *memPeerStore) ListSVPeers(_ context.Context, network string) ([]store.SVPeer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []store.SVPeer
	for _, r := range m.rows {
		if r.Network == network {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memPeerStore) DeleteSVPeers(_ context.Context, addrs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, a := range addrs {
		delete(m.rows, a)
	}
	return nil
}

func (m *memPeerStore) get(addr string) (store.SVPeer, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.rows[addr]
	return r, ok
}

type fakeProber struct {
	results map[string]ProbeResult
	errs    map[string]error
}

func (f fakeProber) Probe(_ context.Context, addr string) (ProbeResult, error) {
	if err, ok := f.errs[addr]; ok {
		return ProbeResult{}, err
	}
	return f.results[addr], nil
}

func testSVConfig() config.SVNodesConfig {
	return config.SVNodesConfig{
		Enabled:      true,
		AllowPrivate: true,
		StaticPeers:  []string{"127.0.0.1:18444"},
		Crawler:      config.SVCrawlerConfig{Workers: 4, ReprobeIntervalSeconds: 1800, MaxBackoffSeconds: 86400, PruneAfterHours: 168, MaxTracked: 10},
	}
}

func TestTracker_BootstrapProbeAndGossip(t *testing.T) {
	st := newMemPeerStore()
	full := ProbeResult{UserAgent: "/Bitcoin SV:1.1.0/", Services: uint64(wire.SFNodeNetwork), Latency: time.Millisecond}
	withGossip := full
	withGossip.Addrs = []string{"127.0.0.2:18444"}
	prober := fakeProber{
		results: map[string]ProbeResult{"127.0.0.1:18444": withGossip, "127.0.0.2:18444": full},
		errs:    map[string]error{},
	}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.NewNop(), st, prober)
	ctx := context.Background()

	tr.load(ctx)
	tr.bootstrap(ctx)
	if r, ok := st.get("127.0.0.1:18444"); !ok || r.Source != store.SVPeerSourceStatic || r.State != store.SVPeerStateUnverified {
		t.Fatalf("static peer after bootstrap = %+v, %v", r, ok)
	}

	sem := make(chan struct{}, 4)
	tr.dispatch(ctx, sem)
	tr.wg.Wait()
	if r, _ := st.get("127.0.0.1:18444"); r.State != store.SVPeerStateReachable {
		t.Fatalf("static peer after probe = %+v", r)
	}
	g, ok := st.get("127.0.0.2:18444")
	if !ok || g.Source != store.SVPeerSourceGossip || g.State != store.SVPeerStateUnverified {
		t.Fatalf("gossiped peer = %+v, %v", g, ok)
	}

	tr.dispatch(ctx, sem)
	tr.wg.Wait()
	if g, _ := st.get("127.0.0.2:18444"); g.State != store.SVPeerStateReachable {
		t.Fatalf("gossiped peer after its own probe = %+v", g)
	}
}

func TestTracker_FailureIsPersisted(t *testing.T) {
	st := newMemPeerStore()
	prober := fakeProber{errs: map[string]error{"127.0.0.1:18444": errors.New("refused")}}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.NewNop(), st, prober)
	ctx := context.Background()
	tr.load(ctx)
	tr.bootstrap(ctx)
	tr.dispatch(ctx, make(chan struct{}, 4))
	tr.wg.Wait()
	r, _ := st.get("127.0.0.1:18444")
	if r.State != store.SVPeerStateUnreachable || r.ConsecutiveFailures != 1 {
		t.Fatalf("after failure = %+v", r)
	}
}

func TestTracker_RespectsMaxTracked(t *testing.T) {
	st := newMemPeerStore()
	cfg := testSVConfig()
	cfg.Crawler.MaxTracked = 2
	res := ProbeResult{
		UserAgent: "/Bitcoin SV:1.1.0/", Services: uint64(wire.SFNodeNetwork),
		Addrs: []string{"127.0.0.2:1", "127.0.0.3:1", "127.0.0.4:1"},
	}
	tr := newTracker(cfg, "regtest", testParams, zap.NewNop(), st, fakeProber{results: map[string]ProbeResult{"127.0.0.1:18444": res}})
	ctx := context.Background()
	tr.load(ctx)
	tr.bootstrap(ctx)
	tr.dispatch(ctx, make(chan struct{}, 4))
	tr.wg.Wait()
	rows, _ := st.ListSVPeers(ctx, "regtest")
	if len(rows) != 2 {
		t.Fatalf("tracked %d rows, want cap 2", len(rows))
	}
}

// blockingProber holds every probe until its context ends.
type blockingProber struct{ started chan struct{} }

func (b blockingProber) Probe(ctx context.Context, _ string) (ProbeResult, error) {
	select {
	case b.started <- struct{}{}:
	default:
	}
	<-ctx.Done()
	return ProbeResult{}, ctx.Err()
}

// Shutdown mirrors main.go: cancel the context, then Stop from another
// goroutine while Start's loop may still be ticking. Stop must wait out the
// in-flight probe, Start must return, and an interrupted probe must not be
// recorded as a failure.
func TestTracker_ShutdownWaitsForProbes(t *testing.T) {
	st := newMemPeerStore()
	cfg := testSVConfig()
	cfg.StaticPeers = []string{"127.0.0.1:18444", "127.0.0.2:18444"}
	cfg.Crawler.Workers = 1
	prober := blockingProber{started: make(chan struct{}, 1)}
	tr := newTracker(cfg, "regtest", testParams, zap.NewNop(), st, prober)
	tr.tick = time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	startDone := make(chan error, 1)
	go func() { startDone <- tr.Start(ctx) }()

	select {
	case <-prober.started:
	case <-time.After(5 * time.Second):
		t.Fatal("no probe started")
	}
	cancel()
	stopDone := make(chan error, 1)
	go func() { stopDone <- tr.Stop() }()
	for name, ch := range map[string]chan error{"Start": startDone, "Stop": stopDone} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s did not return after cancel", name)
		}
	}
	for _, addr := range cfg.StaticPeers {
		if r, _ := st.get(addr); r.State != store.SVPeerStateUnverified || r.ConsecutiveFailures != 0 {
			t.Fatalf("interrupted probe recorded for %s: %+v", addr, r)
		}
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if len(tr.inflight) != 0 {
		t.Fatalf("inflight not cleared on shutdown: %v", tr.inflight)
	}
}

// failingStore rejects every upsert; onUpsert runs first.
type failingStore struct {
	*memPeerStore

	upserts  atomic.Int32
	onUpsert func()
}

func (f *failingStore) UpsertSVPeer(context.Context, store.SVPeer) error {
	f.upserts.Add(1)
	if f.onUpsert != nil {
		f.onUpsert()
	}
	return errors.New("store down")
}

// Readiness must not wait on SV work: a DNS seed lookup that hangs must not
// hold back SignalReady.
func TestTracker_ReadyBeforeBootstrap(t *testing.T) {
	cfg := testSVConfig()
	cfg.StaticPeers = nil
	cfg.DNSSeeds = []string{"seed.example"}
	tr := newTracker(cfg, "regtest", testParams, zap.NewNop(), newMemPeerStore(), fakeProber{})
	tr.lookup = func(ctx context.Context, _ string) ([]net.IP, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ready := make(chan struct{})
	tr.NotifyReady(func() { close(ready) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = tr.Start(ctx); close(done) }()
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("SignalReady waited on DNS seed resolution")
	}
	cancel()
	<-done
}

// Persist failures warn at most once per interval, carrying the number of
// failures folded in, and say nothing when the context is done.
func TestTracker_PersistFailuresRateLimited(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	st := &failingStore{memPeerStore: newMemPeerStore()}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.New(core), st, fakeProber{})
	clk := time.Now()
	tr.now = func() time.Time { return clk }
	ctx := context.Background()
	p := newPeer("127.0.0.1:18444", "regtest", store.SVPeerSourceStatic, clk)

	for range 5 {
		tr.persist(ctx, p)
	}
	if n := logs.FilterLevelExact(zapcore.WarnLevel).Len(); n != 1 {
		t.Fatalf("%d warns for 5 failures inside one interval, want 1", n)
	}
	clk = clk.Add(time.Minute + time.Second)
	tr.persist(ctx, p)
	warns := logs.FilterLevelExact(zapcore.WarnLevel).All()
	if len(warns) != 2 {
		t.Fatalf("%d warns after the interval, want 2", len(warns))
	}
	if got := warns[1].ContextMap()["count"]; got != int64(5) {
		t.Fatalf("second warn count = %v, want 5 (4 suppressed + this one)", got)
	}

	cctx, cancel := context.WithCancel(ctx)
	cancel()
	before := logs.Len()
	clk = clk.Add(time.Hour)
	tr.persist(cctx, p)
	if logs.Len() != before {
		t.Fatalf("persist logged after shutdown: %v", logs.All()[before:])
	}
}

// addDiscovered stops persisting once the context ends and releases every
// inflight mark it took, persisted or not.
func TestTracker_AddDiscoveredStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	st := &failingStore{memPeerStore: newMemPeerStore(), onUpsert: cancel}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.NewNop(), st, fakeProber{})
	tr.addDiscovered(ctx, []string{"127.0.0.2:1", "127.0.0.3:1", "127.0.0.4:1"}, store.SVPeerSourceGossip, 0)
	if n := st.upserts.Load(); n != 1 {
		t.Fatalf("%d upserts after cancel, want 1", n)
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	if len(tr.inflight) != 0 {
		t.Fatalf("inflight marks leaked: %v", tr.inflight)
	}
}

// A finished probe refills its worker slot at once: gossip learned from the
// static peer is probed without waiting for the next tick.
func TestTracker_KickRefillsSlots(t *testing.T) {
	st := newMemPeerStore()
	full := ProbeResult{UserAgent: "/Bitcoin SV:1.1.0/", Services: uint64(wire.SFNodeNetwork)}
	withGossip := full
	withGossip.Addrs = []string{"127.0.0.2:18444"}
	prober := fakeProber{results: map[string]ProbeResult{"127.0.0.1:18444": withGossip, "127.0.0.2:18444": full}}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.NewNop(), st, prober)
	tr.tick = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = tr.Start(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	eventually(t, "gossiped peer probed", func() bool {
		r, ok := st.get("127.0.0.2:18444")
		return ok && r.State == store.SVPeerStateReachable
	})
}

// One probe may add at most maxNewPerProbe gossiped addresses.
func TestTracker_GossipCappedPerProbe(t *testing.T) {
	st := newMemPeerStore()
	cfg := testSVConfig()
	cfg.Crawler.MaxTracked = 1000
	res := ProbeResult{UserAgent: "/Bitcoin SV:1.1.0/", Services: uint64(wire.SFNodeNetwork)}
	for i := range 150 {
		res.Addrs = append(res.Addrs, fmt.Sprintf("127.0.1.%d:%d", i%250, 1000+i))
	}
	tr := newTracker(cfg, "regtest", testParams, zap.NewNop(), st, fakeProber{results: map[string]ProbeResult{"127.0.0.1:18444": res}})
	ctx := context.Background()
	tr.load(ctx)
	tr.bootstrap(ctx)
	tr.dispatch(ctx, make(chan struct{}, 4))
	tr.wg.Wait()
	rows, _ := st.ListSVPeers(ctx, "regtest")
	if len(rows) != 1+maxNewPerProbe {
		t.Fatalf("tracked %d rows, want static + %d", len(rows), maxNewPerProbe)
	}
}

// Start prunes what it loads, before any crawling, so a table bloated by an
// earlier run (or a lowered max_tracked) shrinks at once.
func TestTracker_PrunesOnStart(t *testing.T) {
	st := newMemPeerStore()
	old := time.Now().Add(-30 * 24 * time.Hour)
	stale := store.SVPeer{
		Addr: "127.0.0.9:18444", Network: "regtest", Source: store.SVPeerSourceGossip, State: store.SVPeerStateUnreachable,
		FirstSeen: old, LastSuccess: old, NextAttemptAt: time.Now().Add(time.Hour),
	}
	if err := st.UpsertSVPeer(context.Background(), stale); err != nil {
		t.Fatal(err)
	}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.NewNop(), st, fakeProber{})
	tr.tick = time.Hour
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = tr.Start(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	eventually(t, "stale row pruned", func() bool { _, ok := st.get(stale.Addr); return !ok })
}

// A static peer dropped from config is demoted to gossip so it can age out.
func TestTracker_DemotesRemovedStaticPeers(t *testing.T) {
	st := newMemPeerStore()
	now := time.Now()
	gone := newPeer("127.0.0.7:18444", "regtest", store.SVPeerSourceStatic, now)
	if err := st.UpsertSVPeer(context.Background(), gone); err != nil {
		t.Fatal(err)
	}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.NewNop(), st, fakeProber{})
	ctx := context.Background()
	tr.load(ctx)
	tr.bootstrap(ctx)
	if r, _ := st.get(gone.Addr); r.Source != store.SVPeerSourceGossip {
		t.Fatalf("removed static peer = %+v, want source gossip", r)
	}
	if r, _ := st.get("127.0.0.1:18444"); r.Source != store.SVPeerSourceStatic {
		t.Fatalf("configured static peer = %+v, want source static", r)
	}
}

// When a bootstrap finds no seed addresses and nothing live is tracked, the
// next bootstrap comes after bootstrapRetry, not the hourly interval.
func TestTracker_RetriesEmptyBootstrap(t *testing.T) {
	cfg := testSVConfig()
	cfg.StaticPeers = nil
	cfg.DNSSeeds = []string{"seed.example"}
	st := newMemPeerStore()
	tr := newTracker(cfg, "regtest", testParams, zap.NewNop(), st, fakeProber{})
	clk := time.Now()
	tr.now = func() time.Time { return clk }
	var lookups int
	tr.lookup = func(context.Context, string) ([]net.IP, error) {
		lookups++
		if lookups == 1 {
			return nil, errors.New("SERVFAIL")
		}
		return []net.IP{net.ParseIP("127.0.0.5")}, nil
	}
	ctx := context.Background()

	tr.runBootstrap(ctx)
	if tr.bootstrapDue() {
		t.Fatal("bootstrap due immediately after running")
	}
	clk = clk.Add(tr.bootstrapRetry - time.Second)
	if tr.bootstrapDue() {
		t.Fatal("empty bootstrap retried before bootstrapRetry")
	}
	clk = clk.Add(2 * time.Second)
	if !tr.bootstrapDue() {
		t.Fatal("empty bootstrap not retried after bootstrapRetry")
	}
	tr.runBootstrap(ctx)
	if _, ok := st.get("127.0.0.5:18444"); !ok {
		t.Fatal("seed address not added on retry")
	}
	clk = clk.Add(2 * tr.bootstrapRetry)
	if tr.bootstrapDue() {
		t.Fatal("successful bootstrap should wait the full interval")
	}
}

// Every state series exists (at 0) once Start has loaded, even when idle.
func TestTracker_GaugesReportedWhenIdle(t *testing.T) {
	metrics.SVPeers.Reset()
	cfg := testSVConfig()
	cfg.StaticPeers = nil
	tr := newTracker(cfg, "regtest", testParams, zap.NewNop(), newMemPeerStore(), fakeProber{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = tr.Start(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	eventually(t, "sv_peers series", func() bool { return testutil.CollectAndCount(metrics.SVPeers) == 4 })
}
