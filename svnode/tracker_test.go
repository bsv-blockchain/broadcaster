package svnode

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-wire"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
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
