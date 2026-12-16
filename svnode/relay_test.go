package svnode

import (
	"context"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/store"
)

func startTestPool(t *testing.T, node *fakeNode, opts ...func(*config.SVNodesConfig)) *RelayPool {
	t.Helper()
	st := newMemPeerStore()
	_ = st.UpsertSVPeer(context.Background(), store.SVPeer{
		Addr: node.addr(), Network: "regtest", Source: store.SVPeerSourceStatic, State: store.SVPeerStateReachable,
	})
	cfg := config.SVNodesConfig{
		Enabled: true, AllowPrivate: true,
		Relay: config.SVRelayConfig{Peers: 1, QueueSize: 16, CacheTTLSeconds: 60, CacheMaxBytes: 1 << 20},
	}
	for _, o := range opts {
		o(&cfg)
	}
	r := newRelayPool(cfg, "regtest", testParams, zap.NewNop(), st)
	r.maintainEvery = 50 * time.Millisecond
	r.allowSelfConnect = true // pool and fake node share a process
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = r.Start(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	eventually(t, "relay connection", func() bool { return r.connected() == 1 })
	return r
}

func TestRelayPool_AnnouncesAndServes(t *testing.T) {
	node := startFakeNode(t)
	r := startTestPool(t, node)
	tx := sampleTx(t)
	ef, _ := tx.EF()

	r.Relay([][]byte{ef})

	eventually(t, "tx served to SV node", func() bool {
		_, received, _ := node.snapshot()
		return len(received) == 1 && received[0].String() == tx.TxID().String()
	})
}

func TestRelayPool_HonoursFeeFilter(t *testing.T) {
	node := startFakeNode(t, func(f *fakeNode) { f.feeRate = 1_000_000 }) // far above the sample tx's fee
	r := startTestPool(t, node)
	eventually(t, "feefilter received", func() bool {
		for _, c := range r.snapshotConns() {
			if c.feeFilter.Load() > 0 {
				return true
			}
		}
		return false
	})
	ef, _ := sampleTx(t).EF()
	r.Relay([][]byte{ef})
	time.Sleep(300 * time.Millisecond)
	if invs, _, _ := node.snapshot(); len(invs) != 0 {
		t.Fatalf("announced %d txs below the peer's feefilter", len(invs))
	}
}

// TestRelayPool_SkipsTxTooLargeForCache: a tx the cache refuses could never
// be served on getdata, so it must not be announced.
func TestRelayPool_SkipsTxTooLargeForCache(t *testing.T) {
	node := startFakeNode(t)
	r := startTestPool(t, node, func(c *config.SVNodesConfig) { c.Relay.CacheMaxBytes = 1 })
	ef, _ := sampleTx(t).EF()
	r.Relay([][]byte{ef})
	time.Sleep(300 * time.Millisecond)
	if invs, _, _ := node.snapshot(); len(invs) != 0 {
		t.Fatalf("announced %d txs the cache could not hold", len(invs))
	}
}

func TestRelayPool_NotFoundForUnknown(t *testing.T) {
	node := startFakeNode(t)
	startTestPool(t, node)
	node.requestUnknown(hashN(9))
	eventually(t, "notfound", func() bool { _, _, nf := node.snapshot(); return nf == 1 })
}

// TestRelayPool_HangupFailsFast: a peer that drops the connection before
// verack is cooled down at once, not after the full handshake timeout.
func TestRelayPool_HangupFailsFast(t *testing.T) {
	node := startFakeNode(t, func(f *fakeNode) { f.hangup = true })
	st := newMemPeerStore()
	_ = st.UpsertSVPeer(context.Background(), store.SVPeer{
		Addr: node.addr(), Network: "regtest", Source: store.SVPeerSourceStatic, State: store.SVPeerStateReachable,
	})
	cfg := config.SVNodesConfig{Relay: config.SVRelayConfig{Peers: 1, QueueSize: 1, CacheTTLSeconds: 60, CacheMaxBytes: 1024}}
	r := newRelayPool(cfg, "regtest", testParams, zap.NewNop(), st)
	r.allowSelfConnect = true
	r.maintainEvery = time.Hour // one maintain pass only
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = r.Start(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })

	start := time.Now()
	eventually(t, "cooldown after hangup", func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		_, cooled := r.cooldown[node.addr()]
		return cooled && len(r.pending) == 0
	})
	if el := time.Since(start); el >= relayHandshakeTimeout {
		t.Fatalf("hangup took %v to notice", el)
	}
	if r.connected() != 0 {
		t.Fatal("hung-up peer registered as connected")
	}
}

func TestRelayPool_RelayNeverBlocks(t *testing.T) {
	cfg := config.SVNodesConfig{Relay: config.SVRelayConfig{Peers: 0, QueueSize: 1, CacheTTLSeconds: 60, CacheMaxBytes: 1024}}
	r := newRelayPool(cfg, "regtest", testParams, zap.NewNop(), newMemPeerStore())
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			r.Relay([][]byte{{0x01}}) // nobody drains the queue: must drop, not block
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Relay blocked on a full queue")
	}
}

// TestRelayPool_StopWithoutStart must not hang or panic.
func TestRelayPool_StopWithoutStart(t *testing.T) {
	r := newRelayPool(config.SVNodesConfig{}, "regtest", testParams, zap.NewNop(), newMemPeerStore())
	if err := r.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
}
