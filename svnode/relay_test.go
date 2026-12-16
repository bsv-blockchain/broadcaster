package svnode

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	sdktx "github.com/bsv-blockchain/go-sdk/transaction"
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

// payingTx is a one-in, one-out EF tx spending inSats to outSats, with an
// output script padded by pad bytes.
func payingTx(t *testing.T, inSats, outSats uint64, pad int) *sdktx.Transaction {
	t.Helper()
	tx := sdktx.NewTransaction()
	src, _ := chainhash.NewHashFromHex("bb" + "00000000000000000000000000000000000000000000000000000000000000"[:62])
	lock := script.Script(append([]byte{0x6a}, make([]byte, pad)...)) // OP_RETURN + padding
	opTrue := script.Script([]byte{0x51})
	in := &sdktx.TransactionInput{SourceTXID: src, SourceTxOutIndex: 0, SequenceNumber: sdktx.DefaultSequenceNumber, UnlockingScript: &script.Script{}}
	in.SetSourceTxOutput(&sdktx.TransactionOutput{Satoshis: inSats, LockingScript: &opTrue})
	tx.AddInput(in)
	tx.AddOutput(&sdktx.TransactionOutput{Satoshis: outSats, LockingScript: &lock})
	return tx
}

func efBytes(t *testing.T, tx *sdktx.Transaction) []byte {
	t.Helper()
	ef, err := tx.EF()
	if err != nil {
		t.Fatal(err)
	}
	return ef
}

func announcedOnly(t *testing.T, node *fakeNode, want *sdktx.Transaction) {
	t.Helper()
	eventually(t, "positive control announced", func() bool { invs, _, _ := node.snapshot(); return len(invs) > 0 })
	time.Sleep(100 * time.Millisecond) // anything else in the batch would have arrived by now
	invs, _, _ := node.snapshot()
	if len(invs) != 1 || invs[0].String() != want.TxID().String() {
		t.Fatalf("announced %v, want only %s", invs, want.TxID())
	}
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
	rich := payingTx(t, 100_000_000, 1000, 0) // ~1 BTC fee on ~85 bytes: clears the filter
	r.Relay([][]byte{efBytes(t, sampleTx(t)), efBytes(t, rich)})
	announcedOnly(t, node, rich)
}

// TestRelayPool_SkipsTxTooLargeForCache: a tx the cache refuses could never
// be served on getdata, so it must not be announced. Relay's queue shares
// the cache's byte budget, so the batch goes straight to announce.
func TestRelayPool_SkipsTxTooLargeForCache(t *testing.T) {
	node := startFakeNode(t)
	r := startTestPool(t, node, func(c *config.SVNodesConfig) { c.Relay.CacheMaxBytes = 500 })
	big := payingTx(t, 10_000, 1000, 1000)
	small := sampleTx(t)
	r.announce([][]byte{efBytes(t, big), efBytes(t, small)})
	announcedOnly(t, node, small)
}

// TestRelayPool_QueueBoundedByBytes: queued batches share CacheMaxBytes.
func TestRelayPool_QueueBoundedByBytes(t *testing.T) {
	cfg := config.SVNodesConfig{Relay: config.SVRelayConfig{Peers: 0, QueueSize: 100, CacheTTLSeconds: 60, CacheMaxBytes: 250}}
	r := newRelayPool(cfg, "regtest", testParams, zap.NewNop(), newMemPeerStore())
	r.Relay([][]byte{make([]byte, 100)})
	r.Relay([][]byte{make([]byte, 100)})
	r.Relay([][]byte{make([]byte, 100)}) // would reach 300 > 250: dropped
	if got := len(r.queue); got != 2 {
		t.Fatalf("queued %d batches, want 2", got)
	}
	if got := r.queuedBytes.Load(); got != 200 {
		t.Fatalf("queuedBytes = %d, want 200", got)
	}
	// Draining a batch frees its bytes.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = r.Start(ctx); close(done) }()
	eventually(t, "queue drained", func() bool { return r.queuedBytes.Load() == 0 })
	cancel()
	<-done
}

func TestRelayPool_RelayAfterStopDrops(t *testing.T) {
	cfg := config.SVNodesConfig{Relay: config.SVRelayConfig{Peers: 0, QueueSize: 10, CacheTTLSeconds: 60, CacheMaxBytes: 1024}}
	r := newRelayPool(cfg, "regtest", testParams, zap.NewNop(), newMemPeerStore())
	_ = r.Stop()
	r.Relay([][]byte{{0x01}})
	if len(r.queue) != 0 || r.queuedBytes.Load() != 0 {
		t.Fatal("Relay queued a batch after Stop")
	}
}

// TestRelayPool_RotatesOutRejectingPeer: a peer that rejects what we relay
// is dropped by rotate and kept out for rotationCooldown.
func TestRelayPool_RotatesOutRejectingPeer(t *testing.T) {
	node := startFakeNode(t, func(f *fakeNode) { f.reject = true })
	r := startTestPool(t, node)
	r.Relay([][]byte{efBytes(t, sampleTx(t))})
	eventually(t, "reject received", func() bool {
		for _, c := range r.snapshotConns() {
			if c.rejects.Load() > 0 {
				return true
			}
		}
		return false
	})
	r.rotate()
	eventually(t, "rejecting peer dropped", func() bool { return r.connected() == 0 })
	r.mu.Lock()
	until := r.cooldown[node.addr()]
	r.mu.Unlock()
	if time.Until(until) < rotationCooldown-time.Minute {
		t.Fatalf("cooldown until %v, want ~%v from now", until, rotationCooldown)
	}
	time.Sleep(200 * time.Millisecond) // several maintain ticks
	if r.connected() != 0 {
		t.Fatal("reconnected to a rotated-out peer during its cooldown")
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

// TestRelayPool_StopCancelsDial: Stop without a ctx cancel must not wait out
// relayDialTimeout on an in-flight dial.
func TestRelayPool_StopCancelsDial(t *testing.T) {
	st := newMemPeerStore()
	_ = st.UpsertSVPeer(context.Background(), store.SVPeer{
		Addr: "8.8.8.8:8333", Network: "regtest", Source: store.SVPeerSourceStatic, State: store.SVPeerStateReachable,
	})
	cfg := config.SVNodesConfig{Relay: config.SVRelayConfig{Peers: 1, QueueSize: 1, CacheTTLSeconds: 60, CacheMaxBytes: 1024}}
	r := newRelayPool(cfg, "regtest", testParams, zap.NewNop(), st)
	dialing := make(chan struct{})
	r.dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
		close(dialing)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	done := make(chan struct{})
	go func() { _ = r.Start(context.Background()); close(done) }()
	<-dialing
	stopped := make(chan struct{})
	go func() { _ = r.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("Stop waited on an in-flight dial")
	}
	<-done
}

// blockingListStore's ListSVPeers hangs until its ctx ends, like a store that
// is down.
type blockingListStore struct{ *memPeerStore }

func (blockingListStore) ListSVPeers(ctx context.Context, _ string) ([]store.SVPeer, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestRelayPool_ReadyDoesNotWaitOnStore: readiness never depends on SV state,
// so a hung sv_peers read must not delay the ready signal.
func TestRelayPool_ReadyDoesNotWaitOnStore(t *testing.T) {
	cfg := config.SVNodesConfig{Relay: config.SVRelayConfig{Peers: 1, QueueSize: 1, CacheTTLSeconds: 60, CacheMaxBytes: 1024}}
	r := newRelayPool(cfg, "regtest", testParams, zap.NewNop(), blockingListStore{newMemPeerStore()})
	ready := make(chan struct{})
	r.NotifyReady(func() { close(ready) })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = r.Start(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("ready waited on the sv_peers read")
	}
}
