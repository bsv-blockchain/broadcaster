package svnode

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/services/legacy/peer"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/logfields"
	"github.com/bsv-blockchain/broadcaster/metrics"
	"github.com/bsv-blockchain/broadcaster/services"
	"github.com/bsv-blockchain/broadcaster/store"
)

const (
	relayDialTimeout      = 10 * time.Second
	relayHandshakeTimeout = 15 * time.Second
	relayCooldown         = 5 * time.Minute
	rotationCooldown      = 30 * time.Minute
	perPeerQueue          = 64
)

// RelayPool keeps a few outbound SV node connections and announces the txs
// the propagator reports as Teranode-accepted. It runs in propagation mode
// and is best-effort end to end: Relay never blocks, and nothing here feeds
// back into a transaction's status.
type RelayPool struct {
	services.ReadyHook

	cfg      config.SVNodesConfig
	network  string
	params   *chaincfg.Params
	logger   *zap.Logger
	ulog     ulogger.Logger
	settings *settings.Settings
	store    PeerStore
	dial     dialFunc
	cache    *txCache
	queue    chan [][]byte
	// queuedBytes is the raw size of the batches in queue. The queue and the
	// cache hold the same txs and both live in the memory-constrained
	// propagation pod, so the queue shares the cache's byte budget
	// (CacheMaxBytes) rather than growing a config key of its own.
	queuedBytes atomic.Int64
	// nconns mirrors len(conns), updated under mu wherever conns changes, so
	// Relay and announce can skip a batch with nobody to announce it to
	// without taking mu.
	nconns atomic.Int64
	// rnd is only used under mu.
	rnd *rand.Rand

	maintainEvery time.Duration
	reloadEvery   time.Duration
	rotateEvery   time.Duration
	// quiet is set on networks with no SV seeds and no static peers
	// (teratestnet, tstn): there is nothing to relay to, so the pool logs
	// that once instead of warning every minute.
	quiet bool
	// allowSelfConnect is set only by tests; see peerConfig.
	allowSelfConnect bool

	mu           sync.Mutex
	conns        map[string]*relayConn
	pending      map[string]bool
	cooldown     map[string]time.Time
	candidates   []store.SVPeer
	candidatesAt time.Time
	lastNoPeers  time.Time
	// staticFallback is set while sv_peers has no reachable rows and the
	// pool picks from StaticPeers, so that is logged once per episode.
	staticFallback bool

	// wg counts every goroutine the pool starts. Adds from outside a counted
	// goroutine happen under mu after checking stopped, and shutdown closes
	// stopped under mu before waiting, so no Add can race the Wait.
	wg       sync.WaitGroup
	stopOnce sync.Once
	stopped  chan struct{}
}

type relayConn struct {
	addr string
	peer *peer.Peer
	invs chan []*wire.InvVect
	// done closes once the peer has fully disconnected and the watcher has
	// unregistered it and set its cooldown.
	done chan struct{}
	// dead is set under RelayPool.mu by the watcher, so registration can't
	// add a connection the watcher has already cleaned up after.
	dead      bool
	feeFilter atomic.Int64
	rejects   atomic.Int64
}

// NewRelayPool builds the relay pool for cfg.Network.
func NewRelayPool(cfg *config.Config, logger *zap.Logger, st PeerStore) (*RelayPool, error) {
	params, err := chaincfg.GetChainParams(cfg.Network)
	if err != nil {
		return nil, fmt.Errorf("sv relay: %w", err)
	}
	return newRelayPool(cfg.SVNodes, cfg.Network, params, logger.Named("sv-relay"), st), nil
}

func newRelayPool(cfg config.SVNodesConfig, network string, params *chaincfg.Params, logger *zap.Logger, st PeerStore) *RelayPool {
	var d net.Dialer
	return &RelayPool{
		cfg: cfg, network: network, params: params, logger: logger,
		ulog: newULogger(logger), settings: legacySettings(), store: st, dial: d.DialContext,
		cache:         newTxCache(time.Duration(cfg.Relay.CacheTTLSeconds)*time.Second, cfg.Relay.CacheMaxBytes),
		queue:         make(chan [][]byte, max(1, cfg.Relay.QueueSize)),
		rnd:           rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0)), //nolint:gosec // peer selection jitter, not security
		maintainEvery: 5 * time.Second, reloadEvery: time.Minute, rotateEvery: 10 * time.Minute,
		conns: map[string]*relayConn{}, pending: map[string]bool{}, cooldown: map[string]time.Time{},
		quiet:   len(seedHosts(cfg, params)) == 0 && len(cfg.StaticPeers) == 0,
		stopped: make(chan struct{}),
	}
}

func (r *RelayPool) Name() string { return "sv-relay" }

// Relay queues the raw bytes of Teranode-accepted txs for announcement. It
// never blocks. A stopped pool drops the batch (outcome stopped), as does a
// pool with no live connection (dropped_no_peers: converting and caching
// txs nobody will ask for only costs memory), a full queue or a batch that
// would take the queued bytes past CacheMaxBytes (dropped_queue). The slices
// are retained until announced, so callers must not reuse them.
func (r *RelayPool) Relay(rawTxs [][]byte) {
	if r.isStopped() {
		metrics.SVRelayTxsTotal.WithLabelValues("stopped").Add(float64(len(rawTxs)))
		return
	}
	if r.nconns.Load() == 0 {
		metrics.SVRelayTxsTotal.WithLabelValues("dropped_no_peers").Add(float64(len(rawTxs)))
		return
	}
	drop := func() { metrics.SVRelayTxsTotal.WithLabelValues("dropped_queue").Add(float64(len(rawTxs))) }
	n := batchBytes(rawTxs)
	if r.queuedBytes.Add(n) > int64(r.cfg.Relay.CacheMaxBytes) {
		r.queuedBytes.Add(-n)
		drop()
		return
	}
	select {
	case r.queue <- rawTxs:
	default:
		r.queuedBytes.Add(-n)
		drop()
	}
}

func batchBytes(rawTxs [][]byte) int64 {
	var n int64
	for _, raw := range rawTxs {
		n += int64(len(raw))
	}
	return n
}

func (r *RelayPool) Start(ctx context.Context) error {
	// Ready first: relay is best-effort, so readiness never depends on SV
	// state, and the first maintain reads sv_peers (up to storeOpTimeout).
	r.SignalReady()
	if !r.goTracked(func() { r.announceLoop(ctx) }) {
		return nil // stopped before it started
	}
	if r.quiet {
		r.logger.Info("no SV seeds or static peers for this network; relaying only to peers found in sv_peers", zap.String("network", r.network))
	}
	r.maintain(ctx)

	ticker := time.NewTicker(r.maintainEvery)
	defer ticker.Stop()
	lastRotate := time.Now()
	for {
		select {
		case <-ctx.Done():
			r.shutdown()
			return nil
		case <-r.stopped:
			return nil
		case <-ticker.C:
			if time.Since(lastRotate) >= r.rotateEvery {
				r.rotate()
				lastRotate = time.Now()
			}
			r.maintain(ctx)
		}
	}
}

func (r *RelayPool) Stop() error {
	r.shutdown()
	return nil
}

// goTracked runs fn on a wg-counted goroutine unless the pool is stopped.
func (r *RelayPool) goTracked(fn func()) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.isStopped() {
		return false
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		fn()
	}()
	return true
}

func (r *RelayPool) isStopped() bool {
	select {
	case <-r.stopped:
		return true
	default:
		return false
	}
}

// shutdown closes stopped and snapshots conns under one lock; connect checks
// stopped under the same lock before registering a connection, so no
// connection can slip in after the snapshot and outlive the pool.
func (r *RelayPool) shutdown() {
	r.stopOnce.Do(func() {
		r.mu.Lock()
		close(r.stopped)
		conns := make([]*relayConn, 0, len(r.conns))
		for _, c := range r.conns {
			conns = append(conns, c)
		}
		r.mu.Unlock()
		for _, c := range conns {
			c.peer.DisconnectWithInfo("shutting down")
		}
		r.wg.Wait()
		// Every watcher has run, so conns is empty and nconns is 0.
		metrics.SVRelayConnected.Set(0)
	})
}

func (r *RelayPool) connected() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

func (r *RelayPool) snapshotConns() []*relayConn {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*relayConn, 0, len(r.conns))
	for _, c := range r.conns {
		out = append(out, c)
	}
	return out
}

func (r *RelayPool) announceLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopped:
			return
		case raws := <-r.queue:
			r.queuedBytes.Add(-batchBytes(raws))
			r.announce(raws)
		}
	}
}

// announce converts a batch, caches it for getdata and queues invs to every
// connection, in batch order so parents precede children. Connections can
// all drop while a batch waits in the queue, so it re-checks before doing
// any work.
func (r *RelayPool) announce(raws [][]byte) {
	if r.nconns.Load() == 0 {
		metrics.SVRelayTxsTotal.WithLabelValues("dropped_no_peers").Add(float64(len(raws)))
		return
	}
	txs := make([]relayTx, 0, len(raws))
	for _, raw := range raws {
		rt, err := toRelayTx(raw)
		if err != nil {
			metrics.SVRelayTxsTotal.WithLabelValues("convert_error").Inc()
			r.logger.Debug("sv relay: cannot convert tx", zap.Error(err))
			continue
		}
		// A tx the cache refuses could never be served on getdata, so
		// announcing it would only earn a notfound.
		if !r.cache.Put(rt.hash, rt.msg, rt.size) {
			metrics.SVRelayTxsTotal.WithLabelValues("too_large_for_cache").Inc()
			continue
		}
		txs = append(txs, rt)
	}
	if len(txs) == 0 {
		return
	}
	for _, c := range r.snapshotConns() {
		ff := c.feeFilter.Load()
		invs := make([]*wire.InvVect, 0, len(txs))
		for i := range txs {
			if ff > 0 && txs[i].feePerKB >= 0 && txs[i].feePerKB < ff {
				metrics.SVRelayTxsTotal.WithLabelValues("below_feefilter").Inc()
				continue
			}
			h := txs[i].hash
			invs = append(invs, wire.NewInvVect(wire.InvTypeTx, &h))
		}
		if len(invs) == 0 {
			continue
		}
		select {
		case c.invs <- invs:
		default:
			metrics.SVRelayTxsTotal.WithLabelValues("dropped_peer_queue").Add(float64(len(invs)))
		}
	}
}

// serve answers getdata from the cache; anything else is notfound. It runs
// on the peer's read goroutine, doing O(len(InvList)) cache lookups.
//
// Like Teranode's own peer server, it waits for each reply to reach the wire
// before queueing the next, and returns only once the last has: the legacy
// peer's send queue is an unbounded list, so a peer that keeps sending
// getdata but never reads would otherwise grow it without limit in the
// memory-constrained propagation pod. Blocking here stops us reading from
// that peer instead, and PeerProcessingTimeout disconnects one that stalls.
// gone closes once the peer has disconnected.
func (r *RelayPool) serve(p *peer.Peer, m *wire.MsgGetData, gone <-chan struct{}) {
	var prev chan struct{}
	// queue sends msg once the previous reply is on the wire, keeping one
	// reply in flight. It reports false once the peer is gone.
	queue := func(msg wire.Message) bool {
		// Buffered: QueueMessage signals a disconnected peer from its own
		// goroutine, which must not block once we have stopped listening.
		sent := make(chan struct{}, 1)
		p.QueueMessage(msg, sent)
		ok := waitSent(prev, gone)
		prev = sent
		return ok
	}
	nf := wire.NewMsgNotFound()
	for _, iv := range m.InvList {
		if iv.Type == wire.InvTypeTx {
			if tx, ok := r.cache.Get(iv.Hash); ok {
				metrics.SVRelayTxsTotal.WithLabelValues("served").Inc()
				if !queue(tx) {
					return
				}
				continue
			}
			metrics.SVRelayTxsTotal.WithLabelValues("notfound").Inc()
		}
		_ = nf.AddInvVect(iv)
	}
	if len(nf.InvList) > 0 && !queue(nf) {
		return
	}
	waitSent(prev, gone)
}

// waitSent waits for a queued message's done signal (nil: nothing queued),
// reporting false if the peer goes away first.
func waitSent(sent <-chan struct{}, gone <-chan struct{}) bool {
	if sent == nil {
		return true
	}
	select {
	case <-sent:
		return true
	case <-gone:
		return false
	}
}

// maintain tops the pool up to cfg.Relay.Peers connections.
func (r *RelayPool) maintain(ctx context.Context) {
	if r.cfg.Relay.Peers <= 0 {
		return
	}
	r.reloadCandidates(ctx)
	now := time.Now()
	r.mu.Lock()
	if r.isStopped() {
		r.mu.Unlock()
		return
	}
	want := r.cfg.Relay.Peers - len(r.conns) - len(r.pending)
	skip := make(map[string]bool, len(r.conns)+len(r.pending)+len(r.cooldown))
	for a := range r.conns {
		skip[a] = true
	}
	for a := range r.pending {
		skip[a] = true
	}
	for a, until := range r.cooldown {
		if now.Before(until) {
			skip[a] = true
		} else {
			delete(r.cooldown, a)
		}
	}
	picks := pickCandidates(r.candidates, r.cfg.StaticPeers, skip, want, r.rnd)
	reachable := false
	for _, c := range r.candidates {
		if c.State == store.SVPeerStateReachable {
			reachable = true
			break
		}
	}
	logFallback := !reachable && len(r.cfg.StaticPeers) > 0 && !r.staticFallback
	r.staticFallback = !reachable && len(r.cfg.StaticPeers) > 0
	for _, a := range picks {
		r.pending[a] = true
	}
	noPeers := !r.quiet && len(r.conns) == 0 && len(picks) == 0 && now.Sub(r.lastNoPeers) >= time.Minute
	if noPeers {
		r.lastNoPeers = now
	}
	// Added under mu with stopped checked: see wg.
	r.wg.Add(len(picks))
	r.mu.Unlock()

	if logFallback {
		r.logger.Info("sv_peers has no reachable SV nodes; relaying to static peers", zap.String("network", r.network))
	}
	if noPeers {
		r.logger.Warn("no reachable SV peers to relay to", zap.String("network", r.network))
	}
	for _, a := range picks {
		go func(addr string) {
			defer r.wg.Done()
			r.connect(ctx, addr)
		}(a)
	}
}

func (r *RelayPool) reloadCandidates(ctx context.Context) {
	r.mu.Lock()
	fresh := time.Since(r.candidatesAt) < r.reloadEvery
	r.mu.Unlock()
	if fresh {
		return
	}
	lctx, cancel := context.WithTimeout(ctx, storeOpTimeout)
	defer cancel()
	rows, err := r.store.ListSVPeers(lctx, r.network)
	r.mu.Lock()
	defer r.mu.Unlock()
	// A failed read also restarts the clock, so a store outage is retried
	// every reloadEvery rather than on every maintain tick.
	r.candidatesAt = time.Now()
	if err != nil {
		r.logger.Debug("sv relay: reading sv_peers failed", zap.Error(err))
		return
	}
	r.candidates = rows
}

// connect dials addr, handshakes and registers the connection. It runs on a
// wg-counted goroutine, so the counter is above zero for the wg.Adds below.
func (r *RelayPool) connect(ctx context.Context, addr string) {
	defer func() {
		r.mu.Lock()
		delete(r.pending, addr)
		r.mu.Unlock()
	}()
	dctx, cancel := context.WithTimeout(ctx, relayDialTimeout)
	// Stopping cancels the dial, so a Stop without a ctx cancel does not
	// wait out relayDialTimeout.
	dialed := make(chan struct{})
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		select {
		case <-r.stopped:
			cancel()
		case <-dialed:
		}
	}()
	conn, err := r.dial(dctx, "tcp", addr)
	close(dialed)
	cancel()
	if err != nil {
		r.coolDown(addr, relayCooldown)
		return
	}
	c := &relayConn{addr: addr, invs: make(chan []*wire.InvVect, perPeerQueue), done: make(chan struct{})}
	ready := make(chan struct{})
	var once sync.Once
	listeners := peer.MessageListeners{
		OnVerAck:    func(*peer.Peer, *wire.MsgVerAck) { once.Do(func() { close(ready) }) },
		OnGetData:   func(p *peer.Peer, m *wire.MsgGetData) { r.serve(p, m, c.done) },
		OnFeeFilter: func(_ *peer.Peer, m *wire.MsgFeeFilter) { c.feeFilter.Store(m.MinFee) },
		OnReject: func(_ *peer.Peer, m *wire.MsgReject) {
			c.rejects.Add(1)
			metrics.SVRelayRejectsTotal.WithLabelValues(m.Code.String()).Inc()
			r.logger.Debug("sv peer rejected tx", zap.String("peer", addr), logfields.TxID(m.Hash.String()), zap.String("reason", m.Reason))
		},
	}
	p, err := peer.NewOutboundPeer(r.ulog, r.settings, peerConfig(r.params, listeners, r.allowSelfConnect), addr)
	if err != nil {
		_ = conn.Close()
		r.coolDown(addr, relayCooldown)
		return
	}
	c.peer = p
	p.AssociateConnection(conn)

	// The watcher closes done when the peer goes away for any reason
	// (remote hangup, failed negotiation, our own disconnect), so a peer
	// that drops during the handshake fails fast instead of waiting out
	// relayHandshakeTimeout. It also unregisters a live connection. The
	// cooldown is in place before done closes and before connect clears
	// pending, so maintain never sees the address as free to redial.
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		p.WaitForDisconnect()
		r.mu.Lock()
		c.dead = true
		if r.conns[addr] == c {
			delete(r.conns, addr)
			r.connsChangedLocked()
		}
		r.coolDownLocked(addr, relayCooldown)
		r.mu.Unlock()
		close(c.done)
	}()

	timer := time.NewTimer(relayHandshakeTimeout)
	defer timer.Stop()
	select {
	case <-ready:
	case <-c.done:
		return
	case <-timer.C:
		p.DisconnectWithInfo("handshake timeout")
		<-c.done
		return
	case <-ctx.Done():
		p.DisconnectWithInfo("shutting down")
		<-c.done
		return
	case <-r.stopped:
		p.DisconnectWithInfo("shutting down")
		<-c.done
		return
	}

	r.mu.Lock()
	if r.isStopped() {
		r.mu.Unlock()
		p.DisconnectWithInfo("shutting down")
		<-c.done
		return
	}
	if c.dead {
		// Died between verack and here; the watcher has already run.
		r.mu.Unlock()
		return
	}
	r.conns[addr] = c
	r.connsChangedLocked()
	r.mu.Unlock()
	r.logger.Debug("sv relay connected", zap.String("peer", addr), zap.String("user_agent", p.UserAgent()))

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		for {
			select {
			case invs := <-c.invs:
				if !c.send(invs) {
					return
				}
			case <-c.done:
				return
			}
		}
	}()
}

// send writes one batch of invs and waits until the peer's writer has put
// them on the wire. It bypasses QueueInventory and the trickle on purpose:
// the legacy peer's invSendQueue and pendingMsgs are unbounded lists, so a
// slow peer would let them grow without limit. Waiting here keeps at most
// one batch inside the legacy peer, so a slow peer backs up c.invs instead,
// and a full c.invs drops batches (dropped_peer_queue). It reports false once
// the peer is gone.
func (c *relayConn) send(invs []*wire.InvVect) bool {
	for len(invs) > 0 {
		n := min(len(invs), wire.MaxInvPerMsg)
		msg := wire.NewMsgInvSizeHint(uint(n))
		for _, iv := range invs[:n] {
			// Mark it known so the peer's own inv of this tx is not echoed
			// back by anything that does consult known inventory.
			c.peer.AddKnownInventory(iv)
			_ = msg.AddInvVect(iv)
		}
		invs = invs[n:]
		// Buffered: QueueMessage signals a disconnected peer from its own
		// goroutine, which must not block once we have stopped listening.
		sent := make(chan struct{}, 1)
		c.peer.QueueMessage(msg, sent)
		select {
		case <-sent:
		case <-c.done:
			return false
		}
		if !c.peer.Connected() {
			return false
		}
		metrics.SVRelayTxsTotal.WithLabelValues("announced").Add(float64(n))
	}
	return true
}

// rotate drops the connection with the most rejects, if any, so the pool
// drifts toward peers that accept what we relay.
func (r *RelayPool) rotate() {
	var worst *relayConn
	for _, c := range r.snapshotConns() {
		if c.rejects.Load() > 0 && (worst == nil || c.rejects.Load() > worst.rejects.Load()) {
			worst = c
		}
	}
	if worst == nil {
		return
	}
	r.coolDown(worst.addr, rotationCooldown)
	worst.peer.DisconnectWithInfo("rotated out for rejects")
}

// connsChangedLocked publishes len(conns) to nconns and the connected
// gauge. Call it under mu after every change to conns.
func (r *RelayPool) connsChangedLocked() {
	r.nconns.Store(int64(len(r.conns)))
	metrics.SVRelayConnected.Set(float64(len(r.conns)))
}

// coolDown keeps addr out of selection until now+d. The later deadline
// wins, so the 5-minute cooldown set on disconnect does not shorten the
// 30-minute one rotate already set.
func (r *RelayPool) coolDown(addr string, d time.Duration) {
	r.mu.Lock()
	r.coolDownLocked(addr, d)
	r.mu.Unlock()
}

func (r *RelayPool) coolDownLocked(addr string, d time.Duration) {
	if until := time.Now().Add(d); until.After(r.cooldown[addr]) {
		r.cooldown[addr] = until
	}
}
