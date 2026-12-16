package svnode

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/services/legacy/peer"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"go.uber.org/zap"
)

// maxGossipPerProbe caps how many addresses one peer can push into the table
// per probe; a getaddr reply carries at most 1000.
const maxGossipPerProbe = 1000

// ProbeResult is what one handshake taught us about a peer.
type ProbeResult struct {
	UserAgent       string
	ProtocolVersion uint32
	Services        uint64
	StartHeight     int32
	Latency         time.Duration
	// Addrs are dialable ip:port addresses the peer gossiped.
	Addrs []string
}

// Prober performs one short-lived handshake with a peer.
type Prober interface {
	Probe(ctx context.Context, addr string) (ProbeResult, error)
}

type dialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// wireProber probes with Teranode's legacy peer: dial, version/verack,
// getaddr, collect addr, disconnect.
type wireProber struct {
	params           *chaincfg.Params
	ulog             ulogger.Logger
	settings         *settings.Settings
	dial             dialFunc
	dialTimeout      time.Duration
	handshakeTimeout time.Duration
	// addrWait bounds how long we wait for the getaddr reply. SV nodes send
	// it on their ~30 s Poisson addr timer, so the default is 35 s; a full
	// reply ends the wait early.
	addrWait     time.Duration
	allowPrivate bool
	// allowSelfConnect is set only by tests; see peerConfig.
	allowSelfConnect bool
}

func newWireProber(params *chaincfg.Params, logger *zap.Logger, allowPrivate bool) *wireProber {
	var d net.Dialer
	return &wireProber{
		params:           params,
		ulog:             newULogger(logger),
		settings:         legacySettings(),
		dial:             d.DialContext,
		dialTimeout:      10 * time.Second,
		handshakeTimeout: 15 * time.Second,
		addrWait:         35 * time.Second,
		allowPrivate:     allowPrivate,
	}
}

func (w *wireProber) Probe(ctx context.Context, addr string) (ProbeResult, error) {
	start := time.Now()
	dctx, cancel := context.WithTimeout(ctx, w.dialTimeout)
	conn, err := w.dial(dctx, "tcp", addr)
	cancel()
	if err != nil {
		return ProbeResult{}, fmt.Errorf("dial %s: %w", addr, err)
	}

	verack := make(chan struct{})
	var once sync.Once
	addrs := make(chan []*wire.NetAddress, 8)
	listeners := peer.MessageListeners{
		OnVerAck: func(*peer.Peer, *wire.MsgVerAck) { once.Do(func() { close(verack) }) },
		OnAddr: func(_ *peer.Peer, m *wire.MsgAddr) {
			select {
			case addrs <- m.AddrList:
			default:
			}
		},
	}
	p, err := peer.NewOutboundPeer(w.ulog, w.settings, peerConfig(w.params, listeners, w.allowSelfConnect), addr)
	if err != nil {
		_ = conn.Close()
		return ProbeResult{}, fmt.Errorf("peer %s: %w", addr, err)
	}
	p.AssociateConnection(conn)
	defer func() {
		p.DisconnectWithInfo("probe complete")
		p.WaitForDisconnect()
	}()

	select {
	case <-verack:
	case <-time.After(w.handshakeTimeout):
		return ProbeResult{}, fmt.Errorf("handshake with %s timed out", addr)
	case <-ctx.Done():
		return ProbeResult{}, ctx.Err()
	}
	res := ProbeResult{
		UserAgent:       p.UserAgent(),
		ProtocolVersion: p.ProtocolVersion(),
		Services:        uint64(p.Services()),
		StartHeight:     p.StartingHeight(),
		Latency:         time.Since(start),
	}

	p.QueueMessage(wire.NewMsgGetAddr(), nil)
	timeout := time.After(w.addrWait)
	for len(res.Addrs) < maxGossipPerProbe {
		select {
		case list := <-addrs:
			res.Addrs = append(res.Addrs, w.dialable(list)...)
			// A peer's self-announcement is a single addr; a getaddr reply
			// is a batch. Stop once the batch arrives.
			if len(list) > 1 {
				return res, nil
			}
		case <-timeout:
			return res, nil
		case <-ctx.Done():
			return res, nil
		}
	}
	return res, nil
}

func (w *wireProber) dialable(list []*wire.NetAddress) []string {
	out := make([]string, 0, len(list))
	for _, na := range list {
		if a := netAddrString(na); routable(a, w.allowPrivate) {
			out = append(out, a)
		}
	}
	return out
}
