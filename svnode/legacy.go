// Package svnode tracks SV nodes on the network and relays Teranode-accepted
// transactions to them over the legacy Bitcoin wire protocol.
//
// It is the only package that imports Teranode's services/legacy packages;
// keep it that way so a breaking Teranode upgrade stays contained here.
package svnode

import (
	"context"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/services/legacy/peer"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/version"
)

// userAgentName carries the leading slash itself: go-wire's AddUserAgent
// formats "name:version/" without one, so this is how a BIP14 "/name:version/"
// agent comes out (Teranode's peer server does the same).
const userAgentName = "/bsv-broadcaster"

// legacySettings returns every Legacy.* setting the teranode legacy peer
// package reads, at Teranode's defaults. AllowBlockPriority is off: we never
// download blocks, so the multistream association is pure overhead.
//
// When bumping teranode, re-check the list with
// `grep -rho 'Legacy\.[A-Za-z]*' $(go list -m -f '{{.Dir}}' github.com/bsv-blockchain/teranode)/services/legacy/peer/*.go | sort -u`
// and give any new field its Teranode default here: a zero value is not a
// safe default for a timeout or a divisor.
func legacySettings() *settings.Settings {
	return &settings.Settings{Legacy: settings.LegacySettings{
		PeerIdleTimeout:                    125 * time.Second,
		PeerProcessingTimeout:              3 * time.Minute,
		BlockDownloadTimeoutBasePercent:    100,
		BlockDownloadTimeoutBaseIBDPercent: 600,
		BlockDownloadTimeoutPerPeerPercent: 50,
		BlockDownloadWindow:                1024,
		MaxBlocksInTransitPerPeer:          16,
	}}
}

// peerConfig is the outbound peer config shared by probes and relay
// connections. DisableRelayTx asks the remote not to inv its own mempool
// traffic to us: we only ever announce.
//
// allowSelfConnect exists for tests only: the legacy peer keeps its sent
// version nonces in a package-global map, so when the fake SV node and the
// client share a process each side sees the other's nonce and drops the
// connection as "connected to self". Production always passes false.
func peerConfig(params *chaincfg.Params, listeners peer.MessageListeners, allowSelfConnect bool) *peer.Config {
	if listeners.OnRead == nil {
		listeners.OnRead = dropBlockSenders
	}
	return &peer.Config{
		UserAgentName:          userAgentName,
		UserAgentVersion:       userAgentVersion(),
		ChainParams:            params,
		DisableRelayTx:         true,
		Listeners:              listeners,
		TstAllowSelfConnection: allowSelfConnect,
	}
}

// dropBlockSenders disconnects a peer that sends block data. We never ask
// for blocks, so any that arrive are unsolicited. The legacy peer decodes a
// block into memory before any listener runs, so the first one cannot be
// refused, but its sender does not get to send a second; the relay pool runs
// inside the memory-constrained propagation pod.
func dropBlockSenders(p *peer.Peer, _ int, msg wire.Message, _ error) {
	switch msg.(type) {
	case *wire.MsgBlock, *wire.MsgMerkleBlock, *wire.MsgCmpctBlock, *wire.MsgBlockTxn:
		p.DisconnectWithInfo("sent unsolicited block data")
	}
}

func userAgentVersion() string {
	if v := strings.TrimPrefix(version.Version, "v"); v != "" {
		return v
	}
	return "0.0.0"
}

// zapULogger adapts zap to Teranode's ulogger. The legacy peer code logs
// every disconnect and protocol hiccup at Info/Warn/Error. Those are facts
// about one remote peer, not about us (live testnet peers send commands it
// does not know, e.g. sendaddrv2, and it logs each at Error); across
// thousands of crawler probes that is noise. Everything up to Error is
// demoted to Debug, Fatalf to Warn, and Fatalf never exits the process.
//
// It wraps a SugaredLogger so formatting happens only after the level check:
// those disconnect lines are hot and almost always disabled.
type zapULogger struct{ l *zap.SugaredLogger }

var _ ulogger.Logger = (*zapULogger)(nil)

func newULogger(l *zap.Logger) ulogger.Logger { return &zapULogger{l: l.Sugar()} }

func (z *zapULogger) LogLevel() int             { return ulogger.LogLevelInfo }
func (z *zapULogger) SetLogLevel(string)        {}
func (z *zapULogger) Debugf(f string, a ...any) { z.l.Debugf(f, a...) }
func (z *zapULogger) Infof(f string, a ...any)  { z.l.Debugf(f, a...) }
func (z *zapULogger) Warnf(f string, a ...any)  { z.l.Debugf(f, a...) }
func (z *zapULogger) Errorf(f string, a ...any) { z.l.Debugf(f, a...) }
func (z *zapULogger) Fatalf(f string, a ...any) { z.l.Warnf(f, a...) }

func (z *zapULogger) New(service string, _ ...ulogger.Option) ulogger.Logger {
	return &zapULogger{l: z.l.Named(service)}
}
func (z *zapULogger) Duplicate(_ ...ulogger.Option) ulogger.Logger    { return z }
func (z *zapULogger) WithTraceContext(context.Context) ulogger.Logger { return z }
