package svnode

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/services/legacy/peer"
	"github.com/bsv-blockchain/teranode/ulogger"
)

// testParams is the chain both ends of every test connection use; the
// network magic must match or the handshake fails.
var testParams = &chaincfg.RegressionNetParams

// fakeNode is an in-process SV node built from the same Teranode legacy peer
// code, listening on loopback. It answers getaddr with gossip, optionally
// sends a feefilter, records invs, requests announced txs, records served
// txs, and can reject them.
type fakeNode struct {
	ln       net.Listener
	services wire.ServiceFlag
	gossip   []*wire.NetAddress
	feeRate  int64
	fetch    bool
	reject   bool
	// hangup closes every connection right after accept, before the
	// handshake, to test that clients notice a peer going away.
	hangup bool
	// protoVer, when set, is the protocol version the fake advertises.
	protoVer uint32

	mu       sync.Mutex
	closed   bool
	peers    []*peer.Peer
	invs     []chainhash.Hash
	received []chainhash.Hash
	notFound int
}

func startFakeNode(t *testing.T, opts ...func(*fakeNode)) *fakeNode {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeNode{ln: ln, services: wire.SFNodeNetwork, fetch: true}
	for _, o := range opts {
		o(f)
	}
	t.Cleanup(func() {
		_ = ln.Close()
		f.mu.Lock()
		defer f.mu.Unlock()
		f.closed = true
		for _, p := range f.peers {
			p.DisconnectWithInfo("test done")
		}
	})
	go f.accept()
	return f
}

func (f *fakeNode) addr() string { return f.ln.Addr().String() }

func (f *fakeNode) accept() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		if f.hangup {
			_ = conn.Close()
			continue
		}
		cfg := &peer.Config{
			UserAgentName:          "/Bitcoin SV", // go-wire omits the leading slash
			UserAgentVersion:       "1.1.0",
			ChainParams:            testParams,
			ProtocolVersion:        f.protoVer,
			Services:               f.services,
			TstAllowSelfConnection: true, // both ends live in one process
			Listeners: peer.MessageListeners{
				OnVerAck: func(p *peer.Peer, _ *wire.MsgVerAck) {
					if f.feeRate > 0 {
						p.QueueMessage(wire.NewMsgFeeFilter(f.feeRate), nil)
					}
				},
				OnGetAddr: func(p *peer.Peer, _ *wire.MsgGetAddr) {
					m := wire.NewMsgAddr()
					for _, na := range f.gossip {
						_ = m.AddAddress(na)
					}
					p.QueueMessage(m, nil)
				},
				OnInv: func(p *peer.Peer, m *wire.MsgInv) {
					gd := wire.NewMsgGetData()
					f.mu.Lock()
					for _, iv := range m.InvList {
						f.invs = append(f.invs, iv.Hash)
						_ = gd.AddInvVect(iv)
					}
					f.mu.Unlock()
					if f.fetch {
						p.QueueMessage(gd, nil)
					}
				},
				OnTx: func(p *peer.Peer, m *wire.MsgTx) {
					h := m.TxHash()
					f.mu.Lock()
					f.received = append(f.received, h)
					f.mu.Unlock()
					if f.reject {
						r := wire.NewMsgReject("tx", wire.RejectInvalid, "test reject")
						r.Hash = h
						p.QueueMessage(r, nil)
					}
				},
				OnNotFound: func(_ *peer.Peer, m *wire.MsgNotFound) {
					f.mu.Lock()
					f.notFound += len(m.InvList)
					f.mu.Unlock()
				},
			},
		}
		p := peer.NewInboundPeer(ulogger.TestLogger{}, legacySettings(), cfg)
		// Associate under the lock: AssociateConnection writes the peer's
		// conn, which a concurrent cleanup Disconnect would otherwise race.
		// A conn accepted after cleanup would leak a peer nobody disconnects.
		f.mu.Lock()
		if f.closed {
			f.mu.Unlock()
			_ = conn.Close()
			return
		}
		f.peers = append(f.peers, p)
		p.AssociateConnection(conn)
		f.mu.Unlock()
	}
}

// requestUnknown asks every connected peer for a tx nobody announced.
func (f *fakeNode) requestUnknown(h chainhash.Hash) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, p := range f.peers {
		gd := wire.NewMsgGetData()
		_ = gd.AddInvVect(wire.NewInvVect(wire.InvTypeTx, &h))
		p.QueueMessage(gd, nil)
	}
}

func (f *fakeNode) snapshot() (invs, received []chainhash.Hash, notFound int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]chainhash.Hash(nil), f.invs...), append([]chainhash.Hash(nil), f.received...), f.notFound
}

// eventually polls cond for up to 5 s.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
