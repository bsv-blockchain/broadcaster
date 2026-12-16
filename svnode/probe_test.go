package svnode

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-wire"
	"go.uber.org/zap"
)

func newTestProber(allowPrivate bool) *wireProber {
	p := newWireProber(testParams, zap.NewNop(), allowPrivate)
	p.addrWait = time.Second
	p.allowSelfConnect = true // client and fake node share a process
	return p
}

func TestProbe_HandshakeAndGossip(t *testing.T) {
	gossip := []*wire.NetAddress{
		wire.NewNetAddressIPPort(net.ParseIP("127.0.0.2"), 18444, wire.SFNodeNetwork),
		wire.NewNetAddressIPPort(net.ParseIP("127.0.0.3"), 18444, wire.SFNodeNetwork),
	}
	// Advertise a version above ours so the negotiated (minimum) version and
	// the remote's advertised one differ.
	remoteProtoVer := wire.ProtocolVersion + 1
	node := startFakeNode(t, func(f *fakeNode) { f.gossip = gossip; f.protoVer = remoteProtoVer })

	res, err := newTestProber(true).Probe(context.Background(), node.addr())
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if res.UserAgent != "/Bitcoin SV:1.1.0/" {
		t.Errorf("UserAgent = %q", res.UserAgent)
	}
	if wire.ServiceFlag(res.Services)&wire.SFNodeNetwork == 0 {
		t.Errorf("Services = %x, want NODE_NETWORK", res.Services)
	}
	if res.ProtocolVersion != remoteProtoVer {
		t.Errorf("ProtocolVersion = %d, want the remote's advertised %d", res.ProtocolVersion, remoteProtoVer)
	}
	if res.Latency <= 0 {
		t.Errorf("Latency = %v", res.Latency)
	}
	if len(res.Addrs) != 2 || res.Addrs[0] != "127.0.0.2:18444" {
		t.Errorf("Addrs = %v", res.Addrs)
	}
}

func TestProbe_DropsUnroutableGossip(t *testing.T) {
	// Two addresses, so the reply reads as a getaddr batch and the probe
	// returns without waiting out addrWait.
	node := startFakeNode(t, func(f *fakeNode) {
		f.gossip = []*wire.NetAddress{
			wire.NewNetAddressIPPort(net.ParseIP("10.0.0.1"), 8333, 0),
			wire.NewNetAddressIPPort(net.ParseIP("192.168.1.1"), 8333, 0),
		}
	})
	p := newTestProber(false)
	p.addrWait = 10 * time.Second
	start := time.Now()
	res, err := p.Probe(context.Background(), node.addr())
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if len(res.Addrs) != 0 {
		t.Errorf("private gossip leaked: %v", res.Addrs)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("Probe took %v; a batch reply should end the addr wait", d)
	}
}

func TestProbe_DialFailure(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	if _, err := newTestProber(true).Probe(context.Background(), addr); err == nil {
		t.Fatal("expected dial error")
	}
}

func TestProbe_PeerHangsUpDuringHandshake(t *testing.T) {
	node := startFakeNode(t, func(f *fakeNode) { f.hangup = true })
	p := newTestProber(true)
	p.handshakeTimeout = 15 * time.Second
	start := time.Now()
	if _, err := p.Probe(context.Background(), node.addr()); err == nil {
		t.Fatal("expected an error when the peer hangs up")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("Probe took %v to notice the disconnect", d)
	}
}
