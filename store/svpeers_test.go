package store

import (
	"errors"
	"math"
	"testing"
	"time"
)

func validSVPeer() SVPeer {
	return SVPeer{
		Addr:      "203.0.113.7:8333",
		Network:   "mainnet",
		Source:    SVPeerSourceGossip,
		State:     SVPeerStateUnverified,
		FirstSeen: time.Now(),
	}
}

func TestSVPeerValidate(t *testing.T) {
	if err := validSVPeer().Validate(); err != nil {
		t.Fatalf("valid peer rejected: %v", err)
	}
	cases := map[string]func(p *SVPeer){
		"addr without port":   func(p *SVPeer) { p.Addr = "203.0.113.7" },
		"empty addr":          func(p *SVPeer) { p.Addr = "" },
		"empty network":       func(p *SVPeer) { p.Network = "" },
		"unknown state":       func(p *SVPeer) { p.State = "sleepy" },
		"unknown source":      func(p *SVPeer) { p.Source = "rumour" },
		"services overflow":   func(p *SVPeer) { p.Services = math.MaxInt64 + 1 },
		"negative failures":   func(p *SVPeer) { p.ConsecutiveFailures = -1 },
		"negative latency ms": func(p *SVPeer) { p.HandshakeLatencyMs = -1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := validSVPeer()
			mutate(&p)
			if err := p.Validate(); !errors.Is(err, ErrInvalidSVPeer) {
				t.Fatalf("Validate() = %v, want ErrInvalidSVPeer", err)
			}
		})
	}
}

func TestUnixMilliHelpers(t *testing.T) {
	if got := UnixMilliOrZero(time.Time{}); got != 0 {
		t.Errorf("UnixMilliOrZero(zero) = %d, want 0", got)
	}
	if got := TimeFromUnixMilli(0); !got.IsZero() {
		t.Errorf("TimeFromUnixMilli(0) = %v, want zero", got)
	}
	ts := time.Date(2026, 12, 15, 10, 0, 0, 123_000_000, time.UTC)
	if got := TimeFromUnixMilli(UnixMilliOrZero(ts)); !got.Equal(ts) {
		t.Errorf("round trip = %v, want %v", got, ts)
	}
}
