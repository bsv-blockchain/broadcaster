package store

import (
	"errors"
	"fmt"
	"math"
	"net"
	"time"
)

// ErrInvalidSVPeer is returned by SVPeer.Validate, and by every backend's
// UpsertSVPeer, for a row that cannot be stored faithfully.
var ErrInvalidSVPeer = errors.New("invalid sv peer")

// SV peer states. The crawler in svnode moves rows between them; the relay
// pool only ever connects to reachable rows.
const (
	SVPeerStateUnverified   = "unverified"
	SVPeerStateReachable    = "reachable"
	SVPeerStateUnreachable  = "unreachable"
	SVPeerStateIncompatible = "incompatible"
)

// SV peer sources record how an address was learned. Static rows come from
// sv_nodes.static_peers and are never pruned.
const (
	SVPeerSourceSeed   = "seed"
	SVPeerSourceStatic = "static"
	SVPeerSourceGossip = "gossip"
)

// SVPeer is one legacy (SV node) peer tracked by the svnode crawler and read
// by every propagation pod's relay pool. Keyed by Addr (ip:port, or host:port
// for a static peer); Network is a filter attribute, matching the
// DatahubEndpoint and PeerPolicy pattern. Handshake facts describe the last
// successful handshake. Upserts are full replaces.
type SVPeer struct {
	Addr    string
	Network string
	Source  string
	State   string

	UserAgent       string
	ProtocolVersion uint32
	Services        uint64
	StartHeight     int32

	FirstSeen     time.Time
	LastAttempt   time.Time
	LastSuccess   time.Time
	NextAttemptAt time.Time

	ConsecutiveFailures int
	HandshakeLatencyMs  int64
}

// Validate reports whether p can be persisted without loss. Every backend
// calls it before writing. Services is checked against MaxInt64 because the
// Postgres, MongoDB and Aerospike backends store it signed, and the value
// comes from an unauthenticated version message.
func (p SVPeer) Validate() error {
	if host, port, err := net.SplitHostPort(p.Addr); err != nil || host == "" || port == "" {
		return fmt.Errorf("%w: addr %q is not host:port", ErrInvalidSVPeer, p.Addr)
	}
	switch {
	case p.Network == "":
		return fmt.Errorf("%w: %s has no network", ErrInvalidSVPeer, p.Addr)
	case !validSVPeerState(p.State):
		return fmt.Errorf("%w: %s has unknown state %q", ErrInvalidSVPeer, p.Addr, p.State)
	case !validSVPeerSource(p.Source):
		return fmt.Errorf("%w: %s has unknown source %q", ErrInvalidSVPeer, p.Addr, p.Source)
	case p.Services > math.MaxInt64:
		return fmt.Errorf("%w: %s services %d exceed storable range", ErrInvalidSVPeer, p.Addr, p.Services)
	case p.ConsecutiveFailures < 0 || p.HandshakeLatencyMs < 0:
		return fmt.Errorf("%w: %s has a negative counter", ErrInvalidSVPeer, p.Addr)
	}
	return nil
}

func validSVPeerState(s string) bool {
	switch s {
	case SVPeerStateUnverified, SVPeerStateReachable, SVPeerStateUnreachable, SVPeerStateIncompatible:
		return true
	}
	return false
}

func validSVPeerSource(s string) bool {
	switch s {
	case SVPeerSourceSeed, SVPeerSourceStatic, SVPeerSourceGossip:
		return true
	}
	return false
}

// UnixMilliOrZero encodes t as Unix milliseconds, with the zero time as 0.
// Backends store SVPeer timestamps this way so "never" round-trips as the
// zero time everywhere instead of as 1970 or 0001.
func UnixMilliOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

// TimeFromUnixMilli is the inverse of UnixMilliOrZero, in UTC.
func TimeFromUnixMilli(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}
