package store

import (
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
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
// successful handshake. Upserts are full replaces. Rows are keyed by Addr
// alone (like the datahub registry), so the same address on two networks is
// one row: a store must not be shared across networks.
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
// comes from an unauthenticated version message. UserAgent is checked for
// the same reason: it is attacker-controlled (read off an unauthenticated
// peer version message), and callers are expected to sanitize it with
// SanitizeUserAgent before storing — Validate then guarantees every backend
// sees identical bytes, because Postgres TEXT rejects a NUL byte or invalid
// UTF-8 outright where encoding/json would silently mangle it instead.
func (p SVPeer) Validate() error {
	host, port, err := net.SplitHostPort(p.Addr)
	if err != nil || host == "" || port == "" {
		return fmt.Errorf("%w: addr %q is not host:port", ErrInvalidSVPeer, p.Addr)
	}
	portNum, err := strconv.ParseUint(port, 10, 16)
	if err != nil || portNum == 0 {
		return fmt.Errorf("%w: addr %q has an invalid port %q", ErrInvalidSVPeer, p.Addr, port)
	}
	switch {
	case p.Network == "":
		return fmt.Errorf("%w: %s has no network", ErrInvalidSVPeer, p.Addr)
	case !validSVPeerState(p.State):
		return fmt.Errorf("%w: %s has unknown state %q", ErrInvalidSVPeer, p.Addr, p.State)
	case !validSVPeerSource(p.Source):
		return fmt.Errorf("%w: %s has unknown source %q", ErrInvalidSVPeer, p.Addr, p.Source)
	case !utf8.ValidString(p.UserAgent) || strings.ContainsRune(p.UserAgent, 0):
		return fmt.Errorf("%w: %s has a non-UTF-8 or NUL-containing user agent", ErrInvalidSVPeer, p.Addr)
	case p.Services > math.MaxInt64:
		return fmt.Errorf("%w: %s services %d exceed storable range", ErrInvalidSVPeer, p.Addr, p.Services)
	case p.ConsecutiveFailures < 0 || p.HandshakeLatencyMs < 0:
		return fmt.Errorf("%w: %s has a negative counter", ErrInvalidSVPeer, p.Addr)
	case p.ConsecutiveFailures > math.MaxInt32:
		// The Postgres column is INTEGER (32-bit); MongoDB and Aerospike
		// store it widened, so Postgres is the binding constraint shared by
		// every backend.
		return fmt.Errorf("%w: %s consecutive failures %d exceed storable range", ErrInvalidSVPeer, p.Addr, p.ConsecutiveFailures)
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

// maxUserAgentLen is go-wire's wire.MaxUserAgentLen: the legacy wire
// protocol's version message caps the user agent at 256 bytes. Duplicated
// here as a constant rather than importing go-wire from the store package.
const maxUserAgentLen = 256

// SanitizeUserAgent makes an unauthenticated peer's user agent string safe
// to store as SVPeer.UserAgent: invalid UTF-8 becomes the replacement rune,
// NUL bytes are stripped, and the result is capped at maxUserAgentLen bytes,
// truncated on a rune boundary so the cut never leaves a dangling partial
// rune that would itself be invalid UTF-8. Callers sanitize before storing;
// Validate is the backstop that rejects anything that still didn't round-trip.
func SanitizeUserAgent(s string) string {
	s = strings.ToValidUTF8(s, "�")
	s = strings.ReplaceAll(s, "\x00", "")
	if len(s) <= maxUserAgentLen {
		return s
	}
	cut := maxUserAgentLen
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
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
