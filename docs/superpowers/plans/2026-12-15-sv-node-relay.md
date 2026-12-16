# SV Node Tracking and Relay Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Track SV nodes on the network in a shared store table and, by default, relay every Teranode-accepted transaction to a pool of SV nodes over the legacy Bitcoin wire protocol.

**Architecture:** A new `svnode/` package wraps Teranode's `services/legacy/peer` (already a dependency at v0.16.1). `svnode.Tracker` runs in `p2p-client` mode, crawls DNS seeds + `addr` gossip and maintains the `sv_peers` store table. `svnode.RelayPool` runs in `propagation` mode, keeps a few outbound peer connections chosen from that table and announces (`inv`) txs that the propagator reports as Teranode-accepted, serving `getdata` from a TTL cache. Relay is best-effort and never changes a tx's status.

**Tech Stack:** Go, `github.com/bsv-blockchain/teranode/services/legacy/peer` + `addrmgr`, `github.com/bsv-blockchain/go-wire`, `github.com/bsv-blockchain/go-chaincfg`, `github.com/bsv-blockchain/go-sdk/transaction`, Prometheus, the four store backends (Pebble, Postgres, MongoDB, Aerospike).

**Spec:** `docs/superpowers/specs/2026-12-15-sv-node-relay-design.md`

**Branch:** `feat/sv-node-relay` (already created; spec commits are on it).

---

## Ground rules for the implementer

- Run `make build`, `go test ./<pkg>/...` and `golangci-lint run ./<pkg>/...` as the tasks say. CI lints with golangci-lint **v2.15.0**; if lint shows stale staticcheck findings, run `golangci-lint cache clean` first.
- Never `git add -A` at the repo root: `worktrees/` holds unrelated checkouts. Add only the files a task names.
- Pebble's conformance suite runs untagged in CI. Postgres (`-tags postgres`), MongoDB (`-tags mongodb`, use `127.0.0.1` under rootless podman) and Aerospike (`-tags integration`) suites need a live server; run them if one is available locally and say so in the commit message if not.
- Test fakes in this repo embed `store.Store` so new interface methods don't break them. Keep doing that.
- Code style: match surrounding comment density; comments explain *why*.

## File map

| File | Responsibility |
|---|---|
| `store/svpeers.go` (new) | `SVPeer` model, states/sources, `Validate`, ms-time helpers |
| `store/svpeers_test.go` (new) | `Validate` tests |
| `store/storetest/svpeers.go` (new) | Shared conformance suite for the three store methods |
| `store/pebble/keys.go`, `store/pebble/svpeers.go` (new), `store/pebble/conformance_test.go` | Pebble backend |
| `store/postgres/schema.sql`, `store/postgres/svpeers.go` (new), `store/postgres/conformance_test.go` | Postgres backend |
| `store/mongodb/docs.go`, `store/mongodb/mongodb.go`, `store/mongodb/indexes.go`, `store/mongodb/svpeers.go` (new), `store/mongodb/conformance_test.go` | MongoDB backend |
| `store/aerospike/aerospike.go`, `store/aerospike/svpeers.go` (new), `store/aerospike/conformance_test.go` | Aerospike backend |
| `store/store.go` | Add the three methods to `store.Store` |
| `config/config.go`, `config/sv_nodes_test.go` (new) | `SVNodesConfig`, defaults, validation |
| `metrics/metrics.go` | SV metrics |
| `svnode/legacy.go`, `svnode/network.go` (new) | Teranode legacy-peer adapters (logger, settings, peer config); chain params, seeds, routability |
| `svnode/fakenode_test.go` (new) | In-process fake SV node used by probe and relay tests |
| `svnode/probe.go` | One-shot handshake + `getaddr` probe |
| `svnode/state.go` | Pure crawl state machine: probe outcome → row, backoff, prune |
| `svnode/tracker.go` | Discovery service (runs in p2p-client) |
| `svnode/txcache.go`, `svnode/convert.go`, `svnode/select.go` | Relay building blocks: TTL cache, EF→standard conversion, peer selection |
| `svnode/relay.go` | Relay service (runs in propagation) |
| `services/propagation/relay.go` (new), `services/propagation/propagator.go` | `Relayer` hook after Teranode broadcast |
| `app/app.go` | Wire tracker + relay pool into `BuildServices` |
| `services/api_server/handlers.go`, `services/api_server/handlers_health_test.go` | `/health` `sv_nodes` block |
| `config.example.yaml`, `docs/sv-nodes.md` (new) | Operator docs |

---

### Task 1: `SVPeer` model and validation

**Files:**
- Create: `store/svpeers.go`
- Test: `store/svpeers_test.go`

- [ ] **Step 1: Write the failing test**

```go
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./store/ -run 'TestSVPeerValidate|TestUnixMilliHelpers' -v`
Expected: FAIL — `undefined: SVPeer`.

- [ ] **Step 3: Write minimal implementation**

`store/svpeers.go`:

```go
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
```

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./store/ -run 'TestSVPeerValidate|TestUnixMilliHelpers' -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add store/svpeers.go store/svpeers_test.go
git commit -m "feat(store): add SVPeer model for tracked SV nodes"
```

---

### Task 2: Shared `sv_peers` conformance suite

**Files:**
- Create: `store/storetest/svpeers.go`

- [ ] **Step 1: Write the suite**

```go
package storetest

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/bsv-blockchain/broadcaster/store"
)

// SVPeerBackend is the slice of store.Store the sv_peers suite drives.
type SVPeerBackend interface {
	UpsertSVPeer(ctx context.Context, p store.SVPeer) error
	ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error)
	DeleteSVPeers(ctx context.Context, addrs []string) error
}

// RunSVPeerSuite asserts the sv_peers contract the svnode tracker and relay
// pool rely on: every field round-trips (timestamps at millisecond
// precision, zero times stay zero), upsert is a full replace, list filters
// by network, delete removes only the named rows and ignores unknown ones,
// and invalid rows are refused with store.ErrInvalidSVPeer.
//
// Networks and addresses are unique per run so the suite can share a live
// database with other runs.
func RunSVPeerSuite(t *testing.T, newBackend func(t *testing.T) SVPeerBackend) {
	t.Helper()
	b := newBackend(t)
	ctx := context.Background()
	run := time.Now().UnixNano()
	network := fmt.Sprintf("svtest-%d", run)
	other := network + "-other"
	now := time.Now().Truncate(time.Millisecond).UTC()
	addr := func(last int) string {
		return fmt.Sprintf("10.%d.%d.%d:8333", run%200, (run/200)%200, last)
	}

	full := store.SVPeer{
		Addr: addr(1), Network: network, Source: store.SVPeerSourceGossip, State: store.SVPeerStateReachable,
		UserAgent: "/Bitcoin SV:1.1.0/", ProtocolVersion: 70016, Services: 0x25, StartHeight: 900000,
		FirstSeen: now.Add(-time.Hour), LastAttempt: now, LastSuccess: now, NextAttemptAt: now.Add(30 * time.Minute),
		HandshakeLatencyMs: 42,
	}
	minimal := store.SVPeer{Addr: addr(2), Network: network, Source: store.SVPeerSourceSeed, State: store.SVPeerStateUnverified, FirstSeen: now}
	elsewhere := store.SVPeer{Addr: addr(3), Network: other, Source: store.SVPeerSourceStatic, State: store.SVPeerStateUnverified, FirstSeen: now}

	t.Cleanup(func() { _ = b.DeleteSVPeers(context.Background(), []string{full.Addr, minimal.Addr, elsewhere.Addr}) })
	for _, p := range []store.SVPeer{full, minimal, elsewhere} {
		if err := b.UpsertSVPeer(ctx, p); err != nil {
			t.Fatalf("upsert %s: %v", p.Addr, err)
		}
	}

	got := listByAddr(t, b, network)
	if len(got) != 2 {
		t.Fatalf("list %s returned %d rows, want 2: %+v", network, len(got), got)
	}
	assertSVPeerEqual(t, got[full.Addr], full)
	assertSVPeerEqual(t, got[minimal.Addr], minimal)

	// Upsert is a full replace: cleared fields must come back cleared.
	full.State = store.SVPeerStateUnreachable
	full.ConsecutiveFailures = 3
	full.UserAgent = ""
	full.LastSuccess = time.Time{}
	if err := b.UpsertSVPeer(ctx, full); err != nil {
		t.Fatalf("replace: %v", err)
	}
	assertSVPeerEqual(t, listByAddr(t, b, network)[full.Addr], full)

	if err := b.DeleteSVPeers(ctx, []string{minimal.Addr, "10.255.255.255:1"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	got = listByAddr(t, b, network)
	if _, ok := got[minimal.Addr]; ok || len(got) != 1 {
		t.Fatalf("after delete got %+v, want only %s", got, full.Addr)
	}

	if o := listByAddr(t, b, other); len(o) != 1 || o[elsewhere.Addr].Addr == "" {
		t.Fatalf("list %s = %+v, want only %s", other, o, elsewhere.Addr)
	}

	bad := store.SVPeer{Addr: "no-port", Network: network, Source: store.SVPeerSourceSeed, State: store.SVPeerStateUnverified}
	if err := b.UpsertSVPeer(ctx, bad); !errors.Is(err, store.ErrInvalidSVPeer) {
		t.Fatalf("invalid upsert error = %v, want ErrInvalidSVPeer", err)
	}
}

func listByAddr(t *testing.T, b SVPeerBackend, network string) map[string]store.SVPeer {
	t.Helper()
	rows, err := b.ListSVPeers(context.Background(), network)
	if err != nil {
		t.Fatalf("list %s: %v", network, err)
	}
	out := make(map[string]store.SVPeer, len(rows))
	for _, r := range rows {
		out[r.Addr] = r
	}
	return out
}

func assertSVPeerEqual(t *testing.T, got, want store.SVPeer) {
	t.Helper()
	times := [][3]any{
		{"FirstSeen", got.FirstSeen, want.FirstSeen},
		{"LastAttempt", got.LastAttempt, want.LastAttempt},
		{"LastSuccess", got.LastSuccess, want.LastSuccess},
		{"NextAttemptAt", got.NextAttemptAt, want.NextAttemptAt},
	}
	for _, tc := range times {
		g, w := tc[1].(time.Time), tc[2].(time.Time)
		if g.IsZero() != w.IsZero() || !g.Equal(w) {
			t.Errorf("%s %s = %v, want %v", want.Addr, tc[0], g, w)
		}
	}
	got.FirstSeen, got.LastAttempt, got.LastSuccess, got.NextAttemptAt = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	want.FirstSeen, want.LastAttempt, want.LastSuccess, want.NextAttemptAt = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	if got != want {
		t.Errorf("row mismatch:\n got  %+v\n want %+v", got, want)
	}
}
```

- [ ] **Step 2: Verify it compiles**

Run: `go vet ./store/storetest/`
Expected: no output (exit 0).

- [ ] **Step 3: Commit**

```bash
git add store/storetest/svpeers.go
git commit -m "test(store): add sv_peers conformance suite"
```

---

### Task 3: Pebble backend

**Files:**
- Modify: `store/pebble/keys.go` (const block near `prefixPeerPolicy`, key helpers near `peerPolicyKey`)
- Create: `store/pebble/svpeers.go`
- Modify: `store/pebble/conformance_test.go` (append a test)

- [ ] **Step 1: Write the failing test** — append to `store/pebble/conformance_test.go`:

```go
// sv_peers: the table the svnode tracker writes and every relay pool reads.
func TestSVPeers_Conformance(t *testing.T) {
	storetest.RunSVPeerSuite(t, func(t *testing.T) storetest.SVPeerBackend {
		t.Helper()
		return newTestStore(t)
	})
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go test ./store/pebble/ -run TestSVPeers_Conformance`
Expected: FAIL to compile — `*Store does not implement storetest.SVPeerBackend (missing method DeleteSVPeers)`.

- [ ] **Step 3: Implement**

In `store/pebble/keys.go` add to the const block after `prefixPeerPolicy = "pp:"`:

```go
	prefixSVPeer     = "svp:"
```

and after `peerPolicyPrefix()`:

```go
func svPeerKey(addr string) []byte { return []byte(prefixSVPeer + addr) }
func svPeerPrefix() []byte         { return []byte(prefixSVPeer) }
```

Create `store/pebble/svpeers.go`:

```go
package pebble

import (
	"context"
	"encoding/json"

	pebbledb "github.com/cockroachdb/pebble"

	"github.com/bsv-blockchain/broadcaster/store"
)

// storedSVPeer is the JSON value under svp:<addr>. Times are Unix ms with 0
// meaning "never", the encoding every backend shares (store.UnixMilliOrZero).
type storedSVPeer struct {
	Addr                string `json:"addr"`
	Network             string `json:"network"`
	Source              string `json:"source"`
	State               string `json:"state"`
	UserAgent           string `json:"user_agent"`
	ProtocolVersion     uint32 `json:"protocol_version"`
	Services            uint64 `json:"services"`
	StartHeight         int32  `json:"start_height"`
	FirstSeenMs         int64  `json:"first_seen_ms"`
	LastAttemptMs       int64  `json:"last_attempt_ms"`
	LastSuccessMs       int64  `json:"last_success_ms"`
	NextAttemptMs       int64  `json:"next_attempt_ms"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	HandshakeLatencyMs  int64  `json:"handshake_latency_ms"`
}

func (s *Store) UpsertSVPeer(ctx context.Context, p store.SVPeer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.Validate(); err != nil {
		return err
	}
	payload, err := json.Marshal(storedSVPeer{
		Addr: p.Addr, Network: p.Network, Source: p.Source, State: p.State,
		UserAgent: p.UserAgent, ProtocolVersion: p.ProtocolVersion, Services: p.Services, StartHeight: p.StartHeight,
		FirstSeenMs:         store.UnixMilliOrZero(p.FirstSeen),
		LastAttemptMs:       store.UnixMilliOrZero(p.LastAttempt),
		LastSuccessMs:       store.UnixMilliOrZero(p.LastSuccess),
		NextAttemptMs:       store.UnixMilliOrZero(p.NextAttemptAt),
		ConsecutiveFailures: p.ConsecutiveFailures,
		HandshakeLatencyMs:  p.HandshakeLatencyMs,
	})
	if err != nil {
		return err
	}
	return s.db.Set(svPeerKey(p.Addr), payload, s.writeOpts)
}

func (s *Store) ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefix := svPeerPrefix()
	iter, err := s.db.NewIter(&pebbledb.IterOptions{LowerBound: prefix, UpperBound: endOfPrefix(prefix)})
	if err != nil {
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	var out []store.SVPeer
	for iter.First(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		var row storedSVPeer
		if err := json.Unmarshal(iter.Value(), &row); err != nil || row.Network != network {
			continue
		}
		out = append(out, store.SVPeer{
			Addr: row.Addr, Network: row.Network, Source: row.Source, State: row.State,
			UserAgent: row.UserAgent, ProtocolVersion: row.ProtocolVersion, Services: row.Services, StartHeight: row.StartHeight,
			FirstSeen:           store.TimeFromUnixMilli(row.FirstSeenMs),
			LastAttempt:         store.TimeFromUnixMilli(row.LastAttemptMs),
			LastSuccess:         store.TimeFromUnixMilli(row.LastSuccessMs),
			NextAttemptAt:       store.TimeFromUnixMilli(row.NextAttemptMs),
			ConsecutiveFailures: row.ConsecutiveFailures,
			HandshakeLatencyMs:  row.HandshakeLatencyMs,
		})
	}
	return out, iter.Error()
}

func (s *Store) DeleteSVPeers(ctx context.Context, addrs []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(addrs) == 0 {
		return nil
	}
	b := s.db.NewBatch()
	defer func() { _ = b.Close() }()
	for _, a := range addrs {
		if err := b.Delete(svPeerKey(a), nil); err != nil {
			return err
		}
	}
	return b.Commit(s.writeOpts)
}
```

Check the pebble import alias used in `store/pebble/pebble.go` (`pebbledb`) and match it if it differs.

- [ ] **Step 4: Run test to verify it passes**

Run: `go test ./store/pebble/ -run TestSVPeers_Conformance -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add store/pebble/keys.go store/pebble/svpeers.go store/pebble/conformance_test.go
git commit -m "feat(store/pebble): persist sv_peers"
```

---

### Task 4: Postgres backend

**Files:**
- Modify: `store/postgres/schema.sql` (append after the `peer_policies` block, before `api_keys`)
- Create: `store/postgres/svpeers.go`
- Modify: `store/postgres/conformance_test.go` (append)

- [ ] **Step 1: Write the failing test** — append to `store/postgres/conformance_test.go`:

```go
func TestSVPeers_Conformance(t *testing.T) {
	storetest.RunSVPeerSuite(t, func(t *testing.T) storetest.SVPeerBackend {
		t.Helper()
		return newTestStore(t)
	})
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `go vet -tags postgres ./store/postgres/`
Expected: FAIL — `*Store does not implement storetest.SVPeerBackend`.

- [ ] **Step 3: Implement**

Append to `store/postgres/schema.sql` after the `ALTER TABLE peer_policies ...` lines:

```sql
-- SV nodes tracked by the svnode crawler (p2p-client) and read by every
-- propagation pod's relay pool. Times are Unix ms, 0 = never, the encoding
-- every backend shares.
CREATE TABLE IF NOT EXISTS sv_peers (
    addr                 TEXT PRIMARY KEY,
    network              TEXT NOT NULL,
    source               TEXT NOT NULL,
    state                TEXT NOT NULL,
    user_agent           TEXT NOT NULL DEFAULT '',
    protocol_version     BIGINT NOT NULL DEFAULT 0,
    services             BIGINT NOT NULL DEFAULT 0,
    start_height         INTEGER NOT NULL DEFAULT 0,
    first_seen_ms        BIGINT NOT NULL DEFAULT 0,
    last_attempt_ms      BIGINT NOT NULL DEFAULT 0,
    last_success_ms      BIGINT NOT NULL DEFAULT 0,
    next_attempt_ms      BIGINT NOT NULL DEFAULT 0,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    handshake_latency_ms BIGINT NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_svp_network ON sv_peers(network);
```

Create `store/postgres/svpeers.go`:

```go
package postgres

import (
	"context"
	"fmt"

	"github.com/bsv-blockchain/broadcaster/store"
)

func (s *Store) UpsertSVPeer(ctx context.Context, p store.SVPeer) error {
	if err := p.Validate(); err != nil {
		return err
	}
	const q = `
INSERT INTO sv_peers (addr, network, source, state, user_agent, protocol_version, services, start_height,
    first_seen_ms, last_attempt_ms, last_success_ms, next_attempt_ms, consecutive_failures, handshake_latency_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
ON CONFLICT (addr) DO UPDATE SET
    network = EXCLUDED.network,
    source = EXCLUDED.source,
    state = EXCLUDED.state,
    user_agent = EXCLUDED.user_agent,
    protocol_version = EXCLUDED.protocol_version,
    services = EXCLUDED.services,
    start_height = EXCLUDED.start_height,
    first_seen_ms = EXCLUDED.first_seen_ms,
    last_attempt_ms = EXCLUDED.last_attempt_ms,
    last_success_ms = EXCLUDED.last_success_ms,
    next_attempt_ms = EXCLUDED.next_attempt_ms,
    consecutive_failures = EXCLUDED.consecutive_failures,
    handshake_latency_ms = EXCLUDED.handshake_latency_ms`
	services := int64(p.Services) //nolint:gosec // bounded by SVPeer.Validate
	if _, err := s.pool.Exec(ctx, q, p.Addr, p.Network, p.Source, p.State, p.UserAgent, int64(p.ProtocolVersion), services, p.StartHeight,
		store.UnixMilliOrZero(p.FirstSeen), store.UnixMilliOrZero(p.LastAttempt), store.UnixMilliOrZero(p.LastSuccess),
		store.UnixMilliOrZero(p.NextAttemptAt), p.ConsecutiveFailures, p.HandshakeLatencyMs); err != nil {
		return fmt.Errorf("upsert sv peer %s: %w", p.Addr, err)
	}
	return nil
}

func (s *Store) ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error) {
	const q = `SELECT addr, network, source, state, user_agent, protocol_version, services, start_height,
       first_seen_ms, last_attempt_ms, last_success_ms, next_attempt_ms, consecutive_failures, handshake_latency_ms
FROM sv_peers WHERE network = $1`
	rows, err := s.pool.Query(ctx, q, network)
	if err != nil {
		return nil, fmt.Errorf("list sv peers: %w", err)
	}
	defer rows.Close()
	var out []store.SVPeer
	for rows.Next() {
		var (
			p                                    store.SVPeer
			proto, services                      int64
			firstMs, attemptMs, successMs, nextMs int64
		)
		if err := rows.Scan(&p.Addr, &p.Network, &p.Source, &p.State, &p.UserAgent, &proto, &services, &p.StartHeight,
			&firstMs, &attemptMs, &successMs, &nextMs, &p.ConsecutiveFailures, &p.HandshakeLatencyMs); err != nil {
			return nil, fmt.Errorf("scan sv peer: %w", err)
		}
		p.ProtocolVersion = uint32(proto) //nolint:gosec // written from a uint32
		p.Services = uint64(services)     //nolint:gosec // stored non-negative
		p.FirstSeen = store.TimeFromUnixMilli(firstMs)
		p.LastAttempt = store.TimeFromUnixMilli(attemptMs)
		p.LastSuccess = store.TimeFromUnixMilli(successMs)
		p.NextAttemptAt = store.TimeFromUnixMilli(nextMs)
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iter sv peers: %w", err)
	}
	return out, nil
}

func (s *Store) DeleteSVPeers(ctx context.Context, addrs []string) error {
	if len(addrs) == 0 {
		return nil
	}
	if _, err := s.pool.Exec(ctx, `DELETE FROM sv_peers WHERE addr = ANY($1)`, addrs); err != nil {
		return fmt.Errorf("delete sv peers: %w", err)
	}
	return nil
}
```

- [ ] **Step 4: Run tests**

Run: `go vet -tags postgres ./store/postgres/ && go test ./store/postgres/` (untagged: schema tests) and, if a Postgres is available, `go test -tags postgres -run 'TestSVPeers_Conformance|TestSchema' ./store/postgres/ -v`.
Expected: vet clean; untagged tests PASS; tagged conformance PASS when a DB is available.

- [ ] **Step 5: Commit**

```bash
git add store/postgres/schema.sql store/postgres/svpeers.go store/postgres/conformance_test.go
git commit -m "feat(store/postgres): persist sv_peers"
```

---

### Task 5: MongoDB backend

**Files:**
- Modify: `store/mongodb/docs.go` (collection const block; add doc type)
- Modify: `store/mongodb/mongodb.go` (`Store` struct field near `peers`, constructor near `peers: db.Collection(collPeerPolicies)`)
- Modify: `store/mongodb/indexes.go` (index name const block; index list near `{s.peers, ...}`)
- Create: `store/mongodb/svpeers.go`
- Modify: `store/mongodb/conformance_test.go` (append)

- [ ] **Step 1: Write the failing test** — append to `store/mongodb/conformance_test.go`:

```go
func TestSVPeers_Conformance(t *testing.T) {
	storetest.RunSVPeerSuite(t, func(t *testing.T) storetest.SVPeerBackend { return newTestStore(t) })
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `go vet -tags mongodb ./store/mongodb/`
Expected: FAIL — missing method `DeleteSVPeers`.

- [ ] **Step 3: Implement**

`store/mongodb/docs.go` — add to the collection const block:

```go
	collSVPeers          = "sv_peers"
```

and after `peerPolicyDoc.toModel`:

```go
// svPeerDoc is the sv_peers collection document. Times are Unix ms with 0 =
// never, the encoding every backend shares.
type svPeerDoc struct {
	Addr                string `bson:"_id"`
	Network             string `bson:"network"`
	Source              string `bson:"source"`
	State               string `bson:"state"`
	UserAgent           string `bson:"user_agent"`
	ProtocolVersion     int64  `bson:"protocol_version"`
	Services            int64  `bson:"services"`
	StartHeight         int32  `bson:"start_height"`
	FirstSeenMs         int64  `bson:"first_seen_ms"`
	LastAttemptMs       int64  `bson:"last_attempt_ms"`
	LastSuccessMs       int64  `bson:"last_success_ms"`
	NextAttemptMs       int64  `bson:"next_attempt_ms"`
	ConsecutiveFailures int    `bson:"consecutive_failures"`
	HandshakeLatencyMs  int64  `bson:"handshake_latency_ms"`
}

func svPeerToDoc(p store.SVPeer) svPeerDoc {
	return svPeerDoc{
		Addr: p.Addr, Network: p.Network, Source: p.Source, State: p.State, UserAgent: p.UserAgent,
		ProtocolVersion: int64(p.ProtocolVersion),
		Services:        int64(p.Services), //nolint:gosec // bounded by SVPeer.Validate
		StartHeight:     p.StartHeight,
		FirstSeenMs:     store.UnixMilliOrZero(p.FirstSeen),
		LastAttemptMs:   store.UnixMilliOrZero(p.LastAttempt),
		LastSuccessMs:   store.UnixMilliOrZero(p.LastSuccess),
		NextAttemptMs:   store.UnixMilliOrZero(p.NextAttemptAt),
		ConsecutiveFailures: p.ConsecutiveFailures,
		HandshakeLatencyMs:  p.HandshakeLatencyMs,
	}
}

func (d svPeerDoc) toModel() store.SVPeer {
	return store.SVPeer{
		Addr: d.Addr, Network: d.Network, Source: d.Source, State: d.State, UserAgent: d.UserAgent,
		ProtocolVersion: uint32(d.ProtocolVersion), //nolint:gosec // written from a uint32
		Services:        u64(d.Services),
		StartHeight:     d.StartHeight,
		FirstSeen:       store.TimeFromUnixMilli(d.FirstSeenMs),
		LastAttempt:     store.TimeFromUnixMilli(d.LastAttemptMs),
		LastSuccess:     store.TimeFromUnixMilli(d.LastSuccessMs),
		NextAttemptAt:   store.TimeFromUnixMilli(d.NextAttemptMs),
		ConsecutiveFailures: d.ConsecutiveFailures,
		HandshakeLatencyMs:  d.HandshakeLatencyMs,
	}
}
```

`store/mongodb/mongodb.go` — add the field after `peers *mongo.Collection`:

```go
	svPeers   *mongo.Collection
```

and in the constructor after `peers: db.Collection(collPeerPolicies),`:

```go
		svPeers:   db.Collection(collSVPeers),
```

`store/mongodb/indexes.go` — add `idxSVPNetwork = "svp_network"` to the index-name const block, and after the `{s.peers, ...}` entry:

```go
		{s.svPeers, []mongo.IndexModel{
			idx(idxSVPNetwork, bson.D{{Key: fNetwork, Value: 1}}),
		}},
```

Create `store/mongodb/svpeers.go`:

```go
package mongodb

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/bsv-blockchain/broadcaster/store"
)

// UpsertSVPeer implements store.Store as a full-document replace.
func (s *Store) UpsertSVPeer(ctx context.Context, p store.SVPeer) error {
	if err := p.Validate(); err != nil {
		return err
	}
	d := svPeerToDoc(p)
	err := s.withDupKeyRetry(ctx, func(octx context.Context) error {
		_, err := s.svPeers.ReplaceOne(octx, idFilter(p.Addr), d, options.Replace().SetUpsert(true))
		return err
	})
	if err != nil {
		return fmt.Errorf("upsert sv peer %s: %w", p.Addr, err)
	}
	return nil
}

// ListSVPeers implements store.Store.
func (s *Store) ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error) {
	qctx, cancel := s.queryCtx(ctx)
	defer cancel()
	cur, err := s.svPeers.Find(qctx, doc(kv(fNetwork, network)))
	if err != nil {
		return nil, fmt.Errorf("list sv peers: %w", err)
	}
	var docs []svPeerDoc
	if err := cur.All(qctx, &docs); err != nil {
		return nil, fmt.Errorf("list sv peers: %w", err)
	}
	out := make([]store.SVPeer, 0, len(docs))
	for _, d := range docs {
		out = append(out, d.toModel())
	}
	return out, nil
}

// DeleteSVPeers implements store.Store.
func (s *Store) DeleteSVPeers(ctx context.Context, addrs []string) error {
	if len(addrs) == 0 {
		return nil
	}
	octx, cancel := s.opCtx(ctx)
	defer cancel()
	if _, err := s.svPeers.DeleteMany(octx, doc(kv(fID, doc(kv(opIn, addrs))))); err != nil {
		return fmt.Errorf("delete sv peers: %w", err)
	}
	return nil
}
```

- [ ] **Step 4: Run tests**

Run: `go vet -tags mongodb ./store/mongodb/ && go test ./store/mongodb/` and, with a local mongod, `go test -tags mongodb -run TestSVPeers_Conformance ./store/mongodb/ -v`.
Expected: vet clean; PASS.

- [ ] **Step 5: Commit**

```bash
git add store/mongodb/docs.go store/mongodb/mongodb.go store/mongodb/indexes.go store/mongodb/svpeers.go store/mongodb/conformance_test.go
git commit -m "feat(store/mongodb): persist sv_peers"
```

---

### Task 6: Aerospike backend

**Files:**
- Modify: `store/aerospike/aerospike.go` (set-name const block)
- Create: `store/aerospike/svpeers.go`
- Modify: `store/aerospike/conformance_test.go` (append)

- [ ] **Step 1: Write the failing test** — append to `store/aerospike/conformance_test.go`:

```go
func TestSVPeers_Conformance(t *testing.T) {
	storetest.RunSVPeerSuite(t, func(t *testing.T) storetest.SVPeerBackend {
		t.Helper()
		return integrationStore(t)
	})
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `go vet -tags integration ./store/aerospike/`
Expected: FAIL — missing method `DeleteSVPeers`.

- [ ] **Step 3: Implement**

In the set-name const block of `store/aerospike/aerospike.go` add (the `arcade_` prefix matches the sibling sets):

```go
	setSVPeers          = "arcade_sv_peers"
```

Create `store/aerospike/svpeers.go` (bin names must stay ≤ 15 bytes):

```go
package aerospike

import (
	"context"
	"fmt"

	aero "github.com/aerospike/aerospike-client-go/v8"

	"github.com/bsv-blockchain/broadcaster/store"
)

func (s *Store) UpsertSVPeer(ctx context.Context, p store.SVPeer) error {
	if err := p.Validate(); err != nil {
		return err
	}
	key, err := s.key(setSVPeers, p.Addr)
	if err != nil {
		return err
	}
	bins := aero.BinMap{
		"addr":         p.Addr,
		"network":      p.Network,
		"source":       p.Source,
		"state":        p.State,
		"ua":           p.UserAgent,
		"proto_ver":    int64(p.ProtocolVersion),
		"services":     int64(p.Services), //nolint:gosec // bounded by SVPeer.Validate
		"start_ht":     int64(p.StartHeight),
		"first_seen":   store.UnixMilliOrZero(p.FirstSeen),
		"last_attempt": store.UnixMilliOrZero(p.LastAttempt),
		"last_success": store.UnixMilliOrZero(p.LastSuccess),
		"next_attempt": store.UnixMilliOrZero(p.NextAttemptAt),
		"fails":        int64(p.ConsecutiveFailures),
		"hs_lat_ms":    p.HandshakeLatencyMs,
	}
	return s.client.Put(s.writePolicy(ctx), key, bins)
}

// ListSVPeers scans the set and filters by network. Cardinality is bounded by
// sv_nodes.crawler.max_tracked (default 5000), so no pagination.
func (s *Store) ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stmt := aero.NewStatement(s.namespace, setSVPeers)
	rs, err := s.client.Query(s.queryPolicy(ctx), stmt)
	if rs != nil {
		defer func() { _ = rs.Close() }()
	}
	if err != nil {
		return nil, fmt.Errorf("query sv peers: %w", err)
	}
	var out []store.SVPeer
	for {
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case rec, ok := <-rs.Results():
			if !ok {
				return out, nil
			}
			if rec.Err != nil {
				return out, rec.Err
			}
			r := rec.Record
			p := store.SVPeer{
				Addr: getString(r, "addr"), Network: getString(r, "network"),
				Source: getString(r, "source"), State: getString(r, "state"), UserAgent: getString(r, "ua"),
				ProtocolVersion:     uint32(getInt64(r, "proto_ver")), //nolint:gosec // written from a uint32
				Services:            uint64(getInt64(r, "services")),  //nolint:gosec // stored non-negative
				StartHeight:         int32(getInt64(r, "start_ht")),   //nolint:gosec // written from an int32
				FirstSeen:           store.TimeFromUnixMilli(getInt64(r, "first_seen")),
				LastAttempt:         store.TimeFromUnixMilli(getInt64(r, "last_attempt")),
				LastSuccess:         store.TimeFromUnixMilli(getInt64(r, "last_success")),
				NextAttemptAt:       store.TimeFromUnixMilli(getInt64(r, "next_attempt")),
				ConsecutiveFailures: int(getInt64(r, "fails")),
				HandshakeLatencyMs:  getInt64(r, "hs_lat_ms"),
			}
			if p.Addr != "" && p.Network == network {
				out = append(out, p)
			}
		}
	}
}

func (s *Store) DeleteSVPeers(ctx context.Context, addrs []string) error {
	for _, a := range addrs {
		key, err := s.key(setSVPeers, a)
		if err != nil {
			return err
		}
		if _, err := s.client.Delete(s.writePolicy(ctx), key); err != nil {
			return fmt.Errorf("delete sv peer %s: %w", a, err)
		}
	}
	return nil
}
```

Use the same aerospike import path/alias as the top of `store/aerospike/aerospike.go` (check the `aero` import line and match its major version).

- [ ] **Step 4: Run tests**

Run: `go vet -tags integration ./store/aerospike/ && go test ./store/aerospike/` and, with a live Aerospike on localhost:3200, `go test -tags integration -run TestSVPeers_Conformance ./store/aerospike/ -v`.
Expected: vet clean; PASS.

- [ ] **Step 5: Commit**

```bash
git add store/aerospike/aerospike.go store/aerospike/svpeers.go store/aerospike/conformance_test.go
git commit -m "feat(store/aerospike): persist sv_peers"
```

---

### Task 7: Add the methods to `store.Store`

**Files:**
- Modify: `store/store.go` (interface, after `ListPeerPolicies`)

- [ ] **Step 1: Add to the interface**, directly after the `ListPeerPolicies` method:

```go
	// UpsertSVPeer writes one tracked SV node, keyed by Addr, as a full
	// replace. Written by the svnode crawler in p2p-client. Rows that fail
	// SVPeer.Validate are refused with ErrInvalidSVPeer.
	UpsertSVPeer(ctx context.Context, p SVPeer) error

	// ListSVPeers returns every tracked SV node on the given network. Read by
	// the crawler at startup, by each propagation pod's relay pool to choose
	// peers, and by api-server /health for counts by state.
	ListSVPeers(ctx context.Context, network string) ([]SVPeer, error)

	// DeleteSVPeers removes the named rows; unknown addrs are ignored. Used by
	// the crawler to prune long-unreachable peers.
	DeleteSVPeers(ctx context.Context, addrs []string) error
```

- [ ] **Step 2: Build everything, including tagged packages**

Run: `make build && go vet -tags 'postgres mongodb integration' ./store/... && go vet ./...`
Expected: exit 0. If a non-test type fails to satisfy `store.Store`, it is a wrapper that must forward the three methods to its inner store — add forwarding methods in the same style as its `ListPeerPolicies`.

- [ ] **Step 3: Run the store tests**

Run: `go test ./store/...`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add store/store.go
git commit -m "feat(store): expose sv_peers on store.Store"
```

---

### Task 8: `sv_nodes` configuration

**Files:**
- Modify: `config/config.go` (Config struct, new types after `P2PConfig`, `setDefaults`, `validate`)
- Create: `config/sv_nodes_test.go`

- [ ] **Step 1: Write the failing tests**

```go
package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

func TestLoad_SVNodesDefaults(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)
	cfgFile := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgFile, []byte("kafka:\n  backend: memory\nstore:\n  backend: pebble\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := &cobra.Command{}
	BindFlags(cmd)
	if err := cmd.Flags().Set("config", cfgFile); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cmd)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	sv := cfg.SVNodes
	if !sv.Enabled {
		t.Error("sv_nodes.enabled should default to true")
	}
	if sv.Crawler.Workers != 16 || sv.Crawler.ReprobeIntervalSeconds != 1800 || sv.Crawler.MaxBackoffSeconds != 86400 ||
		sv.Crawler.PruneAfterHours != 168 || sv.Crawler.MaxTracked != 5000 {
		t.Errorf("crawler defaults = %+v", sv.Crawler)
	}
	if sv.Relay.Peers != 8 || sv.Relay.QueueSize != 1000 || sv.Relay.CacheTTLSeconds != 120 || sv.Relay.CacheMaxBytes != 64<<20 {
		t.Errorf("relay defaults = %+v", sv.Relay)
	}
}

func validSVNodes() SVNodesConfig {
	return SVNodesConfig{
		Enabled: true,
		Crawler: SVCrawlerConfig{Workers: 16, ReprobeIntervalSeconds: 1800, MaxBackoffSeconds: 86400, PruneAfterHours: 168, MaxTracked: 5000},
		Relay:   SVRelayConfig{Peers: 8, QueueSize: 1000, CacheTTLSeconds: 120, CacheMaxBytes: 64 << 20},
	}
}

func TestValidate_SVNodes(t *testing.T) {
	cases := map[string]struct {
		mutate  func(*SVNodesConfig)
		wantErr bool
	}{
		"defaults":             {func(*SVNodesConfig) {}, false},
		"disabled ignores bad": {func(s *SVNodesConfig) { s.Enabled = false; s.Crawler.Workers = 0 }, false},
		"static host:port":     {func(s *SVNodesConfig) { s.StaticPeers = []string{"sv.example.com:8333", "203.0.113.1:8333"} }, false},
		"static without port":  {func(s *SVNodesConfig) { s.StaticPeers = []string{"sv.example.com"} }, true},
		"zero workers":         {func(s *SVNodesConfig) { s.Crawler.Workers = 0 }, true},
		"negative relay peers": {func(s *SVNodesConfig) { s.Relay.Peers = -1 }, true},
		"zero queue":           {func(s *SVNodesConfig) { s.Relay.QueueSize = 0 }, true},
		"zero cache ttl":       {func(s *SVNodesConfig) { s.Relay.CacheTTLSeconds = 0 }, true},
		"zero max tracked":     {func(s *SVNodesConfig) { s.Crawler.MaxTracked = 0 }, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := baseValidConfig()
			cfg.SVNodes = validSVNodes()
			tc.mutate(&cfg.SVNodes)
			err := validate(cfg)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validate() = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
```

- [ ] **Step 2: Run to verify failure**

Run: `go test ./config/ -run 'SVNodes' -v`
Expected: FAIL — `cfg.SVNodes undefined`.

- [ ] **Step 3: Implement**

In `Config`, after `P2P P2PConfig ...`:

```go
	SVNodes       SVNodesConfig       `mapstructure:"sv_nodes"`
```

After the `P2PConfig` type:

```go
// SVNodesConfig controls SV node tracking and relay (svnode package). The
// tracker runs in p2p-client mode and crawls DNS seeds plus addr gossip into
// the shared sv_peers table; the relay pool runs in propagation mode and
// announces every Teranode-accepted tx to Relay.Peers SV nodes. Relay is
// best-effort: it never changes a tx's status.
type SVNodesConfig struct {
	Enabled bool `mapstructure:"enabled"`
	// StaticPeers are host:port SV nodes that are always tracked, never
	// pruned, and dialled directly when the sv_peers table is empty (e.g. no
	// p2p-client deployed).
	StaticPeers []string `mapstructure:"static_peers"`
	// DNSSeeds overrides the network's go-chaincfg DNS seeds when set.
	DNSSeeds []string `mapstructure:"dns_seeds"`
	// AllowPrivate admits private/loopback addresses from seeds and gossip
	// (regtest, labs). Off in production: gossip is unauthenticated.
	AllowPrivate bool            `mapstructure:"allow_private"`
	Crawler      SVCrawlerConfig `mapstructure:"crawler"`
	Relay        SVRelayConfig   `mapstructure:"relay"`
}

// SVCrawlerConfig tunes the svnode tracker's probe loop.
type SVCrawlerConfig struct {
	Workers                int `mapstructure:"workers"`
	ReprobeIntervalSeconds int `mapstructure:"reprobe_interval_seconds"`
	MaxBackoffSeconds      int `mapstructure:"max_backoff_seconds"`
	PruneAfterHours        int `mapstructure:"prune_after_hours"`
	MaxTracked             int `mapstructure:"max_tracked"`
}

// SVRelayConfig tunes each propagation pod's relay pool.
type SVRelayConfig struct {
	// Peers is the number of outbound SV connections per pod; 0 disables
	// relay in this pod while leaving tracking on.
	Peers int `mapstructure:"peers"`
	// QueueSize is the number of accepted-tx batches buffered for relay;
	// a full queue drops the batch rather than slowing propagation.
	QueueSize       int `mapstructure:"queue_size"`
	CacheTTLSeconds int `mapstructure:"cache_ttl_seconds"`
	CacheMaxBytes   int `mapstructure:"cache_max_bytes"`
}
```

In `setDefaults()`, after the `p2p.*` defaults:

```go
	viper.SetDefault("sv_nodes.enabled", true)
	// Slice keys need a default too, or AutomaticEnv never binds
	// BSV_BROADCASTER_SV_NODES_STATIC_PEERS / _DNS_SEEDS.
	viper.SetDefault("sv_nodes.static_peers", []string{})
	viper.SetDefault("sv_nodes.dns_seeds", []string{})
	viper.SetDefault("sv_nodes.allow_private", false)
	viper.SetDefault("sv_nodes.crawler.workers", 16)
	viper.SetDefault("sv_nodes.crawler.reprobe_interval_seconds", 1800)
	viper.SetDefault("sv_nodes.crawler.max_backoff_seconds", 86400)
	viper.SetDefault("sv_nodes.crawler.prune_after_hours", 168)
	viper.SetDefault("sv_nodes.crawler.max_tracked", 5000)
	viper.SetDefault("sv_nodes.relay.peers", 8)
	viper.SetDefault("sv_nodes.relay.queue_size", 1000)
	viper.SetDefault("sv_nodes.relay.cache_ttl_seconds", 120)
	// 64 MiB covers the 2-minute window at well over 1000 tx/s of typical
	// sizes; it is resident in the propagation pod, which runs tight on memory.
	viper.SetDefault("sv_nodes.relay.cache_max_bytes", 64<<20)
```

Add the validator (near `validateUsage`):

```go
// validateSVNodes checks sv_nodes only when it is enabled, so a deployment
// that turns the feature off is never blocked by its tuning knobs.
func validateSVNodes(sv SVNodesConfig) error {
	if !sv.Enabled {
		return nil
	}
	for _, p := range sv.StaticPeers {
		if host, port, err := net.SplitHostPort(p); err != nil || host == "" || port == "" {
			return fmt.Errorf("sv_nodes.static_peers entry %q must be host:port", p)
		}
	}
	switch {
	case sv.Crawler.Workers <= 0:
		return fmt.Errorf("sv_nodes.crawler.workers must be positive, got %d", sv.Crawler.Workers)
	case sv.Crawler.ReprobeIntervalSeconds <= 0 || sv.Crawler.MaxBackoffSeconds <= 0 || sv.Crawler.PruneAfterHours <= 0:
		return fmt.Errorf("sv_nodes.crawler intervals must be positive")
	case sv.Crawler.MaxTracked <= 0:
		return fmt.Errorf("sv_nodes.crawler.max_tracked must be positive, got %d", sv.Crawler.MaxTracked)
	case sv.Relay.Peers < 0:
		return fmt.Errorf("sv_nodes.relay.peers must not be negative, got %d", sv.Relay.Peers)
	case sv.Relay.QueueSize <= 0:
		return fmt.Errorf("sv_nodes.relay.queue_size must be positive, got %d", sv.Relay.QueueSize)
	case sv.Relay.CacheTTLSeconds <= 0 || sv.Relay.CacheMaxBytes <= 0:
		return fmt.Errorf("sv_nodes.relay cache ttl and size must be positive")
	}
	return nil
}
```

In `validate()`, replace the final `return validateAccessControl(cfg)` with:

```go
	if err := validateSVNodes(cfg.SVNodes); err != nil {
		return err
	}
	return validateAccessControl(cfg)
```

Add `"net"` to the imports if absent.

- [ ] **Step 4: Run tests**

Run: `go test ./config/ -v -run 'SVNodes' && go test ./config/`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add config/config.go config/sv_nodes_test.go
git commit -m "feat(config): add sv_nodes settings, on by default"
```

---

### Task 9: Metrics

**Files:**
- Modify: `metrics/metrics.go` (new section at the end; extend the "Service ownership" doc comment with an `svnode` bullet)

- [ ] **Step 1: Add the metrics**

```go
// ---------------------------------------------------------------------------
// svnode (SV node tracking in p2p-client, relay in propagation)
// ---------------------------------------------------------------------------

// SVPeers reports tracked SV nodes by crawl state, as last seen by the
// tracker in p2p-client.
var SVPeers = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "bsv_broadcaster_sv_peers",
	Help: "Tracked SV nodes by state (unverified, reachable, unreachable, incompatible).",
}, []string{"state"})

// SVCrawlerProbesTotal counts tracker probes by outcome: reachable,
// incompatible or failed.
var SVCrawlerProbesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "bsv_broadcaster_sv_crawler_probes_total",
	Help: "SV node handshake probes by outcome.",
}, []string{labelOutcome})

// SVRelayConnected reports this propagation pod's live SV relay connections.
var SVRelayConnected = promauto.NewGauge(prometheus.GaugeOpts{
	Name: "bsv_broadcaster_sv_relay_connected",
	Help: "Outbound SV node relay connections held by this pod.",
})

// SVRelayTxsTotal counts relay events per transaction: announced (per peer),
// served (getdata answered, per peer), notfound, dropped_queue,
// dropped_peer_queue, convert_error and below_feefilter.
var SVRelayTxsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "bsv_broadcaster_sv_relay_txs_total",
	Help: "SV relay transaction events by outcome.",
}, []string{labelOutcome})

// SVRelayRejectsTotal counts reject messages from SV peers by reject code.
// Informational only: SV rejects never change a transaction's status.
var SVRelayRejectsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "bsv_broadcaster_sv_relay_rejects_total",
	Help: "Reject messages received from SV relay peers, by reject code.",
}, []string{"reason"})
```

- [ ] **Step 2: Build and test**

Run: `go build ./metrics/ && go test ./metrics/`
Expected: PASS.

- [ ] **Step 3: Commit**

```bash
git add metrics/metrics.go
git commit -m "feat(metrics): add SV node tracking and relay metrics"
```

---

### Task 10: `svnode` adapters to Teranode's legacy peer package

**Files:**
- Create: `svnode/legacy.go`, `svnode/network.go`
- Test: `svnode/network_test.go`

- [ ] **Step 1: Write the failing test** — `svnode/network_test.go`:

```go
package svnode

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"

	"github.com/bsv-blockchain/go-chaincfg"

	"github.com/bsv-blockchain/broadcaster/config"
)

func TestSeedHosts(t *testing.T) {
	if got := seedHosts(config.SVNodesConfig{}, &chaincfg.MainNetParams); len(got) == 0 {
		t.Fatal("mainnet should have default DNS seeds")
	}
	if got := seedHosts(config.SVNodesConfig{}, &chaincfg.TeraTestNetParams); len(got) != 0 {
		t.Fatalf("teratestnet has no SV seeds, got %v", got)
	}
	override := config.SVNodesConfig{DNSSeeds: []string{"seed.example"}}
	if got := seedHosts(override, &chaincfg.MainNetParams); !reflect.DeepEqual(got, []string{"seed.example"}) {
		t.Fatalf("override = %v", got)
	}
}

func TestResolveHosts(t *testing.T) {
	lookup := func(_ context.Context, host string) ([]net.IP, error) {
		if host == "bad.example" {
			return nil, errors.New("nxdomain")
		}
		return []net.IP{net.ParseIP("203.0.113.1"), net.ParseIP("203.0.113.2")}, nil
	}
	got := resolveHosts(context.Background(), []string{"seed.example", "bad.example"}, "8333", lookup)
	want := []string{"203.0.113.1:8333", "203.0.113.2:8333"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("resolveHosts = %v, want %v", got, want)
	}
	// host:port inputs keep their own port; IP literals skip DNS.
	got = resolveHosts(context.Background(), []string{"198.51.100.9:18333"}, "8333", lookup)
	if !reflect.DeepEqual(got, []string{"198.51.100.9:18333"}) {
		t.Fatalf("literal = %v", got)
	}
}

func TestRoutable(t *testing.T) {
	cases := []struct {
		addr         string
		allowPrivate bool
		want         bool
	}{
		{"203.0.113.1:8333", false, false}, // TEST-NET-3 (RFC 5737); drop this case if addrmgr.IsRoutable admits it
		{"8.8.8.8:8333", false, true},
		{"10.0.0.1:8333", false, false},
		{"10.0.0.1:8333", true, true},
		{"127.0.0.1:18444", true, true},
		{"0.0.0.0:8333", true, false},
		{"8.8.8.8:0", false, false},
		{"not-an-ip:8333", false, false},
	}
	for _, c := range cases {
		if got := routable(c.addr, c.allowPrivate); got != c.want {
			t.Errorf("routable(%q, %v) = %v, want %v", c.addr, c.allowPrivate, got, c.want)
		}
	}
}
```

- [ ] **Step 2: Run to verify failure**

Run: `go test ./svnode/ -v`
Expected: FAIL — package has no non-test Go files / undefined identifiers.

- [ ] **Step 3: Implement**

`svnode/legacy.go`:

```go
// Package svnode tracks SV nodes on the network and relays Teranode-accepted
// transactions to them over the legacy Bitcoin wire protocol.
//
// It is the only package that imports Teranode's services/legacy packages;
// keep it that way so a breaking Teranode upgrade stays contained here.
package svnode

import (
	"context"
	"fmt"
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

const userAgentName = "bsv-broadcaster"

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
// every disconnect and protocol hiccup at Info/Warn; across thousands of
// crawler probes that is noise, so everything below Error is demoted to
// Debug and Fatalf never exits the process.
type zapULogger struct{ l *zap.Logger }

func newULogger(l *zap.Logger) ulogger.Logger { return &zapULogger{l: l} }

func (z *zapULogger) LogLevel() int       { return ulogger.LogLevelInfo }
func (z *zapULogger) SetLogLevel(string)  {}
func (z *zapULogger) Debugf(f string, a ...interface{}) { z.l.Debug(fmt.Sprintf(f, a...)) }
func (z *zapULogger) Infof(f string, a ...interface{})  { z.l.Debug(fmt.Sprintf(f, a...)) }
func (z *zapULogger) Warnf(f string, a ...interface{})  { z.l.Debug(fmt.Sprintf(f, a...)) }
func (z *zapULogger) Errorf(f string, a ...interface{}) { z.l.Warn(fmt.Sprintf(f, a...)) }
func (z *zapULogger) Fatalf(f string, a ...interface{}) { z.l.Error(fmt.Sprintf(f, a...)) }

func (z *zapULogger) New(service string, _ ...ulogger.Option) ulogger.Logger {
	return &zapULogger{l: z.l.Named(service)}
}
func (z *zapULogger) Duplicate(_ ...ulogger.Option) ulogger.Logger    { return z }
func (z *zapULogger) WithTraceContext(context.Context) ulogger.Logger { return z }
```

(If `ulogger.LogLevelInfo` is not exported from the `ulogger` package root, return `1` with a comment pointing at `ulogger/filelogger.go`.)

`svnode/network.go`:

```go
package svnode

import (
	"context"
	"net"
	"strconv"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/services/legacy/addrmgr"

	"github.com/bsv-blockchain/broadcaster/config"
)

// dnsLookupTimeout bounds each seed or static-peer resolution so one slow
// resolver cannot hold up the tracker's startup.
const dnsLookupTimeout = 5 * time.Second

// lookupFunc resolves a hostname; injectable so tests never hit DNS.
type lookupFunc func(ctx context.Context, host string) ([]net.IP, error)

func defaultLookup(ctx context.Context, host string) ([]net.IP, error) {
	return net.DefaultResolver.LookupIP(ctx, "ip", host)
}

// seedHosts returns the configured DNS seeds, else the network's defaults.
// Teranode-only networks (teratestnet, tstn) have none.
func seedHosts(cfg config.SVNodesConfig, params *chaincfg.Params) []string {
	if len(cfg.DNSSeeds) > 0 {
		return cfg.DNSSeeds
	}
	out := make([]string, 0, len(params.DNSSeeds))
	for _, s := range params.DNSSeeds {
		out = append(out, s.Host)
	}
	return out
}

// resolveHosts turns seed hostnames and host:port entries into ip:port
// addresses. Bare hosts use defaultPort. Failed lookups are skipped: one dead
// seed must not stop the others.
func resolveHosts(ctx context.Context, hosts []string, defaultPort string, lookup lookupFunc) []string {
	var out []string
	for _, h := range hosts {
		host, port := h, defaultPort
		if hh, pp, err := net.SplitHostPort(h); err == nil {
			host, port = hh, pp
		}
		if ip := net.ParseIP(host); ip != nil {
			out = append(out, net.JoinHostPort(ip.String(), port))
			continue
		}
		lctx, cancel := context.WithTimeout(ctx, dnsLookupTimeout)
		ips, err := lookup(lctx, host)
		cancel()
		if err != nil {
			continue
		}
		for _, ip := range ips {
			out = append(out, net.JoinHostPort(ip.String(), port))
		}
	}
	return out
}

// routable reports whether addr is an ip:port we may dial. Gossip is
// unauthenticated, so by default only globally routable addresses (Teranode's
// addrmgr rules) are accepted; allowPrivate admits anything but the
// unspecified address, for regtest and labs.
func routable(addr string, allowPrivate bool) bool {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	port, perr := strconv.ParseUint(portStr, 10, 16)
	if ip == nil || perr != nil || port == 0 {
		return false
	}
	if allowPrivate {
		return !ip.IsUnspecified()
	}
	return addrmgr.IsRoutable(wire.NewNetAddressIPPort(ip, uint16(port), 0))
}

// netAddrString formats a gossiped address as ip:port.
func netAddrString(na *wire.NetAddress) string {
	return net.JoinHostPort(na.IP.String(), strconv.Itoa(int(na.Port)))
}
```

- [ ] **Step 4: Tidy and run tests**

Run: `go mod tidy && go test ./svnode/ -v`
Expected: PASS. `go.mod` may gain direct requires for `github.com/bsv-blockchain/go-wire` and `github.com/bsv-blockchain/go-chaincfg`; that is expected.

- [ ] **Step 5: Commit**

```bash
git add svnode/legacy.go svnode/network.go svnode/network_test.go go.mod go.sum
git commit -m "feat(svnode): adapters for teranode legacy peer, seeds, routability"
```

---

### Task 11: Fake SV node for tests, and the probe

**Files:**
- Create: `svnode/fakenode_test.go`, `svnode/probe.go`
- Test: `svnode/probe_test.go`

- [ ] **Step 1: Write the fake node** — `svnode/fakenode_test.go`:

```go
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

	mu       sync.Mutex
	peers    []*peer.Peer
	invs     []chainhash.Hash
	received []chainhash.Hash
	notFound int
}

func startFakeNode(t *testing.T, opts ...func(*fakeNode)) *fakeNode {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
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
		cfg := &peer.Config{
			UserAgentName:          "Bitcoin SV",
			UserAgentVersion:       "1.1.0",
			ChainParams:            testParams,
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
		f.mu.Lock()
		f.peers = append(f.peers, p)
		f.mu.Unlock()
		p.AssociateConnection(conn)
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
```

- [ ] **Step 2: Write the failing probe test** — `svnode/probe_test.go`:

```go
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
	node := startFakeNode(t, func(f *fakeNode) { f.gossip = gossip })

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
	if res.Latency <= 0 {
		t.Errorf("Latency = %v", res.Latency)
	}
	if len(res.Addrs) != 2 || res.Addrs[0] != "127.0.0.2:18444" {
		t.Errorf("Addrs = %v", res.Addrs)
	}
}

func TestProbe_DropsUnroutableGossip(t *testing.T) {
	node := startFakeNode(t, func(f *fakeNode) {
		f.gossip = []*wire.NetAddress{wire.NewNetAddressIPPort(net.ParseIP("10.0.0.1"), 8333, 0)}
	})
	res, err := newTestProber(false).Probe(context.Background(), node.addr())
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if len(res.Addrs) != 0 {
		t.Errorf("private gossip leaked: %v", res.Addrs)
	}
}

func TestProbe_DialFailure(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	_ = ln.Close()
	if _, err := newTestProber(true).Probe(context.Background(), addr); err == nil {
		t.Fatal("expected dial error")
	}
}
```

- [ ] **Step 3: Run to verify failure**

Run: `go test ./svnode/ -run TestProbe -v`
Expected: FAIL — `undefined: newWireProber`.

- [ ] **Step 4: Implement** — `svnode/probe.go`:

```go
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
```

- [ ] **Step 5: Run tests**

Run: `go test ./svnode/ -run TestProbe -v -race`
Expected: PASS. If the handshake times out, check that both sides use `testParams` and that both the fake and the test prober allow self-connection.

- [ ] **Step 6: Commit**

```bash
git add svnode/fakenode_test.go svnode/probe.go svnode/probe_test.go
git commit -m "feat(svnode): handshake + getaddr probe on teranode legacy peer"
```

---

### Task 12: Crawl state machine

**Files:**
- Create: `svnode/state.go`
- Test: `svnode/state_test.go`

- [ ] **Step 1: Write the failing test**

```go
package svnode

import (
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-wire"

	"github.com/bsv-blockchain/broadcaster/store"
)

var testPolicy = crawlPolicy{
	reprobe:    30 * time.Minute,
	minBackoff: 5 * time.Minute,
	maxBackoff: 24 * time.Hour,
	pruneAfter: 7 * 24 * time.Hour,
	maxTracked: 3,
}

func TestApplyProbe_Success(t *testing.T) {
	now := time.Now()
	p := newPeer("8.8.8.8:8333", "mainnet", store.SVPeerSourceGossip, now.Add(-time.Hour))
	p.ConsecutiveFailures = 4
	res := ProbeResult{UserAgent: "/Bitcoin SV:1.1.0/", ProtocolVersion: 70016, Services: uint64(wire.SFNodeNetwork), StartHeight: 900000, Latency: 120 * time.Millisecond}
	got := applyProbe(p, res, nil, now, testPolicy)
	if got.State != store.SVPeerStateReachable || got.ConsecutiveFailures != 0 || !got.LastSuccess.Equal(now) ||
		!got.NextAttemptAt.Equal(now.Add(30*time.Minute)) || got.HandshakeLatencyMs != 120 || got.UserAgent != res.UserAgent {
		t.Fatalf("applyProbe success = %+v", got)
	}
}

func TestApplyProbe_Incompatible(t *testing.T) {
	now := time.Now()
	p := newPeer("8.8.8.8:8333", "mainnet", store.SVPeerSourceGossip, now)
	got := applyProbe(p, ProbeResult{UserAgent: "/crawler:0.1/", Services: 0}, nil, now, testPolicy)
	if got.State != store.SVPeerStateIncompatible || !got.NextAttemptAt.Equal(now.Add(24*time.Hour)) {
		t.Fatalf("no NODE_NETWORK should be incompatible: %+v", got)
	}
	got = applyProbe(p, ProbeResult{Services: uint64(wire.SFNodeNetwork)}, nil, now, testPolicy)
	if got.State != store.SVPeerStateIncompatible {
		t.Fatalf("empty user agent should be incompatible: %+v", got)
	}
}

func TestApplyProbe_FailureBacksOff(t *testing.T) {
	now := time.Now()
	p := newPeer("8.8.8.8:8333", "mainnet", store.SVPeerSourceGossip, now)
	p.State = store.SVPeerStateReachable
	p.LastSuccess = now.Add(-time.Hour)
	want := []time.Duration{5 * time.Minute, 10 * time.Minute, 20 * time.Minute}
	for i, w := range want {
		p = applyProbe(p, ProbeResult{}, errors.New("refused"), now, testPolicy)
		if p.State != store.SVPeerStateUnreachable || p.ConsecutiveFailures != i+1 || !p.NextAttemptAt.Equal(now.Add(w)) {
			t.Fatalf("failure %d: %+v", i+1, p)
		}
	}
	if !p.LastSuccess.Equal(now.Add(-time.Hour)) {
		t.Error("failure must not touch LastSuccess")
	}
}

func TestBackoffCaps(t *testing.T) {
	if got := backoff(30, 5*time.Minute, 24*time.Hour); got != 24*time.Hour {
		t.Fatalf("backoff(30) = %v, want cap", got)
	}
}

func TestPruneVictims(t *testing.T) {
	now := time.Now()
	old := now.Add(-8 * 24 * time.Hour)
	mk := func(addr, source, state string, lastSuccess, firstSeen time.Time) store.SVPeer {
		return store.SVPeer{Addr: addr, Network: "mainnet", Source: source, State: state, LastSuccess: lastSuccess, FirstSeen: firstSeen}
	}
	peers := []store.SVPeer{
		mk("1.1.1.1:8333", store.SVPeerSourceGossip, store.SVPeerStateUnreachable, old, old),          // stale: pruned
		mk("2.2.2.2:8333", store.SVPeerSourceStatic, store.SVPeerStateUnreachable, old, old),          // static: kept
		mk("3.3.3.3:8333", store.SVPeerSourceGossip, store.SVPeerStateReachable, now, old),            // reachable: kept
		mk("4.4.4.4:8333", store.SVPeerSourceGossip, store.SVPeerStateUnverified, time.Time{}, now),   // fresh: kept unless over cap
		mk("5.5.5.5:8333", store.SVPeerSourceGossip, store.SVPeerStateUnverified, time.Time{}, now.Add(-time.Hour)), // older unverified: evicted for cap
	}
	got := pruneVictims(peers, now, testPolicy)
	sort.Strings(got)
	want := []string{"1.1.1.1:8333", "5.5.5.5:8333"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("pruneVictims = %v, want %v", got, want)
	}
}
```

- [ ] **Step 2: Run to verify failure**

Run: `go test ./svnode/ -run 'ApplyProbe|Backoff|Prune' -v`
Expected: FAIL — `undefined: crawlPolicy`.

- [ ] **Step 3: Implement** — `svnode/state.go`:

```go
package svnode

import (
	"sort"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-wire"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/store"
)

// crawlPolicy is the timing the tracker applies to probe outcomes.
type crawlPolicy struct {
	reprobe    time.Duration
	minBackoff time.Duration
	maxBackoff time.Duration
	pruneAfter time.Duration
	maxTracked int
}

func policyFrom(c config.SVCrawlerConfig) crawlPolicy {
	return crawlPolicy{
		reprobe:    time.Duration(c.ReprobeIntervalSeconds) * time.Second,
		minBackoff: 5 * time.Minute,
		maxBackoff: time.Duration(c.MaxBackoffSeconds) * time.Second,
		pruneAfter: time.Duration(c.PruneAfterHours) * time.Hour,
		maxTracked: c.MaxTracked,
	}
}

// newPeer is a freshly learned address, due for its first probe now.
func newPeer(addr, network, source string, now time.Time) store.SVPeer {
	return store.SVPeer{Addr: addr, Network: network, Source: source, State: store.SVPeerStateUnverified, FirstSeen: now, NextAttemptAt: now}
}

// applyProbe folds one probe outcome into a row and schedules the next probe.
func applyProbe(p store.SVPeer, res ProbeResult, err error, now time.Time, pol crawlPolicy) store.SVPeer {
	p.LastAttempt = now
	if err != nil {
		p.ConsecutiveFailures++
		p.State = store.SVPeerStateUnreachable
		p.NextAttemptAt = now.Add(backoff(p.ConsecutiveFailures, pol.minBackoff, pol.maxBackoff))
		return p
	}
	p.ConsecutiveFailures = 0
	p.LastSuccess = now
	p.UserAgent = res.UserAgent
	p.ProtocolVersion = res.ProtocolVersion
	p.Services = res.Services
	p.StartHeight = res.StartHeight
	p.HandshakeLatencyMs = res.Latency.Milliseconds()
	if compatible(res) {
		p.State = store.SVPeerStateReachable
		p.NextAttemptAt = now.Add(pol.reprobe)
	} else {
		p.State = store.SVPeerStateIncompatible
		p.NextAttemptAt = now.Add(pol.maxBackoff)
	}
	return p
}

// compatible: a peer worth relaying to serves the full network and
// identifies itself. Crawlers and SPV clients typically fail one of the two.
func compatible(res ProbeResult) bool {
	return wire.ServiceFlag(res.Services)&wire.SFNodeNetwork != 0 && strings.TrimSpace(res.UserAgent) != ""
}

// backoff doubles from minB per consecutive failure, capped at maxB.
func backoff(fails int, minB, maxB time.Duration) time.Duration {
	d := minB
	for i := 1; i < fails && d < maxB; i++ {
		d *= 2
	}
	return min(d, maxB)
}

// pruneVictims picks rows to delete: unreachable non-static rows whose last
// success (or first sighting, if never reached) is older than pruneAfter,
// then, while the table is over maxTracked, the oldest non-reachable
// non-static rows. Reachable and static rows are never evicted.
func pruneVictims(peers []store.SVPeer, now time.Time, pol crawlPolicy) []string {
	ref := func(p store.SVPeer) time.Time {
		if !p.LastSuccess.IsZero() {
			return p.LastSuccess
		}
		return p.FirstSeen
	}
	var victims []string
	var evictable []store.SVPeer
	for _, p := range peers {
		if p.Source == store.SVPeerSourceStatic || p.State == store.SVPeerStateReachable {
			continue
		}
		if p.State == store.SVPeerStateUnreachable && now.Sub(ref(p)) > pol.pruneAfter {
			victims = append(victims, p.Addr)
			continue
		}
		evictable = append(evictable, p)
	}
	over := len(peers) - len(victims) - pol.maxTracked
	if over <= 0 {
		return victims
	}
	sort.Slice(evictable, func(i, j int) bool { return ref(evictable[i]).Before(ref(evictable[j])) })
	for i := 0; i < over && i < len(evictable); i++ {
		victims = append(victims, evictable[i].Addr)
	}
	return victims
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./svnode/ -run 'ApplyProbe|Backoff|Prune' -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add svnode/state.go svnode/state_test.go
git commit -m "feat(svnode): crawl state machine with backoff and pruning"
```

---

### Task 13: Tracker service

**Files:**
- Create: `svnode/tracker.go`
- Test: `svnode/tracker_test.go`

- [ ] **Step 1: Write the failing test**

```go
package svnode

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-wire"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/store"
)

// memPeerStore is an in-memory PeerStore.
type memPeerStore struct {
	mu   sync.Mutex
	rows map[string]store.SVPeer
}

func newMemPeerStore() *memPeerStore { return &memPeerStore{rows: map[string]store.SVPeer{}} }

func (m *memPeerStore) UpsertSVPeer(_ context.Context, p store.SVPeer) error {
	if err := p.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rows[p.Addr] = p
	return nil
}

func (m *memPeerStore) ListSVPeers(_ context.Context, network string) ([]store.SVPeer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []store.SVPeer
	for _, r := range m.rows {
		if r.Network == network {
			out = append(out, r)
		}
	}
	return out, nil
}

func (m *memPeerStore) DeleteSVPeers(_ context.Context, addrs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, a := range addrs {
		delete(m.rows, a)
	}
	return nil
}

func (m *memPeerStore) get(addr string) (store.SVPeer, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.rows[addr]
	return r, ok
}

type fakeProber struct {
	results map[string]ProbeResult
	errs    map[string]error
}

func (f fakeProber) Probe(_ context.Context, addr string) (ProbeResult, error) {
	if err, ok := f.errs[addr]; ok {
		return ProbeResult{}, err
	}
	return f.results[addr], nil
}

func testSVConfig() config.SVNodesConfig {
	return config.SVNodesConfig{
		Enabled:      true,
		AllowPrivate: true,
		StaticPeers:  []string{"127.0.0.1:18444"},
		Crawler:      config.SVCrawlerConfig{Workers: 4, ReprobeIntervalSeconds: 1800, MaxBackoffSeconds: 86400, PruneAfterHours: 168, MaxTracked: 10},
	}
}

func TestTracker_BootstrapProbeAndGossip(t *testing.T) {
	st := newMemPeerStore()
	full := ProbeResult{UserAgent: "/Bitcoin SV:1.1.0/", Services: uint64(wire.SFNodeNetwork), Latency: time.Millisecond}
	withGossip := full
	withGossip.Addrs = []string{"127.0.0.2:18444"}
	prober := fakeProber{
		results: map[string]ProbeResult{"127.0.0.1:18444": withGossip, "127.0.0.2:18444": full},
		errs:    map[string]error{},
	}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.NewNop(), st, prober)
	ctx := context.Background()

	tr.load(ctx)
	tr.bootstrap(ctx)
	if r, ok := st.get("127.0.0.1:18444"); !ok || r.Source != store.SVPeerSourceStatic || r.State != store.SVPeerStateUnverified {
		t.Fatalf("static peer after bootstrap = %+v, %v", r, ok)
	}

	sem := make(chan struct{}, 4)
	tr.dispatch(ctx, sem)
	tr.wg.Wait()
	if r, _ := st.get("127.0.0.1:18444"); r.State != store.SVPeerStateReachable {
		t.Fatalf("static peer after probe = %+v", r)
	}
	g, ok := st.get("127.0.0.2:18444")
	if !ok || g.Source != store.SVPeerSourceGossip || g.State != store.SVPeerStateUnverified {
		t.Fatalf("gossiped peer = %+v, %v", g, ok)
	}

	tr.dispatch(ctx, sem)
	tr.wg.Wait()
	if g, _ := st.get("127.0.0.2:18444"); g.State != store.SVPeerStateReachable {
		t.Fatalf("gossiped peer after its own probe = %+v", g)
	}
}

func TestTracker_FailureIsPersisted(t *testing.T) {
	st := newMemPeerStore()
	prober := fakeProber{errs: map[string]error{"127.0.0.1:18444": errors.New("refused")}}
	tr := newTracker(testSVConfig(), "regtest", testParams, zap.NewNop(), st, prober)
	ctx := context.Background()
	tr.load(ctx)
	tr.bootstrap(ctx)
	tr.dispatch(ctx, make(chan struct{}, 4))
	tr.wg.Wait()
	r, _ := st.get("127.0.0.1:18444")
	if r.State != store.SVPeerStateUnreachable || r.ConsecutiveFailures != 1 {
		t.Fatalf("after failure = %+v", r)
	}
}

func TestTracker_RespectsMaxTracked(t *testing.T) {
	st := newMemPeerStore()
	cfg := testSVConfig()
	cfg.Crawler.MaxTracked = 2
	res := ProbeResult{UserAgent: "/Bitcoin SV:1.1.0/", Services: uint64(wire.SFNodeNetwork),
		Addrs: []string{"127.0.0.2:1", "127.0.0.3:1", "127.0.0.4:1"}}
	tr := newTracker(cfg, "regtest", testParams, zap.NewNop(), st, fakeProber{results: map[string]ProbeResult{"127.0.0.1:18444": res}})
	ctx := context.Background()
	tr.load(ctx)
	tr.bootstrap(ctx)
	tr.dispatch(ctx, make(chan struct{}, 4))
	tr.wg.Wait()
	rows, _ := st.ListSVPeers(ctx, "regtest")
	if len(rows) != 2 {
		t.Fatalf("tracked %d rows, want cap 2", len(rows))
	}
}
```

- [ ] **Step 2: Run to verify failure**

Run: `go test ./svnode/ -run TestTracker -v`
Expected: FAIL — `undefined: newTracker`.

- [ ] **Step 3: Implement** — `svnode/tracker.go`:

```go
package svnode

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-chaincfg"
	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/metrics"
	"github.com/bsv-blockchain/broadcaster/services"
	"github.com/bsv-blockchain/broadcaster/store"
)

// PeerStore is the slice of store.Store svnode uses.
type PeerStore interface {
	UpsertSVPeer(ctx context.Context, p store.SVPeer) error
	ListSVPeers(ctx context.Context, network string) ([]store.SVPeer, error)
	DeleteSVPeers(ctx context.Context, addrs []string) error
}

const storeOpTimeout = 5 * time.Second

// Tracker discovers SV nodes (DNS seeds, static peers, addr gossip), probes
// them on a schedule and keeps the shared sv_peers table current. It runs in
// p2p-client mode. Its in-memory map mirrors the table; the table is what
// other pods read. Several replicas only duplicate some probing.
type Tracker struct {
	services.ReadyHook

	cfg     config.SVNodesConfig
	network string
	params  *chaincfg.Params
	logger  *zap.Logger
	store   PeerStore
	prober  Prober
	lookup  lookupFunc
	now     func() time.Time
	pol     crawlPolicy

	tick           time.Duration
	bootstrapEvery time.Duration

	mu       sync.Mutex
	peers    map[string]store.SVPeer
	inflight map[string]bool
	wg       sync.WaitGroup
}

// NewTracker builds the tracker for cfg.Network.
func NewTracker(cfg *config.Config, logger *zap.Logger, st PeerStore) (*Tracker, error) {
	params, err := chaincfg.GetChainParams(cfg.Network)
	if err != nil {
		return nil, fmt.Errorf("sv tracker: %w", err)
	}
	l := logger.Named("sv-tracker")
	return newTracker(cfg.SVNodes, cfg.Network, params, l, st, newWireProber(params, l.Named("probe"), cfg.SVNodes.AllowPrivate)), nil
}

func newTracker(cfg config.SVNodesConfig, network string, params *chaincfg.Params, logger *zap.Logger, st PeerStore, prober Prober) *Tracker {
	return &Tracker{
		cfg: cfg, network: network, params: params, logger: logger, store: st, prober: prober,
		lookup: defaultLookup, now: time.Now, pol: policyFrom(cfg.Crawler),
		tick: 5 * time.Second, bootstrapEvery: time.Hour,
		peers: map[string]store.SVPeer{}, inflight: map[string]bool{},
	}
}

func (t *Tracker) Name() string { return "sv-tracker" }

func (t *Tracker) Start(ctx context.Context) error {
	t.load(ctx)
	if len(seedHosts(t.cfg, t.params)) == 0 && len(t.cfg.StaticPeers) == 0 && t.count() == 0 {
		t.logger.Info("no SV seeds or static peers for this network; sv tracker idle", zap.String("network", t.network))
		t.SignalReady()
		<-ctx.Done()
		return nil
	}
	t.bootstrap(ctx)
	t.SignalReady()

	sem := make(chan struct{}, t.cfg.Crawler.Workers)
	ticker := time.NewTicker(t.tick)
	defer ticker.Stop()
	lastBoot := t.now()
	for {
		select {
		case <-ctx.Done():
			t.wg.Wait()
			return nil
		case <-ticker.C:
			if t.now().Sub(lastBoot) >= t.bootstrapEvery {
				t.bootstrap(ctx)
				t.prune(ctx)
				lastBoot = t.now()
			}
			t.dispatch(ctx, sem)
			t.reportGauges()
		}
	}
}

func (t *Tracker) Stop() error {
	t.wg.Wait()
	return nil
}

// load seeds the in-memory map from the table. A read failure is not fatal:
// the crawl rebuilds the table from seeds.
func (t *Tracker) load(ctx context.Context) {
	lctx, cancel := context.WithTimeout(ctx, storeOpTimeout)
	defer cancel()
	rows, err := t.store.ListSVPeers(lctx, t.network)
	if err != nil {
		t.logger.Warn("loading sv peers failed; starting from seeds", zap.Error(err))
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, r := range rows {
		t.peers[r.Addr] = r
	}
}

func (t *Tracker) count() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.peers)
}

// bootstrap adds static peers (always, re-marking them static) and resolved
// DNS seed addresses (within max_tracked).
func (t *Tracker) bootstrap(ctx context.Context) {
	now := t.now()
	for _, addr := range t.cfg.StaticPeers {
		t.mu.Lock()
		p, ok := t.peers[addr]
		if !ok {
			p = newPeer(addr, t.network, store.SVPeerSourceStatic, now)
		}
		changed := !ok || p.Source != store.SVPeerSourceStatic
		p.Source = store.SVPeerSourceStatic
		t.peers[addr] = p
		t.mu.Unlock()
		if changed {
			t.persist(ctx, p)
		}
	}
	seeds := resolveHosts(ctx, seedHosts(t.cfg, t.params), t.params.DefaultPort, t.lookup)
	t.addDiscovered(ctx, seeds, store.SVPeerSourceSeed)
}

// addDiscovered inserts unknown, dialable addresses as unverified rows while
// the table is under max_tracked.
func (t *Tracker) addDiscovered(ctx context.Context, addrs []string, source string) {
	now := t.now()
	var added []store.SVPeer
	t.mu.Lock()
	for _, a := range addrs {
		if len(t.peers) >= t.pol.maxTracked {
			break
		}
		if _, known := t.peers[a]; known || !routable(a, t.cfg.AllowPrivate) {
			continue
		}
		p := newPeer(a, t.network, source, now)
		t.peers[a] = p
		added = append(added, p)
	}
	t.mu.Unlock()
	for _, p := range added {
		t.persist(ctx, p)
	}
}

// dispatch starts probes for due rows, earliest first, up to the free
// worker slots in sem.
func (t *Tracker) dispatch(ctx context.Context, sem chan struct{}) {
	free := cap(sem) - len(sem)
	if free <= 0 {
		return
	}
	now := t.now()
	t.mu.Lock()
	due := make([]store.SVPeer, 0)
	for addr, p := range t.peers {
		if !t.inflight[addr] && !p.NextAttemptAt.After(now) {
			due = append(due, p)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i].NextAttemptAt.Before(due[j].NextAttemptAt) })
	if len(due) > free {
		due = due[:free]
	}
	for _, p := range due {
		t.inflight[p.Addr] = true
	}
	t.mu.Unlock()

	for _, p := range due {
		sem <- struct{}{}
		t.wg.Add(1)
		go func(addr string) {
			defer t.wg.Done()
			defer func() { <-sem }()
			t.probeOne(ctx, addr)
		}(p.Addr)
	}
}

func (t *Tracker) probeOne(ctx context.Context, addr string) {
	res, err := t.prober.Probe(ctx, addr)
	if ctx.Err() != nil {
		// Shutting down: the probe says nothing about the peer.
		t.mu.Lock()
		delete(t.inflight, addr)
		t.mu.Unlock()
		return
	}
	t.mu.Lock()
	p, ok := t.peers[addr]
	delete(t.inflight, addr)
	if ok {
		p = applyProbe(p, res, err, t.now(), t.pol)
		t.peers[addr] = p
	}
	t.mu.Unlock()
	if !ok {
		return
	}
	switch {
	case err != nil:
		metrics.SVCrawlerProbesTotal.WithLabelValues("failed").Inc()
		t.logger.Debug("sv peer probe failed", zap.String("peer", addr), zap.Error(err))
	default:
		metrics.SVCrawlerProbesTotal.WithLabelValues(p.State).Inc()
	}
	t.persist(ctx, p)
	if err == nil {
		t.addDiscovered(ctx, res.Addrs, store.SVPeerSourceGossip)
	}
}

func (t *Tracker) prune(ctx context.Context) {
	t.mu.Lock()
	rows := make([]store.SVPeer, 0, len(t.peers))
	for _, p := range t.peers {
		if !t.inflight[p.Addr] {
			rows = append(rows, p)
		}
	}
	victims := pruneVictims(rows, t.now(), t.pol)
	for _, a := range victims {
		delete(t.peers, a)
	}
	t.mu.Unlock()
	if len(victims) == 0 {
		return
	}
	dctx, cancel := context.WithTimeout(ctx, storeOpTimeout)
	defer cancel()
	if err := t.store.DeleteSVPeers(dctx, victims); err != nil {
		t.logger.Warn("pruning sv peers failed", zap.Int("count", len(victims)), zap.Error(err))
	}
}

func (t *Tracker) persist(ctx context.Context, p store.SVPeer) {
	pctx, cancel := context.WithTimeout(ctx, storeOpTimeout)
	defer cancel()
	if err := t.store.UpsertSVPeer(pctx, p); err != nil {
		t.logger.Warn("persisting sv peer failed", zap.String("peer", p.Addr), zap.Error(err))
	}
}

func (t *Tracker) reportGauges() {
	counts := map[string]int{
		store.SVPeerStateUnverified: 0, store.SVPeerStateReachable: 0,
		store.SVPeerStateUnreachable: 0, store.SVPeerStateIncompatible: 0,
	}
	t.mu.Lock()
	for _, p := range t.peers {
		counts[p.State]++
	}
	t.mu.Unlock()
	for state, n := range counts {
		metrics.SVPeers.WithLabelValues(state).Set(float64(n))
	}
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./svnode/ -run TestTracker -v -race`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add svnode/tracker.go svnode/tracker_test.go
git commit -m "feat(svnode): tracker crawls seeds and gossip into sv_peers"
```

---

### Task 14: Relay building blocks — tx cache, EF conversion, peer selection

**Files:**
- Create: `svnode/txcache.go`, `svnode/convert.go`, `svnode/select.go`
- Test: `svnode/txcache_test.go`, `svnode/convert_test.go`, `svnode/select_test.go`

- [ ] **Step 1: Write the failing tests**

`svnode/txcache_test.go`:

```go
package svnode

import (
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-wire"
)

func hashN(n byte) chainhash.Hash { var h chainhash.Hash; h[0] = n; return h }

func TestTxCache_TTLAndBytes(t *testing.T) {
	now := time.Now()
	c := newTxCache(time.Minute, 250)
	c.now = func() time.Time { return now }
	tx := wire.NewMsgTx(1)

	c.Put(hashN(1), tx, 100)
	c.Put(hashN(2), tx, 100)
	if _, ok := c.Get(hashN(1)); !ok {
		t.Fatal("hash 1 should be cached")
	}
	c.Put(hashN(3), tx, 100) // 300 > 250: evicts the oldest (1)
	if _, ok := c.Get(hashN(1)); ok {
		t.Fatal("hash 1 should have been evicted for size")
	}
	now = now.Add(2 * time.Minute)
	if _, ok := c.Get(hashN(3)); ok {
		t.Fatal("hash 3 should have expired")
	}
}
```

`svnode/convert_test.go`:

```go
package svnode

import (
	"testing"

	"github.com/bsv-blockchain/go-sdk/chainhash"
	"github.com/bsv-blockchain/go-sdk/script"
	sdktx "github.com/bsv-blockchain/go-sdk/transaction"
)

// sampleTx returns a one-input, one-output tx whose input carries its source
// output, so it serializes to EF; fee = 1000 - 900 = 100 sats.
func sampleTx(t *testing.T) *sdktx.Transaction {
	t.Helper()
	tx := sdktx.NewTransaction()
	src, _ := chainhash.NewHashFromHex("aa" + "00000000000000000000000000000000000000000000000000000000000000"[:62])
	opTrue := script.Script([]byte{0x51})
	in := &sdktx.TransactionInput{SourceTXID: src, SourceTxOutIndex: 0, SequenceNumber: sdktx.DefaultSequenceNumber, UnlockingScript: &script.Script{}}
	in.SetSourceTxOutput(&sdktx.TransactionOutput{Satoshis: 1000, LockingScript: &opTrue})
	tx.AddInput(in)
	tx.AddOutput(&sdktx.TransactionOutput{Satoshis: 900, LockingScript: &opTrue})
	return tx
}

func TestToRelayTx_EF(t *testing.T) {
	tx := sampleTx(t)
	ef, err := tx.EF()
	if err != nil {
		t.Fatal(err)
	}
	rt, err := toRelayTx(ef)
	if err != nil {
		t.Fatalf("toRelayTx: %v", err)
	}
	std := tx.Bytes()
	if rt.hash.String() != tx.TxID().String() {
		t.Errorf("hash = %s, want %s", rt.hash, tx.TxID())
	}
	if rt.size != len(std) {
		t.Errorf("size = %d, want standard size %d", rt.size, len(std))
	}
	if want := int64(100 * 1000 / len(std)); rt.feePerKB != want {
		t.Errorf("feePerKB = %d, want %d", rt.feePerKB, want)
	}
}

func TestToRelayTx_StandardHasUnknownFee(t *testing.T) {
	rt, err := toRelayTx(sampleTx(t).Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if rt.feePerKB != -1 {
		t.Errorf("feePerKB = %d, want -1 (unknown) for non-EF bytes", rt.feePerKB)
	}
}

func TestToRelayTx_Garbage(t *testing.T) {
	if _, err := toRelayTx([]byte{0x01, 0x02}); err == nil {
		t.Fatal("expected parse error")
	}
}
```

`svnode/select_test.go`:

```go
package svnode

import (
	"math/rand/v2"
	"testing"

	"github.com/bsv-blockchain/broadcaster/store"
)

func TestPickCandidates_SpreadsAcrossGroups(t *testing.T) {
	rows := []store.SVPeer{
		{Addr: "8.8.1.1:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 10},
		{Addr: "8.8.2.2:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 11}, // same /16 as above
		{Addr: "9.9.1.1:8333", State: store.SVPeerStateReachable, HandshakeLatencyMs: 500},
		{Addr: "7.7.7.7:8333", State: store.SVPeerStateUnreachable, HandshakeLatencyMs: 1},
	}
	got := pickCandidates(rows, nil, nil, 2, rand.New(rand.NewPCG(1, 2)))
	if len(got) != 2 {
		t.Fatalf("got %v", got)
	}
	if netGroup(got[0]) == netGroup(got[1]) {
		t.Fatalf("picked two peers from one /16: %v", got)
	}
	for _, a := range got {
		if a == "7.7.7.7:8333" {
			t.Fatal("picked an unreachable peer")
		}
	}
}

func TestPickCandidates_SkipsAndFallsBackToStatic(t *testing.T) {
	rows := []store.SVPeer{{Addr: "8.8.1.1:8333", State: store.SVPeerStateReachable}}
	got := pickCandidates(rows, []string{"sv.example:8333"}, map[string]bool{"8.8.1.1:8333": true}, 3, rand.New(rand.NewPCG(1, 2)))
	if len(got) != 1 || got[0] != "sv.example:8333" {
		t.Fatalf("got %v, want static fallback", got)
	}
}
```

- [ ] **Step 2: Run to verify failure**

Run: `go test ./svnode/ -run 'TxCache|ToRelayTx|PickCandidates' -v`
Expected: FAIL — undefined identifiers.

- [ ] **Step 3: Implement**

`svnode/txcache.go`:

```go
package svnode

import (
	"container/list"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-wire"
)

// txCache holds announced transactions so getdata can be answered. It is
// bounded by age and by total bytes; the oldest entry goes first either way.
// Its contents are exactly the txs this pod announced, so a getdata for
// anything else gets notfound.
type txCache struct {
	mu       sync.Mutex
	ttl      time.Duration
	maxBytes int
	bytes    int
	items    map[chainhash.Hash]*list.Element
	order    *list.List
	now      func() time.Time
}

type cacheEntry struct {
	hash    chainhash.Hash
	tx      *wire.MsgTx
	size    int
	expires time.Time
}

func newTxCache(ttl time.Duration, maxBytes int) *txCache {
	return &txCache{ttl: ttl, maxBytes: maxBytes, items: map[chainhash.Hash]*list.Element{}, order: list.New(), now: time.Now}
}

func (c *txCache) Put(h chainhash.Hash, tx *wire.MsgTx, size int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if el, ok := c.items[h]; ok {
		el.Value.(*cacheEntry).expires = now.Add(c.ttl)
		c.order.MoveToBack(el)
	} else {
		c.items[h] = c.order.PushBack(&cacheEntry{hash: h, tx: tx, size: size, expires: now.Add(c.ttl)})
		c.bytes += size
	}
	for front := c.order.Front(); front != nil; front = c.order.Front() {
		e := front.Value.(*cacheEntry)
		if c.bytes <= c.maxBytes && e.expires.After(now) {
			break
		}
		c.order.Remove(front)
		delete(c.items, e.hash)
		c.bytes -= e.size
	}
}

func (c *txCache) Get(h chainhash.Hash) (*wire.MsgTx, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[h]
	if !ok {
		return nil, false
	}
	e := el.Value.(*cacheEntry)
	if !e.expires.After(c.now()) {
		return nil, false
	}
	return e.tx, true
}
```

`svnode/convert.go`:

```go
package svnode

import (
	"bytes"
	"fmt"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	sdktx "github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-wire"
)

// relayTx is a transaction ready to announce to SV nodes.
type relayTx struct {
	hash chainhash.Hash
	msg  *wire.MsgTx
	size int
	// feePerKB is sat per 1000 bytes of the standard serialization, or -1
	// when the submitted bytes did not carry input amounts (non-EF). An
	// unknown fee is always announced: the peer decides.
	feePerKB int64
}

// toRelayTx converts submitted bytes (standard or Extended Format) to the
// standard serialization SV nodes expect. Teranode accepts EF; SV nodes do
// not.
func toRelayTx(raw []byte) (relayTx, error) {
	tx, err := sdktx.NewTransactionFromBytes(raw)
	if err != nil {
		return relayTx{}, fmt.Errorf("parse tx: %w", err)
	}
	std := tx.Bytes()
	msg := wire.NewMsgTx(1)
	if err := msg.Deserialize(bytes.NewReader(std)); err != nil {
		return relayTx{}, fmt.Errorf("decode standard tx: %w", err)
	}
	rt := relayTx{hash: msg.TxHash(), msg: msg, size: len(std), feePerKB: -1}
	if in, err := tx.TotalInputSatoshis(); err == nil {
		if out := tx.TotalOutputSatoshis(); in >= out && len(std) > 0 {
			rt.feePerKB = int64((in - out) * 1000 / uint64(len(std))) //nolint:gosec // fee is bounded by the money supply
		}
	}
	return rt, nil
}
```

`svnode/select.go`:

```go
package svnode

import (
	"fmt"
	"math/rand/v2"
	"net"
	"sort"

	"github.com/bsv-blockchain/broadcaster/store"
)

// pickCandidates chooses up to want peers to connect to: reachable rows not
// in skip, lowest handshake latency first with ±50% jitter so pods don't all
// pick the same peers, one per network group before doubling up. With no
// reachable rows it falls back to the configured static peers.
func pickCandidates(rows []store.SVPeer, static []string, skip map[string]bool, want int, rnd *rand.Rand) []string {
	if want <= 0 {
		return nil
	}
	type cand struct {
		addr  string
		score float64
	}
	var cands []cand
	for _, r := range rows {
		if r.State == store.SVPeerStateReachable && !skip[r.Addr] {
			cands = append(cands, cand{r.Addr, float64(r.HandshakeLatencyMs+1) * (0.5 + rnd.Float64())})
		}
	}
	if len(cands) == 0 {
		for _, a := range static {
			if !skip[a] {
				cands = append(cands, cand{a, rnd.Float64()})
			}
		}
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].score < cands[j].score })

	used := map[string]bool{}
	for a := range skip {
		used[netGroup(a)] = true
	}
	var picked []string
	taken := map[string]bool{}
	for pass := 0; pass < 2 && len(picked) < want; pass++ {
		for _, c := range cands {
			if len(picked) == want {
				break
			}
			g := netGroup(c.addr)
			if taken[c.addr] || (pass == 0 && used[g]) {
				continue
			}
			picked = append(picked, c.addr)
			taken[c.addr] = true
			used[g] = true
		}
	}
	return picked
}

// netGroup is the /16 of an IPv4 address or the /32 of an IPv6 one; a
// hostname is its own group.
func netGroup(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return host
	}
	if v4 := ip.To4(); v4 != nil {
		return fmt.Sprintf("%d.%d", v4[0], v4[1])
	}
	return ip.Mask(net.CIDRMask(32, 128)).String()
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./svnode/ -run 'TxCache|ToRelayTx|PickCandidates' -v`
Expected: PASS. If `chainhash.NewHashFromHex` is not the go-sdk name, use the constructor `go-sdk/chainhash` exports (`NewHashFromStr` / `NewHash`) — any 32-byte value works.

- [ ] **Step 5: Commit**

```bash
git add svnode/txcache.go svnode/convert.go svnode/select.go svnode/txcache_test.go svnode/convert_test.go svnode/select_test.go
git commit -m "feat(svnode): tx cache, EF conversion and relay peer selection"
```

---

### Task 15: Relay pool service

**Files:**
- Create: `svnode/relay.go`
- Test: `svnode/relay_test.go`

- [ ] **Step 1: Write the failing test**

```go
package svnode

import (
	"context"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/bsv-blockchain/broadcaster/config"
	"github.com/bsv-blockchain/broadcaster/store"
)

func startTestPool(t *testing.T, node *fakeNode) *RelayPool {
	t.Helper()
	st := newMemPeerStore()
	_ = st.UpsertSVPeer(context.Background(), store.SVPeer{
		Addr: node.addr(), Network: "regtest", Source: store.SVPeerSourceStatic, State: store.SVPeerStateReachable,
	})
	cfg := config.SVNodesConfig{
		Enabled: true, AllowPrivate: true,
		Relay: config.SVRelayConfig{Peers: 1, QueueSize: 16, CacheTTLSeconds: 60, CacheMaxBytes: 1 << 20},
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
	time.Sleep(200 * time.Millisecond) // let the feefilter arrive
	ef, _ := sampleTx(t).EF()
	r.Relay([][]byte{ef})
	time.Sleep(300 * time.Millisecond)
	if invs, _, _ := node.snapshot(); len(invs) != 0 {
		t.Fatalf("announced %d txs below the peer's feefilter", len(invs))
	}
}

func TestRelayPool_NotFoundForUnknown(t *testing.T) {
	node := startFakeNode(t)
	startTestPool(t, node)
	node.requestUnknown(hashN(9))
	eventually(t, "notfound", func() bool { _, _, nf := node.snapshot(); return nf == 1 })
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
```

- [ ] **Step 2: Run to verify failure**

Run: `go test ./svnode/ -run TestRelayPool -v`
Expected: FAIL — `undefined: newRelayPool`.

- [ ] **Step 3: Implement** — `svnode/relay.go`:

```go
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
	rnd      *rand.Rand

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

	wg       sync.WaitGroup
	stopOnce sync.Once
	stopped  chan struct{}
}

type relayConn struct {
	addr      string
	peer      *peer.Peer
	invs      chan []*wire.InvVect
	done      chan struct{}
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
		cache: newTxCache(time.Duration(cfg.Relay.CacheTTLSeconds)*time.Second, cfg.Relay.CacheMaxBytes),
		queue: make(chan [][]byte, max(1, cfg.Relay.QueueSize)),
		rnd:   rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), 0)), //nolint:gosec // peer selection jitter, not security
		maintainEvery: 5 * time.Second, reloadEvery: time.Minute, rotateEvery: 10 * time.Minute,
		conns: map[string]*relayConn{}, pending: map[string]bool{}, cooldown: map[string]time.Time{},
		quiet:   len(seedHosts(cfg, params)) == 0 && len(cfg.StaticPeers) == 0,
		stopped: make(chan struct{}),
	}
}

func (r *RelayPool) Name() string { return "sv-relay" }

// Relay queues the raw bytes of Teranode-accepted txs for announcement. It
// never blocks: a full queue drops the batch.
func (r *RelayPool) Relay(rawTxs [][]byte) {
	select {
	case r.queue <- rawTxs:
	default:
		metrics.SVRelayTxsTotal.WithLabelValues("dropped_queue").Add(float64(len(rawTxs)))
	}
}

func (r *RelayPool) Start(ctx context.Context) error {
	if r.quiet {
		r.logger.Info("no SV seeds or static peers for this network; relaying only to peers found in sv_peers", zap.String("network", r.network))
	}
	r.wg.Add(1)
	go r.announceLoop(ctx)
	r.maintain(ctx)
	r.SignalReady()

	ticker := time.NewTicker(r.maintainEvery)
	defer ticker.Stop()
	lastRotate := time.Now()
	for {
		select {
		case <-ctx.Done():
			r.shutdown()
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
	defer r.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.stopped:
			return
		case raws := <-r.queue:
			r.announce(raws)
		}
	}
}

// announce converts a batch, caches it for getdata and queues invs to every
// connection, in batch order so parents precede children.
func (r *RelayPool) announce(raws [][]byte) {
	txs := make([]relayTx, 0, len(raws))
	for _, raw := range raws {
		rt, err := toRelayTx(raw)
		if err != nil {
			metrics.SVRelayTxsTotal.WithLabelValues("convert_error").Inc()
			r.logger.Debug("sv relay: cannot convert tx", zap.Error(err))
			continue
		}
		r.cache.Put(rt.hash, rt.msg, rt.size)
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
			metrics.SVRelayTxsTotal.WithLabelValues("announced").Add(float64(len(invs)))
		default:
			metrics.SVRelayTxsTotal.WithLabelValues("dropped_peer_queue").Add(float64(len(invs)))
		}
	}
}

// serve answers getdata from the cache; anything else is notfound.
func (r *RelayPool) serve(p *peer.Peer, m *wire.MsgGetData) {
	nf := wire.NewMsgNotFound()
	for _, iv := range m.InvList {
		if iv.Type == wire.InvTypeTx {
			if tx, ok := r.cache.Get(iv.Hash); ok {
				p.QueueMessage(tx, nil)
				metrics.SVRelayTxsTotal.WithLabelValues("served").Inc()
				continue
			}
			metrics.SVRelayTxsTotal.WithLabelValues("notfound").Inc()
		}
		_ = nf.AddInvVect(iv)
	}
	if len(nf.InvList) > 0 {
		p.QueueMessage(nf, nil)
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
	for _, a := range picks {
		r.pending[a] = true
	}
	noPeers := !r.quiet && len(r.conns) == 0 && len(picks) == 0 && now.Sub(r.lastNoPeers) >= time.Minute
	if noPeers {
		r.lastNoPeers = now
	}
	r.mu.Unlock()

	if noPeers {
		r.logger.Warn("no reachable SV peers to relay to", zap.String("network", r.network))
	}
	for _, a := range picks {
		r.wg.Add(1)
		go func(addr string) {
			defer r.wg.Done()
			r.connect(ctx, addr)
		}(a)
	}
}

func (r *RelayPool) reloadCandidates(ctx context.Context) {
	r.mu.Lock()
	fresh := time.Since(r.candidatesAt) < r.reloadEvery && len(r.candidates) > 0
	r.mu.Unlock()
	if fresh {
		return
	}
	lctx, cancel := context.WithTimeout(ctx, storeOpTimeout)
	defer cancel()
	rows, err := r.store.ListSVPeers(lctx, r.network)
	if err != nil {
		r.logger.Debug("sv relay: reading sv_peers failed", zap.Error(err))
		return
	}
	r.mu.Lock()
	r.candidates, r.candidatesAt = rows, time.Now()
	r.mu.Unlock()
}

func (r *RelayPool) connect(ctx context.Context, addr string) {
	defer func() {
		r.mu.Lock()
		delete(r.pending, addr)
		r.mu.Unlock()
	}()
	dctx, cancel := context.WithTimeout(ctx, relayDialTimeout)
	conn, err := r.dial(dctx, "tcp", addr)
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
		OnGetData:   func(p *peer.Peer, m *wire.MsgGetData) { r.serve(p, m) },
		OnFeeFilter: func(_ *peer.Peer, m *wire.MsgFeeFilter) { c.feeFilter.Store(m.MinFee) },
		OnReject: func(_ *peer.Peer, m *wire.MsgReject) {
			c.rejects.Add(1)
			metrics.SVRelayRejectsTotal.WithLabelValues(m.Code.String()).Inc()
			r.logger.Debug("sv peer rejected tx", zap.String("peer", addr), zap.String("txid", m.Hash.String()), zap.String("reason", m.Reason))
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
	select {
	case <-ready:
	case <-time.After(relayHandshakeTimeout):
		p.DisconnectWithInfo("handshake timeout")
		p.WaitForDisconnect()
		r.coolDown(addr, relayCooldown)
		return
	case <-r.stopped:
		p.DisconnectWithInfo("shutting down")
		p.WaitForDisconnect()
		return
	}

	r.mu.Lock()
	select {
	case <-r.stopped:
		r.mu.Unlock()
		p.DisconnectWithInfo("shutting down")
		p.WaitForDisconnect()
		return
	default:
	}
	r.conns[addr] = c
	n := len(r.conns)
	r.mu.Unlock()
	metrics.SVRelayConnected.Set(float64(n))
	r.logger.Debug("sv relay connected", zap.String("peer", addr), zap.String("user_agent", p.UserAgent()))

	r.wg.Add(2)
	go func() {
		defer r.wg.Done()
		for {
			select {
			case invs := <-c.invs:
				for _, iv := range invs {
					p.QueueInventory(iv)
				}
			case <-c.done:
				return
			}
		}
	}()
	go func() {
		defer r.wg.Done()
		p.WaitForDisconnect()
		close(c.done)
		r.mu.Lock()
		delete(r.conns, addr)
		n := len(r.conns)
		r.mu.Unlock()
		metrics.SVRelayConnected.Set(float64(n))
		r.coolDown(addr, relayCooldown)
	}()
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

// coolDown keeps addr out of selection until now+d. The later deadline
// wins, so the 5-minute cooldown set on disconnect does not shorten the
// 30-minute one rotate already set.
func (r *RelayPool) coolDown(addr string, d time.Duration) {
	until := time.Now().Add(d)
	r.mu.Lock()
	if until.After(r.cooldown[addr]) {
		r.cooldown[addr] = until
	}
	r.mu.Unlock()
}
```

- [ ] **Step 4: Run tests**

Run: `go test ./svnode/ -v -race`
Expected: all svnode tests PASS with no race reports.

- [ ] **Step 5: Lint**

Run: `golangci-lint run ./svnode/...`
Expected: no findings (fix any reported).

- [ ] **Step 6: Commit**

```bash
git add svnode/relay.go svnode/relay_test.go
git commit -m "feat(svnode): relay pool announces accepted txs to SV nodes"
```

---

### Task 16: Propagator relay hook

**Files:**
- Create: `services/propagation/relay.go`
- Modify: `services/propagation/propagator.go` (`Propagator` struct; `broadcastInChunks` at ~line 2836)
- Test: `services/propagation/relay_test.go`

- [ ] **Step 1: Write the failing test**

```go
package propagation

import (
	"bytes"
	"testing"
)

type recordingRelayer struct{ got [][][]byte }

func (r *recordingRelayer) Relay(raws [][]byte) { r.got = append(r.got, raws) }

func TestRelayAccepted_OnlyAcceptedInOrder(t *testing.T) {
	rel := &recordingRelayer{}
	p := &Propagator{}
	p.SetRelayer(rel)
	raws := [][]byte{{0xa}, {0xb}, {0xc}, {0xd}}
	results := []txResult{
		{class: txResultClassAccepted},
		{class: txResultClassRejected},
		{class: txResultClassMissingParent},
		{class: txResultClassAccepted},
	}
	p.relayAccepted(raws, results)
	if len(rel.got) != 1 || len(rel.got[0]) != 2 || !bytes.Equal(rel.got[0][0], []byte{0xa}) || !bytes.Equal(rel.got[0][1], []byte{0xd}) {
		t.Fatalf("relayed %v, want [[a d]]", rel.got)
	}
}

func TestRelayAccepted_NothingAcceptedOrNoRelayer(t *testing.T) {
	rel := &recordingRelayer{}
	p := &Propagator{}
	p.SetRelayer(rel)
	p.relayAccepted([][]byte{{0x1}}, []txResult{{class: txResultClassRejected}})
	if len(rel.got) != 0 {
		t.Fatalf("relayed %v for a batch with no accepts", rel.got)
	}
	(&Propagator{}).relayAccepted([][]byte{{0x1}}, []txResult{{class: txResultClassAccepted}}) // nil relayer: no panic
}
```

Also append, to `services/propagation/relay_test.go`, a test through the real batch path (the fixture helpers `newMockStore`, `newPropagator`, `handleAndFlush`, `makePropMsg` live in `propagator_test.go`):

```go
// The batch path relays what Teranode accepted: every tx here, since the
// fake Teranode answers 200 for the whole batch.
func TestProcessBatch_RelaysAcceptedToSV(t *testing.T) {
	merkleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer merkleSrv.Close()
	teranodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer teranodeSrv.Close()

	p := newPropagator(merkleSrv.URL, teranodeSrv.URL, newMockStore())
	rel := &recordingRelayer{}
	p.SetRelayer(rel)
	for _, txid := range []string{"txa", "txb", "txc"} {
		if err := p.handleMessage(context.Background(), consumerMsg(makePropMsg(txid))); err != nil {
			t.Fatal(err)
		}
	}
	if err := flushSync(t, p); err != nil {
		t.Fatal(err)
	}
	p.WaitForBatches()
	var n int
	for _, batch := range rel.got {
		n += len(batch)
	}
	if n != 3 {
		t.Fatalf("relayed %d txs, want 3 (batches %v)", n, rel.got)
	}
}
```

(add `context`, `net/http`, `net/http/httptest` to the test file's imports.) A rejected-tx path is covered by the `relayAccepted` unit test; reproducing Teranode's failure body here would duplicate `teranode_reason_contract_test.go`.

- [ ] **Step 2: Run to verify failure**

Run: `go test ./services/propagation/ -run 'TestRelayAccepted|TestProcessBatch_RelaysAcceptedToSV' -v`
Expected: FAIL — `p.SetRelayer undefined`.

- [ ] **Step 3: Implement**

`services/propagation/relay.go`:

```go
package propagation

// Relayer receives the raw bytes of transactions a Teranode accepted, for
// best-effort relay to SV nodes (svnode.RelayPool). Implementations must not
// block and must not influence a transaction's status.
type Relayer interface {
	Relay(rawTxs [][]byte)
}

// SetRelayer installs the SV relay. Call before Start; nil disables relay.
func (p *Propagator) SetRelayer(r Relayer) { p.relayer = r }

// relayAccepted hands every tx some Teranode accepted to the relayer, in
// batch order so parents precede children. Only accepted txs go out: an SV
// node scores peers that relay invalid txs, and Teranode is the verdict.
func (p *Propagator) relayAccepted(rawTxs [][]byte, results []txResult) {
	if p.relayer == nil {
		return
	}
	var accepted [][]byte
	for i, res := range results {
		if res.class == txResultClassAccepted {
			accepted = append(accepted, rawTxs[i])
		}
	}
	if len(accepted) > 0 {
		p.relayer.Relay(accepted)
	}
}
```

In `services/propagation/propagator.go`, add to the `Propagator` struct after `merkleClient`:

```go
	// relayer receives Teranode-accepted txs for SV node relay; nil when
	// sv_nodes is disabled. See SetRelayer.
	relayer Relayer
```

Rename the existing `func (p *Propagator) broadcastInChunks(` to `func (p *Propagator) broadcastChunksToTeranode(` (keep its doc comment, adjusting the name), and add above it:

```go
// broadcastInChunks broadcasts to Teranode (broadcastChunksToTeranode) and
// then hands the txs any Teranode accepted to the SV relay. Both the batch
// path and the reaper's rebroadcast go through here, so a tx accepted only on
// a retry is still relayed. Narrowed re-broadcasts happen inside
// broadcastChunksToTeranode and are not relayed twice.
func (p *Propagator) broadcastInChunks(ctx context.Context, batch []propagationMsg, rawTxs [][]byte) []txResult {
	results := p.broadcastChunksToTeranode(ctx, batch, rawTxs)
	p.relayAccepted(rawTxs, results)
	return results
}
```

Then run `grep -n "broadcastInChunks" services/propagation/*.go` and confirm the only callers are `processBatch` and the reaper (both should keep calling `broadcastInChunks`); nothing inside `broadcastChunk` / `narrowChunk` may call `broadcastInChunks`.

- [ ] **Step 4: Run tests**

Run: `go test ./services/propagation/ -race`
Expected: PASS (new tests and the existing suite).

- [ ] **Step 5: Commit**

```bash
git add services/propagation/relay.go services/propagation/relay_test.go services/propagation/propagator.go
git commit -m "feat(propagation): hand Teranode-accepted txs to the SV relay"
```

---

### Task 17: Wire into the service graph

**Files:**
- Modify: `app/app.go` (`BuildServices`, the `propagation` and `p2p-client` blocks around lines 750–766)

- [ ] **Step 1: Implement**

Replace the propagation block:

```go
	if shouldRun("propagation") {
		prop := propagation.New(cfg, d.Logger, d.Producer, d.Publisher, d.Store, d.Leaser, d.TeranodeClient, d.MerkleClient)
		// SV relay rides alongside propagation: it announces what Teranode
		// accepted. Best-effort, so a construction failure only logs.
		if cfg.SVNodes.Enabled && cfg.SVNodes.Relay.Peers > 0 {
			if pool, err := svnode.NewRelayPool(cfg, d.Logger, d.Store); err != nil {
				d.Logger.Warn("sv relay disabled", zap.Error(err))
			} else {
				prop.SetRelayer(pool)
				svcs = append(svcs, pool)
			}
		}
		svcs = append(svcs, prop)
	}
```

and the p2p-client block:

```go
	if shouldRun("p2p-client") {
		svcs = append(svcs, p2p_client.New(cfg, d.Logger, d.Producer, d.Store))
		// The SV tracker is independent of p2p.datahub_discovery: it crawls
		// the legacy network, not libp2p.
		if cfg.SVNodes.Enabled {
			if tr, err := svnode.NewTracker(cfg, d.Logger, d.Store); err != nil {
				d.Logger.Warn("sv tracker disabled", zap.Error(err))
			} else {
				svcs = append(svcs, tr)
			}
		}
	}
```

Add the import `"github.com/bsv-blockchain/broadcaster/svnode"` (and `go.uber.org/zap` if not already imported).

- [ ] **Step 2: Build and test**

Run: `make build && go test ./app/... ./cmd/...`
Expected: PASS. If an app test asserts the exact service list for a mode, extend its expectation with `sv-relay` (propagation/all) and `sv-tracker` (p2p-client/all) — the default config has `sv_nodes.enabled: true`.

- [ ] **Step 3: Commit**

```bash
git add app/app.go
git commit -m "feat(app): run sv tracker in p2p-client and sv relay in propagation"
```

---

### Task 18: `/health` `sv_nodes` block

**Files:**
- Modify: `services/api_server/handlers.go` (`healthResponse`, `handleHealth`, new helper)
- Modify: `services/api_server/server.go` (`Server` struct: cache fields)
- Test: `services/api_server/handlers_health_test.go` (append)

- [ ] **Step 1: Write the failing test** — append:

```go
type svPeersStore struct {
	store.Store
	rows []store.SVPeer
}

func (s svPeersStore) ListSVPeers(context.Context, string) ([]store.SVPeer, error) { return s.rows, nil }
func (s svPeersStore) GetActiveTipBlockHeight(context.Context) (uint64, error)    { return 0, nil }

func TestHandleHealth_SVNodesCounts(t *testing.T) {
	srv := &Server{
		cfg:    &config.Config{Network: "mainnet", SVNodes: config.SVNodesConfig{Enabled: true}},
		logger: zap.NewNop(),
		store: svPeersStore{rows: []store.SVPeer{
			{Addr: "8.8.8.8:8333", State: store.SVPeerStateReachable},
			{Addr: "8.8.4.4:8333", State: store.SVPeerStateReachable},
			{Addr: "1.1.1.1:8333", State: store.SVPeerStateUnreachable},
		}},
	}
	_, _, body := doHealth(t, srv)
	var raw struct {
		SVNodes struct {
			Enabled bool           `json:"enabled"`
			Peers   map[string]int `json:"peers"`
		} `json:"sv_nodes"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		t.Fatal(err)
	}
	if !raw.SVNodes.Enabled || raw.SVNodes.Peers["reachable"] != 2 || raw.SVNodes.Peers["unreachable"] != 1 {
		t.Fatalf("sv_nodes = %+v (body=%s)", raw.SVNodes, body)
	}
}
```

- [ ] **Step 2: Run to verify failure**

Run: `go test ./services/api_server/ -run TestHandleHealth_SVNodesCounts -v`
Expected: FAIL — `sv_nodes` missing from the body.

- [ ] **Step 3: Implement**

Add to `healthResponse`:

```go
	// SVNodes summarizes tracked SV nodes by crawl state (from the shared
	// sv_peers table). Relay connections live in propagation pods and are
	// reported by the bsv_broadcaster_sv_relay_connected gauge instead.
	SVNodes *svNodesHealth `json:"sv_nodes,omitempty"`
```

and the type next to it:

```go
type svNodesHealth struct {
	Enabled bool           `json:"enabled"`
	Peers   map[string]int `json:"peers,omitempty"`
}
```

Add cache fields to `Server` next to the existing `policyMu`/`policyFetchedAt` fields:

```go
	svMu        sync.Mutex
	svFetchedAt time.Time
	svCounts    map[string]int
```

Add the helper below `endpointPolicies`:

```go
// svNodes returns the /health sv_nodes block, re-reading sv_peers at most
// once per healthTipTTL. nil (omitted) without a store.
func (s *Server) svNodes(ctx context.Context) *svNodesHealth {
	if s.store == nil {
		return nil
	}
	h := &svNodesHealth{Enabled: s.cfg.SVNodes.Enabled}
	if !h.Enabled {
		return h
	}
	s.svMu.Lock()
	defer s.svMu.Unlock()
	if s.svCounts == nil || time.Since(s.svFetchedAt) >= healthTipTTL {
		rows, err := s.store.ListSVPeers(ctx, s.cfg.Network)
		if err != nil {
			s.logger.Debug("health sv-peers read failed", zap.Error(err))
		} else {
			counts := map[string]int{
				store.SVPeerStateUnverified: 0, store.SVPeerStateReachable: 0,
				store.SVPeerStateUnreachable: 0, store.SVPeerStateIncompatible: 0,
			}
			for _, r := range rows {
				counts[r.State]++
			}
			s.svCounts, s.svFetchedAt = counts, time.Now()
		}
	}
	h.Peers = s.svCounts
	return h
}
```

In `handleHealth`, before `c.JSON(...)`:

```go
	resp.SVNodes = s.svNodes(c.Request.Context())
```

- [ ] **Step 4: Run tests**

Run: `go test ./services/api_server/ -race`
Expected: PASS (including the existing `/health` tests — `sv_nodes` is omitted when the store is nil).

- [ ] **Step 5: Commit**

```bash
git add services/api_server/handlers.go services/api_server/server.go services/api_server/handlers_health_test.go
git commit -m "feat(api): report tracked SV nodes on /health"
```

---

### Task 19: Operator docs and example config

**Files:**
- Modify: `config.example.yaml` (new `sv_nodes:` block after the `p2p:` block)
- Create: `docs/sv-nodes.md`

- [ ] **Step 1: Add the example block** after the `p2p:` section:

```yaml
# SV node tracking and relay. On by default. p2p-client mode crawls the
# legacy network (DNS seeds + addr gossip) into the shared sv_peers table;
# propagation mode relays every Teranode-accepted tx to `relay.peers` SV
# nodes. Relay is best-effort and never changes a tx's status. Needs egress
# to TCP 8333 (mainnet) / 18333 (testnet). Teranode-only networks
# (teratestnet, tstn) have no SV seeds: list static_peers or the tracker idles.
sv_nodes:
  enabled: true
  static_peers: []        # host:port; always tracked, never pruned
  dns_seeds: []           # override the network's default seeds
  allow_private: false    # admit private/loopback addresses (regtest/labs only)
  crawler:
    workers: 16
    reprobe_interval_seconds: 1800
    max_backoff_seconds: 86400
    prune_after_hours: 168
    max_tracked: 5000
  relay:
    peers: 8              # outbound SV connections per propagation pod; 0 = no relay
    queue_size: 1000      # accepted-tx batches buffered; full queue drops
    cache_ttl_seconds: 120
    cache_max_bytes: 67108864   # resident in the propagation pod; mind its memory limit
```

- [ ] **Step 2: Write `docs/sv-nodes.md`** — one page, covering: what it does (two components and where they run), the status contract (Teranode is the verdict; SV relay best-effort, only Teranode-accepted txs, never REJECTED by SV), config table (copy the block above), networking requirement (egress 8333/18333; flux egress policy), observability (`/health` `sv_nodes`, the five metrics with one line each, `sv-tracker` / `sv-relay` log names), troubleshooting (all peers unreachable → egress; pool idle on teratestnet → static peers; many `below_feefilter` → peers' fee floor above ours; `dropped_queue` → raise `queue_size` or `relay.peers` is too slow), and how to turn it off (`BSV_BROADCASTER_SV_NODES_ENABLED=false`).

- [ ] **Step 3: Commit**

```bash
git add config.example.yaml docs/sv-nodes.md
git commit -m "docs: document SV node tracking and relay"
```

---

### Task 20: Full verification

- [ ] **Step 1: Whole-repo checks**

Run:
```bash
make build
go vet -tags 'postgres mongodb integration' ./...
make test
golangci-lint run
```
Expected: all pass. Fix anything that fails before continuing.

- [ ] **Step 2: Tagged store suites (where servers are available)**

Run whichever apply locally:
```bash
go test -tags postgres -run TestSVPeers_Conformance ./store/postgres/ -v
go test -tags mongodb -run TestSVPeers_Conformance ./store/mongodb/ -v
go test -tags integration -run TestSVPeers_Conformance ./store/aerospike/ -v
```
Record which ran in the PR description.

- [ ] **Step 3: Live testnet run**

Write a scratch config (in `$PANE_SCRATCH_DIR` or the session scratchpad, not the repo) with `network: testnet`, `mode: all`, `kafka.backend: memory`, `store.backend: pebble` and a scratch pebble path, merkle_service unset, then run `go run ./cmd/bsv-broadcaster --config <scratch>/config.yaml` for ~5 minutes. Verify:

- logs from `sv-tracker` show probes; `curl -s localhost:<health port>/metrics | grep bsv_broadcaster_sv_peers` shows `reachable` > 0 after a few minutes;
- `bsv_broadcaster_sv_relay_connected` reaches 8 (or the number of reachable peers);
- api `/health` shows `sv_nodes.peers.reachable` > 0;
- `bsv_broadcaster_sv_peers{state="unverified"}` trends down rather than growing: the crawler manages ~25 probes/min at 16 workers, so a backlog that keeps rising means `crawler.workers` is too low for the network.

Submitting a real testnet tx to see `sv_relay_txs_total{outcome="served"}` rise requires a funded testnet key; do it only if one is at hand, and note in the PR if it was skipped.

- [ ] **Step 4: Commit any fixes**, then hand off to `superpowers:finishing-a-development-branch`.
