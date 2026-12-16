# SV node tracking and relay — design

Date: 2026-12-15
Status: approved design, pending implementation plan

## Goal

BSV Broadcaster propagates transactions only to Teranode datahubs today
(`p2p-client` discovers them over libp2p `node_status`; `propagation` POSTs
`/txs` to every healthy one). Legacy SV nodes, which are still a large part of
the network, receive our transactions only if a Teranode relays them.

This change makes broadcaster:

1. Discover and continuously track SV nodes on the network (DNS seeds plus
   `addr` gossip), keeping per-peer state in the store.
2. When enabled (the default), relay every transaction a Teranode accepted to
   a pool of connected SV nodes over the legacy Bitcoin wire protocol, so a
   transaction reaches as much of the network as possible.

## Decisions

| Question | Decision |
|---|---|
| How are SV nodes found? | DNS seeds + optional static peers, then crawl `getaddr`/`addr` gossip. |
| Does SV relay affect tx status? | No. Best-effort relay. Teranode stays the only source of verdicts; SV `reject`s are logged and counted only. |
| Where does it run? | Mirrors the Teranode split: `p2p-client` discovers and maintains the shared `sv_peers` table; each `propagation` pod holds its own outbound relay pool. |
| When is a tx relayed? | Only after at least one Teranode accepted it in that batch (or a reaper retry). Never relay a tx no Teranode accepted — protects our ban score with SV peers. |
| Protocol implementation | Reuse Teranode's `services/legacy/peer` (teranode v0.16.1, already a dependency) for the wire protocol, and `services/legacy/addrmgr`'s routability check, behind an `svnode` package boundary. The `sv_peers` store table is the address book; we do not run an `AddrManager` instance (it would be a second, unshared source of truth). |

Rejected alternatives: a purpose-built peer layer on `go-wire` (more protocol
code we would own) and `libsv/go-p2p` (deprecated, go-bt v1, no discovery).

## Architecture

New top-level package `svnode/`. It is the **only** package that imports
`github.com/bsv-blockchain/teranode/services/legacy/...`, so a breaking
Teranode bump is contained there. It also contains the two adapters the legacy
code needs:

- a zap → `ulogger.Logger` adapter;
- a minimal `*settings.Settings` builder that fills only the `Legacy.*`
  fields the peer code reads (`PeerIdleTimeout`, `PeerProcessingTimeout`,
  `PrintInvMessages=false`, `AllowBlockPriority=false`, block-download
  settings at their defaults — we never request blocks).

### `svnode.Tracker` (runs in `p2p-client`)

Owns discovery and peer state.

- Seeds its table from the network's DNS seeds (`go-chaincfg` params, or
  `sv_nodes.dns_seeds` when set) and `sv_nodes.static_peers`.
- Runs a bounded crawler: dial → version/verack → `getaddr` → collect `addr`
  for up to ~35 s (SV nodes answer `getaddr` on a ~30 s Poisson timer;
  the probe returns as soon as a full `addr` reply arrives) → disconnect. Gossiped addresses that pass
  `addrmgr.IsRoutable` are added to the table.
- Writes per-peer state to the `sv_peers` store table.
- Runs whether or not `p2p.datahub_discovery` is enabled.

### `svnode.RelayPool` (runs in each `propagation` pod)

Owns outbound relay connections.

- Holds `sv_nodes.relay.peers` (default 8) persistent `peer.Peer`
  connections chosen from `reachable` rows in `sv_peers`.
- `Relay(txs)` is non-blocking: it enqueues the batch onto a bounded channel
  (`relay.queue_size` batches, default 1000, and at most
  `relay.cache_max_bytes` of queued raw bytes); when full the batch is dropped
  and counted as `sv_relay_txs_total{outcome="dropped_queue"}`. With no live
  connection the batch is dropped up front (`dropped_no_peers`), and again
  at announce time if every connection went away while it was queued, so no
  tx is converted or cached that nobody can request. A stopped pool counts
  its drops as `stopped`.
- Converts each tx to standard (non-EF) serialization, puts it into a
  per-pod TTL cache keyed by txid (its own `relay.cache_max_bytes` cap,
  independent of the queue's) and queues `inv` to each connected peer.
- `OnGetData` serves `tx` from the cache; misses get `notfound`.
- `OnReject` logs and counts; never changes status.

### Propagator hook

After `broadcastInChunks` settles, the raw bytes of the txs with an accepted
outcome from at least one Teranode are passed, in batch order (parents
before children), to `RelayPool.Relay`, which converts them to standard
(non-EF) serialization off the hot path.
The reaper's rebroadcast path calls the same hook. The hot path never waits on
SV relay.

## Data model: `sv_peers`

One row per peer, keyed by `ip:port`. Implemented on every store backend
(Postgres, Pebble, Aerospike, MongoDB), following the datahub endpoint
registry's pattern.

| Field | Meaning |
|---|---|
| `addr` | `ip:port`, primary key |
| `source` | `seed` / `static` / `gossip` |
| `first_seen` | first time the address was learned |
| `user_agent`, `protocol_version`, `services`, `start_height` | from the peer's `version` message on the last successful handshake |
| `state` | `unverified`, `reachable`, `unreachable`, `incompatible` |
| `last_success`, `last_attempt` | handshake timestamps |
| `consecutive_failures` | reset on success |
| `next_attempt_at` | crawler schedule |
| `handshake_latency_ms` | last successful handshake round trip |

Relay feedback (rejects per peer) stays in each propagation pod's memory and
drives that pod's rotation; it is not written back to the store.

Writes are idempotent upserts. Several `p2p-client` replicas only duplicate
some probing; no leader election.

## Discovery lifecycle

1. **Bootstrap.** At start and hourly: resolve DNS seeds, load static peers.
   New addresses are inserted as `unverified`.
2. **Dial.** A worker pool (`crawler.workers`, default 16) takes rows with
   `next_attempt_at <= now`, makes one short-lived connection each and
   upserts every `addr` it hears as `unverified`, `source=gossip`. Every
   gossiped or seeded address must be routable (Teranode `addrmgr` rules,
   plus no multicast, reserved 240/4 or OnionCat); private ranges are
   rejected unless `sv_nodes.allow_private`. One probe adds at most 100 new
   addresses. Static peers are operator-trusted and stored as written.
3. **Classify.**
   - Handshake success → `reachable`, re-probe after
     `crawler.reprobe_interval` (30 m).
   - Failure → increment `consecutive_failures`, `unreachable`, exponential
     backoff from 5 m to `crawler.max_backoff` (24 h).
   - `incompatible` when the peer lacks `NODE_NETWORK` or sends an empty user
     agent; re-probed at `crawler.max_backoff`. Teranode legacy listeners
     count as `reachable`; relaying to them is redundant but harmless.
4. **Prune.** At start and hourly, delete unreachable or incompatible rows
   not reached for longer than `crawler.prune_after` (7 d). Cap total rows
   at `crawler.max_tracked` (5000), evicting the oldest non-reachable rows
   first. Static peers are never pruned; a static peer removed from config
   is demoted to `gossip` so it can be.

## Relay protocol per peer

- **Peer selection:** reachable rows, prefer low handshake latency, randomize,
  spread across /16 subnets. Replace dropped peers within seconds; every
  10 minutes rotate out the peer with the most rejects (if any). Reload
  candidates from `sv_peers` every minute.
- **Announce:** batch `inv` (≤ 50 000 entries per message), sent directly
  rather than through the legacy peer's trickle queue so at most one batch per
  peer is buffered (a slow peer's backlog is dropped and counted). A reaper
  rebroadcast may re-announce a txid to a peer that has it; SV nodes ignore
  such invs.
- **Fee filter:** honour each peer's `feefilter`; txs below it are not
  announced to that peer.
- **Serve:** answer `getdata` from the TTL cache (`relay.cache_ttl` 2 m,
  `relay.cache_max_bytes` 64 MiB, oldest evicted first). Only txs this pod
  queued for relay are ever served; anything else gets `notfound`. A tx larger
  than the cache is not announced.
- **Feedback:** `reject` → debug log (txid, peer, reason) +
  `sv_relay_rejects_total{reason}`; also feeds rotation. Each served `tx` →
  `sv_relay_txs_total{outcome="served"}` (the best available signal that an
  SV node took it).
- **Shutdown:** stop accepting relays and disconnect every peer.

The relay never changes a tx's status, never blocks or requeues a batch, and
never relays a tx no Teranode accepted.

## Configuration

```yaml
sv_nodes:
  enabled: true              # default ON
  static_peers: []           # host:port; always tracked, never pruned
  dns_seeds: []              # override; empty = network defaults from go-chaincfg
  allow_private: false       # admit private ranges past the addrmgr routability check
  crawler:
    workers: 16
    reprobe_interval_seconds: 1800
    max_backoff_seconds: 86400
    prune_after_hours: 168
    max_tracked: 5000
  relay:
    peers: 8
    queue_size: 1000           # batches awaiting relay
    cache_ttl_seconds: 120
    cache_max_bytes: 67108864   # resident in the propagation pod
```

Overridable through env, e.g. `BSV_BROADCASTER_SV_NODES_ENABLED=false`
(`ARCADE_SV_NODES_ENABLED` via the legacy shim).

Per network:

- **mainnet / testnet:** go-chaincfg DNS seeds.
- **teratestnet / tstn:** no SV seeds. With no static peers, the tracker logs
  once at info and idles; `/health` reports zero peers. Nothing fails.

## Observability

- api-server `/health` gains an `sv_nodes` block: enabled flag and peer
  counts by state (read from the store). Relay connections live in the
  propagation pods, so they are reported by the `sv_relay_connected` gauge,
  not `/health`.
- Gauges (all prefixed `bsv_broadcaster_`): `sv_peers{state}`,
  `sv_relay_connected`.
- Counters: `sv_crawler_probes_total{outcome}`,
  `sv_relay_txs_total{outcome}` (announced, served, notfound, dropped_queue,
  dropped_no_peers, stopped, dropped_peer_queue, convert_error,
  below_feefilter, too_large_for_cache),
  `sv_relay_rejects_total{reason}`.
- Logs use the shared snake_case `logfields` canon.

Readiness never depends on SV state.

## Failure handling

| Situation | Behaviour |
|---|---|
| DNS seed resolution fails | Retry bootstrap after 1 min while the table has nothing usable, else hourly; keep probing known peers |
| No reachable SV peers | Pool idles; gauge 0; accepted txs counted as `dropped_no_peers`; while it has no connection and no candidate to dial (no reachable `sv_peers` rows and no static peers, or all cooling down), a warn log rate-limited to one a minute (not on a network with no seeds and no static peers, below); propagation unaffected |
| Peer disconnects / misbehaves | Replace it and cool the address down (5 min; 30 min when rotated out for rejects) |
| Relay queue full | Drop; `sv_relay_txs_total{outcome="dropped_queue"}` |
| Pool stopping (rollout) | Propagation stops first; anything still relayed is dropped as `sv_relay_txs_total{outcome="stopped"}` |
| Tx bigger than the whole cache | Not announced (it could never be served); `sv_relay_txs_total{outcome="too_large_for_cache"}` |
| EF → standard conversion fails | Skip that tx; `sv_relay_txs_total{outcome="convert_error"}`; Teranode status unaffected |
| `p2p-client` not deployed | `sv_peers` has no reachable rows → pool connects to `static_peers` directly, logging once at info per episode |
| Unsolicited block data from a peer | Disconnect that peer. The legacy peer decodes a block in memory before any hook runs, so the first one costs memory; the pod's limit should leave headroom. |
| Network with no SV seeds and no static peers | Tracker and relay pool each log once at info and idle; no recurring warnings. |
| Egress blocked (8333 / 18333) | Peers go `unreachable`; visible in `/health`. Deployment adds the egress rule in flux. |

## Testing

- **Unit:** crawler and relay pool against an in-process fake SV peer (go-wire
  over loopback): handshake, getaddr → addr ingestion, inv → getdata → tx,
  notfound, reject, feefilter, and the backoff / prune state machine with a
  fake clock.
- **Store:** `sv_peers` contract test run against every backend using the
  existing tag-gated suites.
- **Propagator:** only Teranode-accepted txs reach `Relay`; relay never alters
  statuses; a full queue does not block; EF input reaches the fake peer as
  standard bytes; reaper rebroadcast success also relays.
- **Live verification:** run `--mode all` against testnet, confirm peers go
  `reachable`, the pool connects, and `sv_relay_txs_total{outcome="served"}`
  rises after submitting a tx.
- **Follow-up (not in this change):** a tag-gated e2e scenario with a
  `bitcoin-sv` regtest container asserting the tx reaches its mempool.

## Out of scope

- Inbound SV connections (we only dial out).
- Downloading blocks or headers from SV nodes.
- Using SV responses for tx status or double-spend detection.
- Flux / deployment changes beyond noting the egress requirement.
