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
| Protocol implementation | Reuse Teranode's `services/legacy/peer` and `services/legacy/addrmgr` (teranode v0.16.1, already a dependency) behind an `svnode` package boundary. |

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

- Seeds a Teranode `addrmgr.AddrManager` (data dir under
  `p2p.storage_path`) from the network's DNS seeds (`go-chaincfg` params, or
  `sv_nodes.dns_seeds` when set) and `sv_nodes.static_peers`.
- Runs a bounded crawler: dial → version/verack → `getaddr` → collect `addr`
  for ~10 s → disconnect. Feeds addresses back into addrmgr and the store.
- Writes per-peer state to the `sv_peers` store table.
- Runs whether or not `p2p.datahub_discovery` is enabled.

### `svnode.RelayPool` (runs in each `propagation` pod)

Owns outbound relay connections.

- Holds `sv_nodes.relay.peers` (default 8) persistent `peer.Peer`
  connections chosen from `reachable` rows in `sv_peers`.
- `Relay(txs)` is non-blocking: it enqueues onto a bounded channel
  (`relay.queue_size`, default 10 000); when full the txs are dropped and
  `sv_relay_dropped_total` is incremented.
- Puts each tx's standard serialization into a per-pod TTL cache keyed by
  txid and queues `inv` to each connected peer.
- `OnGetData` serves `tx` from the cache; misses get `notfound`.
- `OnReject` logs and counts; never changes status.

### Propagator hook

After `broadcastBatchToEndpoints` settles, the txs with an accepted outcome
from at least one Teranode are converted to standard (non-EF) serialization
and passed, in batch order (parents before children), to `RelayPool.Relay`.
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
| `last_relay_at`, `reject_count_24h` | relay feedback written by propagation pods, rate-limited |

Writes are idempotent upserts. Several `p2p-client` replicas only duplicate
some probing; no leader election.

## Discovery lifecycle

1. **Bootstrap.** At start and hourly: resolve DNS seeds, load static peers.
   New addresses are inserted as `unverified`.
2. **Dial.** A worker pool (`crawler.workers`, default 16) takes rows with
   `next_attempt_at <= now`, makes one short-lived connection each and
   upserts every `addr` it hears as `unverified`, `source=gossip`. Every
   address passes `ssrfguard`; private ranges are rejected unless
   `sv_nodes.allow_private`.
3. **Classify.**
   - Handshake success → `reachable`, re-probe after
     `crawler.reprobe_interval` (30 m).
   - Failure → increment `consecutive_failures`, `unreachable`, exponential
     backoff from 5 m to `crawler.max_backoff` (24 h).
   - `incompatible` when the peer lacks `NODE_NETWORK`, reports a height far
     below our chaintracks tip, or presents a non-node user agent (crawler,
     SPV client). Teranode legacy listeners count as `reachable`; relaying to
     them is redundant but harmless.
4. **Prune.** Delete rows `unreachable` for longer than
   `crawler.prune_after` (7 d). Cap total rows at `crawler.max_tracked`
   (5000), evicting the oldest unreachable first. Static peers are never
   pruned.

## Relay protocol per peer

- **Peer selection:** reachable rows, prefer low handshake latency, randomize,
  spread across /16 subnets. Replace dropped peers within seconds; every
  10 minutes rotate out the worst peer by reject rate / ping latency. Reload
  candidates from `sv_peers` every minute.
- **Announce:** batch `inv` (≤ 50 000 entries per message). The legacy peer's
  known-inventory set prevents re-announcing a txid to the same peer.
- **Fee filter:** honour each peer's `feefilter`; txs below it are not
  announced to that peer.
- **Serve:** answer `getdata` from the TTL cache (`relay.cache_ttl` 2 m,
  `relay.cache_max_bytes` 256 MiB, oldest evicted first). Never serve a tx we
  did not announce.
- **Feedback:** `reject` → debug log (txid, peer, reason) +
  `sv_relay_rejects_total{reason}`; also feeds rotation and
  `sv_peers.reject_count_24h`. Each served `tx` → `sv_relay_tx_served_total`
  (the best available signal that an SV node took it).
- **Shutdown:** stop accepting relays, drain in-flight getdata (≤ 5 s),
  disconnect.

The relay never changes a tx's status, never blocks or requeues a batch, and
never relays a tx no Teranode accepted.

## Configuration

```yaml
sv_nodes:
  enabled: true              # default ON
  static_peers: []           # host:port; always tracked, never pruned
  dns_seeds: []              # override; empty = network defaults from go-chaincfg
  allow_private: false       # ssrfguard rule, same as datahub URLs
  crawler:
    workers: 16
    reprobe_interval: 30m
    max_backoff: 24h
    prune_after: 168h
    max_tracked: 5000
  relay:
    peers: 8
    queue_size: 10000
    cache_ttl: 2m
    cache_max_bytes: 268435456
```

Overridable through env, e.g. `BSV_BROADCASTER_SV_NODES_ENABLED=false`
(`ARCADE_SV_NODES_ENABLED` via the legacy shim).

Per network:

- **mainnet / testnet:** go-chaincfg DNS seeds.
- **teratestnet / tstn:** no SV seeds. With no static peers, the tracker logs
  once at info and idles; `/health` reports zero peers. Nothing fails.

## Observability

- `/health` gains an `sv_nodes` block: enabled flag, peer counts by state,
  relay pool connected peers.
- Gauges: `sv_peers{state}`, `sv_relay_connected`.
- Counters: `sv_relay_tx_announced_total`, `sv_relay_tx_served_total`,
  `sv_relay_rejects_total{reason}`, `sv_relay_dropped_total`,
  `sv_relay_convert_errors_total`, `sv_crawler_dials_total{result}`.
- Logs use the shared snake_case `logfields` canon.

Readiness never depends on SV state.

## Failure handling

| Situation | Behaviour |
|---|---|
| DNS seed resolution fails | Retry with backoff; keep probing known peers |
| No reachable SV peers | Pool idles; gauge 0; warn log rate-limited to one a minute; propagation unaffected |
| Peer disconnects / misbehaves | Replace; count the failure against its row |
| Relay queue full | Drop; `sv_relay_dropped_total` |
| EF → standard conversion fails | Skip that tx; `sv_relay_convert_errors_total`; Teranode status unaffected |
| `p2p-client` not deployed | `sv_peers` empty → pool connects to `static_peers` directly, warns once |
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
- **e2e (tag-gated):** a `bitcoin-sv` regtest container in the harness; submit
  through broadcaster, assert the tx is in the SV node's mempool
  (`getrawmempool`).

## Out of scope

- Inbound SV connections (we only dial out).
- Downloading blocks or headers from SV nodes.
- Using SV responses for tx status or double-spend detection.
- Flux / deployment changes beyond noting the egress requirement.
