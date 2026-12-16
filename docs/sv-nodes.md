# SV node tracking and relay

BSV Broadcaster propagates transactions to Teranode datahubs only. Legacy SV
nodes — still a large part of the network — see a transaction only if some
Teranode relays it onward. `sv_nodes` closes that gap: it discovers SV nodes
on the legacy Bitcoin wire protocol and, by default, relays every
Teranode-accepted transaction to a pool of them.

The feature has two components, mirroring the existing Teranode discovery /
propagation split:

| Component | Runs in | Does |
|---|---|---|
| `svnode.Tracker` | `p2p-client` mode | Crawls DNS seeds and `addr` gossip, keeping per-peer state in the shared `sv_peers` store table. Runs whether or not `p2p.datahub_discovery` is enabled. |
| `svnode.RelayPool` | `propagation` mode | Holds a handful of outbound connections to `reachable` rows from `sv_peers` and announces every Teranode-accepted transaction to them. One pool per propagation pod. |

Both are on by default (`sv_nodes.enabled: true`).

## Status contract

Teranode is, and remains, the only source of transaction verdicts. SV relay
is purely best-effort and additive:

- Only transactions at least one Teranode has already accepted are ever
  relayed to SV nodes — never a transaction no Teranode accepted.
- A `reject` from an SV peer is logged and counted; it never changes a
  transaction's status, never triggers a resubmission, and is not visible on
  `GET /tx/{txid}`. It does feed the relay pool's own peer rotation (see
  Troubleshooting) — that only changes which SV nodes we're connected to, not
  any transaction's status.
- A peer that sends unsolicited block data (we never request blocks) is
  disconnected. Relay only dials out; it never accepts inbound connections.
- Neither component gates pod readiness: the tracker signals ready as soon as
  it has loaded `sv_peers`, and the relay pool signals ready before its first
  connection attempt. A rollout or a `/ready` check never waits on SV
  discovery or relay connectivity.

In short: SV relay can only help a transaction propagate further. It cannot
reject, delay, or otherwise affect the status BSV Broadcaster reports for it.

## Configuration

```yaml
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
    cache_max_bytes: 67108864   # caps the queue and the cache each (~2x resident); mind the pod memory limit
```

| Key | Meaning | Default |
|---|---|---|
| `enabled` | Turns tracking and relay on or off together. | `true` |
| `static_peers` | `host:port` SV nodes that are always tracked, never pruned, and used as the relay pool's fallback when `sv_peers` has no `reachable` row (e.g. no `p2p-client` deployed yet). Required on networks with no DNS seeds (`teratestnet`, `tstn`). | `[]` |
| `dns_seeds` | Overrides the network's built-in `go-chaincfg` seeds. | `[]` (network's built-in seeds) |
| `allow_private` | Admits private/loopback/CGNAT addresses from seeds and gossip. Gossip is unauthenticated, so this stays off outside regtest/lab networks. | `false` |
| `crawler.workers` | Concurrent probe dials. | `16` |
| `crawler.reprobe_interval_seconds` | How often a `reachable` peer is re-probed. | `1800` (30 m) |
| `crawler.max_backoff_seconds` | Ceiling on the exponential backoff applied to a failing peer (starts at 5 m, doubles per failure); also the re-probe interval for an `incompatible` peer. | `86400` (24 h) |
| `crawler.prune_after_hours` | How long a stale `unreachable`/`incompatible` row is kept before it is deleted: for `unreachable`, time since its last success (or first sighting, if it never succeeded); for `incompatible`, time since first sighting (its handshake succeeds, so last-success keeps refreshing). Static peers are never pruned. | `168` (7 d) |
| `crawler.max_tracked` | Cap on total rows in `sv_peers`; the oldest non-reachable, non-static rows are evicted first once over the cap. | `5000` |
| `relay.peers` | Outbound SV connections held per propagation pod. `0` disables relay entirely (tracking keeps running). | `8` |
| `relay.queue_size` | Accepted-tx batches buffered for relay; a full queue drops the batch. While the pod holds no SV connection nothing is queued at all (outcome `dropped_no_peers`). | `1000` |
| `relay.cache_ttl_seconds` | How long a relayed transaction's bytes stay available to answer `getdata`. | `120` (2 m) |
| `relay.cache_max_bytes` | Byte cap, in raw transaction bytes, applied separately to the relay queue and to the `getdata` cache: two independent caps of the same size, both resident in the propagation pod. Worst case the pool holds about 2× this in raw bytes, plus the decoded `wire.MsgTx` overhead of the cached copies (several times the wire size for small transactions). A transaction bigger than the whole cache is never announced. Size the propagation pod's memory limit for that worst case, or lower this key — `deploy/propagation.yaml` sets 16 MiB to fit its 256Mi limit. | `67108864` (64 MiB) |

Every key is overridable with a `BSV_BROADCASTER_SV_NODES_*` environment
variable (the legacy `ARCADE_` prefix also works), e.g.:

```sh
BSV_BROADCASTER_SV_NODES_ENABLED=false
BSV_BROADCASTER_SV_NODES_STATIC_PEERS="host:port,host:port"
```

## Networking requirement

Both the tracker and the relay pool dial out over the legacy Bitcoin wire
protocol. Egress must be open from `p2p-client` and `propagation` pods to:

- TCP **8333** on mainnet
- TCP **18333** on testnet

Teranode-only networks (`teratestnet`, `tstn`) have no SV seeds at all; list
`static_peers` there or the tracker idles with nothing to crawl. Add the
egress rule in your deployment's network policy (e.g. a flux-managed
`NetworkPolicy`) alongside the rollout — it is not created automatically.

## Observability

`GET /health` reports an `sv_nodes` block: whether the feature is enabled and
tracked-peer counts by crawl state, read from the shared `sv_peers` table at
most every 30 seconds per api-server pod (the table changes slowly and each
read is a full scan).
Relay connections live in propagation pods, not api-server, so they are not
part of this block — watch `bsv_broadcaster_sv_relay_connected` instead.

```json
"sv_nodes": {
  "enabled": true,
  "peers": {"unverified": 3, "reachable": 41, "unreachable": 12, "incompatible": 2}
}
```

The block's shape depends on what the pod can see:

- No store wired: the whole `sv_nodes` block is omitted.
- `sv_nodes.enabled: false`: the block is just `{"enabled": false}`.
- Store error: `peers` is omitted until the first `sv_peers` read succeeds
  (a later failed refresh keeps serving the last counts) — a block showing
  only `"enabled": true` means this api-server pod can't read the table (a
  store problem, not a tracker/relay one).

Metrics (all prefixed `bsv_broadcaster_`):

| Metric | Reports |
|---|---|
| `sv_peers{state}` | Tracked SV nodes by crawl state, per `p2p-client` replica — several replicas duplicate some probing, so aggregate with `max by (state)`, not `sum`. |
| `sv_crawler_probes_total{outcome}` | Tracker probe outcomes: `reachable`, `incompatible`, `failed`. |
| `sv_relay_connected` | This propagation pod's live outbound SV connections. |
| `sv_relay_txs_total{outcome}` | Relay events per transaction: `announced`, `served`, `notfound`, `dropped_queue` (queue full or over its byte cap), `dropped_no_peers` (the pod held no SV connection, so the tx was not queued, converted or cached), `stopped` (relayed while the pool was shutting down — expected on every rollout), `dropped_peer_queue`, `convert_error`, `below_feefilter`, `too_large_for_cache`. |
| `sv_relay_rejects_total{reason}` | `reject` messages received from SV peers, by reject code. Never affects a transaction's status; does drive the pool's rejects-based rotation (see Troubleshooting). |

Logs: the tracker logs as `sv-tracker`, the relay pool as `sv-relay` —
filter on the structured log's `logger` field.

## Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| All peers `unreachable` in `/health` | Egress to TCP 8333/18333 is blocked. Check the deployment's network policy. |
| Relay pool stays idle, `sv_relay_connected` is `0` | On `teratestnet`/`tstn` there are no SV seeds — set `sv_nodes.static_peers`. Otherwise check that `sv_peers` has `reachable` rows (the `p2p-client` deployment is running and has egress). |
| A peer took a while to reconnect after dropping | Expected: a dial failure or disconnect cools that address down for 5 minutes, and a peer rotated out for rejects (below) cools down for 30. The pool also only re-reads `sv_peers` for new candidates once a minute, so a freshly `reachable` row can take up to that long to be picked up. |
| Connections keep rotating away from one or two peers | Every 10 minutes the pool drops whichever connected peer has accumulated the most `reject`s (see `sv_relay_rejects_total{reason}`) and cools it down for 30 minutes, so the pool drifts toward peers that accept what we relay. Expected behavior, not a bug. |
| Many `below_feefilter` outcomes | Connected peers' advertised `feefilter` sits above the fee rate of the transactions being relayed. Not an error — those peers simply won't accept anything that cheap. |
| `dropped_queue` rising | `relay.queue_size` is too small for the sustained accept rate, or `relay.peers` is too few/slow to drain it. Raise `queue_size` first; add peers if announcing itself is the bottleneck. |
| `dropped_no_peers` rising | The pod has no live SV connection — see the idle-pool row above. Nothing is lost that relay could have delivered; the pool just skips the work. |
| `stopped` counts after a rollout | Expected: transactions accepted while a propagation pod was shutting down are not relayed. |
| `dropped_peer_queue` on one peer | That peer is slow to read; its per-connection buffer (fixed, not configurable) is full. Harmless — other peers still get the announcement. |

## Turning it off

```sh
BSV_BROADCASTER_SV_NODES_ENABLED=false
```

Disables both the tracker and the relay pool. Teranode propagation is
unaffected either way — this feature only adds a second, best-effort relay
path alongside it.
