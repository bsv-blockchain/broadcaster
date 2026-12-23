# Production Kafka topics

BSV Broadcaster does **not** create Kafka topics itself. Production clusters
typically disable auto-creation, and the startup checks fail closed instead of
letting the broker default decide the width. `bsv-broadcaster.propagation` must
have **at least `propagation.partitions`**. When `kafka.min_partitions` is
greater than 1, `bsv-broadcaster.block_processed` must already exist with at
least that many partitions before a bump-builder (or `mode: all`) pod starts;
other modes do not check it. This guide lists every topic an operator needs to
pre-create, with partition, replication, and retention guidance. Names below
use the default `kafka.topic_prefix`. Clusters upgrading from a release that
did not check `block_processed` should read
[Upgrading to the `block_processed` floor](#upgrading-to-the-block_processed-floor)
before raising `kafka.min_partitions`.

This guide assumes a production deployment with `kafka.backend: sarama` pointed
at an external Kafka cluster. Standalone profiles (`kafka.backend: memory`)
don't need any of this — see [`getting-started.md`](getting-started.md).

## Topics BSV Broadcaster uses

| Topic                          | Partitions                | Consumer group(s)                  | Purpose                                                              |
| ------------------------------ | ------------------------- | ---------------------------------- | -------------------------------------------------------------------- |
| `bsv-broadcaster.propagation`           | **≥ `propagation.partitions`** (default 1) | `<consumer_group>-propagation`     | API server → propagation: txs to broadcast to datahubs.              |
| `bsv-broadcaster.block_processed`       | **≥ N** (N = bump-builder replicas; ≥ `kafka.min_partitions` when > 1) | `<consumer_group>-bump-builder` | API server → bump-builder: BLOCK_PROCESSED signals from Merkle Service. |
| `bsv-broadcaster.tx_status`             | Any (1 is fine; not checked) | ephemeral per-subscriber groups | All services → SSE/webhook: tx status mutations.                     |
| `bsv-broadcaster.transaction`           | 1 (currently unused)      | none                               | Defined in `AllTopics()` but retired with `tx_validator`. Create or skip. |
| `bsv-broadcaster.propagation.dlq`       | 1                         | none (operator-inspected)          | Failed propagation messages after max retries.                       |
| `bsv-broadcaster.block_processed.dlq`   | 1                         | none (operator-inspected)          | Failed BLOCK_PROCESSED messages after max retries.                   |
| `bsv-broadcaster.tx_status.dlq`         | 1                         | none (operator-inspected)          | Failed status-update messages after max retries.                     |
| `bsv-broadcaster.transaction.dlq`       | 1                         | none                               | DLQ for retired topic; safe to skip.                                 |

Consumer-group base name comes from `kafka.consumer_group` in config (default
`bsv-broadcaster`). Service-specific suffixes (`-propagation`, `-bump-builder`) are
applied automatically — operators only configure the base name.

Topic names are `<kafka.topic_prefix>.<name>` (default prefix
`bsv-broadcaster`). Deployments that predate the BSV Broadcaster rebrand set
`kafka.topic_prefix: arcade` to keep their existing `arcade.*` topics; see
[the migration guide](migration-arcade-to-bsv-broadcaster.md).

## Partition counts

### `bsv-broadcaster.propagation` — at least `propagation.partitions`

The propagation service runs one dep-aware dispatcher per partition claim.
Each dispatcher owns its own in-memory dependency index, so a parent and its
child must land on the **same** partition for the child to be held behind its
parent.

Intake guarantees that for transactions submitted together: `POST /txs`
computes a partition key per **dependency family** — every tx in the request
connected through in-batch spends shares one key (the lexicographically
smallest member txid, so a shuffled resubmission maps to the same partition).
A whole family therefore lands on one partition, and per-partition order
delivers parents before children.

Chains that span requests get the same treatment through the store: every row
persists the partition key its message was published with, and a single
`POST /tx` whose input spends a transaction still held by a dispatcher
(`RECEIVED` or `SENT_TO_NETWORK`) reuses that parent's key
(`propagation.parent_key_lookup_max_inputs` bounds how many inputs are
consulted). A parent parked at `PENDING_RETRY` is not followed: the dispatcher
has released it and the reaper rebroadcasts it outside Kafka, so a child of a
parked parent goes through the missing-parent safety net. A wallet paying out of its own
unconfirmed change one request at a time therefore lands its whole chain on
one partition, and each hop is held behind the previous one instead of racing
it to the datahub. A `POST /txs` family whose parent outside the batch is in
flight joins that parent's partition the same way.

A resubmission keeps the key its row was stored with, so it rejoins its earlier
message even if a parent has been accepted in between: a single `POST /tx`
retry, the loser of two identical concurrent submissions (it republishes under
the winner's stored key, even if that row has advanced since the CAS), and a `POST /txs` retry, whose whole family follows
any member still in flight or being republished. The one gap is two concurrent
batches that straddle a parent's acceptance and share a family: a member the
losing batch inserted keeps the key it chose, and a later child following it
falls back to the safety net below.

What remains is the genuine race: a child submitted before its parent, a
parent that is already `ACCEPTED_BY_NETWORK` (Teranode has it, so the child can
go anywhere), or a parent submitted through another region. Such a child can
reach a datahub before its parent and draw `TX_MISSING_PARENT`. That is
treated as a **condition, not a verdict** — the tx rides the bounded requeue,
then parks at `PENDING_RETRY` for the reaper's durable retry queue. The only
path to `REJECTED` is BSV Broadcaster's own store showing an ancestor
terminally rejected.

BSV Broadcaster enforces the floor at startup with `kafka.CheckMinPartitions`. A missing
topic, or a topic with fewer partitions than `propagation.partitions`, aborts
startup. More partitions than configured is allowed — but note the producer
hashes over the topic's **actual** partition count, so extra partitions carry
real traffic and get their own dispatchers. `propagation.partitions` is a
fail-closed assertion, not a placement control.

Sizing: run at most `propagation.partitions` propagation replicas. Extra
replicas idle as standbys for failover. A single request whose transactions
are all one dependency family lands entirely on one partition, so batches that
are one long chain — or that contain a consolidation tx spending many
in-request outputs — serialize regardless of partition count.

### Widening an existing deployment

Partition counts can be increased in place. Do it **topic first**, so BSV Broadcaster is
never configured for more partitions than the topic has (that combination is a
boot-time hard fail):

```bash
# 1. Widen the topic.
rpk topic add-partitions bsv-broadcaster.propagation --num 3   # 1 -> 4 total

# 2. Raise propagation.partitions to the new count (config or
#    BSV_BROADCASTER_PROPAGATION_PARTITIONS), then roll the propagation pods.

# 3. Scale replicas up to at most the partition count.
kubectl scale deploy/propagation --replicas=4
```

Between steps 1 and 2 the producer already hashes over the wider topic, so a
family submitted before the widen and its continuation submitted after can map
to different partitions. That window is what the missing-parent safety net
exists for. During it, watch:

- `bsv_broadcaster_propagation_missing_parent_total{outcome="requeued"}` — a burst is
  expected; it should return to baseline once the remap window passes.
- `bsv_broadcaster_propagation_parked_depth` — a transient rise is normal; sustained
  growth means chains are not converging.
- `bsv_broadcaster_propagation_outcome_total{outcome="rejected"}` — should **not**
  move. A spike would mean ordering artifacts reached a verdict, which the
  condition-not-verdict rule is designed to make impossible.

For a zero-race alternative, drain the topic and recreate it at the target
width before rolling pods.

### `bsv-broadcaster.block_processed` — match bump-builder scale

Every bump-builder replica joins the one shared group
`<consumer_group>-bump-builder`, so partition count should be
**≥ the maximum concurrent bump-builder pod count**. A topic with fewer
partitions than consumers in the group leaves some replicas permanently idle.

Worked example: if you run 4 bump-builder replicas, create
`bsv-broadcaster.block_processed` with at least 4 partitions and set
`kafka.min_partitions: 4` so a narrower topic fails bump-builder startup instead
of silently idling replicas. Sizing higher than the current pod count is fine
and gives headroom to scale out without recreating the topic.

### `bsv-broadcaster.tx_status` — any width

Each SSE manager and webhook service subscribes with its own ephemeral consumer
group (see [Consumer-group naming](#consumer-group-naming)), so every pod reads
every partition. Partition count therefore does not limit how many SSE or
webhook pods you can run, and a 1-partition `tx_status` is a valid production
setup. `kafka.min_partitions` does not apply to it, and there is no reason to
repartition it when scaling SSE or webhook replicas.

### Dead-letter topics — 1 partition is fine

DLQ topics receive failed messages after the in-process consumer exhausts
`kafka.max_retries` (default 5). BSV Broadcaster never reads from them; operators
inspect manually. One partition is sufficient.

## Replication and durability

BSV Broadcaster's sync producer uses `RequiredAcks: WaitForAll` — every produce
waits for all in-sync replicas. Under-replicated partitions will stall
writes, so size your replication factor and `min.insync.replicas` for
your cluster's availability target.

Suggested for a typical 3-broker production cluster:

- `--replication-factor 3`
- `min.insync.replicas=2` (tolerates one broker down without stalling writes)

## Retention

BSV Broadcaster does not enforce or assume any retention policy. Suggested defaults:

- **Hot topics** (`bsv-broadcaster.propagation`, `bsv-broadcaster.block_processed`,
  `bsv-broadcaster.tx_status`) — 24h to 7d. These are operational queues; once
  consumed they have no replay value beyond troubleshooting.
- **DLQ topics** — 14d to 30d so you have a reasonable inspection window
  before failed messages age out.

`cleanup.policy=delete` (the broker default) is correct for all topics;
none of them are log-compacted.

## Creating the topics

### Using `rpk` (Redpanda CLI)

```bash
# Hot path
# --partitions must be >= propagation.partitions (default 1). To go wider
# later, see "Widening an existing deployment" above.
rpk topic create bsv-broadcaster.propagation \
  --partitions 1 \
  --replicas 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=604800000   # 7 days

rpk topic create bsv-broadcaster.block_processed \
  --partitions 4 \
  --replicas 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=604800000

rpk topic create bsv-broadcaster.tx_status \
  --partitions 4 \
  --replicas 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=86400000    # 1 day

# DLQs
for t in bsv-broadcaster.propagation.dlq bsv-broadcaster.block_processed.dlq bsv-broadcaster.tx_status.dlq; do
  rpk topic create "$t" \
    --partitions 1 \
    --replicas 3 \
    --config min.insync.replicas=2 \
    --config retention.ms=2592000000   # 30 days
done
```

Adjust `--partitions 4` for `bsv-broadcaster.block_processed` to at least your
bump-builder replica count and `kafka.min_partitions`. The width of
`bsv-broadcaster.tx_status` is not checked; any count works.

### Using `kafka-topics.sh` (Apache Kafka CLI)

```bash
BS=localhost:9092

# Hot path
kafka-topics.sh --bootstrap-server "$BS" --create \
  --topic bsv-broadcaster.propagation \
  --partitions 1 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=604800000

kafka-topics.sh --bootstrap-server "$BS" --create \
  --topic bsv-broadcaster.block_processed \
  --partitions 4 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=604800000

kafka-topics.sh --bootstrap-server "$BS" --create \
  --topic bsv-broadcaster.tx_status \
  --partitions 4 --replication-factor 3 \
  --config min.insync.replicas=2 \
  --config retention.ms=86400000

# DLQs
for t in bsv-broadcaster.propagation.dlq bsv-broadcaster.block_processed.dlq bsv-broadcaster.tx_status.dlq; do
  kafka-topics.sh --bootstrap-server "$BS" --create \
    --topic "$t" \
    --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config retention.ms=2592000000
done
```

## Consumer-group naming

Every BSV Broadcaster service derives its consumer group from the single
`kafka.consumer_group` config value, with a service-specific suffix:

- `<group>-propagation` reads `bsv-broadcaster.propagation`
- `<group>-bump-builder` reads `bsv-broadcaster.block_processed`
- `bsv-broadcaster.tx_status` subscribers (SSE manager, webhook service) use unique
  ephemeral group IDs (`bsv-broadcaster-events-<hex>`) so every subscriber sees every
  message.

Set `kafka.consumer_group` to a value unique per environment
(e.g. `bsv-broadcaster-mainnet-prod`, `bsv-broadcaster-testnet`) so groups don't collide if
multiple deployments share a Kafka cluster.

## What BSV Broadcaster checks at startup

| Check | Topic | Runs in modes | Fails when |
| ----- | ----- | ------------- | ---------- |
| `kafka.CheckMinPartitions` | `<prefix>.propagation` | every mode | the topic is missing or has fewer than `propagation.partitions` partitions |
| `kafka.CheckPartitions` | `<prefix>.block_processed` | `bump-builder`, `all` | `kafka.min_partitions > 1` and the topic is missing or has fewer than `kafka.min_partitions` partitions |

`<prefix>` is `kafka.topic_prefix` (default `bsv-broadcaster`). Both checks are
**hard fails**: the pod exits before any service starts.

- The `block_processed` floor runs only in the modes that consume the topic.
  `api-server` publishes to it but never reads it, and `sse`, `webhook`,
  `propagation`, `p2p-client`, `watchdog` and `chaintracks` never touch it, so
  those pods start even when `block_processed` is missing or narrow. A bad
  topic stops BUMP construction, not the whole deployment.
- `kafka.min_partitions` of 0 or 1 skips the `block_processed` floor in every
  mode (standalone / single replica). A forgotten topic can then still
  auto-create on first publish; with `auto.create.topics.enable=false`
  (recommended for production) it surfaces as a produce error at first traffic
  instead.
- The metadata probe sets Sarama `AllowAutoTopicCreation` to false, so neither
  check creates a missing topic on a broker that would otherwise auto-create it
  at the default width.
- `<prefix>.tx_status`, `<prefix>.transaction` and the DLQs are never checked.
- The in-memory broker never reports a topic as missing; unknown topics there
  report one partition, so `mode: all` on `kafka.backend: memory` fails the
  floor when `kafka.min_partitions` is greater than 1. Leave it at 0 or 1 for
  standalone profiles.

Pre-create every topic in the table at the top of this guide so partition
counts match the deployment.

## Upgrading to the `block_processed` floor

Releases before this check never inspected `block_processed`, even with
`kafka.min_partitions > 1`. Many clusters therefore have a `block_processed`
topic that the broker auto-created on the first `BLOCK_PROCESSED` callback, at
the broker default width (`num.partitions`, often 1). Some have no topic at
all, because no block has been processed yet or because auto-creation is
disabled. If `kafka.min_partitions > 1` is already set in such a cluster, the
first bump-builder (or `mode: all`) pod on the new release exits with one of:

```text
kafka partition check: topic bsv-broadcaster.block_processed not found on broker; create it with at least 4 partitions before startup (horizontal scaling): topic not found
kafka partition check: topic bsv-broadcaster.block_processed has 1 partitions, need at least 4 for horizontal scaling
```

Other modes keep starting normally. Fix the topic **before** rolling out the
release (or before raising `kafka.min_partitions`), topic first:

```bash
# 1. See whether the topic exists and how wide it is.
rpk topic describe bsv-broadcaster.block_processed
# or: kafka-topics.sh --bootstrap-server "$BS" --describe --topic bsv-broadcaster.block_processed

# 2a. Missing: create it at least kafka.min_partitions wide
#     (full flags under "Creating the topics" below).
rpk topic create bsv-broadcaster.block_processed --partitions 4 --replicas 3

# 2b. Too narrow: add partitions in place. --num is the number to ADD.
rpk topic add-partitions bsv-broadcaster.block_processed --num 3   # 1 -> 4 total
# or: kafka-topics.sh --bootstrap-server "$BS" --alter \
#       --topic bsv-broadcaster.block_processed --partitions 4

# 3. Roll out the release, then scale bump-builder up to at most the
#    partition count.
```

If the topic can't be fixed before the rollout, leave `kafka.min_partitions`
at 0 or 1 for now. That skips the floor, so behavior matches earlier releases.
Raise the value once the topic is wide enough. If a bump-builder pod does fail
the check, only BUMP construction stops. The `<consumer_group>-bump-builder`
group starts from the oldest offset, so `BLOCK_PROCESSED` messages published to
an existing topic while it is down are consumed once the pod starts again,
within the topic's retention.

Use the prefix your deployment runs with: clusters that set
`kafka.topic_prefix: arcade` check `arcade.block_processed`.
