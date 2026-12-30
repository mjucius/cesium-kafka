# cesium-kafka

[![CI](https://github.com/mjucius/cesium-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/mjucius/cesium-kafka/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A Kafka delayed-message relay. It consumes a source topic and delivers each record to a destination
topic at the time the producer asked for, with exactly-once delivery.

Producers attach one header to a record:

| Header | Value | Meaning |
|---|---|---|
| `cesium-delay-ms` | ASCII decimal millis | relay N ms after the source record's timestamp |
| `cesium-deliver-at` | ASCII decimal epoch-millis (UTC) | relay at an absolute instant |

Records without a delay header (or already due) relay immediately. Key, value, and all
non-`cesium-*` headers are preserved byte-for-byte.

## Status

**2.x**, a ground-up rewrite of an earlier
proof-of-concept. See the
[CHANGELOG](CHANGELOG.md) for the release notes and [docs/design.md](docs/design.md) for the complete
design (architecture, exactly-once transaction/fencing analysis, failure matrix, store SPI).

What is supported, and how stable:

- The runnable application is the supported product. Releases are repo-only: each tagged release
  publishes the distribution archives (`distTar`/`distZip`) on its
  [GitHub Release](https://github.com/mjucius/cesium-kafka/releases). There is no Maven Central
  artifact or published container image; build the image from the included `Dockerfile`. See
  [ADR-0017](docs/adr/0017-kafka-4-floor-and-repo-only-publishing.md).
- The Java modules are internal, with no compatibility promise. There is no pluggable store SPI:
  the one scheduler store is part of the engine
  ([ADR-0021](docs/adr/0021-store-spi-folded-into-core.md)).

## Design highlights

- Exactly-once as observed by `read_committed` consumers of the destination. Both the ingest and
  dispatch loops are Kafka read-process-write transactions with KIP-447 group-metadata fencing.
  Delivery is at or after the requested instant, never before, with bounded lateness.
- Pointer-only memory. While a message waits, cesium stores only `(partition, offset, dispatchAt)`;
  payloads stay in your source topic and are re-fetched at dispatch time. Millions of pending
  messages fit in a modest heap.
- Durable and recoverable. Scheduler state lives in an internal compacted tracker topic. Restarts
  and rebalances replay a bounded window (committed-cursor + sidecar design). Only a tracker
  partition with no committed cursor (first run, a new partition, deleted offsets) replays from its
  beginning
  ([ADR-0022](docs/adr/0022-tracker-partition-without-cursor-replays-from-beginning.md)).
- Pluggable scheduler store SPI with a published contract-test kit. The tracker-topic store is the
  main implementation; database-backed stores can plug in.
- No silent failure modes. Every fault path ends in a retry, an explicit DLQ record, a degraded
  health flag + alert, or a fail-fast with a runbook entry.
- Compared with a rewrite. An experimental Rust version,
  [cesium-kafka-rust](https://github.com/mjucius/cesium-kafka-rust), showed where this one lost time,
  and 2.2.0 closed most of the gap in dispatch. [The Rust experiment](docs/rust-experiment.md) tells
  the story, with numbers.
- Benchmarked. [docs/performance.md](docs/performance.md) has the performance and sizing numbers:
  JMH hot-path benchmarks, macro throughput/latency, the memory worksheet, and the replay-cost
  formula, with each result compared against its target.

## Requirements

- Kafka **4.0+** brokers (KRaft)
- Destination consumers must use `isolation.level=read_committed` to observe exactly-once
- To build from source: any recent JDK on your `PATH` to launch Gradle. The build then provisions
  the JDK 21 toolchain automatically. Gradle can download JDK 21, but it needs some Java runtime to
  start in the first place. On a host with no JDK at all, build inside a container:

  ```bash
  docker run --rm -v "$PWD":/src -w /src eclipse-temurin:21-jdk ./gradlew build
  ```

## Demo in one command (Docker; `make` optional)

```bash
git clone https://github.com/mjucius/cesium-kafka.git
cd cesium-kafka
make demo
```

This brings up a single-broker Kafka and cesium (built from source) and runs a self-driving demo.
It submits five "notifications" at once, in an order that differs from their delivery order, each
with a different delay. Then it watches them arrive, re-ordered, on schedule, and exactly once. You
don't need `kcat` or other tools on your machine; a sidecar provides them:

```text
demo: submitting 5 notifications to 'orders' at 01:28:13 — all at once:
  submitted n1  "Welcome email"     -> deliver in 20s
  submitted n2  "Reminder ping"      -> deliver in  5s
  submitted n3  "Shipping notice"    -> deliver in 15s
  submitted n4  "Wake-up call"       -> deliver in 10s
  submitted n5  "Receipt"            -> deliver immediately
  ARRIVED  + 0s  key=n5  payload="Receipt"
  ARRIVED  + 5s  key=n2  payload="Reminder ping"
  ARRIVED  +10s  key=n4  payload="Wake-up call"
  ARRIVED  +15s  key=n3  payload="Shipping notice"
  ARRIVED  +20s  key=n1  payload="Welcome email"
```

Submission order was `n1,n2,n3,n4,n5`; delivery is re-ordered by each record's requested time (the
`+Ns` label is the actual offset from submission, read from each message's dispatch timestamp).
Tear it down with `make down`. `make help` lists the other targets (`up`, `logs`, `build`, `test`,
`image`). The only hard requirement is [Docker](https://docs.docker.com/get-docker/) with Compose;
`make` only wraps the Compose commands. On a host without `make`, run the demo with raw Compose:

```bash
docker compose -f config/docker-compose.yaml --profile demo down -v           # clean slate
docker compose -f config/docker-compose.yaml up -d --build                    # Kafka + cesium
docker compose -f config/docker-compose.yaml --profile demo run --rm --no-deps demo   # the demo
docker compose -f config/docker-compose.yaml --profile demo down -v           # tear down
```

## Quickstart (5 minutes)

To produce and consume by hand instead, you also need [`kcat`](https://github.com/edenhill/kcat).
The Compose stack runs a single-broker KRaft Kafka, a one-shot bootstrap step, and cesium itself
built from source.

**1. Start everything** (from the repo root):

```bash
docker compose -f config/docker-compose.yaml up --build
```

The `topic-init` step creates the `orders` (source), `orders-delayed` (destination), and
`orders-dlq` topics and seeds cesium's first-run consumer offsets, then cesium starts. cesium runs
with [`config/cesium-example.yaml`](config/cesium-example.yaml) (mounted into the container), with
the broker address overridden via the environment.

> **First-run seeding.** cesium locks `auto.offset.reset=none` (delivery semantics depend on it), so
> a brand-new deployment has the `topic-init` step seed committed offsets for the source group once.
> Seeding is an explicit operator step; see [docs/design.md](docs/design.md) §3.6.

**2. Confirm it's healthy** (the observability port is published on `localhost:8081`):

```bash
curl -s localhost:8081/health/ready        # HTTP 200 once startup completes
curl -s localhost:8081/metrics | grep '^cesium_'
```

**3. Produce a record asking for a 30-second delay** (in a second terminal):

```bash
echo "hello, future" | kcat -b localhost:9092 -t orders -P -H cesium-delay-ms=30000 -k order-1
```

**4. Watch it arrive ~30 seconds later** on the destination. Consume with
`isolation.level=read_committed`; a `read_uncommitted` consumer also sees aborted records from
fencing (see [docs/delivery-semantics.md](docs/delivery-semantics.md)). The consumer below blocks
and waits (no `-e`), so leave it running until the record appears, then press Ctrl-C:

```bash
kcat -b localhost:9092 -t orders-delayed -C -o beginning \
     -X isolation.level=read_committed -f '%T  key=%k  %s\n  headers: %h\n'
```

The record arrives ~30 s after you produced it, with a fresh dispatch timestamp (`%T`), the original
payload byte-for-byte, the `cesium-delay-ms` control header stripped, and `cesium-scheduled-for` /
`cesium-source-*` provenance headers stamped. A record produced without a `cesium-*` header relays
immediately.

**5. Tear down:**

```bash
docker compose -f config/docker-compose.yaml down -v
```

### Building the image directly

```bash
docker build -t cesium-kafka:local .        # multi-stage; final image is a JRE + the dist
```

The container reads its config from `CESIUM_CONFIG` (default `/etc/cesium/cesium.yaml`); mount your
own and override individual keys from the environment (e.g.
`CESIUM_KAFKA__PROPERTIES__BOOTSTRAP_SERVERS=...`). See
[`config/cesium-example.yaml`](config/cesium-example.yaml) for the full, commented schema.

## Documentation

The [design document](docs/design.md) is the full implementation reference. Each guide below covers one
part of it.

**Start here**

| Doc | What it covers |
|---|---|
| [Overview](docs/overview.md) | Manager-friendly explanation of what the relay does, how records move through it, and the key guarantees |

**Run and operate it**

| Doc | What it covers |
|---|---|
| [Configuration](docs/configuration.md) | Full key reference, locked keys + rationale, the env-mapping grammar |
| [Operations](docs/operations.md) | Topic bootstrap/sizing worksheet, the tracker disk formula, ACLs, K8s rollout, JVM/GC, alert rules, runbooks |
| [Header protocol](docs/header-protocol.md) | Normative (RFC 2119) producer/consumer header contract incl. the DLQ JSON shape |
| [What's new in 2.0](docs/whats-new-in-2.0.md) | The 2.0 changes at a glance and the step-by-step upgrade (and rollback) from 1.x |
| [Migration from the PoC](docs/migration-from-poc.md) | Header renames, tracker-format break, behavioral diffs from the old proof-of-concept |

**Understand the guarantees**

| Doc | What it covers |
|---|---|
| [Architecture](docs/architecture.md) | Topology, the two-group rationale, the shard state machine, cursor v2, diagrams |
| [Delivery semantics](docs/delivery-semantics.md) | Invariants I1–I9, the replay-barrier proof, the `read_committed` requirement, how store writes join the transactions |
| [Performance](docs/performance.md) | Measured hot-path/throughput/latency numbers, the replay-cost formula, sizing & tuning. [Results from before 2.2.0](docs/performance-before-2.2.md) are kept separately |
| [The Rust experiment](docs/rust-experiment.md) | What a Rust version could do, what it showed about this one, and what 2.2.0 changed because of it |
| [Failure-matrix coverage](docs/failure-matrix-coverage.md) | Each failure-matrix scenario mapped to the test that proves it |

**Extend it / decisions**

| Doc | What it covers |
|---|---|
| [Architecture Decision Records](docs/adr/) | ADRs 0001–0021: the main design decisions, in Status/Context/Decision/Consequences form |
| [Design document](docs/design.md) | The full design: invariants, the complete failure matrix, the proofs |

## Building

```bash
./gradlew build                                  # compile + unit tests
./gradlew :cesium-kafka-it:integrationTest       # integration tests (requires Docker)
./gradlew :cesium-kafka-app:installDist          # unpacked distribution under build/install
```

## License

[MIT](LICENSE)
