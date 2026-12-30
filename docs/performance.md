# Performance: measured numbers, replay cost, sizing and tuning

This page records measured results against design `§11.4` (the performance target table), `§5.4`
(memory math) and `§3.5` (the committed-cursor replay model). Where a measurement misses its design
target, the table shows the measured figure next to the target and the text gives the cause. Design
`§15` risk #9 says the targets are projections until measured.

**This page describes 2.2.0.** Its results were measured on Linux. Results from earlier versions, measured
on macOS, are kept in columns and paragraphs that say so, and the guide as it was before 2.2.0 is in
[Performance before 2.2.0](performance-before-2.2.md).

> **Compare versions only within the Linux columns.** The macOS and Linux figures come from different
> hardware, operating systems and versions of cesium at once, so a difference between them says nothing
> about any one of these. To show what 2.2.0 changed, 2.1.9 was measured again on the Linux machine.

## 2.2.0 at a glance

One instance in a container with two cores and a 2 GB limit, at its default settings. The broker and the
load generator had the other two cores of the Linux machine in §1. 8 partitions, 200-byte records, no
replication, 2026-12-30.

| | Before 2.2.0 | 2.2.0 |
|---|---|---|
| Dispatch 1 million due records, in source order | 90,000/s | 166,000/s |
| Dispatch 300,000 due records, scattered over the source | 14,700/s | 116,000/s |
| Dispatch 1 million due records, scattered over the source | 3,200/s (another run) | 89,000/s |
| Take in delayed records | 265,000/s | 286,000/s (no real change) |
| Relay immediate records | 225,000/s | 235,000/s (no real change) |
| Lateness at 1,000 records/s, 99th percentile | 7.5 s | 0.05 s |
| Lateness at 20,000 records/s, 99th percentile | 29.7 s | 0.23 s |
| Lateness at 50,000 records/s, 99th percentile | 16.4 s | 0.61 s |
| First delivery after a crash and restart | 32.5 s | 3.4 s |
| Peak memory of the container, dispatch in source order | 834 MB | 842 MB |

Beyond 50,000 records per second, one instance with two cores falls behind: at 100,000 per second,
99 % were up to 10.2 s late. "Before 2.2.0" is the code just before the dispatch changes. The benchmark is
`benches/compare.rs` in [cesium-kafka-rust](https://github.com/mjucius/cesium-kafka-rust), and
[The Rust experiment](rust-experiment.md) explains the changes.

---

## 1. Test environments

| | Linux | macOS |
|---|---|---|
| Used for | 2.2.0, and 2.1.9 for comparison | 1.0.0 to 2.1.x |
| Date | 2026-12-30 | 2026-06-06, and 2026-10-12 where stated |
| Hardware | cloud VM, Intel Xeon at 2.1 GHz, 4 virtual cores, 15 GB, shared with other tenants | Apple M3, 8 cores, 24 GB (unified LPDDR5) |
| System | Ubuntu 24.04, kernel 6.18 | macOS |
| JDK | OpenJDK 21.0.13 | Corretto 21.0.3 |
| Broker | `apache/kafka:4.3.0` in Docker, single broker, KRaft | the same, under Docker's Linux VM |

Both used the same tests: `cesium-kafka-benchmarks` (JMH 1.37, `-Xmx2g`, 1–2 M-entry structures) for the
hot paths in §2, and the `*PerfIT` suite in `cesium-kafka-it` (in-JVM `EngineHarness`, 1 GiB test
worker, 50 k–200 k records) for §3. The dedicated lane scales them up via `-Dperf.*` / `-Dsoak.*`.

Raw results: [`baseline.json`](../cesium-kafka-benchmarks/results/baseline.json) (hot paths, macOS),
[`linux-vm-2.2.0.json`](../cesium-kafka-benchmarks/results/linux-vm-2.2.0.json) (hot paths, Linux),
[`linux-vm-macro.txt`](../cesium-kafka-benchmarks/results/linux-vm-macro.txt) (end to end, Linux), and
[`benches/results`](https://github.com/mjucius/cesium-kafka-rust/tree/main/benches/results) in the Rust
repository for the container runs at the top of this page.

> **Hardware caveat.** The design `§11.4` targets assume server-class x86 with a large L3 and a
> multi-broker cluster. Neither machine is that: one is a laptop chip, the other a small shared VM, and
> both ran a single local broker. A server-class measurement is still pending (§9).

---

## 2. JMH hot-path micro-benchmarks (design `§11.4`)

Source: `./gradlew :cesium-kafka-benchmarks:jmh` → `build/results/jmh/results.json`, archived as
`cesium-kafka-benchmarks/results/baseline.json`; full write-up in
[`cesium-kafka-benchmarks/results/RESULTS.md`](../cesium-kafka-benchmarks/results/RESULTS.md).
2 forks × (3 warmup + 5 measurement) iterations, single thread.

2.2.0 did not change the code measured here, so the difference between the columns is the machine, not the
version. The verdicts refer to the macOS run, which is the committed baseline.

| Benchmark | Target (single thread) | macOS, Apple M3 (2026-06-06) | Verdict | Linux VM, 2.2.0 (2026-12-30) |
|---|---|---|---|---|
| index insert (`applyAdd`, 1 M-entry heap) | ≥ 15 M ops/s | 30.1 M ops/s (33.2 ns/op) | ✅ 2.0× | 11.8 M ops/s (85 ns/op) |
| drainDue (heap held ≥ 1 M) | ≥ 8 M ops/s *(projection)* → re-baselined ≥ 2.4 M | 2.45 M ops/s (408.9 ns/op) | ❌ 0.31× of projection | 0.85 M ops/s (1,175 ± 509 ns/op) |
| replay apply (add+complete mix) | ≥ 5 M rec/s | 25.9 M rec/s (38.6 ns/op) | ✅ 5.2× | 12.1 M rec/s (83 ns/op) |
| ring binary-search complete | ≥ 10 M ops/s *(projection)* → re-baselined ≥ 6 M | 6.30 M ops/s (158.8 ns/op) | ❌ 0.63× of projection | 2.37 M ops/s (422 ns/op) |
| sidecar encode (300 entries) | ≥ 100 k ops/s | 626 k ops/s | ✅ 6.3× | 150 k ops/s ¹ |
| sidecar decode (300 entries) | ≥ 100 k ops/s | 429 k ops/s | ✅ 4.3× | 133 k ops/s ¹ |
| sidecar roundtrip (300 entries) | none (informational) | 260 k ops/s | n/a | 66 k ops/s ¹ |
| JOL footprint | ≤ 40 B/entry *(rev 1 gate: ≤ 56 B)* | 40.54 B/entry @ 1 M, 45.96 B/entry @ 10 M (`ShardFootprintTest`; 10 M = `@Tag("soak")` variant) | ✅ | same (does not depend on the machine) |
| Steady-state allocation (`ThreadMXBean`) | ~0 B/op insert/drain | < 2 B/op (`SteadyStateAllocationTest`) | ✅ | same |

`ops/s` for the `SingleShotTime` benchmarks (insert/drain/replay) is `1e9 / (ns per op)`; the raw
JMH metric is the per-op time in parentheses.

¹ On the Linux VM the JVM ran with its fast Base64 routines turned off, a setting of that environment. The
sidecar is Base64-encoded, so these three figures are lower than the hardware allows.

The VM is 2 to 3 times slower than the M3 on the index paths, and misses the insert target (15 M) as well as
the two targets that the M3 misses. Its cores are slow and share their cache with other tenants, so this
does not settle the open server-class question. Even the slowest path, 0.85 M ops/s, is five times the
fastest dispatch rate measured end to end on the same VM.

### The two misses

Both misses are memory-latency-bound random access into multi-MB fastutil big-list backing. Both
targets are re-baselined to the measured floor on the M3, and the table keeps the original projection
next to the new floor.

* **drainDue: 2.45 M ops/s (target 8 M).** A heap pop promotes the last leaf to the root and sifts
  it back down a guaranteed ~`log₂(n)` levels, touching a cold cache line in the `int[]` heap and
  the `long[]` `dispatchAtMs` pool at almost every level. That is why insert (33 ns) and drain
  (409 ns) are ~12× apart even though both are nominally "O(log n)": a random push settles in O(1)
  expected swaps, while a pop pays the full sift-down every time. The 8 M projection (only ~2× below
  the 15 M insert target) under-modelled this asymmetry. The figure is also conservative: the heap
  is held between 2 M and 1 M entries for the whole measured drain, so the backing arrays never
  shrink into cache.
* **ring binary-search complete: 6.30 M ops/s (target 10 M).** The completion lookup is a
  hash-map-free binary search over the double-sorted arrival log (design `§5.2` / decision D6). For a
  1 M-entry log that is ~`log₂(1 M) = 20` probes, each a random `IntBigArrayBigList` +
  `LongBigArrayBigList` dereference ≈ 20 cold cache lines ≈ 159 ns. D6 trades `O(log n)` read
  latency for ~24 B/entry less transient hash-map memory on a 10 M-entry replay, and 159 ns is the
  cost of that trade.

Neither miss is fixed by tuning the code to the benchmark (design `§15`). Both need a server-x86
re-measurement, because random access into multi-MB structures is where Apple unified LPDDR5 and a
server x86 with a large L3 diverge most.

### Regression gate (aspirational, non-blocking)

`nightly.yml`'s `benchmarks` job runs the JMH suite (`continue-on-error: true`), archives
`results.json`, and runs `results/compare.py` against the committed `baseline.json` in report-only
mode (flag any benchmark past ±10 %). A JMH number is too noisy on shared CI hardware to block a
release on (design `§15` risks #9/#20); the gate hardens to `--strict` once a dedicated low-variance
runner exists. To promote a baseline, commit a fresh `results.json` as `results/baseline.json` in
the PR that justifies the change.

---

## 3. Macro (end-to-end) benchmarks (design `§11.4`)

Measured by the `*PerfIT` suite in `cesium-kafka-it` (package `com.jucius.cesium.kafka.it`), all
`@Tag("nightly")`/`@Tag("soak")`, so they never run on the default/PR lane. Numbers are read off
the engine's own `§9` meters and the broker. Counts are CI-sized; the dedicated
100 M / 12 GB / ZGC / 24 h soak is a manual lane (§6 below).

| Macro metric | Target (CI / dedicated) | 2.2.0, Linux | 2.1.9, Linux | 1.0.0 to 2.1.x, macOS | Test |
|---|---|---|---|---|---|
| ingest sustained | ≥ 20 k / ≥ 100 k rec/s | ✅ 113–188 k rec/s | 102–164 k rec/s | ~180 k–360 k rec/s | `IngestThroughputPerfIT` |
| dispatch, best-case burst (incl. re-fetch) | ≥ 10 k / ≥ 50 k rec/s | ✅ 97–152 k rec/s | 65–158 k rec/s | ~190 k rec/s | `DispatchThroughputPerfIT` |
| dispatch, scattered-due | (same target) | ✅ 116 k rec/s (300 k records), 89 k (1 M) | 14.7 k and 3.2 k rec/s ² | ≈ 826 rec/s, **wrong** (§3.1) | `benches/compare.rs`; macOS: `SoakPerfIT` |
| `dispatch_lag` p99 (idle arrivals) | ≤ 250 ms | ✅ 23–33 ms, max 89–101 ms | ❌ 474–480 ms, max 487–501 ms | ❌ ~480 ms (477–484), max ~505 ms | `DispatchThroughputPerfIT` |
| 100 k simultaneous-due burst | drains within `burst/throughput` ±20%, no rebalance | ✅ 1.03–1.23 s (82–97 k rec/s); no rebalance, pollGap 0 s | 1.01–1.22 s (82–99 k rec/s); the same | 0.61 s (~164 k rec/s); the same | `BurstPerfIT` |
| heterogeneous-delay replay | replay ≈ traffic-since-commit ±30% (≪ history) | ✅ 1501 ≈ Δ 1500 of 17 513 (8.6 %) | the same | the same | `HeterogeneousReplayPerfIT` |
| large-payload (1 MB) fetch budget | truncate-and-carry-over, not materialize-all (R8) | ✅ 32 × 1 MiB in 8 dispatch txns (= ⌈32 MiB / 4 MiB⌉), not 1 | the same | the same | `LargePayloadPerfIT` |
| soak invariants (scaled) | exactly-once + never-early | ✅ 200 k distinct keys, 0 early (150 ms tolerance), worst lateness 2.8 s | the same, 11.0 s | the same, ~122 s with the low pending limit (§3.1) | `SoakPerfIT` |

² The code just before the dispatch changes, which is 2.1.9 plus the header fix in the fetch budget.

On this small VM the first two rows vary more from run to run than between versions. They cover 50,000
records in a fraction of a second (§3.2), so use the container results at the top of this page for rates.
The burst's membership check is only a sanity check (§3.3).

### 3.1 Dispatch throughput: due records in order, and scattered

How fast a backlog drains depends on where its payloads lie in the source topic.

* **Best-case burst** (`DispatchThroughputPerfIT`): ≈ 190 k rec/s on macOS before 2.2.0, and
  97–152 k rec/s on the Linux VM with 2.2.0. The whole
  backlog comes due at one instant, laid out as contiguous per-partition source offsets, and held fully
  index-resident (the §5.3 high-water and store cap are raised so nothing is paused). Reading the
  payloads is one sequential scan per partition, and the drain commits in large batches. The rate is
  read off `cesium_dispatch_records_total` over a coarse ~0.2 s window (see §3.2), so it is not a
  deployment SLA. It shows that the index and transaction path are not the bottleneck.

* **Scattered** means that records due at the same time are spread over the whole backlog, as happens
  when delays vary widely. Before 2.2.0 every batch then read through much of the same part of the source
  again, one partition after another, so the rate fell as the backlog grew: 14.7 k rec/s with 300 k
  records and 3.2 k rec/s with 1 M. Since 2.2.0 all partitions are read at once, and up to 8 batches
  share one pass over the source: 116 k and 89 k rec/s. In source order, the same machine does 166 k.

The scattered figures come from the Linux VM (§1): two cores and a 2 GB limit
for cesium, two cores for a single unreplicated broker, 8 partitions, 200-byte records. All payloads
were in the page cache. With long delays they are not, and broker disk reads set the limit (§7).

`SoakPerfIT` (200 k entries, due times spread over 2 min) is a check of the delivery guarantees at about
1,700 records per second. Its worst lateness on the Linux VM is 2.8 s with 2.2.0 and
11.0 s with 2.1.9.

> **Correction.** Up to 2.1.9 this page derived a rate of ≈ 826 rec/s for scattered dispatch from
> `SoakPerfIT` and called it a seek limit. It was neither. The test ran with a pending limit of 10,000 per
> partition, against a default of 2 million, so the tracker was paused with most entries unread and they
> were found late. The test now uses the default.

Ingest is producer/commit-bound and clears its target with headroom, subject to the
coarse-window caveat below.

### 3.2 Why the window is coarse (a measurement-precision caveat)

With the engine in-JVM and a localhost broker, the CI-sized backlog drains in ~0.1–0.2 s. The
throughput sampler (`PerfSupport.measureSustainedThroughput`) snapshots the meter at the 15 % warm
crossing and at 100 %. In a window that short only a few awaitility polls separate the two
snapshots and the warm snapshot overshoots its target, so the rate carries a large relative error
(~2×). Treat the six-figure throughput figures as order-of-magnitude headroom rather than point
figures. `ThroughputResult` flags any window `< 1 s` as `COARSE WINDOW` in the test log. A
server-class run with larger `-Dperf.*` counts gives a longer, smoother window and the realistic
per-instance ceiling; that is the dedicated lane's job (§9).

### The `dispatch_lag` p99: about 30 ms since 2.2.0, ~480 ms before

| | p50 | p99 | max |
|---|---|---|---|
| 2.2.0, Linux (three runs) | <1 ms | 23–33 ms | 89–101 ms |
| 2.1.9, Linux (three runs) | ≤ 1 ms | 474–480 ms | 487–501 ms |
| 1.0.0 to 2.1.x, macOS | 2 ms | 472–484 ms | 496–505 ms |

The SLO is met since 2.2.0. The rest of this section explains the earlier miss, which comes back if you raise
the seek consumer's `fetch.max.wait.ms`. Its measurements are from macOS and predate 2.2.0.

p50 is 2 ms: an already-pending entry dispatches almost immediately. The miss is in the tail, and
the ingest→pending pipeline does not cause it. The test (`dispatchLagP99ForIdleArrivals`)
pre-schedules every entry at `now + 2000 ms`, so ingest commit, tracker consume and
`read_committed` LSO visibility (in §3.4, records with only a 50 ms lead were visible 5–18 ms late
at p50) are absorbed by the 2 s lead and add no lateness. A systematic floor would also lift p50;
here p50 = 2 ms while p99 = 472 ms (reproduced: p99 = 472, max = 496; on 2026-10-12, p99 = 474,
max = 498).

The tail is the payload fetch. After a due batch's fetch, the seek consumer leaves a fetch in flight
at the end of the source partition, and the broker holds it until new data arrives or
`fetch.max.wait.ms` (Kafka default 500 ms) passes. While the source still receives writes, that
takes milliseconds. Once it goes quiet, as it does at the end of the test's trickle, the next due
batch waits up to 500 ms before its own fetch can go out. Two diagnostic runs with
`fetch.max.wait.ms` at 50 ms on the seek consumer (`kafka.seek-consumer.properties`) brought p99
down to 53–55 ms (max 62–63 ms), inside the SLO. 2.2.0 sets it to 10 ms by default.

`cesium_dispatch_lag_seconds`, and the relay timestamp this test reads, are taken when a dispatch
batch starts, before the payload fetch and the transaction commit. They leave out that batch's fetch
and commit and the destination's `read_committed` visibility; a batch that waited behind a slow
fetch still shows the wait. §3.4 measures lateness where a consumer sees it.

### 3.3 The burst's membership-stability assertion is a sanity check, not an R2 proof

`BurstPerfIT` stages 100 k entries to come due at one instant and asserts that group B takes no
`revoked`/`lost`/extra-`assigned` rebalance step and that `cesium_dispatch_poll_gap_seconds` stays low
during the drain. At this scale those assertions cannot fail, so they do not distinguish an
R2-correct dispatcher from a broken one. The burst drains in about 1 s (≈ 0.6 s on macOS), and the dispatch consumer's
`max.poll.interval.ms` is the kafka-clients default 300 s: even a single fully-blocking drain with
zero interleaved `poll()`s would finish hundreds of times inside that window (the measured `pollGap` ≈ 0 s confirms
it). Lowering `max.poll.interval.ms` would not help. For a non-interleaving drain to trip it, the
interval would have to drop below the sub-second drain time, which is not viable for a real
consumer. The burst's membership check stays only as a cheap guard against a catastrophic
rebalance storm; what the test verifies is the drain rate and exactly-once. The R2
poll-gap property (*the time-sliced drain must interleave real `poll()`s so a large backlog never
trips `max.poll.interval.ms`*) is tested where the drain is forced to outlast the interval:
`BarrierOrderingI8IT` (evicts an intentionally stalled member at `max.poll.interval.ms = 7 s` with a
matching `drain.max-slice`) and `RebalanceScaleIT` (assignment churn). The §11.1 unit suite also has a
fake-clock due-storm poll-gap test.

### 3.4 Sub-second delays: best-effort, never early

`SubSecondDelayIT` measures what a downstream consumer sees. Each round produces one record each
with `cesium-delay-ms` 0, 50, 300 and 900, and rounds are at least 15 ms apart. A `read_committed`
consumer stamps the moment it first sees each relay. Lateness is that moment minus the requested
time (source record timestamp + delay), so for a scheduled record it includes ingest, tracker
consume, the payload fetch, both transaction commits and the consumer's own fetch. The test asserts
exactly-once and that no record is visible before its requested time. It asserts no latency bound
and is untagged, so it runs on the PR lane. To run it alone, use
`./gradlew :cesium-kafka-it:integrationTest --tests "com.jucius.cesium.kafka.it.SubSecondDelayIT"`
(`-Dperf.subsecond.rounds` changes the 200 measured rounds).

**2.2.0 on Linux**, three runs on the VM in §1, 200 measured records per delay:

| Delay | p50 | p99 | max | relayed by ingest |
|---|---|---|---|---|
| 0 ms | 9–11 ms | 185–221 ms | 196–299 ms | 200 of 200 |
| 50 ms | 4–5 ms | 140–169 ms | 163–244 ms | 24–38 of 200 |
| 300 ms | 5–6 ms | 13–67 ms | 26–105 ms | 0 |
| 900 ms | 5–6 ms | 12–56 ms | 18–112 ms | 0 |

**2.1.9 on the same machine**, three runs:

| Delay | p50 | p99 | max | relayed by ingest |
|---|---|---|---|---|
| 0 ms | 12–117 ms | 213–309 ms | 269–330 ms | 200 of 200 |
| 50 ms | 8–80 ms | 174–271 ms | 243–292 ms | 49–120 of 200 |
| 300 ms | 8–12 ms | 28–117 ms | 52–136 ms | 0 |
| 900 ms | 7–10 ms | 30–105 ms | 52–134 ms | 0 |

**2.1.0 on macOS**, four runs on 2026-10-12 on the Apple M3. Three runs landed at the low end of each range;
the fourth gave the high p50s and maxima.

| Delay | p50 | p99 | max | relayed by ingest |
|---|---|---|---|---|
| 0 ms | 9–19 ms | 19–217 ms | 90–280 ms | 200 of 200 |
| 50 ms | 5–18 ms | 16–158 ms | 36–215 ms | 1–30 of 200 |
| 300 ms | 5–16 ms | 18–74 ms | 19–143 ms | 0 |
| 900 ms | 5–15 ms | 21–80 ms | 24–137 ms | 0 |

No record was early. A record already due when ingest reads it, which is every 0 ms record and a
few 50 ms records that ingest read late, is relayed straight from ingest; at any delay, nothing is
relayed before its requested time. Sub-second delays are best-effort, and cesium makes no latency
promise for them.

The percentiles leave out two stretches that the test still checks:

* **Warm-up**: the first 25 rounds, about the first second after the engine starts.
* **Drain**: the rounds after the measured ones, which keep the source busy until the last measured
  record is due. Their last records come due after the source goes quiet. Before 2.2.0, each due batch
  then waited for the seek consumer's in-flight fetch (the `dispatch_lag` p99 section above).

| Worst lateness | Warm-up | Drain |
|---|---|---|
| 2.2.0, Linux | 228–307 ms | 100–202 ms |
| 2.1.9, Linux | 307–321 ms | 980–993 ms |
| 2.1.0, macOS | 530–790 ms | 1,000–1,010 ms (110 ms in one run with `fetch.max.wait.ms` at 50 ms) |

---

## 4. Replay cost formula (cursor v2)

The committed cursor (design `§3.5`, decision D11) is a position watermark plus a pinned-entry
sidecar. It decouples replay cost from how long any single entry has been pending. There are two
regimes:

**Normal (non-overflow), the common case.** All still-pending entries below the dense region fit in
the sidecar (`dispatch.cursor.sidecar-max-bytes`, default 3 KiB ≈ 200–300 entries, capped by broker
`offset.metadata.max.bytes`). On recovery the engine seeds the index from the sidecar, then
consumes `[cursorOffset, barrier)`:

```
replay_records ≈ sidecar_decode + traffic_since_last_successful_commit (+ downtime traffic)
```

This is independent of pin age. `HeterogeneousReplayPerfIT` replays 1501 records ≈ the 1500
committed since the last commit, against a 17 513-record full ADD+tombstone history, which is
8.6 % of the naive cost.

**Overflow (fallback).** If a route's *steady* state pins more than ~N_max long-delay entries per
partition (hundreds+), the sidecar overflows and the cursor falls back to the min-pending
watermark at the `(N_max+1)`-th oldest pending entry. Replay then re-reads completions since that
cut:

```
replay_records ≈ completion_rate(p) × age(cut) + pending(p)
```

This reverts to the classic "completion throughput × pin age" cost for the overflow tail (design
`§15` risk #5). It shows up in metrics before it hurts: `cesium_pinned_entries{partition}` sustained
at max ⇒ overflow mode; `cesium_replay_remaining_records{partition}` (= barrier − position) drives a
replay-ETA alert. To tune it, raise `dispatch.cursor.sidecar-max-bytes` together with broker
`offset.metadata.max.bytes` (a budget above the broker cap is clamped to it at startup). Reading the
pending ADDs themselves is irreducible for a log-backed store. Replay throughput is fetch-bound at
~1–3 M records/s per partition (design `§5.5`).

---

## 5. Memory worksheet (design `§5.4`)

### Per-entry footprint: three numbers

| Number | Value | Meaning |
|---|---|---|
| Nominal | ~32 B/entry | irreducible primitive floor: `dispatchAtMs` 8 + `sourceOffset` 8 + `trackerAddOffset` 8 + heap slot 4 + log slot 4 + bitmap 0.125 |
| Measured (JOL) | 40.54 B/entry @ 1 M, 45.96 B/entry @ 10 M | `ShardFootprintTest` (10 M = `@Tag("soak")`): retained bytes at that fill |
| Planning budget | 64 B typical, 80 B worst | post-approval rev 1: conservative constant for capacity planning |
| JOL gate | ≤ 56 B/entry | post-approval rev 1 CI gate (was ≤ 40 pre-fastutil) |

JOL measures 40.5 B/entry, but capacity planning uses 64 B. The index is backed by fastutil
big-lists (post-approval rev 1), which grow by power-of-two doubling. JOL counts the bytes retained
at one particular fill (40.54 B @ exactly 1 M). The 64 B planning constant must hold at any fill, including the instant just after a doubling, when the
backing arrays are sized to the next power of two over a smaller live count (up to ~2× slack), plus
the bounded heap/arrival-log maintenance garbage (worst transient ≈ +28 B per completed-but-held
slot, capped at 50 % of the log; design `§5.3`). **Plan with 64/80; expect ~40 in practice.** (The
pre-fastutil chunked-array design budgeted 48/64; rev 1 superseded that. See the design revisions
note and `§5.4`.)

### Sizing table

| Pending entries | Index nominal (~32 B) | Planning budget (64 B) | Recommended heap (incl. client buffers + fetch budget) | GC |
|---|---|---|---|---|
| 1 M | 32 MB | 64 MB | 512 MB – 1 GB | G1 (default) |
| 10 M | 321 MB | 640 MB | 2 – 3 GB | G1 |
| 100 M | 3.2 GB | 6.4 GB | 8 – 12 GB | ZGC generational |

**Non-index heap consumers** (budgeted; `§7` enforces the budget):

* producer `buffer.memory` 64 MB × 2;
* ingest-consumer fetch buffers (`max.partition.fetch.bytes` 4 MB × partitions, capped by
  `fetch.max.bytes` 50 MB);
* seek-fetch path ≤ `dispatch.batch.max-bytes` (32 MiB decompressed, enforced with
  truncate-and-carry-over) + one in-flight fetch response per broker × decompression factor.
  Worksheet formula: `brokers_in_flight × fetch.max.bytes × decompression_factor`, tuned down when
  payloads compress heavily;
* tracker consumer: negligible.

Add +30 % G1 / +20 % ZGC headroom; container memory = heap + ~1 GB native.

**Backpressure and caps (design `§5.3`).** `dispatch.max-pending-per-partition` pauses the tracker
consumer above high-water (ACTIVE shards only; a RECOVERING shard is never paused). The process-wide cap
`dispatch.max-pending-total` (default ≈ 25 % of `Xmx` ÷ 64 B) pauses ACTIVE shards above the
total, and the store's recovery ceiling bounds RECOVERING shards at the same budget. Startup prints
the effective cap. Pause state: `cesium_shard_paused{partition}`.

---

## 6. GC guidance

The index is long-lived, primitive, chunked, and allocation-free in steady state (< 2 B/op in
insert/drain, `SteadyStateAllocationTest`). There are no per-entry objects for the GC to trace, unlike the PoC's
`DelayQueue<DelayEntry>`.

| Scale | GC | Flags |
|---|---|---|
| ≤ ~10 M entries / ≤ 4 GB heap | G1 (default) | `-Xms=-Xmx`; `-XX:+AlwaysPreTouch` for latency-critical installs |
| ≥ 8 GB / 100 M-entry scale | ZGC generational | `-XX:+UseZGC -XX:+ZGenerational` (JDK 21; default-generational on 23+) |

With ZGC generational, dispatch-accuracy p99 becomes independent of heap size, which is why it is
the 100 M-entry recommendation. Keep JFR continuous recording on (`-XX:StartFlightRecording=...`)
so footprint and pause regressions are caught from production flight data. The chunked/fastutil
backing avoids G1 humongous allocations (a flat 100 M-entry `long[]` would be 800 MB); growth is
O(1) and copy-free.

*Documented future compression (not implemented):* uint32 seconds-from-base dispatch time (−4 B), delta-encoded
tracker offsets (−4 B) → floor ≈ 24 B/entry.

---

## 7. Seek-fetch I/O amplification (design `§15` risk #8, `§7`)

Payloads are never copied. The scheduler stores `(partition, offset, dispatchAtMs)` pointers and
re-fetches at dispatch time. The cost model and mitigations:

* **Cold segments.** Long delays mean the dispatch-time fetch hits segments that are no longer in
  page cache; for a P1D delay the source segment was evicted long ago. Mitigation: one `seek` + a
  sequential forward scan serves all of a partition's due entries, for up to 8 batches together, so
  the midnight thundering herd (10 k due from one partition) is one sequential pass instead of 10 k
  random seeks. Budget broker disk IOPS accordingly (ops guide).
* **Sparse due-sets across many partitions** degrade toward random reads. Mitigation: warm fetch
  sessions (assign the union of recently-seen partitions rather than churning assignment).
* **Tiered/remote storage** fetches are slow by construction. Mitigation: the byte-budget
  truncate-and-carry-over (below) bounds heap regardless of how slow the fetch is.
* **Degraded partitions / brokers.** A failing fetch puts the source partition in the penalty box
  (`dispatch.fetch.penalty.backoff`, exponential `PT0.05S → PT10S`); `drainDue` skips penalized
  partitions even when due, so there is no hot-spin and no head-of-line blocking of healthy
  partitions.

The fetch budget is enforced where record sizes become known (`dispatch.batch.max-bytes`, default
32 MiB decompressed, counting keys, values and headers): a 10 k-entry candidate batch of 1 MB
records becomes ~32 transactions of ~32 MiB instead of 10 GB of heap. In `LargePayloadPerfIT`,
32 × 1 MiB drained in 8 dispatch transactions at a 4 MiB budget (= ⌈32 MiB / 4 MiB⌉) rather than 1,
so truncate-and-carry-over works and R8 holds.

**Observability:** `cesium_fetch_duration_seconds` (histogram; attributes cold-segment / degraded-
broker cost), `cesium_fetch_bytes_total` (decompressed volume including headers, for the budget),
`cesium_fetch_penalized_partitions` (penalty-box occupancy), `cesium_fetch_attempts_total` /
`_misses_total` / `_unfetchable_total`.

A small partition-affine seek-consumer pool (2–4) is a possible future extension, not implemented
(`dispatch.fetch.parallelism` is not an accepted key today; unknown keys fail startup). The penalty
box is the isolation mechanism.

---

## 8. How to run the lanes

All perf/soak lanes are off the default `./gradlew build` and PR lane, so `build` stays green and
fast. They run manually or in `nightly.yml`.

### JMH micro-benchmarks (no broker)

```bash
# Full suite (~80 s on the M3, ~100 s on the Linux VM). Never wired into build/check.
./gradlew :cesium-kafka-benchmarks:jmh

# A single benchmark via the self-contained JMH jar (include regex is positional):
./gradlew :cesium-kafka-benchmarks:jmhJar
java -jar cesium-kafka-benchmarks/build/libs/cesium-kafka-benchmarks-*-jmh.jar DrainDueBenchmark -f 1

# Report-only regression check vs the committed baseline (±10 %):
python3 cesium-kafka-benchmarks/results/compare.py \
    cesium-kafka-benchmarks/results/baseline.json \
    cesium-kafka-benchmarks/build/results/jmh/results.json
```

### Macro perf (broker-backed, `@Tag("nightly")`)

Requires Docker (Testcontainers). `-PincludeNightly=true` opts the nightly-tagged ITs in; they never
run on the PR lane.

```bash
./gradlew :cesium-kafka-it:integrationTest -PincludeNightly=true \
    --tests "com.jucius.cesium.kafka.it.IngestThroughputPerfIT" \
    --tests "com.jucius.cesium.kafka.it.DispatchThroughputPerfIT" \
    --tests "com.jucius.cesium.kafka.it.BurstPerfIT" \
    --tests "com.jucius.cesium.kafka.it.LargePayloadPerfIT" \
    --tests "com.jucius.cesium.kafka.it.HeterogeneousReplayPerfIT"
```

Scale-up knobs for a dedicated host (defaults are CI-sized). Pass them on the Gradle command line;
the build forwards every `-Dperf.*` and `-Dsoak.*` property to the forked test JVM:

```bash
./gradlew :cesium-kafka-it:integrationTest -PincludeNightly=true \
    --tests "com.jucius.cesium.kafka.it.IngestThroughputPerfIT" -Dperf.ingest.total=500000
```


| Test | Knob (default) |
|---|---|
| `IngestThroughputPerfIT` | `-Dperf.ingest.total=50000`, `-Dperf.ingest.floor=4000` (rec/s hard floor) |
| `DispatchThroughputPerfIT` | `-Dperf.dispatch.total=50000`, `-Dperf.dispatch.floor=2000`, `-Dperf.lag.count=300`, `-Dperf.lag.ceilingMs=2000` |
| `BurstPerfIT` | `-Dperf.burst.total=100000` |
| `LargePayloadPerfIT` | `-Dperf.large.count=32` (~32 MiB of payload) |
| `HeterogeneousReplayPerfIT` | `-Dperf.replay.volume=8000`, `-Dperf.replay.delta=1500` |

> The `*.floor` values are conservative hard-assertion floors the test fails below (set low so a
> loaded CI box does not flake the gate). The design `§11.4` targets (20 k CI / 100 k dedicated
> ingest, etc.) are the aspirational targets. The §3 measurements clear both.

### Soak: scaled (CI) and dedicated (manual)

```bash
# Scaled-down soak (a few hundred k entries / ~2 min) — proves harness + invariant checker.
# Runs ONLY through the dedicated soakPerf task (@Tag("soak") is excluded everywhere else).
./gradlew :cesium-kafka-it:soakPerf --tests '*SoakPerfIT'

# Full dedicated lane — 100 M pending, 12 GB heap, ZGC generational, 24 h (see SoakPerfIT javadoc).
# Run on a sized host (16+ GB RAM, fast local disk for the broker).
#
# IMPORTANT: size the heap via -Dsoak.maxHeap / -Dsoak.minHeap, NOT via JAVA_TOOL_OPTIONS. The
# soakPerf task emits -Xmx/-Xms on the forked test-worker command line, and a command-line -Xmx/-Xms
# WINS over JAVA_TOOL_OPTIONS — so `JAVA_TOOL_OPTIONS=-Xmx12g` would be silently clobbered by the
# worker's -Xmx (default 1536m), and the residual JAVA_TOOL_OPTIONS -Xms12g (> 1536m) would make the
# worker JVM refuse to start. JAVA_TOOL_OPTIONS carries only the non-conflicting GC / pre-touch / JFR
# flags.
JAVA_TOOL_OPTIONS="-XX:+UseZGC -XX:+ZGenerational \
    -XX:+AlwaysPreTouch -XX:StartFlightRecording=filename=soak.jfr,dumponexit=true" \
./gradlew :cesium-kafka-it:soakPerf --tests '*SoakPerfIT' \
    -Dsoak.maxHeap=12g -Dsoak.minHeap=12g \
    -Dsoak.total=100000000 -Dsoak.windowMs=86400000 -Dsoak.partitions=64 -Dsoak.timeoutMin=1560
```

`soakPerf` scale-up knobs (defaults are the CI-scaled run). Every `-Dsoak.*` property is forwarded to
the forked test JVM and is a configuration-cache input, so changing one is never served from a stale
cache entry. `soak.maxHeap` and `soak.minHeap` also size the worker heap:

| Knob (default) | Effect |
|---|---|
| `-Dsoak.total=200000` | entries driven through the engine |
| `-Dsoak.windowMs=120000` | spread of due times (heterogeneous stream) |
| `-Dsoak.partitions=4` | source/destination partitions |
| `-Dsoak.timeoutMin=15` | drain timeout (raise for the 24 h lane) |
| `-Dsoak.maxHeap=1536m` | worker `-Xmx` (**set this, not `JAVA_TOOL_OPTIONS=-Xmx…`**; see the command note above) |
| `-Dsoak.minHeap` *(unset)* | worker `-Xms`; set `= soak.maxHeap` for an `-Xms=-Xmx` pre-touched heap |

**Soak invariants** (checked on every delivered record): exactly-once (each delayed input appears
on the destination once, read_committed, indexed by key) and never-early (dispatch instant never
before requested time minus a 150 ms skew tolerance). Scaled run, 200 k entries: 200 k distinct
keys, 0 never-early violations.

> **Note on `maxLate`.** On the Linux VM the scaled run was at most 2.8 s late with 2.2.0 and 11.0 s with
> 2.1.9. It is lateness, which the "at-or-after requested time" contract permits. Until 2.2.0 this page
> reported ≈ 122 s, which came from the test's low pending limit (§3.1). The dedicated 100 M / 24 h
> lane is where steady lateness is characterised against the full GC-pause-p99 < 5 ms target.

### Crash-loop soak (design §11.3-12)

```bash
# Three app JVMs under delayed load, SIGKILLed and crash-point-halted; ~7.5 min at the defaults.
./gradlew :cesium-kafka-it:soakPerf --tests '*CrashLoopSoakIT'
```

`CrashLoopSoakIT` forks three engine processes (`CrashLoopChild`: the production `CesiumApp.main`
with an optional crash point armed) on the `integrationTest` runtime classpath, which `soakPerf`
passes in as `soak.childClasspath`. Every 5–20 s it SIGKILLs one and restarts it after 0–10 s;
half the restarts arm a random §3.9 crash point that halts the child (exit 86). All three boot
together on a fresh deployment under live load, and the kill loop starts without waiting for
dispatch to commit. When the load and the kills stop, it drains the destination, checks the same
two invariants as `SoakPerfIT`, and checks that the DLQ is empty. If a child the test did not
kill exits with anything but its armed crash point's code, the run fails and names that child's
log under `cesium-kafka-it/build/reports/tests/soak-children/`.

| Knob (default) | Effect | Measured at the defaults (macOS) |
|---|---|---|
| `-Dsoak.crashloop.rate=200` | records produced per second, each due 2–60 s later | 72.1 k–74.7 k records |
| `-Dsoak.crashloop.minutes=6` | how long the kill loop runs under load | 20–25 SIGKILLs, 24–32 restarts |
| `-Dsoak.crashloop.crashProb=0.02` | chance an armed crash point halts the child each time it fires | 4–9 halts from 8–15 armed restarts |
| `-Dsoak.crashloop.drainMin=5` | bound on the final drain once the load and kills stop | drained in 66–67 s |

One default run each on the Linux VM in §1, at the same time, both green. The kills are random, so the
runs are not identical, but late recovery after a takeover is what 2.2.0 fixes:

| Version | Records | SIGKILLs | Crash-point halts | Restarts (armed) | Took | `maxLate` |
|---|---|---|---|---|---|---|
| 2.2.0 | 73,100 | 24 | 13 | 37 (15) | 431 s | 22 s |
| 2.1.9 | 75,900 | 20 | 10 | 30 (11) | 446 s | 235 s |

Five default runs of 2.1.0 on macOS (Apple M3), 2026-10-12, all green:

| Run | Records | SIGKILLs | Crash-point halts | Restarts (armed) | Took | `maxLate` |
|---|---|---|---|---|---|---|
| 1 | 74,660 | 25 | 7 | 32 (15) | 439 s | 94 s |
| 2 | 73,800 | 20 | 4 | 24 (8) | 435 s | 132 s |
| 3 | 72,820 | 22 | 7 | 29 (11) | 430 s | 77 s |
| 4 | 72,100 | 23 | 5 | 28 (9) | 427 s | 72 s |
| 5 | 74,460 | 22 | 9 | 31 (13) | 439 s | 78 s |

In run 1 a rebalance moved two tracker partitions before their first cursor commit, and their new
owner replayed them from the beginning
([ADR-0022](adr/0022-tracker-partition-without-cursor-replays-from-beginning.md)). `maxLate` is
lateness, which the at-or-after-requested-time contract permits.

`nightly.yml` runs the `benchmarks` (JMH), `macro-perf`, and `soak` (incl. both `soakPerf` ITs, as
separate invocations) jobs; the JMH job is `continue-on-error` (non-gating).

---

## 9. Open item: server-class re-measurement

Open items, tracked against design `§15` risk #9:

1. `drainDue` and ring binary-search complete miss their JMH projections on Apple Silicon
   (2.45 M vs 8 M; 6.30 M vs 10 M) and by more on a small x86 cloud VM (0.85 M; 2.37 M, §2). Both are
   memory-latency bound. Re-measure on a dedicated x86 server with a large L3. The re-baselined floors (≥ 2.4 M / ≥ 6 M) are the M3 values, and the original
   projections are kept for the server run.
2. `dispatch_lag` p99 meets its 250 ms SLO since 2.2.0 (23–33 ms on the Linux VM, §3). Confirm it on a
   server-class cluster.
3. Scattered-due dispatch clears its targets since 2.2.0 (§3.1), with one broker and all payloads in the
   page cache. Re-measure on a multi-broker cluster with cold segments and real disk IOPS, and determine
   whether a partition-affine seek-consumer pool (a possible future `dispatch.fetch.parallelism`) is
   still needed.
4. Throughput windows are coarse (~0.1–0.2 s) because localhost I/O is fast. Re-run with larger
   `-Dperf.*` counts on a server-class host for a smooth, representative per-instance ceiling
   (localhost does not stress the risk-#9 ~50–100 k/s re-fetch/commit bound). The six-figure burst
   figures are order-of-magnitude, not point SLAs (§3.2).
5. The full soak (100 M / 12 GB / ZGC / 24 h, GC pause p99 < 5 ms) has only been run scaled. The
   dedicated lane is documented above and must run before any 100 M-scale claim.
