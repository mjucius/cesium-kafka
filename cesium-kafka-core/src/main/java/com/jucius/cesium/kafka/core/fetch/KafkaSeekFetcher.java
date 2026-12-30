package com.jucius.cesium.kafka.core.fetch;

import static com.jucius.cesium.kafka.core.loop.LoopSupport.anyCause;

import com.jucius.cesium.kafka.api.store.DueBatch;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.utils.Utils;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The §7 seek fetcher: owns a <strong>group-less</strong> {@code assign()}/{@code seek()} consumer
 * (locked to {@code read_committed} and {@code auto.offset.reset=none}, byte-array serdes — see
 * {@code KafkaClientFactory.seekConsumerProperties()}) and serves each due batch with one forward
 * scan per source partition, all partitions at the same time, so a midnight-herd of 10k entries due
 * from one partition is a single sequential pass, never 10k random seeks (§7.2).
 *
 * <p><strong>Reading on instead of seeking:</strong> a seek throws away what the client has already
 * fetched. A scan therefore continues where the partition's previous one stopped if the next wanted
 * offset lies at most about {@value #SKIP_BYTES} bytes ahead, and it only jumps over larger gaps.
 * Records polled beyond the last wanted offset are kept for the next pass, within
 * {@value #MAX_HELD_BYTES} bytes in total.
 *
 * <p><strong>The three budgets (§7.2):</strong>
 *
 * <ol>
 *   <li><em>Per-partition slice</em> — {@code max((deadline − start) / distinct-partitions,
 *       partition-time-floor)}. While <em>n</em> partitions are being scanned, each is charged a
 *       <em>n</em>-th of the elapsed time, so one slow partition (cold segments, degraded broker)
 *       holds up the pass by about one slice at most, never by the whole deadline.
 *   <li><em>Overall deadline</em> — the absolute {@code deadlineMs} the dispatch loop derives from
 *       {@code dispatch.fetch.timeout}; whatever is unresolved when it expires resolves
 *       {@code TRANSIENT} (after the beginning-offsets re-check below), never silently.
 *   <li><em>Decompressed-byte budget</em> — {@code maxBytes} accumulated as records arrive, where
 *       sizes first become known; on trip the pass truncates: fetched entries proceed, every
 *       not-yet-fetched candidate is {@link FetchOutcome#CARRY_OVER} (D8) — a 10k-entry batch of
 *       1 MB records becomes ~32 MiB passes, never 10 GB of heap. The budget can overshoot by at
 *       most the records of one poll, and only the records up to the tripping one are retained.
 * </ol>
 *
 * <p><strong>Classification evidence (§7.3):</strong> {@code GONE} requires proof — the
 * partition's log-start offset (probed once per pass) exceeds the wanted offset, or the scan
 * passed the offset without yielding it. The scan-passed rule is sound on two verified client
 * behaviors: a {@code read_committed} consumer delivers nothing above an open transaction's LSO
 * (so a delivered higher offset proves the wanted one is not pending visibility), and
 * {@code position()} advances across aborted batches and control records during {@code poll()}
 * even when zero records reach the application — a wanted offset left behind by either signal was
 * compacted or deleted. Everything else — slice/deadline exhaustion, transport errors — is
 * re-checked against {@code beginningOffsets} once at pass end (retention may have caught up
 * mid-pass) and the survivors classify {@code TRANSIENT}: still pending, never dropped, and the
 * dispatch loop penalty-boxes their source partitions (D22, D-8). Transport failures are classified
 * per partition rather than thrown: the client does not say which partition an error belongs to, so
 * the pass continues with one partition at a time, and only the failing one resolves
 * {@code TRANSIENT}. Only process-level signals ({@link WakeupException}, {@link InterruptException},
 * authentication/authorization, {@link IllegalStateException}) propagate.
 *
 * <p><strong>Out-of-range as evidence, not error:</strong> with {@code auto.offset.reset=none}, a
 * mid-scan {@link OffsetOutOfRangeException} means the log start passed the fetch position —
 * exactly the §7.3 expiry signal. The fetcher re-probes the beginning offset, resolves the
 * provably-expired candidates {@code GONE}, re-seeks, and continues; an automatic reset would have
 * silently masked the loss class instead.
 *
 * <p><strong>Warm assignment (§7.5):</strong> the consumer keeps the union of partitions seen in
 * the last {@value #WARM_PASSES} passes assigned (paused unless it is being scanned), so steady traffic reuses broker fetch sessions instead of churning
 * assignment. Positions are seeded for every batch partition before the first poll because a
 * consumer locked to {@code auto.offset.reset=none} fails its poll if any assigned partition —
 * paused or not — lacks a position.
 *
 * <p><strong>Byte accounting ("decompressed", §7.2):</strong> the client decompresses fetched
 * batches before handing records over, and {@link ConsumerRecord#serializedKeySize()} /
 * {@link ConsumerRecord#serializedValueSize()} report the per-record serialized sizes <em>after</em>
 * that decompression — with byte-array deserializers these are exactly the materialized payload
 * bytes the budget protects the heap from. Records fabricated without sizes (a {@code MockConsumer}
 * convenience) fall back to the key/value array lengths, which are identical under byte-array
 * serdes. Those sizes leave headers out, so header keys and values are added on top: a retained
 * record keeps its headers on the heap too, and small payloads can carry large ones. Per-object
 * overhead is not counted.
 *
 * <p><strong>Threading (§6):</strong> confined to the single dispatch thread that owns the seek
 * consumer; not thread-safe. Runs strictly <em>outside</em> the dispatch transaction (§3.2).
 */
public final class KafkaSeekFetcher implements SeekFetcher {

    private static final Logger log = LoggerFactory.getLogger(KafkaSeekFetcher.class);

    /** Passes a partition stays in the warm assignment after it last carried a candidate (§7.5). */
    static final int WARM_PASSES = 8;

    /**
     * Bound on the {@code beginningOffsets} probes (the pass-start provably-expired pre-check and
     * the §7.3 pass-end re-check). The re-check may extend a fully exhausted pass by at most this
     * long — the price of never classifying {@code TRANSIENT} on stale evidence.
     */
    static final Duration OFFSET_PROBE_TIMEOUT = Duration.ofSeconds(5);

    /** Reading on is cheaper than a seek over a gap of up to about this many bytes. */
    static final long SKIP_BYTES = 1 << 20;

    /** Bound on the records kept between passes, all partitions together. */
    static final long MAX_HELD_BYTES = 8 << 20;

    /** A partition idle for longer starts with a seek, so nothing old is served from memory. */
    static final long REUSE_MS = 5_000;

    /** Bound on consumer close (§6: shutdown is bounded, then hard abort). */
    static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

    private final String sourceTopic;
    private final long partitionTimeFloorMs;
    private final Consumer<byte[], byte[]> consumer;
    private final Clock clock;

    private final Counter attempts;
    private final Counter misses;
    private final Counter unfetchable;
    private final Counter fetchedBytes;
    private final Timer fetchDuration;

    // Warm-assignment bookkeeping: source partition → the pass that last wanted it (§7.5).
    private final Map<TopicPartition, Long> warmAssignment = new HashMap<>();
    private long passCounter;

    /** Partitions with a position, and when they were last scanned. */
    private final Map<TopicPartition, Long> lastScanMs = new HashMap<>();

    /** Records polled beyond what was wanted at the time. */
    private final Map<TopicPartition, Held> held = new HashMap<>();

    private long heldBytes;

    /** Moving average of a source record's size; decides whether a gap is worth a seek. */
    private double averageRecordBytes = 1024;

    private boolean closed;

    /**
     * @param sourceTopic the topic the wanted payloads live on ({@code route.source})
     * @param partitionTimeFloor minimum per-partition slice ({@code dispatch.fetch
     *     .partition-time-floor}, §7.2 budget a)
     * @param consumer the group-less seek consumer ({@code KafkaClientFactory.newSeekConsumer()});
     *     the fetcher owns its lifecycle from here on
     * @param meterRegistry metrics sink for the §9 {@code cesium_fetch_*} inventory
     * @param clock injectable time source driving every budget; the fetcher never reads wall time
     *     directly
     */
    public KafkaSeekFetcher(
            String sourceTopic,
            Duration partitionTimeFloor,
            Consumer<byte[], byte[]> consumer,
            MeterRegistry meterRegistry,
            Clock clock) {
        this.sourceTopic = Objects.requireNonNull(sourceTopic, "sourceTopic");
        this.partitionTimeFloorMs =
                Objects.requireNonNull(partitionTimeFloor, "partitionTimeFloor").toMillis();
        this.consumer = Objects.requireNonNull(consumer, "consumer");
        this.clock = Objects.requireNonNull(clock, "clock");
        Objects.requireNonNull(meterRegistry, "meterRegistry");
        this.attempts = meterRegistry.counter("cesium.fetch.attempts");
        this.misses = meterRegistry.counter("cesium.fetch.misses");
        this.unfetchable = meterRegistry.counter("cesium.fetch.unfetchable");
        this.fetchedBytes = meterRegistry.counter("cesium.fetch.bytes");
        this.fetchDuration = Timer.builder("cesium.fetch.duration.seconds")
                .description("one seek-fetch pass (§9); attributes cold-segment / degraded-broker cost")
                .publishPercentileHistogram()
                .register(meterRegistry);
    }

    @Override
    public FetchResult fetch(DueBatch candidates, long maxBytes, long deadlineMs) {
        Objects.requireNonNull(candidates, "candidates");
        if (closed) {
            throw new IllegalStateException("seek fetcher already closed");
        }
        FetchCandidates grouped = FetchCandidates.of(candidates);
        PassResult result = new PassResult(candidates);
        if (grouped.runs().isEmpty()) {
            result.seal();
            return result;
        }
        long startMs = clock.millis();
        refreshAssignment(grouped);
        // A pass whose deadline already expired (the loop overran its drain slice) skips the
        // probe and every scan; its candidates resolve TRANSIENT via the pass-end re-check.
        boolean deadlineAhead = startMs < deadlineMs;
        Map<TopicPartition, Long> beginnings = deadlineAhead ? probeBeginningOffsets(grouped) : null;
        seedPositions(grouped, beginnings == null ? Map.of() : beginnings);
        long sliceMs = Math.max((deadlineMs - startMs) / grouped.runs().size(), partitionTimeFloorMs);
        PassState state = new PassState(maxBytes, deadlineMs, sliceMs);
        List<Scan> scans = new ArrayList<>(grouped.runs().size());
        for (FetchCandidates.PartitionRun run : grouped.runs()) {
            Scan scan = new Scan(run, topicPartition(run.sourcePartition()));
            preclassifyGone(result, scan, beginnings);
            if (!scan.done()) { // otherwise the log-start probe resolved the whole run
                scans.add(scan);
            }
        }
        scan(result, state, scans);
        recheckTransients(result);
        result.seal();
        attempts.increment(result.foundCount + result.goneCount + result.transientCount);
        misses.increment(result.transientCount);
        unfetchable.increment(result.goneCount);
        fetchedBytes.increment((double) result.totalBytes);
        fetchDuration.record(Duration.ofMillis(Math.max(0, clock.millis() - startMs)));
        if (log.isDebugEnabled()) {
            log.debug(
                    "seek-fetch pass: {} candidate(s) over {} partition(s) → found={} gone={} transient={}"
                            + " carryOver={} bytes={}",
                    candidates.size(),
                    grouped.runs().size(),
                    result.foundCount,
                    result.goneCount,
                    result.transientCount,
                    result.carryOverCount,
                    result.totalBytes);
        }
        return result;
    }

    /** Releases the seek consumer (bounded). Idempotent. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            consumer.close(CloseOptions.timeout(CLOSE_TIMEOUT));
        } catch (RuntimeException e) {
            log.warn("seek consumer close failed", e);
        }
    }

    /**
     * Maintains the §7.5 warm assignment: the union of partitions seen in the last
     * {@value #WARM_PASSES} passes, everything paused. A scan resumes its own partition, so a
     * poll only ever fetches partitions being scanned while idle-but-warm ones keep their broker
     * fetch sessions alive.
     */
    private void refreshAssignment(FetchCandidates grouped) {
        passCounter++;
        for (FetchCandidates.PartitionRun run : grouped.runs()) {
            warmAssignment.put(topicPartition(run.sourcePartition()), passCounter);
        }
        warmAssignment.values().removeIf(lastSeen -> lastSeen <= passCounter - WARM_PASSES);
        Set<TopicPartition> desired = Set.copyOf(warmAssignment.keySet());
        if (!consumer.assignment().equals(desired)) {
            consumer.assign(desired);
            lastScanMs.keySet().retainAll(desired);
            held.keySet().stream().filter(p -> !desired.contains(p)).toList().forEach(this::dropHeld);
        }
        consumer.pause(desired);
    }

    /**
     * Seeds a position for every batch partition that has none. Load-bearing under the locked
     * {@code auto.offset.reset=none}: {@code poll()} initializes positions for <em>all</em> assigned
     * partitions — paused ones included — and fails with {@code NoOffsetForPartitionException} for
     * any partition that has never been seeked. The target is bumped to the known log start so a
     * wholly-expired run never even seeks below range.
     */
    private void seedPositions(FetchCandidates grouped, Map<TopicPartition, Long> beginnings) {
        for (FetchCandidates.PartitionRun run : grouped.runs()) {
            TopicPartition partition = topicPartition(run.sourcePartition());
            if (!lastScanMs.containsKey(partition)) {
                consumer.seek(partition, Math.max(run.minWantedOffset(), beginnings.getOrDefault(partition, 0L)));
                lastScanMs.put(partition, clock.millis());
            }
        }
    }

    /**
     * The pass-start log-start probe backing the {@code beginningOffsets(partition) > wantedOffset
     * ⇒ GONE} rule (§7.3). Returns {@code null} when the probe fails transiently — the pass then
     * proceeds on scan evidence alone and the pass-end re-check still runs.
     */
    private @Nullable Map<TopicPartition, Long> probeBeginningOffsets(FetchCandidates grouped) {
        List<TopicPartition> partitions = new ArrayList<>(grouped.runs().size());
        for (FetchCandidates.PartitionRun run : grouped.runs()) {
            partitions.add(topicPartition(run.sourcePartition()));
        }
        try {
            return consumer.beginningOffsets(partitions, OFFSET_PROBE_TIMEOUT);
        } catch (RuntimeException e) {
            if (isFatal(e)) {
                throw e;
            }
            log.warn("beginningOffsets pre-check failed; proceeding without provably-expired pre-classification", e);
            return null;
        }
    }

    /** Resolves the leading candidates that the log-start probe proved expired. */
    private static void preclassifyGone(PassResult result, Scan scan, @Nullable Map<TopicPartition, Long> beginnings) {
        Long beginning = beginnings == null ? null : beginnings.get(scan.partition);
        if (beginning != null) {
            markPassed(result, scan, beginning);
        }
    }

    /**
     * Scans the given partitions together until every run resolves, the slice or the deadline expires
     * ({@code TRANSIENT}), or the byte budget trips ({@code CARRY_OVER}). A transport failure while
     * several partitions are being scanned names none of them, so the rest of the pass goes through
     * them one at a time; a failure of a single one resolves its remainder {@code TRANSIENT}.
     */
    private void scan(PassResult result, PassState state, List<Scan> scans) {
        List<Scan> active = new ArrayList<>(scans);
        try {
            scanTogether(result, state, active);
            return;
        } catch (RuntimeException e) {
            if (isFatal(e)) {
                throw e;
            }
            if (active.size() == 1) {
                Scan failed = active.get(0);
                log.warn(
                        "seek-fetch run for {} failed transiently; {} candidate(s) stay pending for the penalty box"
                                + " (§7.3)",
                        failed.partition,
                        failed.run.entryCount() - failed.next,
                        e);
                markTransient(result, failed);
            } else {
                log.warn("seek-fetch over {} partitions failed; continuing one at a time", active.size(), e);
            }
        } finally {
            pauseAll();
        }
        for (Scan scan : active) {
            // The position after a failed poll is not to be trusted.
            dropHeld(scan.partition);
            lastScanMs.put(scan.partition, Long.MIN_VALUE);
        }
        for (Scan scan : active) {
            if (!scan.done()) {
                scan(result, state, List.of(scan));
            }
        }
    }

    /** The scan proper. {@code active} always lists the runs that are still unresolved. */
    private void scanTogether(PassResult result, PassState state, List<Scan> active) {
        for (Scan scan : active) {
            if (!state.byteTripped && clock.millis() < state.deadlineMs) {
                open(result, state, scan);
            }
        }
        active.removeIf(Scan::done);
        double usedMs = 0; // what each active partition has been charged
        long lastMs = clock.millis();
        while (!active.isEmpty()) {
            if (state.byteTripped) {
                // Truncate-and-carry-over (D8): nothing failed — the budget planned this cut.
                active.forEach(scan -> markCarriedOver(result, scan));
                active.clear();
                return;
            }
            double leftMs = Math.min((state.sliceMs - usedMs) * active.size(), (double) (state.deadlineMs - lastMs));
            if (leftMs <= 0) {
                active.forEach(scan -> markTransient(result, scan)); // re-checked at pass end
                active.clear();
                return;
            }
            try {
                ConsumerRecords<byte[], byte[]> polled = consumer.poll(Duration.ofMillis((long) Math.ceil(leftMs)));
                for (Scan scan : active) {
                    advance(result, state, scan, polled.records(scan.partition));
                }
            } catch (OffsetOutOfRangeException outOfRange) {
                // The log start passed the fetch position mid-scan (retention caught up): under the
                // locked reset=none this is the §7.3 expiry signal, not an error.
                List<Scan> expired = active.stream()
                        .filter(scan -> outOfRange.partitions().contains(scan.partition))
                        .toList();
                if (expired.isEmpty()) {
                    throw outOfRange;
                }
                expired.forEach(scan -> resolveOutOfRange(result, scan));
            }
            long nowMs = clock.millis();
            usedMs += (nowMs - lastMs) / (double) active.size();
            lastMs = nowMs;
            active.removeIf(Scan::done);
        }
    }

    /**
     * Starts a run where the partition's last scan left off if that is at or shortly before the first
     * wanted offset, and with a seek otherwise.
     */
    private void open(PassResult result, PassState state, Scan scan) {
        long nowMs = clock.millis();
        long idleSince = lastScanMs.getOrDefault(scan.partition, Long.MIN_VALUE);
        boolean reusable = idleSince != Long.MIN_VALUE && nowMs - idleSince <= REUSE_MS;
        lastScanMs.put(scan.partition, nowMs);
        Held left = held.get(scan.partition);
        dropHeld(scan.partition);
        if (reusable && left != null && left.records.get(0).offset() <= scan.wanted()) {
            applyRecords(result, state, scan, left.records);
            if (scan.done() || state.byteTripped) {
                return;
            }
        }
        long position = consumer.position(scan.partition);
        long gap = scan.wanted() - position;
        if (!reusable || gap < 0 || gap * averageRecordBytes > SKIP_BYTES) {
            consumer.seek(scan.partition, scan.wanted());
        }
        consumer.resume(List.of(scan.partition));
    }

    /** Applies what one poll brought for a run, pauses its partition once done, or skips a large gap. */
    private void advance(PassResult result, PassState state, Scan scan, List<ConsumerRecord<byte[], byte[]>> records) {
        if (!records.isEmpty()) {
            averageRecordBytes += (recordBytes(records.get(0)) - averageRecordBytes) / 16;
        }
        if (state.byteTripped) {
            hold(scan.partition, records);
            return;
        }
        applyRecords(result, state, scan, records);
        if (state.byteTripped) {
            return;
        }
        if (!scan.done()) {
            // poll() advances position across aborted batches and control records even when zero
            // records reach the application — a wanted offset left below the position was provably
            // compacted/deleted (scan passed it).
            long position = consumer.position(scan.partition);
            markPassed(result, scan, position);
            if (!scan.done() && (scan.wanted() - position) * averageRecordBytes > SKIP_BYTES) {
                consumer.seek(scan.partition, scan.wanted());
            }
        }
        if (scan.done()) {
            consumer.pause(List.of(scan.partition)); // what is already on its way serves the next pass
        }
    }

    /**
     * Applies records to a run: wanted offsets the scan passed without yielding are {@code GONE};
     * matches are {@code FOUND} and accumulate the byte budget, tripping it exactly where sizes become
     * known (§7.2). Records beyond that point are kept for the next pass.
     */
    private void applyRecords(
            PassResult result, PassState state, Scan scan, List<ConsumerRecord<byte[], byte[]>> records) {
        for (int k = 0; k < records.size(); k++) {
            ConsumerRecord<byte[], byte[]> record = records.get(k);
            markPassed(result, scan, record.offset()); // delivered past it under read_committed ⇒ gone
            if (scan.done()) {
                hold(scan.partition, records.subList(k, records.size()));
                return;
            }
            while (!scan.done() && scan.wanted() == record.offset()) {
                long bytes = recordBytes(record);
                result.found(scan.run.batchIndex(scan.next), record, bytes);
                state.bytesUsed += bytes;
                scan.next++;
            }
            if (state.bytesUsed >= state.byteBudget) {
                state.byteTripped = true; // fetched entries proceed; the rest carries over (D8)
            }
            if (state.byteTripped || scan.done()) {
                hold(scan.partition, records.subList(k + 1, records.size()));
                return;
            }
        }
    }

    /** Keeps records for the next pass unless that would exceed the bound. */
    private void hold(TopicPartition partition, List<ConsumerRecord<byte[], byte[]>> records) {
        if (records.isEmpty()) {
            return;
        }
        long bytes = 0;
        for (ConsumerRecord<byte[], byte[]> record : records) {
            bytes += recordBytes(record);
            if (heldBytes + bytes > MAX_HELD_BYTES) {
                return; // the next scan seeks back instead
            }
        }
        dropHeld(partition);
        held.put(partition, new Held(List.copyOf(records), bytes));
        heldBytes += bytes;
    }

    long heldBytes() {
        return heldBytes;
    }

    private void dropHeld(TopicPartition partition) {
        Held dropped = held.remove(partition);
        if (dropped != null) {
            heldBytes -= dropped.bytes;
        }
    }

    private void pauseAll() {
        try {
            consumer.pause(consumer.assignment());
        } catch (RuntimeException e) {
            log.warn("pausing the seek consumer failed", e);
        }
    }

    /**
     * Turns a mid-scan {@link OffsetOutOfRangeException} into evidence: re-probe the log start,
     * resolve the provably-expired candidates {@code GONE}, re-seek to the first survivor, and let the
     * scan continue. When the re-probe itself fails, the remainder is {@code TRANSIENT}.
     */
    private void resolveOutOfRange(PassResult result, Scan scan) {
        Long beginning = null;
        try {
            beginning = consumer.beginningOffsets(List.of(scan.partition), OFFSET_PROBE_TIMEOUT)
                    .get(scan.partition);
        } catch (RuntimeException e) {
            if (isFatal(e)) {
                throw e;
            }
            log.warn("beginningOffsets re-probe after out-of-range failed for {}", scan.partition, e);
        }
        if (beginning == null) {
            markTransient(result, scan);
            lastScanMs.put(scan.partition, Long.MIN_VALUE);
        } else {
            markPassed(result, scan, beginning);
            consumer.seek(scan.partition, scan.done() ? beginning : Math.max(scan.wanted(), beginning));
        }
        if (scan.done()) {
            consumer.pause(List.of(scan.partition));
        }
    }

    /**
     * The §7.3 "re-check {@code beginningOffsets} before classifying" step, batched once per pass:
     * retention may have caught up while the pass ran, turning a would-be {@code TRANSIENT} (which
     * would penalty-box the partition and retry forever) into a provable {@code GONE} (which the
     * unfetchable policy resolves exactly once). A failed re-check leaves {@code TRANSIENT}
     * standing — the conservative direction.
     */
    private void recheckTransients(PassResult result) {
        if (result.transientIndices.isEmpty()) {
            return;
        }
        Set<TopicPartition> partitions = new HashSet<>();
        for (int i : result.transientIndices) {
            partitions.add(topicPartition(result.batch.sourcePartition(i)));
        }
        final Map<TopicPartition, Long> beginnings;
        try {
            beginnings = consumer.beginningOffsets(partitions, OFFSET_PROBE_TIMEOUT);
        } catch (RuntimeException e) {
            if (isFatal(e)) {
                throw e;
            }
            log.debug("pass-end beginningOffsets re-check failed; TRANSIENT classifications stand", e);
            return;
        }
        for (int i : result.transientIndices) {
            Long beginning = beginnings.get(topicPartition(result.batch.sourcePartition(i)));
            if (beginning != null && result.batch.sourceOffset(i) < beginning) {
                result.flipTransientToGone(i);
            }
        }
    }

    /** Resolves every wanted offset below {@code offset} as {@code GONE}. */
    private static void markPassed(PassResult result, Scan scan, long offset) {
        while (!scan.done() && scan.wanted() < offset) {
            result.gone(scan.run.batchIndex(scan.next++));
        }
    }

    /** Marks the run's remainder {@code TRANSIENT} (provisional until the pass-end re-check). */
    private static void markTransient(PassResult result, Scan scan) {
        while (!scan.done()) {
            result.transientMiss(scan.run.batchIndex(scan.next++));
        }
    }

    /** Marks the run's remainder {@code CARRY_OVER} — the byte budget's planned truncation (D8). */
    private static void markCarriedOver(PassResult result, Scan scan) {
        while (!scan.done()) {
            result.carryOver(scan.run.batchIndex(scan.next++));
        }
    }

    /**
     * Decompressed bytes one record materializes (§7.2): the client-reported serialized key+value
     * sizes (measured after fetch decompression), falling back to array lengths for records
     * fabricated without sizes — identical values under byte-array serdes — plus the header keys
     * (as UTF-8) and values. Only wanted records are sized, and {@code RelayRecordFactory} reads
     * the same headers later. The client's {@code RecordHeader} caches the decoded key and value,
     * so this adds no second copy.
     */
    static long recordBytes(ConsumerRecord<byte[], byte[]> record) {
        byte[] key = record.key();
        byte[] value = record.value();
        long keyBytes = record.serializedKeySize() >= 0 ? record.serializedKeySize() : (key == null ? 0 : key.length);
        long valueBytes =
                record.serializedValueSize() >= 0 ? record.serializedValueSize() : (value == null ? 0 : value.length);
        long headerBytes = 0;
        for (Header header : record.headers()) {
            byte[] headerValue = header.value(); // null is legal on the wire
            headerBytes += Utils.utf8Length(header.key()) + (headerValue == null ? 0 : headerValue.length);
        }
        return keyBytes + valueBytes + headerBytes;
    }

    private TopicPartition topicPartition(int partition) {
        return new TopicPartition(sourceTopic, partition);
    }

    /**
     * Process-level signals that must propagate (shutdown, auth, engine bugs); everything else is
     * per-partition transport trouble the tri-state classifies (§7.3). Walks the cause chain like
     * the §3.8 taxonomy classifiers.
     */
    private static boolean isFatal(RuntimeException error) {
        return anyCause(
                error,
                WakeupException.class,
                InterruptException.class,
                AuthenticationException.class,
                AuthorizationException.class,
                UnsupportedVersionException.class,
                IllegalStateException.class);
    }

    /** One partition's run and how far it is resolved. */
    private static final class Scan {
        final FetchCandidates.PartitionRun run;
        final TopicPartition partition;
        int next;

        Scan(FetchCandidates.PartitionRun run, TopicPartition partition) {
            this.run = run;
            this.partition = partition;
        }

        boolean done() {
            return next >= run.entryCount();
        }

        long wanted() {
            return run.wantedOffset(next);
        }
    }

    /** Consecutive records of one partition; the consumer's position is right behind them. */
    private record Held(List<ConsumerRecord<byte[], byte[]>> records, long bytes) {}

    /** The pass-wide budget state shared across partition runs (§7.2 budget c). */
    private static final class PassState {
        final long byteBudget;
        final long deadlineMs;
        final long sliceMs;
        long bytesUsed;
        boolean byteTripped;

        PassState(long byteBudget, long deadlineMs, long sliceMs) {
            this.byteBudget = byteBudget;
            this.deadlineMs = deadlineMs;
            this.sliceMs = sliceMs;
        }
    }

    /**
     * The pass's {@link FetchResult}: parallel outcome/record arrays indexed like the candidate
     * batch, sealed (validated + totalled) before it leaves {@link #fetch}. Allocated fresh per
     * pass; valid until the next one per the interface contract.
     */
    private static final class PassResult implements FetchResult {

        final DueBatch batch;
        final List<Integer> transientIndices = new ArrayList<>();

        private final @Nullable FetchOutcome[] outcomes;
        private final @Nullable ConsumerRecord<byte[], byte[]>[] records;
        private final long[] foundBytes;

        @Override
        public long fetchedBytes() {
            return totalBytes;
        }

        int foundCount;
        int goneCount;
        int transientCount;
        int carryOverCount;
        long totalBytes;

        PassResult(DueBatch batch) {
            this.batch = batch;
            this.outcomes = new FetchOutcome[batch.size()];
            this.records = newRecordArray(batch.size());
            this.foundBytes = new long[batch.size()];
        }

        @SuppressWarnings("unchecked")
        private static @Nullable ConsumerRecord<byte[], byte[]>[] newRecordArray(int size) {
            return (ConsumerRecord<byte[], byte[]>[]) new ConsumerRecord<?, ?>[size];
        }

        void found(int i, ConsumerRecord<byte[], byte[]> record, long bytes) {
            classify(i, FetchOutcome.FOUND);
            records[i] = record;
            foundBytes[i] = bytes;
        }

        void gone(int i) {
            classify(i, FetchOutcome.GONE);
        }

        void transientMiss(int i) {
            classify(i, FetchOutcome.TRANSIENT);
            transientIndices.add(i);
        }

        void carryOver(int i) {
            classify(i, FetchOutcome.CARRY_OVER);
        }

        private void classify(int i, FetchOutcome outcome) {
            if (outcomes[i] != null) {
                throw new IllegalStateException(
                        "candidate " + i + " classified twice: " + outcomes[i] + " then " + outcome);
            }
            outcomes[i] = outcome;
        }

        /** The §7.3 re-check upgrade: provisional {@code TRANSIENT} → provable {@code GONE}. */
        void flipTransientToGone(int i) {
            if (outcomes[i] != FetchOutcome.TRANSIENT) {
                throw new IllegalStateException("candidate " + i + " is not TRANSIENT: " + outcomes[i]);
            }
            outcomes[i] = FetchOutcome.GONE;
        }

        /** Validates every candidate classified exactly once and computes the pass totals. */
        void seal() {
            for (int i = 0; i < outcomes.length; i++) {
                FetchOutcome outcome = outcomes[i];
                if (outcome == null) {
                    throw new IllegalStateException("candidate " + i + " left unclassified — engine bug");
                }
                switch (outcome) {
                    case FOUND -> {
                        foundCount++;
                        totalBytes += foundBytes[i];
                    }
                    case GONE -> goneCount++;
                    case TRANSIENT -> transientCount++;
                    case CARRY_OVER -> carryOverCount++;
                }
            }
        }

        @Override
        public int size() {
            return batch.size();
        }

        @Override
        public FetchOutcome outcome(int i) {
            FetchOutcome outcome = outcomes[i];
            if (outcome == null) {
                throw new IllegalStateException("candidate " + i + " not classified");
            }
            return outcome;
        }

        @Override
        public ConsumerRecord<byte[], byte[]> record(int i) {
            ConsumerRecord<byte[], byte[]> record = records[i];
            if (record == null) {
                throw new IllegalStateException("candidate " + i + " has no record: outcome is " + outcomes[i]);
            }
            return record;
        }
    }
}
