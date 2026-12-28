package com.jucius.cesium.kafka.it;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.jucius.cesium.kafka.api.headers.CesiumHeaders;
import com.jucius.cesium.kafka.core.config.Role;
import com.jucius.cesium.kafka.core.kafka.KafkaClientFactory;
import com.jucius.cesium.kafka.core.testing.CrashPoints;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Design §3.9 D-11: a dispatch transaction outlives {@code transaction.timeout.ms}, the
 * <em>broker</em> aborts it, and the live dispatch loop finds out only when it commits. The loop
 * must treat that as an ordinary abort (restore the batch, retry) and deliver each record exactly
 * once, never early, without a restart.
 *
 * <p>The loop is parked at D-2 (relays, tombstones and cursor offsets sent, commit not yet called)
 * and released only once the transaction coordinator reports {@code COMPLETE_ABORT}. No abort was
 * requested by the parked client, so that state can only come from the coordinator's timeout. The
 * test waits on observed broker state instead of sleeping for the timeout, because the coordinator
 * checks for expired transactions only periodically (every 10 s by default).
 */
class DispatchTransactionTimeoutIT extends KafkaIT {

    private static final int INPUTS = 4;
    private static final long DELAY_MS = 3_000;

    /** Short enough for the PR lane, long enough that the sends reach the broker well before it expires. */
    private static final Duration TRANSACTION_TIMEOUT = Duration.ofSeconds(10);

    private final CountDownLatch reachedD2 = new CountDownLatch(1);
    private final CountDownLatch releaseD2 = new CountDownLatch(1);
    private final AtomicBoolean armed = new AtomicBoolean(true);

    private EngineHarness harness;

    @AfterEach
    void tearDown() {
        releaseD2.countDown(); // never leave the dispatch thread parked
        CrashPoints.reset();
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    void d11BrokerAbortedDispatchTransactionIsRetriedByTheSameLoopExactlyOnce() throws InterruptedException {
        String source = createTopic("src", 1);
        String destination = createTopic("dst", 1);
        String dlq = createTopic("dlq", 1);
        harness = EngineHarness.builder()
                .roles(Role.INGEST, Role.DISPATCH)
                .source(source)
                .destination(destination)
                .dlq(dlq)
                .transactionTimeout(TRANSACTION_TIMEOUT)
                .build();

        long ts = System.currentTimeMillis();
        long scheduledFor = ts + DELAY_MS;
        try (Producer<byte[], byte[]> producer = newProducer()) {
            for (int i = 0; i < INPUTS; i++) {
                produce(producer, source, 0, ts, "k" + i, "v" + i, h(CesiumHeaders.DELAY_MS, Long.toString(DELAY_MS)));
            }
        }

        CrashPoints.install(this::parkFirstDispatchTransaction);
        harness.start();
        assertTrue(
                reachedD2.await(WAIT.toMillis(), TimeUnit.MILLISECONDS),
                "the dispatch loop never reached the post-send/pre-commit seam (D-2)");
        await("the open transaction's relays reach the destination log")
                .atMost(WAIT)
                .until(() -> logEndOffsetTotal(destination) > 0);

        String transactionalId = new KafkaClientFactory(harness.config()).dispatchTransactionalId();
        await("the coordinator aborts the timed-out transaction of " + transactionalId)
                .atMost(WAIT)
                .pollInterval(Duration.ofMillis(250))
                .until(() -> transactionState(transactionalId) == TransactionState.COMPLETE_ABORT);
        assertNoCommittedRecords(destination, DEFAULT_GRACE);

        // The loop now commits a transaction the broker has already aborted.
        releaseD2.countDown();

        List<ConsumerRecord<byte[], byte[]>> committed = readExactlyCommitted(destination, INPUTS, WAIT, RETRY_GRACE);
        Map<String, ConsumerRecord<byte[], byte[]>> byKey = byKey(committed); // exactly once per key
        for (int i = 0; i < INPUTS; i++) {
            ConsumerRecord<byte[], byte[]> record = byKey.get("k" + i);
            assertNotNull(record, "missing input k" + i);
            assertEquals("v" + i, utf8(record.value()));
            assertTrue(
                    record.timestamp() >= scheduledFor,
                    () -> "dispatched before the requested instant by " + (scheduledFor - record.timestamp()) + " ms");
        }

        // The same loop recovered: it counted an abort and never died (the harness was not restarted).
        harness.assertDispatchAlive();
        double aborted = EngineMetrics.counter(
                harness.meterRegistry(), "cesium.transactions", "loop", "dispatch", "result", "aborted");
        assertTrue(aborted > 0, "the broker-side abort must be handled as an aborted dispatch transaction");

        // The durable lifecycle settled exactly once: one ADD + one tombstone per input, no DLQ notice.
        readExactlyCommitted(harness.trackerTopic(), INPUTS * 2, WAIT);
        assertEquals(0, logEndOffsetTotal(dlq), "a timed-out transaction must not route anything to the DLQ");

        harness.stop();
        int uncommitted = countReadUncommitted(destination);
        assertTrue(
                uncommitted > INPUTS,
                () -> "the timed-out transaction's aborted relays must be visible to read_uncommitted; saw "
                        + uncommitted + " total records for " + INPUTS + " committed");
    }

    /** Holds the first dispatch transaction open at D-2 until the test releases it; later ones pass. */
    private void parkFirstDispatchTransaction(String point) {
        if (!CrashPoints.DISPATCH_AFTER_SENDS.equals(point) || !armed.compareAndSet(true, false)) {
            return;
        }
        reachedD2.countDown();
        try {
            if (!releaseD2.await(3 * WAIT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new IllegalStateException("the D-11 stall was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static TransactionState transactionState(String transactionalId) {
        return get(ADMIN.describeTransactions(List.of(transactionalId)).description(transactionalId))
                .state();
    }
}
