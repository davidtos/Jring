package io.ipcring.demo;

import io.ipcring.IpcRing;
import io.ipcring.RingConsumer;
import io.ipcring.RingProducer;
import io.ipcring.WaitMode;

import java.nio.file.Path;
import java.time.Duration;

/**
 * Cross-process smoke test: one JVM writes {@code N} quotes through the ring,
 * another reads and validates every field.  Not a benchmark — the measurement
 * harness lives outside this repo on purpose.
 */
public final class RoundTrip {
    private static final int N = 500_000;
    private static final int PAYLOAD = QuoteFlyweight.BYTE_SIZE;
    private static final int CAPACITY = 4 << 20;

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            throw new IllegalArgumentException(
                    "usage: RoundTrip producer|consumer <ring> [fixed]");
        }
        Path path = Path.of(args[1]);
        boolean fixed = args.length > 2 && args[2].equals("fixed");
        if (args[0].equals("producer")) {
            produce(path, fixed);
        } else if (args[0].equals("consumer")) {
            consume(path);
        } else {
            throw new IllegalArgumentException("role must be producer or consumer");
        }
    }

    private static void produce(Path path, boolean fixed) throws Exception {
        int maxRecord = fixed ? PAYLOAD + 8 : 4096;
        IpcRing ring = fixed
                ? IpcRing.createFixed(path, CAPACITY, maxRecord,
                        QuoteFlyweight.SCHEMA_HASH, 8, true, false)
                : IpcRing.create(path, CAPACITY, maxRecord,
                        QuoteFlyweight.SCHEMA_HASH, 8, true, false);
        RingProducer producer = ring.producer();
        if (!producer.awaitConsumer(10_000_000_000L)) {
            throw new IllegalStateException("consumer did not attach");
        }
        QuoteFlyweight quote = new QuoteFlyweight();
        for (int i = 0; i < N; i++) {
            long payload;
            while ((payload = producer.claim(QuoteFlyweight.TYPE, PAYLOAD)) < 0) {
                Thread.onSpinWait();
            }
            double bid = 100.0 + (i & 1023) * 0.01;
            quote.wrap(ring.segment(), payload);
            quote.setSequence(i);
            quote.setSentNanos(System.nanoTime());
            quote.setSymbolId(i & 15);
            quote.setBidSize((i & 255) + 1);
            quote.setAskSize(((i >>> 8) & 255) + 1);
            quote.setBid(bid);
            quote.setAsk(bid + 0.02);
            producer.commit();
        }
        producer.done();
        ring.close();
        System.out.printf("ROUNDTRIP_PRODUCER sent=%d fixed=%b%n", N, fixed);
    }

    private static void consume(Path path) throws Exception {
        IpcRing ring = IpcRing.open(path, IpcRing.Role.CONSUMER,
                QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(10), WaitMode.PARK);
        RingConsumer consumer = ring.consumer();
        QuoteFlyweight quote = new QuoteFlyweight();
        int consumed = 0;
        while (true) {
            if (consumer.awaitNext(1_000_000_000L)) {
                quote.wrap(ring.segment(), consumer.payloadOffset());
                check(quote.sequence() == consumed,
                        "sequence " + quote.sequence() + " != " + consumed);
                check(quote.symbolId() == (consumed & 15), "symbol at " + consumed);
                check(quote.bidSize() == (consumed & 255) + 1, "bidSize at " + consumed);
                check(quote.askSize() == ((consumed >>> 8) & 255) + 1,
                        "askSize at " + consumed);
                double bid = 100.0 + (consumed & 1023) * 0.01;
                check(quote.bid() == bid, "bid at " + consumed);
                check(quote.ask() == bid + 0.02, "ask at " + consumed);
                check(quote.sentNanos() > 0, "sentNanos at " + consumed);
                consumed++;
            } else if (consumer.producerDone()) {
                break;
            }
        }
        check(consumed == N, "consumed " + consumed + " of " + N);
        ring.close();
        System.out.printf("ROUNDTRIP_CONSUMER consumed=%d invalid=0 gaps=0%n", consumed);
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError("ROUNDTRIP FAIL: " + message);
        }
    }
}
