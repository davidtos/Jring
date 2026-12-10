package io.ipcring;

import io.ipcring.demo.NamedQuoteFlyweight;
import io.ipcring.demo.PrimitivesFlyweight;
import io.ipcring.demo.QuoteFlyweight;

import java.lang.foreign.MemorySegment;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static java.lang.foreign.ValueLayout.JAVA_BYTE;

/**
 * Dependency-free test runner.  Run with:
 * {@code java --enable-native-access=ALL-UNNAMED --add-modules jdk.management
 * -cp out/classes:out/test-classes io.ipcring.SelfTest}
 */
public final class SelfTest {
    private static int checks;

    public static void main(String[] args) throws Exception {
        Path dir = Files.createTempDirectory("ipcring-selftest");
        try {
            testFlyweightLayout();
            testRoundTrip(dir.resolve("roundtrip.ring"));
            testWrapAround(dir.resolve("wrap.ring"));
            testBackpressure(dir.resolve("full.ring"));
            testFixedStride(dir.resolve("fixed.ring"));
            testFixedStrideWrap(dir.resolve("fixed-wrap.ring"));
            testSequenceRollover(dir.resolve("rollover.ring"));
            testConsumerReattach(dir.resolve("reattach.ring"));
            testParker(dir.resolve("park.ring"));
            testSpinOnly(dir.resolve("spin-only.ring"), dir.resolve("spin-only-park.ring"));
            testSchemaMismatch(dir.resolve("schema.ring"));
            testFixedStringAndBytes(dir.resolve("strings.ring"));
            testPrimitiveWidths(dir.resolve("primitives.ring"));
            testSingleProducerLock(dir.resolve("lock.ring"));
            testAllocationFreeRead(dir.resolve("alloc.ring"));
        } finally {
            // best effort cleanup
            try (var paths = Files.walk(dir)) {
                paths.sorted((a, b) -> b.getNameCount() - a.getNameCount()).forEach(p -> {
                    try {
                        Files.deleteIfExists(p);
                    } catch (Exception ignored) {
                    }
                });
            }
        }
        System.out.println("SELFTEST PASS: " + checks + " checks");
    }

    private static void testFlyweightLayout() {
        check(QuoteFlyweight.TYPE == 1, "type id");
        check(QuoteFlyweight.BYTE_SIZE == 48, "quote size is 48, got " + QuoteFlyweight.BYTE_SIZE);
        check(QuoteFlyweight.OFF_SEQUENCE == 0, "sequence offset");
        check(QuoteFlyweight.OFF_SENT_NANOS == 8, "sent offset");
        check(QuoteFlyweight.OFF_BID == 32, "bid offset");
        check(QuoteFlyweight.LAYOUT.byteSize() == QuoteFlyweight.BYTE_SIZE, "layout size");
        check(NamedQuoteFlyweight.BYTE_SIZE == 80,
                "named quote size is 80, got " + NamedQuoteFlyweight.BYTE_SIZE);
        check(NamedQuoteFlyweight.OFF_SYMBOL == 8, "symbol offset");
        check(NamedQuoteFlyweight.OFF_PAYLOAD == 40, "payload offset");
        pass("layout");
    }

    private static void testRoundTrip(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 1 << 20, 512,
                QuoteFlyweight.SCHEMA_HASH, false);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            QuoteFlyweight write = new QuoteFlyweight();
            QuoteFlyweight read = new QuoteFlyweight();

            int n = 10_000;
            for (int i = 0; i < n; i++) {
                long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                check(payload >= 0, "claim failed at " + i);
                write.wrap(producer.segment(), payload);
                write.setSequence(i);
                write.setSentNanos(i * 1000L);
                write.setSymbolId(i & 15);
                write.setBid(100.0 + i);
                write.setAsk(101.0 + i);
                write.setBidSize(10);
                write.setAskSize(20);
                producer.commit();
            }
            producer.done();

            int seen = 0;
            while (consumer.next()) {
                read.wrap(consumer.segment(), consumer.payloadOffset());
                check(read.sequence() == seen, "sequence at " + seen);
                check(read.sentNanos() == seen * 1000L, "sent at " + seen);
                check(read.symbolId() == (seen & 15), "symbol at " + seen);
                check(read.bid() == 100.0 + seen, "bid at " + seen);
                check(read.ask() == 101.0 + seen, "ask at " + seen);
                check(consumer.type() == QuoteFlyweight.TYPE, "type");
                seen++;
            }
            check(seen == n, "consumed " + seen + " of " + n);
            check(consumer.sequenceGaps() == 0, "no gaps");
            check(consumer.producerDone(), "producer done");
            check(producer.fullCount() == 0, "no backpressure");
            pass("roundtrip");
        }
    }

    private static void testWrapAround(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 4096, 512,
                QuoteFlyweight.SCHEMA_HASH, false);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            QuoteFlyweight write = new QuoteFlyweight();
            QuoteFlyweight read = new QuoteFlyweight();
            long seq = 0;
            long consumed = 0;
            long full = 0;

            for (int round = 0; round < 400; round++) {
                for (int i = 0; i < 50; i++) {
                    long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                    if (payload < 0) {
                        full++;
                        break;
                    }
                    write.wrap(producer.segment(), payload);
                    write.setSequence(seq++);
                    write.setSentNanos(seq);
                    producer.commit();
                }
                while (consumer.next()) {
                    read.wrap(consumer.segment(), consumer.payloadOffset());
                    check(read.sequence() == consumed, "wrap sequence " + consumed);
                    consumed++;
                }
            }
            producer.done();
            while (consumer.next()) {
                read.wrap(consumer.segment(), consumer.payloadOffset());
                check(read.sequence() == consumed, "drain sequence " + consumed);
                consumed++;
            }
            check(consumed == seq, "consumed " + consumed + " of " + seq);
            check(full == 0, "ring should never fill in this test: " + full);
            check(consumer.sequenceGaps() == 0, "no gaps across wrap");
            pass("wrap/padding");
        }
    }

    private static void testBackpressure(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 4096, 512,
                QuoteFlyweight.SCHEMA_HASH, false);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            // This test checks the claim/commit protocol directly, so publish
            // progress on every next() rather than in the default batches.
            consumer.setPublishEveryBytes(0);
            QuoteFlyweight write = new QuoteFlyweight();
            QuoteFlyweight read = new QuoteFlyweight();
            int filled = 0;
            while (true) {
                long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                if (payload < 0) {
                    break;
                }
                write.wrap(producer.segment(), payload);
                write.setSequence(filled);
                producer.commit();
                filled++;
            }
            check(filled > 0 && filled < 4096, "filled " + filled + " records");
            check(producer.fullCount() > 0, "full counter");
            check(consumer.next(), "first record after full");
            read.wrap(consumer.segment(), consumer.payloadOffset());
            check(read.sequence() == 0, "first record value");
            // The view of record 0 is still valid until the next() call publishes
            // past it; advance once more before expecting the producer to reclaim.
            check(consumer.next(), "second record after full");
            long reclaimed = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
            check(reclaimed >= 0, "space reclaimed after consume");
            producer.abort();
            int drained = 2;
            while (consumer.next()) {
                drained++;
            }
            check(drained == filled, "drained " + drained + " of " + filled);
            producer.done();
            pass("backpressure");
        }
    }

    private static void testSequenceRollover(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 1 << 20, 512,
                QuoteFlyweight.SCHEMA_HASH, false);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            producer.setNextSequenceForTest(0xFFFF_FFFF);
            consumer.setExpectedSequenceForTest(0xFFFF_FFFF);
            QuoteFlyweight write = new QuoteFlyweight();
            for (int i = 0; i < 4; i++) {
                long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                check(payload >= 0, "rollover claim " + i);
                write.wrap(producer.segment(), payload);
                write.setSequence(i);
                producer.commit();
            }
            long[] expected = {0xFFFF_FFFFL, 1L, 2L, 3L};
            for (long value : expected) {
                check(consumer.next(), "rollover record missing");
                check(consumer.sequence() == value,
                        "rollover sequence " + consumer.sequence() + " != " + value);
            }
            producer.done();
            pass("sequence rollover");
        }
    }

    private static void testConsumerReattach(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 1 << 20, 512,
                QuoteFlyweight.SCHEMA_HASH, false)) {
            RingProducer producer = producerRing.producer();
            QuoteFlyweight write = new QuoteFlyweight();
            try (IpcRing first = IpcRing.open(path, IpcRing.Role.CONSUMER,
                    QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.PARK)) {
                long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                write.wrap(producer.segment(), payload);
                write.setSequence(0);
                producer.commit();
                check(first.consumer().awaitNext(1_000_000_000L), "first consumer record");
            }
            try (IpcRing second = IpcRing.open(path, IpcRing.Role.CONSUMER,
                    QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.PARK)) {
                long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                write.wrap(producer.segment(), payload);
                write.setSequence(1);
                producer.commit();
                check(second.consumer().awaitNext(1_000_000_000L),
                        "reattached PARK consumer did not wake");
                check(second.consumer().sequence() == 2,
                        "reattached sequence " + second.consumer().sequence());
            }
            producer.done();
            pass("consumer reattach");
        }
    }

    private static void testParker(Path path) throws Exception {
        check(Futex.isSupported(), "futex should be supported on this Linux/JDK");
        try (IpcRing producerRing = IpcRing.create(path, 1 << 16, 512,
                QuoteFlyweight.SCHEMA_HASH, false);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.PARK)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            QuoteFlyweight write = new QuoteFlyweight();
            QuoteFlyweight read = new QuoteFlyweight();
            long parkedAt = System.nanoTime();
            Thread writer = new Thread(() -> {
                try {
                    Thread.sleep(200);
                    long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                    write.wrap(producer.segment(), payload);
                    write.setSequence(42);
                    write.setSentNanos(System.nanoTime());
                    producer.commit();
                    producer.done();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "self-test-writer");
            writer.start();
            check(consumer.awaitNext(2_000_000_000L), "parked consumer woke");
            long elapsed = System.nanoTime() - parkedAt;
            check(elapsed >= 150_000_000L, "consumer actually parked: " + elapsed);
            read.wrap(consumer.segment(), consumer.payloadOffset());
            check(read.sequence() == 42, "parked record value");
            writer.join();
            check(Futex.isSupported(), "futex FFM path");
            check(consumer.parks() > 0, "futex wait count");
            check(consumer.futexWakeups() > 0, "futex wake count");
            // The pre-fix code compared errno EAGAIN (11) with the internal
            // status EAGAIN (1), turning every benign race into an error.
            check(consumer.futexErrors() == 0, "futex errors zero");
            pass("futex park");
        }
    }

    private static void testSpinOnly(Path path, Path parkPath) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 1 << 16, 512,
                QuoteFlyweight.SCHEMA_HASH, 8, false, true);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            QuoteFlyweight write = new QuoteFlyweight();
            QuoteFlyweight read = new QuoteFlyweight();
            for (int i = 0; i < 100; i++) {
                long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                write.wrap(producer.segment(), payload);
                write.setSequence(i);
                producer.commit();
            }
            int seen = 0;
            while (consumer.next()) {
                read.wrap(consumer.segment(), consumer.payloadOffset());
                check(read.sequence() == seen, "spin-only sequence " + seen);
                seen++;
            }
            check(seen == 100, "spin-only delivered all records, got " + seen);
            check(consumer.parks() == 0, "spin-only consumer never parks");
            check(producer.notifyModeFutex() == 0, "spin-only commit never enters futex path");
            pass("spin-only mode");
        }

        try (IpcRing producerRing = IpcRing.create(parkPath, 1 << 16, 512,
                QuoteFlyweight.SCHEMA_HASH, 8, false, true)) {
            boolean rejected = false;
            try {
                IpcRing.open(parkPath, IpcRing.Role.CONSUMER, QuoteFlyweight.SCHEMA_HASH,
                        Duration.ofSeconds(2), WaitMode.PARK).close();
            } catch (java.io.IOException expected) {
                rejected = expected.getMessage().contains("SPIN_ONLY");
            }
            check(rejected, "SPIN_ONLY ring rejects a PARK consumer");
            pass("spin-only park rejection");
        }
    }

    private static void testSchemaMismatch(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 1 << 16, 512,
                QuoteFlyweight.SCHEMA_HASH, false)) {
            try {
                IpcRing.open(path, IpcRing.Role.CONSUMER, QuoteFlyweight.SCHEMA_HASH ^ 1,
                        Duration.ofSeconds(1), WaitMode.SPIN);
                throw new AssertionError("schema mismatch was not detected");
            } catch (IpcRing.SchemaMismatchException expected) {
                checks++;
            }
            pass("schema mismatch");
        }
    }

    private static void testFixedStringAndBytes(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 1 << 16, 512,
                NamedQuoteFlyweight.SCHEMA_HASH, false);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     NamedQuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            NamedQuoteFlyweight write = new NamedQuoteFlyweight();
            long payload = producer.claim(NamedQuoteFlyweight.TYPE, NamedQuoteFlyweight.BYTE_SIZE);
            write.wrap(producer.segment(), payload);
            write.setSequence(7);
            write.setSymbol("AAPL");
            write.setPrice(123.45);
            write.setPayload(new byte[]{1, 2, 3, 4});
            producer.commit();
            producer.done();

            check(consumer.next(), "string record");
            NamedQuoteFlyweight read = NamedQuoteFlyweight.of(consumer.segment(),
                    consumer.payloadOffset());
            check(read.sequence() == 7, "string sequence");
            check(read.symbol().equals("AAPL"), "symbol text: " + read.symbol());
            check(read.symbolLength() == 4, "symbol length");
            check(read.symbolBytes().get(JAVA_BYTE, 0L) == 'A', "zero-copy symbol byte");
            check(read.price() == 123.45, "price");
            check(read.payloadLength() == 4, "payload length");
            check(read.payload().get(JAVA_BYTE, 3L) == 4, "payload byte");
            check(read.toString().contains("AAPL"), "toString");
            pass("fixed string/bytes");
        }
    }

    private static void testPrimitiveWidths(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 1 << 16, 512,
                PrimitivesFlyweight.SCHEMA_HASH, false);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     PrimitivesFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            PrimitivesFlyweight write = new PrimitivesFlyweight();
            check(PrimitivesFlyweight.BYTE_SIZE == 32,
                    "primitive size is 32, got " + PrimitivesFlyweight.BYTE_SIZE);
            long payload = producer.claim(PrimitivesFlyweight.TYPE, PrimitivesFlyweight.BYTE_SIZE);
            write.wrap(producer.segment(), payload);
            write.setFlag(true);
            write.setSmall((byte) -7);
            write.setMedium((short) 32000);
            write.setLetter('Z');
            write.setCount(123456789);
            write.setRatio(0.25f);
            write.setTotal(-9_000_000_000L);
            write.setPrice(3.5);
            producer.commit();
            producer.done();

            check(consumer.next(), "primitive record");
            PrimitivesFlyweight read = new PrimitivesFlyweight()
                    .wrap(consumer.segment(), consumer.payloadOffset());
            check(read.flag(), "boolean");
            check(read.small() == -7, "byte");
            check(read.medium() == 32000, "short");
            check(read.letter() == 'Z', "char");
            check(read.count() == 123456789, "int");
            check(read.ratio() == 0.25f, "float");
            check(read.total() == -9_000_000_000L, "long");
            check(read.price() == 3.5, "double");
            pass("primitive widths");
        }
    }

    private static void testSingleProducerLock(Path path) throws Exception {
        try (IpcRing producerRing = IpcRing.create(path, 1 << 16, 512,
                QuoteFlyweight.SCHEMA_HASH, false)) {
            try {
                IpcRing.open(path, IpcRing.Role.PRODUCER, QuoteFlyweight.SCHEMA_HASH,
                        Duration.ofSeconds(1), WaitMode.SPIN);
                throw new AssertionError("second producer lock was not rejected");
            } catch (java.io.IOException expected) {
                checks++;
            }
            pass("single producer lock");
        }
    }

    private static void testAllocationFreeRead(Path path) throws Exception {
        int n = 200_000;
        try (IpcRing producerRing = IpcRing.create(path, 16 << 20, 512,
                QuoteFlyweight.SCHEMA_HASH, false);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            QuoteFlyweight write = new QuoteFlyweight();
            for (int i = 0; i < n; i++) {
                long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                check(payload >= 0, "alloc claim " + i);
                write.wrap(producer.segment(), payload);
                write.setSequence(i);
                write.setBid(i);
                write.setAsk(i + 1.0);
                producer.commit();
            }
            producer.done();

            QuoteFlyweight read = new QuoteFlyweight();
            long sum = 0;
            long allocatedStart = 0;
            for (int i = 0; i < n; i++) {
                if (!consumer.next()) {
                    throw new AssertionError("SELFTEST FAIL: alloc read " + i);
                }
                read.wrap(consumer.segment(), consumer.payloadOffset());
                if (i == 10_000) {
                    allocatedStart = allocatedBytes();
                }
                sum += read.sequence();
            }
            long allocated = allocatedBytes() - allocatedStart;
            double perMessage = (double) allocated / (n - 10_000);
            check(sum == (long) n * (n - 1) / 2, "sum of sequences");
            check(perMessage < 1.0, "consumer read allocates " + perMessage + " B/msg");
            System.out.printf("  allocation-free read: %.4f B/msg over %d messages%n",
                    perMessage, n - 10_000);
            pass("allocation-free read");
        }
    }

    private static void testFixedStride(Path path) throws Exception {
        int stride = RingLayout.RECORD_HEADER + QuoteFlyweight.BYTE_SIZE;
        try (IpcRing producerRing = IpcRing.createFixed(path, 1 << 21, stride,
                QuoteFlyweight.SCHEMA_HASH, 8, false, true);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            QuoteFlyweight write = new QuoteFlyweight();
            int n = 20_000;
            for (int i = 0; i < n; i++) {
                long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                check(payload >= 0, "fixed claim " + i);
                check(payload - RingLayout.HEADER_BYTES
                                - (payload - RingLayout.HEADER_BYTES) / stride * stride
                        == RingLayout.RECORD_HEADER,
                        "fixed payload offset " + i);
                write.wrap(producer.segment(), payload);
                write.setSequence(i);
                producer.commit();
            }
            producer.flush();
            long[] seen = {0};
            int got;
            while ((got = consumer.read((c, off, type, sequence) -> {
                QuoteFlyweight read = new QuoteFlyweight();
                read.wrap(c.segment(), off);
                check(read.sequence() == seen[0], "fixed read sequence "
                        + read.sequence() + " != " + seen[0]);
                seen[0]++;
            }, 1024)) > 0) {
                // drain
            }
            check(seen[0] == n, "fixed consumed " + seen[0] + " of " + n);
            check(consumer.sequenceGaps() == 0, "fixed no gaps");
            pass("fixed stride");
        }
    }

    private static void testFixedStrideWrap(Path path) throws Exception {
        int stride = RingLayout.RECORD_HEADER + QuoteFlyweight.BYTE_SIZE;
        // 4096 / 56 = 73 records per lap, so 1000 records wrap many times.
        try (IpcRing producerRing = IpcRing.createFixed(path, 4096, stride,
                QuoteFlyweight.SCHEMA_HASH, 8, false, true);
             IpcRing consumerRing = IpcRing.open(path, IpcRing.Role.CONSUMER,
                     QuoteFlyweight.SCHEMA_HASH, Duration.ofSeconds(2), WaitMode.SPIN)) {
            RingProducer producer = producerRing.producer();
            RingConsumer consumer = consumerRing.consumer();
            QuoteFlyweight write = new QuoteFlyweight();
            long seq = 0;
            long consumed = 0;
            for (int round = 0; round < 20; round++) {
                for (int i = 0; i < 40; i++) {
                    long payload = producer.claim(QuoteFlyweight.TYPE, QuoteFlyweight.BYTE_SIZE);
                    check(payload >= 0, "wrap claim " + seq);
                    write.wrap(producer.segment(), payload);
                    write.setSequence(seq++);
                    producer.commit();
                }
                QuoteFlyweight read = new QuoteFlyweight();
                while (consumer.next()) {
                    read.wrap(consumer.segment(), consumer.payloadOffset());
                    check(read.sequence() == consumed,
                            "wrap sequence " + read.sequence() + " != " + consumed);
                    consumed++;
                }
            }
            check(consumed == seq, "wrap consumed " + consumed + " of " + seq);
            check(consumer.sequenceGaps() == 0, "wrap no gaps");
            pass("fixed stride wrap");
        }
    }

    private static long allocatedBytes() {
        java.lang.management.ThreadMXBean bean =
                java.lang.management.ManagementFactory.getThreadMXBean();
        if (bean instanceof com.sun.management.ThreadMXBean sun) {
            return sun.getCurrentThreadAllocatedBytes();
        }
        return 0;
    }

    private static void check(boolean condition, String message) {
        checks++;
        if (!condition) {
            throw new AssertionError("SELFTEST FAIL: " + message);
        }
    }

    private static void pass(String name) {
        System.out.println("  ok " + name);
    }
}
