package io.ipcring;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.locks.LockSupport;

import static io.ipcring.RingLayout.*;

/**
 * Consumer end of an {@link IpcRing}.  Single-threaded and single-consumer by
 * contract.
 *
 * <p>The consumer polls the next slot's 8-byte sequence header directly.  A
 * record is visible when the header's 32-bit sequence equals the expected
 * sequence; no separate producer index is read in the hot path.  Records are
 * never zeroed: a stale header from an earlier lap has a different sequence and
 * is treated as empty.
 */
public final class RingConsumer {
    private final MemorySegment segment;
    private final ByteBuffer buffer;
    private final int capacity;
    private final long mask;
    private final int maxRecord;
    private final int alignment;
    private final WaitMode waitMode;
    private final boolean spinOnly;
    private final boolean fixedStride;
    private final int stride;
    private final long segmentAddress;
    private final MemorySegment futexWord;
    private final MemorySegment timespec;
    private final Futex.Context futexContext;

    private long readPos;
    private long publishedPos;
    private int expectedSeq = 1;
    private long currentStart;
    private long currentPayload;
    private int currentType;
    private int currentSize;
    private long currentSequence;
    private long sequenceGaps;
    private long publishEveryBytes;
    private long consumed;
    private long parks;
    private long futexWakeups;
    private long futexEagain;
    private long futexInterrupts;
    private long futexTimeouts;
    private long futexErrors;
    private boolean closed;

    RingConsumer(MemorySegment segment, int capacity, int maxRecord, long schemaHash,
                 WaitMode waitMode) {
        this.segment = segment;
        this.buffer = segment.asByteBuffer().order(ByteOrder.nativeOrder());
        this.capacity = capacity;
        this.mask = capacity - 1L;
        this.maxRecord = maxRecord;
        this.alignment = (int) VH_RECORD_ALIGNMENT.get(segment, OFF_RECORD_ALIGNMENT);
        this.waitMode = waitMode;
        int flags = (int) VH_RING_FLAGS.getAcquire(segment, OFF_RING_FLAGS);
        this.spinOnly = (flags & FLAG_SPIN_ONLY) != 0;
        this.fixedStride = (flags & FLAG_FIXED_STRIDE) != 0;
        this.stride = (int) VH_RECORD_STRIDE.getAcquire(segment, OFF_RECORD_STRIDE);
        if (fixedStride && (stride <= RECORD_HEADER || stride > maxRecord)) {
            throw new IllegalArgumentException("bad fixed stride " + stride);
        }
        this.segmentAddress = RawMemory.ENABLED ? segment.address() : 0L;
        if (spinOnly && waitMode == WaitMode.PARK) {
            throw new IllegalArgumentException("ring is SPIN_ONLY; PARK consumers are not supported");
        }
        this.readPos = (long) VH_BB_LONG.getAcquire(buffer, OFF_CONSUMER_INDEX);
        int seq = (int) VH_BB_INT.getAcquire(buffer, OFF_CONSUMER_SEQ);
        this.expectedSeq = seq == 0 ? 1 : seq;
        this.publishedPos = readPos;
        this.publishEveryBytes = Math.min(4096L, Math.max(64L, capacity / 16L));
        this.futexWord = Futex.word(segment, OFF_FUTEX_SEQ);
        this.timespec = Futex.timespec();
        this.futexContext = Futex.context();
        if (!spinOnly) {
            VH_BB_INT.setRelease(buffer, OFF_NOTIFY_MODE,
                    waitMode == WaitMode.PARK ? NOTIFY_FUTEX : NOTIFY_NONE);
        }
    }

    /**
     * Receives records from {@link #read(RecordHandler, int)}.  The callback
     * receives the payload offset, type and 32-bit wire sequence.
     */
    @FunctionalInterface
    public interface RecordHandler {
        void onRecord(RingConsumer consumer, long payloadOffset, int type, long sequence);
    }

    /**
     * Drains up to {@code maxRecords} records, keeping the read position and
     * expected sequence in locals and publishing the consumed position once per
     * batch.
     *
     * @return the number of records delivered; zero means the next sequence was
     *         not yet visible
     */
    public int read(RecordHandler handler, int maxRecords) {
        if (maxRecords <= 0) {
            return 0;
        }
        return readInBand(handler, maxRecords);
    }

    /**
     * Baseline path: availability comes from polling each record's own commit
     * header.  Every record therefore costs a dependent load -&gt; compare
     * before the next offset is known (or, with a fixed stride, before the next
     * header load can be issued).
     */
    private int readInBand(RecordHandler handler, int maxRecords) {
        int count = 0;
        long read = readPos;
        int expect = expectedSeq;
        int slot = (int) (read & mask);
        try {
            while (count < maxRecords) {
                long offset = (long) HEADER_BYTES + slot;
                if (fixedStride && (long) slot + stride > capacity) {
                    // Geometry, not the header, says this is a wrap pad.  Still
                    // verify the pad was committed so we never skip a record.
                    long header = headerAcquire((int) offset);
                    if (headerSeq(header) != expect || headerType(header) != TYPE_PADDING) {
                        break;
                    }
                    read += capacity - slot;
                    expect = nextSequence(expect);
                    slot = 0;
                    continue;
                }
                long header = headerAcquire((int) offset);
                if (headerSeq(header) != expect) {
                    break;
                }
                int type = headerType(header);
                int payloadLen = headerPayloadLength(header);
                if (type == TYPE_PADDING) {
                    int pad = capacity - slot;
                    if (pad <= 0 || payloadLen != 0) {
                        throw new RingCorruptionException("invalid padding at " + read);
                    }
                    read += pad;
                    expect = nextSequence(expect);
                    slot = 0;
                    continue;
                }
                int total = fixedStride ? stride : align(RECORD_HEADER + payloadLen, alignment);
                if (payloadLen > MAX_PAYLOAD || total < RECORD_HEADER || total > maxRecord
                        || total > capacity) {
                    throw new RingCorruptionException("invalid record length " + payloadLen
                            + " (total " + total + ") at " + read);
                }
                long sequence = headerSeq(header) & 0xffff_ffffL;
                long payloadOffset = offset + RECORD_HEADER;
                read += total;
                expect = nextSequence(expect);
                slot = (int) (read & mask);
                consumed++;
                count++;
                handler.onRecord(this, payloadOffset, type, sequence);
            }
        } finally {
            readPos = read;
            expectedSeq = expect;
            publishProgress(read, expect);
        }
        return count;
    }

    /** Advances to the next record. Returns false when the next sequence is absent. */
    public boolean next() {
        long read = readPos;
        int expect = expectedSeq;
        while (true) {
            long offset = (long) HEADER_BYTES + (read & mask);
            long header = headerAcquire((int) offset);
            if (headerSeq(header) != expect) {
                publishProgress(read, expect);
                return false;
            }
            int type = headerType(header);
            int payloadLen = headerPayloadLength(header);
            if (type == TYPE_PADDING) {
                int pad = capacity - (int) (read & mask);
                if (pad <= 0 || payloadLen != 0) {
                    throw new RingCorruptionException("invalid padding at " + read);
                }
                read += pad;
                expect = nextSequence(expect);
                continue;
            }
            int total = fixedStride ? stride : align(RECORD_HEADER + payloadLen, alignment);
            if (payloadLen > MAX_PAYLOAD || total < RECORD_HEADER || total > maxRecord
                    || total > capacity) {
                throw new RingCorruptionException("invalid record length " + payloadLen
                        + " (total " + total + ") at " + read);
            }
            currentStart = read;
            currentPayload = offset + RECORD_HEADER;
            currentType = type;
            currentSize = total;
            currentSequence = headerSeq(header) & 0xffff_ffffL;
            readPos = read + total;
            expectedSeq = nextSequence(expect);
            consumed++;
            publishProgress(readPos, expectedSeq);
            return true;
        }
    }

    /**
     * Blocks/spins until a record is available or the timeout expires.
     */
    public boolean awaitNext(long timeoutNanos) {
        if (next()) {
            return true;
        }
        if (producerDone()) {
            return false;
        }
        long deadline = timeoutNanos > 0 ? System.nanoTime() + timeoutNanos : 0;
        while (true) {
            long remaining;
            if (timeoutNanos > 0) {
                remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return false;
                }
            } else {
                remaining = 0;
            }
            switch (waitMode) {
                case SPIN -> Thread.onSpinWait();
                case YIELD -> Thread.yield();
                case PARK -> park(remaining);
            }
            if (next()) {
                return true;
            }
            if (producerDone()) {
                return false;
            }
        }
    }

    private void park(long remainingNanos) {
        int sequence = (int) VH_BB_INT.getVolatile(buffer, OFF_FUTEX_SEQ);
        VH_BB_INT.getAndAdd(buffer, OFF_WAITERS, 1);
        try {
            long offset = (long) HEADER_BYTES + (readPos & mask);
            if (headerSeq(headerAcquire((int) offset)) == expectedSeq) {
                return;
            }
            if (Futex.isSupported()) {
                long waitNanos = remainingNanos <= 0
                        ? 1_000_000_000L
                        : Math.min(remainingNanos, 1_000_000_000L);
                parks++;
                int status = Futex.wait(futexContext, futexWord, sequence, waitNanos, timespec);
                switch (status) {
                    case Futex.WOKEN -> futexWakeups++;
                    case Futex.EAGAIN -> futexEagain++;
                    case Futex.INTERRUPTED -> futexInterrupts++;
                    case Futex.TIMED_OUT -> futexTimeouts++;
                    case Futex.UNSUPPORTED -> futexErrors++;
                    default -> futexErrors++;
                }
            } else {
                long waitNanos = remainingNanos <= 0
                        ? 1_000_000L
                        : Math.min(remainingNanos, 1_000_000L);
                LockSupport.parkNanos(waitNanos);
            }
        } finally {
            VH_BB_INT.getAndAdd(buffer, OFF_WAITERS, -1);
        }
    }

    private long headerAcquire(int offset) {
        if (RawMemory.ENABLED) {
            return RawMemory.getLongVolatile(segmentAddress + offset);
        }
        return (long) VH_BB_LONG.getAcquire(buffer, offset);
    }

    private void publishProgress(long position, int expectedSequence) {
        if (position > publishedPos && (publishEveryBytes == 0
                || position - publishedPos >= publishEveryBytes)) {
            if (RawMemory.ENABLED) {
                RawMemory.putLongVolatile(segmentAddress + OFF_CONSUMER_INDEX, position);
                RawMemory.putIntVolatile(segmentAddress + OFF_CONSUMER_SEQ, expectedSequence);
            } else {
                VH_BB_LONG.setRelease(buffer, OFF_CONSUMER_INDEX, position);
                VH_BB_INT.setRelease(buffer, OFF_CONSUMER_SEQ, expectedSequence);
            }
            publishedPos = position;
        }
    }

    public boolean producerDone() {
        int state = (int) VH_BB_INT.getAcquire(buffer, OFF_STATE);
        return state == STATE_PRODUCER_DONE || state == STATE_FAILED;
    }

    void close() {
        if (closed) {
            return;
        }
        closed = true;
        VH_BB_LONG.setRelease(buffer, OFF_CONSUMER_INDEX, readPos);
        VH_BB_INT.setRelease(buffer, OFF_CONSUMER_SEQ, expectedSeq);
        VH_BB_INT.setRelease(buffer, OFF_STATE, STATE_CONSUMER_DONE);
    }

    public int type() {
        return currentType;
    }

    public int payloadSize() {
        return currentSize - RECORD_HEADER;
    }

    public long payloadOffset() {
        return currentPayload;
    }

    public long payloadBase() {
        return payloadOffset();
    }

    public long sequence() {
        return currentSequence;
    }

    public long recordStart() {
        return currentStart;
    }

    public long consumed() {
        return consumed;
    }

    public long sequenceGaps() {
        return sequenceGaps;
    }

    public long readPosition() {
        return readPos;
    }

    public long publishedPosition() {
        return publishedPos;
    }

    /**
     * The in-band design has no producer position available to the consumer;
     * this returns zero for compatibility.  Producer-side
     * {@link RingProducer#backlogBytes()} remains meaningful.
     */
    public long backlogBytes() {
        return 0;
    }

    public MemorySegment segment() {
        return segment;
    }

    public WaitMode waitMode() {
        return waitMode;
    }

    public long parks() {
        return parks;
    }

    public long futexWakeups() {
        return futexWakeups;
    }

    public long futexEagain() {
        return futexEagain;
    }

    public long futexInterrupts() {
        return futexInterrupts;
    }

    public long futexTimeouts() {
        return futexTimeouts;
    }

    public long futexErrors() {
        return futexErrors;
    }

    public void setPublishEveryBytes(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("negative publish interval");
        }
        this.publishEveryBytes = bytes;
    }

    /** Test hook for the 32-bit sequence rollover. */
    void setExpectedSequenceForTest(int seq) {
        if (seq == 0) {
            throw new IllegalArgumentException("sequence must be non-zero");
        }
        this.expectedSeq = seq;
    }
}
