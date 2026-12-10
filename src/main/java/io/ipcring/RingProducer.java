package io.ipcring;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import static io.ipcring.RingLayout.*;

/**
 * Producer end of an {@link IpcRing}.  Single-threaded and single-producer by
 * contract.  The commit marker is the record's own 8-byte sequence header, so
 * the consumer never polls a separate producer index in the hot path.
 */
public final class RingProducer {
    private final MemorySegment segment;
    private final ByteBuffer buffer;
    private final int capacity;
    private final long mask;
    private final int maxRecord;
    private final int alignment;
    private final MemorySegment futexWord;
    private final Futex.Context futexContext;
    private final boolean spinOnly;
    private final boolean fixedStride;
    private final int stride;
    private final long segmentAddress;

    private long writePos;
    private long cachedRead;
    private int nextSeq = 1;
    private long sequenceCount;
    private long produced;
    private long fullCount;
    private int fullStreak;
    private long notifyModeFutex;
    private long notifyWakes;
    private boolean pending;
    private long claimStart;
    private int claimTotal;
    private int claimPayload;
    private int claimType;
    private int claimSeq;

    RingProducer(MemorySegment segment, int capacity, int maxRecord, long schemaHash) {
        this.segment = segment;
        this.buffer = segment.asByteBuffer().order(ByteOrder.nativeOrder());
        this.capacity = capacity;
        this.mask = capacity - 1L;
        this.maxRecord = maxRecord;
        this.alignment = (int) VH_RECORD_ALIGNMENT.get(segment, OFF_RECORD_ALIGNMENT);
        this.cachedRead = (long) VH_BB_LONG.getAcquire(buffer, OFF_CONSUMER_INDEX);
        this.futexWord = Futex.word(segment, OFF_FUTEX_SEQ);
        this.futexContext = Futex.context();
        int flags = (int) VH_RING_FLAGS.getAcquire(segment, OFF_RING_FLAGS);
        this.spinOnly = (flags & FLAG_SPIN_ONLY) != 0;
        this.fixedStride = (flags & FLAG_FIXED_STRIDE) != 0;
        this.stride = (int) VH_RECORD_STRIDE.getAcquire(segment, OFF_RECORD_STRIDE);
        this.segmentAddress = RawMemory.ENABLED ? segment.address() : 0L;
    }

    /**
     * Claims a slot for a record of {@code payloadBytes}.
     *
     * @return the absolute payload offset to hand to a flyweight's
     *         {@code wrap(segment, base)}, or {@code -1} when the ring is full
     */
    public long claim(int type, int payloadBytes) {
        if (pending) {
            throw new IllegalStateException("previous claim was not committed or aborted");
        }
        if (type <= TYPE_PADDING || type > MAX_TYPE) {
            throw new IllegalArgumentException("record type must be in [1, 65535]: " + type);
        }
        if (payloadBytes < 0 || payloadBytes > MAX_PAYLOAD) {
            throw new IllegalArgumentException("payload must be in [0, 65535]: " + payloadBytes);
        }
        int total;
        if (fixedStride) {
            if ((long) RECORD_HEADER + payloadBytes > stride) {
                throw new IllegalArgumentException("payload " + payloadBytes
                        + " does not fit fixed slot " + stride);
            }
            total = stride;
        } else {
            total = align(RECORD_HEADER + payloadBytes, alignment);
            if (total > maxRecord || total < RECORD_HEADER + payloadBytes) {
                throw new IllegalArgumentException("record of " + payloadBytes + " payload bytes ("
                        + total + " with header) exceeds maxRecord " + maxRecord);
            }
        }

        long write = writePos;
        int slot = (int) (write & mask);
        int pad = 0;
        if ((long) slot + total > capacity) {
            pad = capacity - slot;
        }
        int needed = pad + total;

        long read = cachedRead;
        if ((long) capacity - (write - read) < needed) {
            // Refresh on the first few failures (the cached value can be
            // stale after a wrap), then only every 64th: hammering the
            // consumer-owned line on every spin pulls a line the consumer is
            // about to write again.
            if (fullStreak < 8 || (fullStreak & 63) == 0) {
                read = consumerIndexAcquire();
                cachedRead = read;
            }
            if ((long) capacity - (write - read) < needed) {
                fullStreak++;
                fullCount++;
                return -1;
            }
        }
        fullStreak = 0;
        if (read > write) {
            throw new RingCorruptionException("consumer index " + read
                    + " is ahead of producer position " + write);
        }

        if (pad > 0) {
            long padOffset = (long) DATA_OFFSET_ABSOLUTE + slot;
            setHeaderRelease(padOffset, recordHeader(nextSeq, 0, TYPE_PADDING));
            write += pad;
            nextSeq = nextSequence(nextSeq);
            slot = 0;
            this.writePos = write;
        }

        long recordStart = write;
        long recordOffset = (long) DATA_OFFSET_ABSOLUTE + slot;
        this.pending = true;
        this.claimStart = recordStart;
        this.claimTotal = total;
        this.claimPayload = payloadBytes;
        this.claimType = type;
        this.claimSeq = nextSeq;
        return recordOffset + RECORD_HEADER;
    }

    /** Publishes the claimed record with one release store on its header. */
    public void commit() {
        if (!pending) {
            throw new IllegalStateException("no pending claim");
        }
        long recordOffset = (long) DATA_OFFSET_ABSOLUTE + (claimStart & mask);
        setHeaderRelease(recordOffset, recordHeader(claimSeq, claimPayload, claimType));
        writePos = claimStart + claimTotal;
        nextSeq = nextSequence(nextSeq);
        pending = false;
        sequenceCount++;
        produced++;
        notifyConsumer();
    }

    private long consumerIndexAcquire() {
        if (RawMemory.ENABLED) {
            return RawMemory.getLongVolatile(segmentAddress + OFF_CONSUMER_INDEX);
        }
        return (long) VH_BB_LONG.getAcquire(buffer, OFF_CONSUMER_INDEX);
    }

    private void setHeaderRelease(long offset, long header) {
        if (RawMemory.ENABLED) {
            RawMemory.putLongRelease(segmentAddress + offset, header);
        } else {
            VH_BB_LONG.setRelease(buffer, (int) offset, header);
        }
    }

    /** Drops the claimed record and reuses its slot on the next claim. */
    public void abort() {
        if (pending) {
            pending = false;
        }
    }

    /** Claim + write + commit, aborting safely if the writer throws. */
    public boolean tryWrite(int type, int payloadBytes, PayloadWriter writer) {
        long payload = claim(type, payloadBytes);
        if (payload < 0) {
            return false;
        }
        try {
            writer.write(segment, payload);
            commit();
            return true;
        } catch (Throwable t) {
            abort();
            throw t;
        }
    }

    private void notifyConsumer() {
        // SPIN_ONLY is fixed at creation: no consumer can park, so the commit
        // path has no notify-mode load and no futex branch at all.
        if (spinOnly) {
            return;
        }
        // Dynamic rings must re-read the mode: a consumer can close and a new
        // consumer can attach in PARK mode.  Caching SPIN would miss that wake-up.
        if ((int) VH_BB_INT.getAcquire(buffer, OFF_NOTIFY_MODE) != NOTIFY_FUTEX) {
            return;
        }
        notifyModeFutex++;
        VH_BB_INT.getAndAdd(buffer, OFF_FUTEX_SEQ, 1);
        if ((int) VH_BB_INT.getAcquire(buffer, OFF_WAITERS) > 0) {
            Futex.wake(futexContext, futexWord, 1);
            notifyWakes++;
        }
    }

    /**
     * Compatibility flush.  In the in-band-header design every commit is
     * already visible when its record header is released; the legacy producer
     * index is only diagnostic.  This method remains for existing callers.
     */
    public void flush() {
        VH_BB_LONG.setRelease(buffer, OFF_PRODUCER_INDEX, writePos);
    }

    /** Marks the stream complete and wakes a parked consumer. */
    public void done() {
        if (pending) {
            abort();
        }
        VH_BB_LONG.setRelease(buffer, OFF_PRODUCER_INDEX, writePos);
        VH_BB_INT.setRelease(buffer, OFF_STATE, STATE_PRODUCER_DONE);
        if (!spinOnly
                && (int) VH_BB_INT.getAcquire(buffer, OFF_NOTIFY_MODE) == NOTIFY_FUTEX) {
            VH_BB_INT.getAndAdd(buffer, OFF_FUTEX_SEQ, 1);
            Futex.wake(futexContext, futexWord, Integer.MAX_VALUE);
        }
    }

    void close() {
        done();
    }

    /**
     * Waits until a consumer has opened the other end (or the timeout expires).
     */
    public boolean awaitConsumer(long timeoutNanos) {
        long deadline = System.nanoTime() + Math.max(0, timeoutNanos);
        while (true) {
            if ((long) VH_BB_LONG.getAcquire(buffer, OFF_CONSUMER_PID) != 0) {
                return true;
            }
            if (System.nanoTime() >= deadline) {
                return false;
            }
            Thread.onSpinWait();
        }
    }

    /** Test hook for the 32-bit sequence rollover. */
    void setNextSequenceForTest(int seq) {
        if (seq == 0) {
            throw new IllegalArgumentException("sequence must be non-zero");
        }
        this.nextSeq = seq;
    }

    public long produced() {
        return produced;
    }

    /** Number of committed records, not the 32-bit wire sequence. */
    public long sequence() {
        return sequenceCount;
    }

    public long fullCount() {
        return fullCount;
    }

    public long notifyModeFutex() {
        return notifyModeFutex;
    }

    public long notifyWakes() {
        return notifyWakes;
    }

    public long writePosition() {
        return writePos;
    }

    public long backlogBytes() {
        long consumed = (long) VH_BB_LONG.getAcquire(buffer, OFF_CONSUMER_INDEX);
        long backlog = writePos - consumed;
        return backlog < 0 ? 0 : backlog;
    }

    public long readPositionCached() {
        return cachedRead;
    }

    public MemorySegment segment() {
        return segment;
    }

    static final int DATA_OFFSET_ABSOLUTE = HEADER_BYTES;
}
