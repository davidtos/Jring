package io.ipcring;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Byte offsets and VarHandles for the shared ring header.
 *
 * <p>The 512-byte header deliberately isolates mutable ownership on 64-byte
 * lines: consumer position/sequence, notify mode, producer/control metadata and
 * the futex words do not share a line.  The data area starts at
 * {@link #HEADER_BYTES}.
 *
 * <pre>
 *   0    magic / version / geometry / schema hash
 *   32   state / producer pid / consumer pid / created millis / alignment / flags
 *   128  consumerIndex (long) + consumerSeq (int)  consumer-owned
 *   192  notifyMode (int)                          consumer writes, producer reads
 *   256  legacy producerIndex (diagnostic only)    not read by the consumer hot path
 *   320  futex sequence / waiter count
 *   512  data records
 * </pre>
 */
final class RingLayout {
    private RingLayout() {
    }

    static final long MAGIC = 0x49504352494E4732L; // "IPCRING2"
    static final int VERSION = 3;
    static final int CACHE_LINE = 64;
    static final int HEADER_BYTES = 512;

    static final int OFF_MAGIC = 0;
    static final int OFF_VERSION = 8;
    static final int OFF_HEADER_BYTES = 12;
    static final int OFF_CAPACITY = 16;
    static final int OFF_MAX_RECORD = 20;
    static final int OFF_SCHEMA_HASH = 24;
    static final int OFF_STATE = 32;
    static final int OFF_PRODUCER_PID = 40;
    static final int OFF_CONSUMER_PID = 48;
    static final int OFF_CREATED_MILLIS = 56;
    static final int OFF_RECORD_ALIGNMENT = 64;
    /** Immutable ring mode flags; set once by the producer at creation. */
    static final int OFF_RING_FLAGS = 68;
    /** Fixed slot stride in bytes; only meaningful when FLAG_FIXED_STRIDE is set. */
    static final int OFF_RECORD_STRIDE = 72;

    static final int OFF_CONSUMER_INDEX = 128;
    static final int OFF_CONSUMER_SEQ = 136;
    static final int OFF_NOTIFY_MODE = 192;
    /** Kept for diagnostics and old tooling; not on the consumer hot path. */
    static final int OFF_PRODUCER_INDEX = 256;
    static final int OFF_FUTEX_SEQ = 320;
    static final int OFF_WAITERS = 324;

    static final int STATE_INIT = 0;
    static final int STATE_READY = 1;
    static final int STATE_PRODUCER_DONE = 2;
    static final int STATE_CONSUMER_DONE = 3;
    static final int STATE_FAILED = 4;

    static final int NOTIFY_NONE = 0;
    static final int NOTIFY_FUTEX = 1;

    /** No consumer can park, so commits skip the notify-mode load and futex path. */
    static final int FLAG_SPIN_ONLY = 1;
    /**
     * Every record occupies the same {@link #OFF_RECORD_STRIDE}-byte slot.  The
     * consumer can then advance by a constant instead of chasing the payload
     * length stored in each header, which removes the per-record
     * header-load -&gt; length -&gt; next-offset dependency chain.
     */
    static final int FLAG_FIXED_STRIDE = 2;
    static final int ALL_FLAGS = FLAG_SPIN_ONLY | FLAG_FIXED_STRIDE;

    /** 8-byte packed header: seq (32) | payload length (16) | type (16). */
    static final int RECORD_HEADER = 8;
    static final int MAX_PAYLOAD = 0xffff;
    static final int MAX_TYPE = 0xffff;

    /** Type 0 is reserved for wrap-around padding and is never delivered. */
    static final int TYPE_PADDING = 0;

    static final VarHandle VH_LONG = JAVA_LONG.varHandle();
    static final VarHandle VH_INT = JAVA_INT.varHandle();
    static final VarHandle VH_MAGIC = JAVA_LONG.varHandle();
    static final VarHandle VH_VERSION = JAVA_INT.varHandle();
    static final VarHandle VH_HEADER_BYTES = JAVA_INT.varHandle();
    static final VarHandle VH_CAPACITY = JAVA_INT.varHandle();
    static final VarHandle VH_MAX_RECORD = JAVA_INT.varHandle();
    static final VarHandle VH_SCHEMA_HASH = JAVA_LONG.varHandle();
    static final VarHandle VH_STATE = JAVA_INT.varHandle();
    static final VarHandle VH_PRODUCER_PID = JAVA_LONG.varHandle();
    static final VarHandle VH_CONSUMER_PID = JAVA_LONG.varHandle();
    static final VarHandle VH_CREATED_MILLIS = JAVA_LONG.varHandle();
    static final VarHandle VH_RECORD_ALIGNMENT = JAVA_INT.varHandle();
    static final VarHandle VH_RECORD_STRIDE = JAVA_INT.varHandle();
    static final VarHandle VH_RING_FLAGS = JAVA_INT.varHandle();
    static final VarHandle VH_CONSUMER_INDEX = JAVA_LONG.varHandle();
    static final VarHandle VH_CONSUMER_SEQ = JAVA_INT.varHandle();
    static final VarHandle VH_PRODUCER_INDEX = JAVA_LONG.varHandle();
    static final VarHandle VH_FUTEX_SEQ = JAVA_INT.varHandle();
    static final VarHandle VH_WAITERS = JAVA_INT.varHandle();

    static final VarHandle VH_BB_LONG = MethodHandles.byteBufferViewVarHandle(
            long[].class, ByteOrder.nativeOrder());
    static final VarHandle VH_BB_INT = MethodHandles.byteBufferViewVarHandle(
            int[].class, ByteOrder.nativeOrder());

    static final VarHandle VH_BB_NOTIFY = VH_BB_INT;
    static final VarHandle VH_BB_CONSUMER_SEQ = VH_BB_INT;

    /** seq (32) | payloadLen (16) | type (16). */
    static long recordHeader(int seq, int payloadLen, int type) {
        return (seq & 0xffff_ffffL)
                | ((long) (payloadLen & 0xffff) << 32)
                | ((long) (type & 0xffff) << 48);
    }

    static int headerSeq(long header) {
        return (int) header;
    }

    static int headerPayloadLength(long header) {
        return (int) ((header >>> 32) & 0xffff);
    }

    static int headerType(long header) {
        return (int) ((header >>> 48) & 0xffff);
    }

    static int nextSequence(int seq) {
        int next = seq + 1;
        return next == 0 ? 1 : next;
    }

    static int align(int value, int alignment) {
        return (value + alignment - 1) & -alignment;
    }

    static boolean isPowerOfTwo(int value) {
        return value > 0 && (value & (value - 1)) == 0;
    }
}
