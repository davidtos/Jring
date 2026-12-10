package io.ipcring;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;

import static io.ipcring.RingLayout.*;

/**
 * A single-producer / single-consumer shared-memory ring.
 *
 * <p>The ring is a file (normally on tmpfs, e.g. {@code /dev/shm}) mapped
 * {@code MAP_SHARED} by every process with {@link FileChannel#map}.  Records are
 * framed by a 16-byte header ({@code int size, int type, long sequence});
 * payloads are written and read in place through generated flyweight views.
 * There is no serialization, no intermediate byte array and no per-message
 * allocation on the fast path.
 *
 * <p>One {@code IpcRing} instance is either the producer or the consumer; the
 * two ends are normally in different processes.  Both ends validate the schema
 * hash stored in the header before touching a record.
 */
public final class IpcRing implements AutoCloseable {
    public enum Role { PRODUCER, CONSUMER }

    private final Path path;
    private final Role role;
    private final FileChannel channel;
    private final Arena arena;
    private final MemorySegment segment;
    private final int capacity;
    private final int maxRecord;
    private final int recordAlignment;
    private final long schemaHash;
    private final FileChannel lockChannel;
    private final FileLock lock;
    private final RingProducer producer;
    private final RingConsumer consumer;
    private boolean closed;

    private IpcRing(Path path, Role role, FileChannel channel, Arena arena, MemorySegment segment,
                    int capacity, int maxRecord, int recordAlignment, long schemaHash,
                    FileChannel lockChannel, FileLock lock,
                    RingProducer producer, RingConsumer consumer) {
        this.path = path;
        this.role = role;
        this.channel = channel;
        this.arena = arena;
        this.segment = segment;
        this.capacity = capacity;
        this.maxRecord = maxRecord;
        this.recordAlignment = recordAlignment;
        this.schemaHash = schemaHash;
        this.lockChannel = lockChannel;
        this.lock = lock;
        this.producer = producer;
        this.consumer = consumer;
    }

    /**
     * Creates a new ring file and returns its producer end.  Fails if the file
     * already exists unless {@code replace} is true.
     */
    public static IpcRing create(Path path, int capacity, int maxRecord, long schemaHash,
                                 boolean replace) throws IOException {
        int alignment = Integer.getInteger("ipcring.recordAlignment", 8);
        return create(path, capacity, maxRecord, schemaHash, alignment, replace);
    }

    public static IpcRing create(Path path, int capacity, int maxRecord, long schemaHash,
                                 int recordAlignment, boolean replace) throws IOException {
        return create(path, capacity, maxRecord, schemaHash, recordAlignment, replace, false);
    }

    /**
     * Creates a ring and fixes its mode at creation time.  A {@code spinOnly}
     * ring rejects a PARK consumer, which lets the producer commit without the
     * per-record notify-mode load and without any futex work.
     */
    public static IpcRing create(Path path, int capacity, int maxRecord, long schemaHash,
                                 int recordAlignment, boolean replace, boolean spinOnly)
            throws IOException {
        return create(path, capacity, maxRecord, schemaHash, recordAlignment, replace,
                spinOnly, false);
    }

    /**
     * Creates a fixed-stride ring: every record occupies
     * {@code align(maxRecord, recordAlignment)} bytes, so the consumer advances
     * by a constant instead of reading each record's length first.
     */
    public static IpcRing createFixed(Path path, int capacity, int maxRecord, long schemaHash,
                                      int recordAlignment, boolean replace, boolean spinOnly)
            throws IOException {
        return create(path, capacity, maxRecord, schemaHash, recordAlignment, replace,
                spinOnly, true);
    }

    private static IpcRing create(Path path, int capacity, int maxRecord, long schemaHash,
                                  int recordAlignment, boolean replace, boolean spinOnly,
                                  boolean fixedStride)
            throws IOException {
        validateGeometry(capacity, maxRecord, recordAlignment);
        Path absolute = path.toAbsolutePath();
        Path parent = absolute.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        long size = (long) HEADER_BYTES + capacity;
        FileChannel lockChannel = openLock(absolute, ".producer.lock");
        FileLock lock = acquire(lockChannel, absolute);
        FileChannel channel = null;
        Arena arena = null;
        try {
            Set<OpenOption> options = new HashSet<>();
            options.add(StandardOpenOption.READ);
            options.add(StandardOpenOption.WRITE);
            if (replace) {
                options.add(StandardOpenOption.CREATE);
                options.add(StandardOpenOption.TRUNCATE_EXISTING);
            } else {
                options.add(StandardOpenOption.CREATE_NEW);
            }
            channel = FileChannel.open(absolute, options);
            channel.truncate(size);
            arena = Arena.ofShared();
            MemorySegment segment = channel.map(FileChannel.MapMode.READ_WRITE, 0, size, arena);

            // Zero the header first: this also invalidates any stale magic.
            for (int offset = 0; offset < HEADER_BYTES; offset += 8) {
                VH_LONG.set(segment, offset, 0L);
            }
            VH_VERSION.set(segment, OFF_VERSION, VERSION);
            VH_HEADER_BYTES.set(segment, OFF_HEADER_BYTES, HEADER_BYTES);
            VH_CAPACITY.set(segment, OFF_CAPACITY, capacity);
            VH_MAX_RECORD.set(segment, OFF_MAX_RECORD, maxRecord);
            VH_SCHEMA_HASH.set(segment, OFF_SCHEMA_HASH, schemaHash);
            VH_RECORD_ALIGNMENT.set(segment, OFF_RECORD_ALIGNMENT, recordAlignment);
            VH_RING_FLAGS.set(segment, OFF_RING_FLAGS,
                    (spinOnly ? FLAG_SPIN_ONLY : 0)
                            | (fixedStride ? FLAG_FIXED_STRIDE : 0));
            VH_RECORD_STRIDE.set(segment, OFF_RECORD_STRIDE,
                    fixedStride ? align(maxRecord, recordAlignment) : 0);
            VH_PRODUCER_PID.setRelease(segment, OFF_PRODUCER_PID, ProcessHandle.current().pid());
            VH_CREATED_MILLIS.set(segment, OFF_CREATED_MILLIS, System.currentTimeMillis());
            VH_STATE.set(segment, OFF_STATE, STATE_INIT);
            // Magic last: a consumer polling the file only proceeds once the
            // rest of the header is visible.
            VH_MAGIC.setRelease(segment, OFF_MAGIC, MAGIC);
            channel.force(true);

            RingProducer producer = new RingProducer(segment, capacity, maxRecord, schemaHash);
            VH_STATE.setRelease(segment, OFF_STATE, STATE_READY);
            return new IpcRing(absolute, Role.PRODUCER, channel, arena, segment, capacity,
                    maxRecord, recordAlignment, schemaHash, lockChannel, lock, producer, null);
        } catch (Throwable t) {
            closeQuietly(arena, channel, lock, lockChannel);
            throw t;
        }
    }

    public static IpcRing create(Path path, int capacity, int maxRecord, long schemaHash)
            throws IOException {
        return create(path, capacity, maxRecord, schemaHash, false);
    }

    /** Opens an existing ring for the given role, waiting up to 5 seconds for it. */
    public static IpcRing open(Path path, Role role, long schemaHash) throws IOException {
        return open(path, role, schemaHash, Duration.ofSeconds(5), WaitMode.PARK);
    }

    public static IpcRing open(Path path, Role role, long schemaHash, Duration timeout)
            throws IOException {
        return open(path, role, schemaHash, timeout, WaitMode.PARK);
    }

    public static IpcRing open(Path path, Role role, long schemaHash, Duration timeout,
                               WaitMode waitMode) throws IOException {
        Path absolute = path.toAbsolutePath();
        Path parent = absolute.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        FileChannel lockChannel = openLock(absolute,
                role == Role.PRODUCER ? ".producer.lock" : ".consumer.lock");
        FileLock lock;
        try {
            lock = acquire(lockChannel, absolute);
        } catch (Throwable t) {
            closeQuietly(null, null, null, lockChannel);
            throw t;
        }
        FileChannel channel = null;
        Arena arena = null;
        try {
            awaitFile(absolute, timeout);
            channel = FileChannel.open(absolute, StandardOpenOption.READ, StandardOpenOption.WRITE);
            int capacity = awaitHeader(channel, absolute, timeout);
            int maxRecord = readMaxRecord(channel);
            int recordAlignment = readRecordAlignment(channel);
            long onDiskSchema = readSchemaHash(channel);
            validateGeometry(capacity, maxRecord, recordAlignment);
            if (onDiskSchema != schemaHash) {
                throw new SchemaMismatchException(absolute, schemaHash, onDiskSchema);
            }
            long size = (long) HEADER_BYTES + capacity;
            if (channel.size() < size) {
                throw new IOException("ring file " + absolute + " is short: " + channel.size()
                        + " < " + size);
            }
            arena = Arena.ofShared();
            MemorySegment segment = channel.map(FileChannel.MapMode.READ_WRITE, 0, size, arena);
            validateHeader(segment, absolute, schemaHash, capacity, maxRecord);
            boolean spinOnly = ((int) VH_RING_FLAGS.getAcquire(segment, OFF_RING_FLAGS)
                    & FLAG_SPIN_ONLY) != 0;
            if (role == Role.CONSUMER && spinOnly && waitMode == WaitMode.PARK) {
                throw new IOException("ring " + absolute + " is SPIN_ONLY; PARK consumers are "
                        + "not supported (open with WaitMode.SPIN or WaitMode.YIELD)");
            }

            RingProducer producer = null;
            RingConsumer consumer = null;
            if (role == Role.PRODUCER) {
                long produced = (long) VH_PRODUCER_INDEX.getAcquire(segment, OFF_PRODUCER_INDEX);
                long consumed = (long) VH_CONSUMER_INDEX.getAcquire(segment, OFF_CONSUMER_INDEX);
                if (produced != consumed) {
                    throw new IOException("ring " + absolute + " is not empty (producer=" + produced
                            + ", consumer=" + consumed + "); refusing a second producer");
                }
                VH_PRODUCER_PID.setRelease(segment, OFF_PRODUCER_PID, ProcessHandle.current().pid());
                VH_STATE.setRelease(segment, OFF_STATE, STATE_READY);
                producer = new RingProducer(segment, capacity, maxRecord, schemaHash);
            } else {
                // Construct the consumer (which publishes its notify mode)
                // before advertising the PID.  A producer that calls
                // awaitConsumer() can then cache the mode without racing the
                // consumer's constructor.
                consumer = new RingConsumer(segment, capacity, maxRecord, schemaHash, waitMode);
                VH_CONSUMER_PID.setRelease(segment, OFF_CONSUMER_PID, ProcessHandle.current().pid());
            }
            return new IpcRing(absolute, role, channel, arena, segment, capacity, maxRecord,
                    recordAlignment, schemaHash, lockChannel, lock, producer, consumer);
        } catch (Throwable t) {
            closeQuietly(arena, channel, lock, lockChannel);
            throw t;
        }
    }

    public static IpcRing openProducer(Path path, long schemaHash) throws IOException {
        return open(path, Role.PRODUCER, schemaHash);
    }

    public static IpcRing openConsumer(Path path, long schemaHash, WaitMode waitMode)
            throws IOException {
        return open(path, Role.CONSUMER, schemaHash, Duration.ofSeconds(5), waitMode);
    }

    private static void awaitFile(Path path, Duration timeout) throws IOException {
        long deadline = System.nanoTime() + Math.max(0, timeout.toNanos());
        while (!Files.exists(path)) {
            if (System.nanoTime() >= deadline) {
                throw new IOException("ring " + path + " did not appear within " + timeout);
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted waiting for ring " + path, e);
            }
        }
    }

    private static int awaitHeader(FileChannel channel, Path path, Duration timeout)
            throws IOException {
        long deadline = System.nanoTime() + Math.max(0, timeout.toNanos());
        ByteBuffer buffer = ByteBuffer.allocate(64).order(ByteOrder.nativeOrder());
        while (true) {
            buffer.clear();
            int read = channel.read(buffer, 0);
            if (read >= 32 && buffer.getLong(0) == MAGIC) {
                return buffer.getInt(OFF_CAPACITY);
            }
            if (System.nanoTime() >= deadline) {
                throw new IOException("ring " + path + " was not initialised within " + timeout);
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted waiting for ring " + path, e);
            }
        }
    }

    private static int readMaxRecord(FileChannel channel) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(24).order(ByteOrder.nativeOrder());
        channel.read(buffer, 0);
        return buffer.getInt(OFF_MAX_RECORD);
    }

    private static int readRecordAlignment(FileChannel channel) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(68).order(ByteOrder.nativeOrder());
        channel.read(buffer, 0);
        int alignment = buffer.getInt(OFF_RECORD_ALIGNMENT);
        return alignment == 0 ? 8 : alignment;
    }

    private static long readSchemaHash(FileChannel channel) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(32).order(ByteOrder.nativeOrder());
        channel.read(buffer, 0);
        return buffer.getLong(OFF_SCHEMA_HASH);
    }

    private static void validateGeometry(int capacity, int maxRecord, int alignment) {
        if (!isPowerOfTwo(capacity) || capacity < 4096) {
            throw new IllegalArgumentException("capacity must be a power of two >= 4096: " + capacity);
        }
        if (alignment < 8 || alignment > 64 || !isPowerOfTwo(alignment)) {
            throw new IllegalArgumentException("record alignment must be 8, 16, 32 or 64: "
                    + alignment);
        }
        if (maxRecord < RECORD_HEADER + 8 || maxRecord > capacity / 2) {
            throw new IllegalArgumentException("maxRecord must be in [16, capacity/2]: " + maxRecord);
        }
        if ((maxRecord & (alignment - 1)) != 0) {
            throw new IllegalArgumentException("maxRecord must be aligned to " + alignment
                    + ": " + maxRecord);
        }
    }

    private static void validateHeader(MemorySegment segment, Path path, long schemaHash,
                                       int capacity, int maxRecord) throws IOException {
        long magic = (long) VH_MAGIC.getAcquire(segment, OFF_MAGIC);
        if (magic != MAGIC) {
            throw new IOException("bad ring magic in " + path);
        }
        int version = (int) VH_VERSION.getAcquire(segment, OFF_VERSION);
        if (version != VERSION) {
            throw new IOException("unsupported ring version " + version + " in " + path);
        }
        int flags = (int) VH_RING_FLAGS.getAcquire(segment, OFF_RING_FLAGS);
        if ((flags & ~ALL_FLAGS) != 0) {
            throw new IOException("unknown ring flags 0x" + Integer.toHexString(flags)
                    + " in " + path);
        }
        if ((flags & FLAG_FIXED_STRIDE) != 0) {
            int stride = (int) VH_RECORD_STRIDE.getAcquire(segment, OFF_RECORD_STRIDE);
            if (stride <= RECORD_HEADER || stride > maxRecord) {
                throw new IOException("bad fixed stride " + stride + " in " + path);
            }
        }
        int headerBytes = (int) VH_HEADER_BYTES.getAcquire(segment, OFF_HEADER_BYTES);
        if (headerBytes != HEADER_BYTES) {
            throw new IOException("unexpected header size " + headerBytes + " in " + path);
        }
        int onDiskCapacity = (int) VH_CAPACITY.getAcquire(segment, OFF_CAPACITY);
        if (onDiskCapacity != capacity) {
            throw new IOException("capacity changed from " + capacity + " to " + onDiskCapacity);
        }
        int onDiskMax = (int) VH_MAX_RECORD.getAcquire(segment, OFF_MAX_RECORD);
        if (onDiskMax != maxRecord) {
            throw new IOException("maxRecord changed from " + maxRecord + " to " + onDiskMax);
        }
        long onDiskSchema = (long) VH_SCHEMA_HASH.getAcquire(segment, OFF_SCHEMA_HASH);
        if (onDiskSchema != schemaHash) {
            throw new SchemaMismatchException(path, schemaHash, onDiskSchema);
        }
    }

    public Path path() {
        return path;
    }

    public Role role() {
        return role;
    }

    public int capacity() {
        return capacity;
    }

    public int maxRecord() {
        return maxRecord;
    }

    public int recordAlignment() {
        return recordAlignment;
    }

    public long schemaHash() {
        return schemaHash;
    }

    public MemorySegment segment() {
        return segment;
    }

    public RingProducer producer() {
        if (producer == null) {
            throw new IllegalStateException("this end is the consumer");
        }
        return producer;
    }

    public RingConsumer consumer() {
        if (consumer == null) {
            throw new IllegalStateException("this end is the producer");
        }
        return consumer;
    }

    public int state() {
        return (int) VH_STATE.getAcquire(segment, OFF_STATE);
    }

    public boolean producerDone() {
        int state = state();
        return state == STATE_PRODUCER_DONE || state == STATE_FAILED;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        try {
            if (producer != null) {
                producer.close();
            } else if (consumer != null) {
                consumer.close();
            }
        } catch (Throwable ignored) {
            // best effort: keep closing the mapping
        }
        try {
            arena.close();
        } catch (Throwable ignored) {
        }
        try {
            channel.close();
        } catch (Throwable ignored) {
        }
        try {
            lock.release();
        } catch (Throwable ignored) {
        }
        try {
            lockChannel.close();
        } catch (Throwable ignored) {
        }
    }

    private static FileChannel openLock(Path path, String suffix) throws IOException {
        return FileChannel.open(path.resolveSibling(path.getFileName() + suffix),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
    }

    private static FileLock acquire(FileChannel channel, Path path) throws IOException {
        try {
            FileLock lock = channel.tryLock();
            if (lock == null) {
                throw new IOException("ring " + path
                        + " already has an active end for this role (lock held)");
            }
            return lock;
        } catch (OverlappingFileLockException e) {
            throw new IOException("ring " + path + " is already open in this JVM for that role", e);
        }
    }

    private static void closeQuietly(Arena arena, FileChannel channel, FileLock lock,
                                     FileChannel lockChannel) {
        try {
            if (arena != null) arena.close();
        } catch (Throwable ignored) {
        }
        try {
            if (channel != null) channel.close();
        } catch (Throwable ignored) {
        }
        try {
            if (lock != null) lock.release();
        } catch (Throwable ignored) {
        }
        try {
            if (lockChannel != null) lockChannel.close();
        } catch (Throwable ignored) {
        }
    }

    /** Thrown when the producer and consumer were compiled with different schemas. */
    public static final class SchemaMismatchException extends IOException {
        private static final long serialVersionUID = 1L;

        public SchemaMismatchException(Path path, long expected, long actual) {
            super("schema mismatch for " + path + ": expected 0x" + Long.toHexString(expected)
                    + " but ring has 0x" + Long.toHexString(actual)
                    + " (recompile both ends from the same @Flyweight interface)");
        }
    }
}
