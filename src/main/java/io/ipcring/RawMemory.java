package io.ipcring;

import java.lang.reflect.Field;

/**
 * Opt-in unchecked access to a mapped ring segment.
 *
 * <p>The generated flyweights normally use absolute {@link java.nio.ByteBuffer}
 * reads and writes, which bounds-check every field.  A 48-byte record makes
 * seven of those checks per message; on this host they account for a large
 * fraction of the producer and consumer loops.  Setting
 * {@code -Dipcring.unsafeAccess=true} makes the generated view read the same
 * bytes through {@code sun.misc.Unsafe} instead, matching what Agrona's
 * {@code UnsafeBuffer} does when {@code agrona.disable.bounds.checks=true}.
 *
 * <p>This is opt-in because the unsafe path trades the JVM's range check for
 * raw memory access: an out-of-range offset can corrupt memory or crash the
 * process instead of throwing.  It only supports native segments (the mapped
 * ring), never heap segments.
 */
public final class RawMemory {
    /** True when {@code -Dipcring.unsafeAccess=true} was set at startup. */
    public static final boolean ENABLED = Boolean.getBoolean("ipcring.unsafeAccess");

    private static final sun.misc.Unsafe UNSAFE = unsafe();

    private RawMemory() {
    }

    private static sun.misc.Unsafe unsafe() {
        try {
            Field field = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
            field.setAccessible(true);
            return (sun.misc.Unsafe) field.get(null);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    @SuppressWarnings("removal")
    public static long getLongVolatile(long address) {
        return UNSAFE.getLongVolatile(null, address);
    }

    @SuppressWarnings("removal")
    public static void putLongVolatile(long address, long value) {
        UNSAFE.putLongVolatile(null, address, value);
    }

    /**
     * Release store (the {@code lazySet} variant): orders the earlier payload
     * writes before this one without the StoreLoad fence of a volatile store.
     * This is the correct semantics for publishing a record;
     * {@link #putLongVolatile} is stronger than the commit protocol needs and
     * costs a fence per message on x86.
     */
    @SuppressWarnings("removal")
    public static void putLongRelease(long address, long value) {
        UNSAFE.putOrderedLong(null, address, value);
    }

    @SuppressWarnings("removal")
    public static int getIntVolatile(long address) {
        return UNSAFE.getIntVolatile(null, address);
    }

    @SuppressWarnings("removal")
    public static void putIntVolatile(long address, int value) {
        UNSAFE.putIntVolatile(null, address, value);
    }

    @SuppressWarnings("removal")
    public static long getLong(long address) {
        return UNSAFE.getLong(address);
    }

    @SuppressWarnings("removal")
    public static void putLong(long address, long value) {
        UNSAFE.putLong(address, value);
    }

    @SuppressWarnings("removal")
    public static int getInt(long address) {
        return UNSAFE.getInt(address);
    }

    @SuppressWarnings("removal")
    public static void putInt(long address, int value) {
        UNSAFE.putInt(address, value);
    }

    @SuppressWarnings("removal")
    public static short getShort(long address) {
        return UNSAFE.getShort(address);
    }

    @SuppressWarnings("removal")
    public static void putShort(long address, short value) {
        UNSAFE.putShort(address, value);
    }

    @SuppressWarnings("removal")
    public static char getChar(long address) {
        return UNSAFE.getChar(address);
    }

    @SuppressWarnings("removal")
    public static void putChar(long address, char value) {
        UNSAFE.putChar(address, value);
    }

    @SuppressWarnings("removal")
    public static byte getByte(long address) {
        return UNSAFE.getByte(address);
    }

    @SuppressWarnings("removal")
    public static void putByte(long address, byte value) {
        UNSAFE.putByte(address, value);
    }

    @SuppressWarnings("removal")
    public static float getFloat(long address) {
        return UNSAFE.getFloat(address);
    }

    @SuppressWarnings("removal")
    public static void putFloat(long address, float value) {
        UNSAFE.putFloat(address, value);
    }

    @SuppressWarnings("removal")
    public static double getDouble(long address) {
        return UNSAFE.getDouble(address);
    }

    @SuppressWarnings("removal")
    public static void putDouble(long address, double value) {
        UNSAFE.putDouble(address, value);
    }
}
