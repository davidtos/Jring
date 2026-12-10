package io.ipcring;

import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.StructLayout;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;

/**
 * Minimal Linux futex wrapper built with the FFM linker, mirroring how JUring
 * reaches {@code io_uring} syscalls: resolve {@code syscall(2)}, insert the
 * syscall number, and invoke the variadic downcall directly.  No JNI.
 *
 * <p>Each end owns a {@link Context} with a preallocated errno/state segment,
 * so a wait or a wake does not allocate.
 */
@SuppressWarnings("restricted")
final class Futex {
    static final int WOKEN = 0;
    static final int EAGAIN = 1;
    static final int TIMED_OUT = 2;
    static final int ERROR = 3;
    static final int UNSUPPORTED = 4;
    static final int INTERRUPTED = 5;

    private static final int FUTEX_WAIT = 0;
    private static final int FUTEX_WAKE = 1;
    private static final int ERRNO_EINTR = 4;
    private static final int ERRNO_EAGAIN = 11;
    private static final int ERRNO_ETIMEDOUT = 110;

    private static final StructLayout CAPTURE_STATE = Linker.Option.captureStateLayout();
    // A group-layout VarHandle for `errno` runs checkEnclosingLayout on every
    // EAGAIN/error path; that showed up in the JFR profile after the flyweight
    // codegen was fixed.  Use the resolved offset and a raw JAVA_INT handle.
    private static final long ERRNO_OFFSET =
            CAPTURE_STATE.byteOffset(MemoryLayout.PathElement.groupElement("errno"));
    private static final VarHandle ERRNO = JAVA_INT.varHandle();
    private static final VarHandle VH_SEC = JAVA_LONG.varHandle();
    private static final VarHandle VH_NSEC = JAVA_LONG.varHandle();

    private static final MethodHandle SYSCALL;
    private static final boolean SUPPORTED;

    /** Preallocated syscall state for one end (producer or consumer thread). */
    static final class Context {
        final MemorySegment state;

        private Context() {
            this.state = Arena.ofAuto().allocate(CAPTURE_STATE);
        }
    }

    static {
        MethodHandle handle = null;
        boolean supported = false;
        try {
            String os = System.getProperty("os.name", "");
            String arch = System.getProperty("os.arch", "");
            int sysFutex = switch (arch) {
                case "amd64", "x86_64" -> 202;
                case "aarch64" -> 98;
                default -> -1;
            };
            if (os.toLowerCase().contains("linux") && sysFutex > 0) {
                Linker linker = Linker.nativeLinker();
                MethodHandle raw = linker.downcallHandle(
                        linker.defaultLookup().findOrThrow("syscall"),
                        FunctionDescriptor.of(JAVA_LONG, JAVA_LONG, ADDRESS, JAVA_INT, JAVA_INT,
                                ADDRESS, ADDRESS, JAVA_INT),
                        Linker.Option.captureCallState("errno"),
                        Linker.Option.firstVariadicArg(1));
                handle = MethodHandles.insertArguments(raw, 1, (long) sysFutex);
                supported = true;
            }
        } catch (Throwable ignored) {
            // Native access disabled or unsupported platform: fall back to parking.
        }
        SYSCALL = handle;
        SUPPORTED = supported;
    }

    private Futex() {
    }

    static boolean isSupported() {
        return SUPPORTED;
    }

    static Context context() {
        return new Context();
    }

    /**
     * Waits on a 32-bit futex word.
     *
     * @param timeoutNanos relative timeout; {@code <= 0} blocks forever
     * @return {@link #WOKEN}, {@link #EAGAIN}, {@link #TIMED_OUT},
     *         {@link #ERROR} or {@link #UNSUPPORTED}
     */
    static int wait(Context context, MemorySegment word, int expected, long timeoutNanos,
                    MemorySegment timespec) {
        if (!SUPPORTED) {
            return UNSUPPORTED;
        }
        MemorySegment timeoutPtr = MemorySegment.NULL;
        if (timeoutNanos > 0) {
            VH_SEC.set(timespec, 0L, timeoutNanos / 1_000_000_000L);
            VH_NSEC.set(timespec, 8L, timeoutNanos % 1_000_000_000L);
            timeoutPtr = timespec;
        }
        try {
            long rc = (long) SYSCALL.invokeExact(context.state, word, FUTEX_WAIT, expected,
                    timeoutPtr, MemorySegment.NULL, 0);
            if (rc == 0) {
                return WOKEN;
            }
            int errno = (int) ERRNO.get(context.state, ERRNO_OFFSET);
            if (errno == ERRNO_EINTR) {
                return INTERRUPTED;
            }
            if (errno == ERRNO_EAGAIN) {
                return EAGAIN;
            }
            return errno == ERRNO_ETIMEDOUT ? TIMED_OUT : ERROR;
        } catch (Throwable ignored) {
            return ERROR;
        }
    }

    static int wake(Context context, MemorySegment word, int count) {
        if (!SUPPORTED) {
            return UNSUPPORTED;
        }
        try {
            long rc = (long) SYSCALL.invokeExact(context.state, word, FUTEX_WAKE, count,
                    MemorySegment.NULL, MemorySegment.NULL, 0);
            if (rc >= 0) {
                return (int) rc;
            }
            return -((int) ERRNO.get(context.state, ERRNO_OFFSET));
        } catch (Throwable t) {
            return ERROR;
        }
    }

    /** Allocates the caller-owned 16-byte timespec scratch in a shared arena. */
    static MemorySegment timespec() {
        return Arena.ofAuto().allocate(16L, 8L);
    }

    /** Allocates the 4-byte, 4-byte-aligned futex word view. */
    static MemorySegment word(MemorySegment segment, long offset) {
        return segment.asSlice(offset, 4L, 4L);
    }
}
