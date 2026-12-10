package io.ipcring.flyweight;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * A byte blob stored inline as a 32-bit length followed by {@code maxBytes}
 * bytes.  {@code maxBytes} must be a multiple of 4.
 *
 * <p>The generated getter returns a {@link java.lang.foreign.MemorySegment}
 * slice of the live shared memory; it copies no data.  The slice is valid while
 * the ring record is not overwritten (see the consumer's view lifetime rule).
 */
@Retention(RetentionPolicy.SOURCE)
@Target(ElementType.METHOD)
public @interface FixedBytes {
    int maxBytes() default 64;
}
