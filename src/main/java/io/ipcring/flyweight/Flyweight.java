package io.ipcring.flyweight;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Declares a fixed-size, positional view ("flyweight") over bytes in the ring.
 *
 * <p>Annotate a top-level interface whose methods are zero-argument getters.
 * The processor generates a final class named {@code <Interface>Flyweight} in
 * the same package.  The generated class:
 *
 * <ul>
 *   <li>implements the interface,</li>
 *   <li>holds a {@code MemorySegment} and an absolute base offset,</li>
 *   <li>has {@code wrap(segment, base)} (allocation-free when the instance is
 *       reused), {@code of(segment, base)} (allocating convenience),</li>
 *   <li>has {@code setXxx} writers for every field,</li>
 *   <li>exposes {@code TYPE}, {@code BYTE_SIZE}, {@code SCHEMA_HASH},
 *       {@code LAYOUT} and {@code NAME} constants.</li>
 * </ul>
 *
 * <p>Field order is the declaration order of the interface methods.  There is
 * no hidden header, no per-field tag and no serialization: a getter is one
 * {@link java.lang.invoke.VarHandle} read from shared memory.
 */
@Retention(RetentionPolicy.SOURCE)
@Target(ElementType.TYPE)
public @interface Flyweight {
    /** Record type stored in the ring header.  Must be &gt; 0. */
    int id();

    /** Human readable schema name; defaults to the interface name. */
    String name() default "";
}
