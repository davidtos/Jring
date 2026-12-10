package io.ipcring.flyweight;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * A UTF-8 string stored inline as a 32-bit byte length followed by
 * {@code maxBytes} bytes.  {@code maxBytes} must be a multiple of 4.
 *
 * <p>The generated {@code String} getter allocates (UTF-8 must be decoded).
 * For a zero-copy read use the generated {@code <field>Bytes()} /
 * {@code <field>Length()} accessors instead.
 */
@Retention(RetentionPolicy.SOURCE)
@Target(ElementType.METHOD)
public @interface FixedString {
    int maxBytes() default 32;
}
