package io.ipcring.demo;

import io.ipcring.flyweight.Flyweight;

/**
 * A 48-byte market quote. This interface is the schema: the processor emits
 * {@code QuoteFlyweight}, a positional view over these fields in shared memory.
 */
@Flyweight(id = 1)
public interface Quote {
    long sequence();

    /** {@code System.nanoTime()} taken just before the ring claim. */
    long sentNanos();

    int symbolId();

    int bidSize();

    int askSize();

    double bid();

    double ask();
}
