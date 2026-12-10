package io.ipcring.demo;

import io.ipcring.flyweight.FixedBytes;
import io.ipcring.flyweight.FixedString;
import io.ipcring.flyweight.Flyweight;

import java.lang.foreign.MemorySegment;

/** Exercises fixed-size inline strings and blobs in the generated view. */
@Flyweight(id = 2)
public interface NamedQuote {
    long sequence();

    @FixedString(maxBytes = 16)
    String symbol();

    double price();

    @FixedBytes(maxBytes = 32)
    MemorySegment payload();
}
