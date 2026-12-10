package io.ipcring.demo;

import io.ipcring.flyweight.Flyweight;

/** Covers every primitive width in the generated layout. */
@Flyweight(id = 3)
public interface Primitives {
    boolean flag();

    byte small();

    short medium();

    char letter();

    int count();

    float ratio();

    long total();

    double price();
}
