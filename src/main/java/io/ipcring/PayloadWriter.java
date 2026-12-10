package io.ipcring;

import java.lang.foreign.MemorySegment;

/** Writes a payload directly into a claimed ring slot. */
@FunctionalInterface
public interface PayloadWriter {
    /**
     * @param segment the whole mapped ring
     * @param payloadOffset absolute offset of the payload inside {@code segment}
     */
    void write(MemorySegment segment, long payloadOffset);
}
