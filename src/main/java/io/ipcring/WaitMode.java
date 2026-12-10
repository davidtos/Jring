package io.ipcring;

/** How a consumer waits when the ring is empty. */
public enum WaitMode {
    /** Busy-spin with {@link Thread#onSpinWait()}; lowest latency, burns a core. */
    SPIN,
    /** Spin briefly, then {@link Thread#yield()}. */
    YIELD,
    /**
     * Block in a Linux futex with a bounded timeout.  This gives the profiler a
     * real off-CPU interval and a producer-wakeup to consumer-switch handoff.
     */
    PARK
}
