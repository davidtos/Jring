package io.ipcring;

/** Thrown when a published record fails structural validation. */
public final class RingCorruptionException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    public RingCorruptionException(String message) {
        super(message);
    }
}
