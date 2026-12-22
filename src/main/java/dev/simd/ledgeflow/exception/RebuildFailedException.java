package dev.simd.ledgeflow.exception;

public class RebuildFailedException extends RuntimeException {

    public RebuildFailedException(String topic, int partition, long offset, Throwable cause) {
        super("Rebuild failed at " + topic + " partition " + partition + ", offset " + offset, cause);
    }
}
