package dev.simd.ledgeflow.exception;

/**
 * Kafka did not confirm that it stored an event, so the command that produced it must not report
 * success. Answered with HTTP 503.
 */
public class EventPublishException extends RuntimeException {

    public EventPublishException(String eventType, String accountId, Throwable cause) {
        super("Kafka did not confirm the " + eventType + " event for account " + accountId, cause);
    }
}
