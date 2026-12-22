package dev.simd.ledgeflow.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.simd.ledgeflow.config.KafkaProducerConfig;
import dev.simd.ledgeflow.config.KafkaTopicConfig;
import dev.simd.ledgeflow.event.AccountEvent;
import dev.simd.ledgeflow.exception.EventPublishException;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes account events and waits until Kafka confirms each one, so a command reports success
 * only for an event that is in the log.
 */
@Component
public class KafkaEventPublisher {

    // Longer than the producer's delivery timeout, so the producer always decides first whether the
    // event was written: giving up earlier could report a failure for an event that still lands.
    private static final long CONFIRM_TIMEOUT_MS = KafkaProducerConfig.DELIVERY_TIMEOUT_MS + 5_000;

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public KafkaEventPublisher(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * @throws EventPublishException if Kafka does not confirm the event
     */
    public void publish(String accountId, AccountEvent event) {
        String json;
        try {
            json = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize event", e);
        }
        try {
            kafkaTemplate.send(KafkaTopicConfig.ACCOUNT_EVENTS, accountId, json)
                    .get(CONFIRM_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            throw new EventPublishException(event.getType(), accountId, e.getCause());
        } catch (KafkaException | TimeoutException e) {
            // KafkaException: send() failed straight away, for example when no broker answered within max.block.ms
            throw new EventPublishException(event.getType(), accountId, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new EventPublishException(event.getType(), accountId, e);
        }
    }
}
