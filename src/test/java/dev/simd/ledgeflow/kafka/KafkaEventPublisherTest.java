package dev.simd.ledgeflow.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.simd.ledgeflow.event.AccountEvent;
import dev.simd.ledgeflow.exception.EventPublishException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaEventPublisherTest {

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final KafkaEventPublisher publisher = new KafkaEventPublisher(kafkaTemplate, new ObjectMapper());
    private final AccountEvent event = new AccountEvent("MoneyDeposited", UUID.randomUUID(), null,
            new BigDecimal("10.00"), "EUR", UUID.randomUUID(), Instant.now().toString(), null);

    @Test
    void publish_returnsOnceKafkaConfirms() {
        @SuppressWarnings("unchecked")
        SendResult<String, String> confirmed = mock(SendResult.class);
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(confirmed));

        assertThatNoException().isThrownBy(() -> publisher.publish(event.getAccountId().toString(), event));
    }

    @Test
    void publish_failsWhenKafkaDoesNotConfirm() {
        TimeoutException expired = new TimeoutException("Expiring 1 record(s) for account.events-0");
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(expired));

        assertThatThrownBy(() -> publisher.publish(event.getAccountId().toString(), event))
                .isInstanceOf(EventPublishException.class)
                .hasCauseReference(expired);
    }

    @Test
    void publish_failsWhenSendFailsStraightAway() {
        when(kafkaTemplate.send(anyString(), anyString(), anyString()))
                .thenThrow(new KafkaException("Send failed"));

        assertThatThrownBy(() -> publisher.publish(event.getAccountId().toString(), event))
                .isInstanceOf(EventPublishException.class)
                .hasMessageContaining("MoneyDeposited");
    }
}
