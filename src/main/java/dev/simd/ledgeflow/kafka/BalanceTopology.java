package dev.simd.ledgeflow.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.simd.ledgeflow.config.KafkaTopicConfig;
import dev.simd.ledgeflow.event.AccountEvent;
import dev.simd.ledgeflow.metrics.LedgeFlowMetrics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.state.KeyValueStore;

import java.util.ArrayList;
import java.util.Collections;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.KafkaStreamsConfiguration;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafkaStreams
public class BalanceTopology {

    private static final Logger log = LoggerFactory.getLogger(BalanceTopology.class);

    private final String bootstrapServers;
    private final ObjectMapper objectMapper;
    private final LedgeFlowMetrics metrics;

    public BalanceTopology(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                           ObjectMapper objectMapper,
                           LedgeFlowMetrics metrics) {
        this.bootstrapServers = bootstrapServers;
        this.objectMapper = objectMapper;
        this.metrics = metrics;
    }

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public KafkaStreamsConfiguration defaultKafkaStreamsConfig(
            @Value("${spring.kafka.streams.state-dir:${java.io.tmpdir}/kafka-streams}") String stateDir,
            @Value("${spring.kafka.streams.group-instance-id:}") String groupInstanceId) {
        Map<String, Object> props = new HashMap<>();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "ledgeflow-streams");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // where the balance store keeps its local files; the default is the Kafka Streams default
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        // Kafka 5.0 makes this the default and 4.4 recommends opting in now;
        // it only affects global stores, which this topology does not have
        props.put(StreamsConfig.PROCESSING_EXCEPTION_HANDLER_GLOBAL_ENABLED_CONFIG, true);
        // Static membership: with a fixed ID, a restarted instance takes its tasks back at once instead
        // of waiting for the old member's session to time out. Kafka Streams appends the thread number.
        if (!groupInstanceId.isBlank()) {
            props.put(StreamsConfig.mainConsumerPrefix(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG), groupInstanceId);
        }
        return new KafkaStreamsConfiguration(props);
    }

    /**
     * Materialises per-account balances into the {@code balance-store} state store.
     * The store is the foundation for Kafka Streams interactive queries: if the PostgreSQL
     * read model is ever removed, the write path can query {@code balance-store} directly
     * instead. It is not queried on the write path in the current implementation.
     */
    @Bean
    public KTable<String, String> balanceTable(StreamsBuilder builder) {
        KStream<String, String> events = builder.stream(KafkaTopicConfig.ACCOUNT_EVENTS);

        // TransferCompleted is keyed by fromAccountId but must update both accounts.
        // flatMap expands it into two records: one per affected account.
        KStream<String, String> expanded = events
                .filter((key, value) -> isBalanceEvent(value))
                .flatMap((key, value) -> expandTransfer(key, value));

        return expanded
                .groupByKey()
                .aggregate(
                        () -> BigDecimal.ZERO.toPlainString(),
                        (accountId, eventJson, currentBalance) -> applyEvent(accountId, eventJson, currentBalance),
                        Materialized.<String, String, KeyValueStore<Bytes, byte[]>>as("balance-store")
                                .withKeySerde(Serdes.String())
                                .withValueSerde(Serdes.String())
                );
    }

    @Bean
    public KStream<String, String> alertsStream(StreamsBuilder builder) {
        KStream<String, String> events = builder.stream(KafkaTopicConfig.ACCOUNT_EVENTS);
        KStream<String, String> alerts = events.filter((key, value) -> isLargeTransaction(value));
        alerts.peek((key, value) -> metrics.incrementAlert()).to(KafkaTopicConfig.ACCOUNT_ALERTS);
        return alerts;
    }

    private boolean isLargeTransaction(String value) {
        if (value == null) return false;
        try {
            AccountEvent event = objectMapper.readValue(value, AccountEvent.class);
            return event.getAmount() != null
                    && event.getAmount().compareTo(new BigDecimal("10000")) > 0;
        } catch (Exception e) {
            log.warn("Failed to parse event for large-transaction check: {}", e.getMessage());
            return false;
        }
    }

    private boolean isBalanceEvent(String value) {
        if (value == null) return false;
        try {
            AccountEvent event = objectMapper.readValue(value, AccountEvent.class);
            String type = event.getType();
            return "MoneyDeposited".equals(type)
                    || "MoneyWithdrawn".equals(type)
                    || "TransferCompleted".equals(type);
        } catch (Exception e) {
            log.warn("Failed to parse event for balance-event filter: {}", e.getMessage());
            return false;
        }
    }

    // TransferCompleted is keyed by fromAccountId, so without fan-out the receiver's balance store entry is never touched.
    private java.util.List<KeyValue<String, String>> expandTransfer(String key, String value) {
        try {
            AccountEvent event = objectMapper.readValue(value, AccountEvent.class);
            if (!"TransferCompleted".equals(event.getType()) || event.getToAccountId() == null) {
                return Collections.singletonList(KeyValue.pair(key, value));
            }
            // emit one record per affected account so both balances are updated
            java.util.List<KeyValue<String, String>> records = new ArrayList<>();
            records.add(KeyValue.pair(event.getAccountId().toString(), value));
            records.add(KeyValue.pair(event.getToAccountId().toString(), value));
            return records;
        } catch (Exception e) {
            log.warn("Failed to expand transfer event for key {}: {}", key, e.getMessage());
            return Collections.singletonList(KeyValue.pair(key, value));
        }
    }

    private String applyEvent(String accountId, String eventJson, String currentBalance) {
        try {
            AccountEvent event = objectMapper.readValue(eventJson, AccountEvent.class);
            BigDecimal balance = new BigDecimal(currentBalance);
            balance = switch (event.getType()) {
                case "MoneyDeposited" -> balance.add(event.getAmount());
                case "MoneyWithdrawn" -> balance.subtract(event.getAmount());
                case "TransferCompleted" -> accountId.equals(event.getAccountId().toString())
                        ? balance.subtract(event.getAmount())   // sender
                        : balance.add(event.getAmount());        // receiver
                default -> balance;
            };
            return balance.toPlainString();
        } catch (Exception e) {
            log.warn("Failed to apply event to balance for account {}: {}", accountId, e.getMessage());
            return currentBalance;
        }
    }
}
