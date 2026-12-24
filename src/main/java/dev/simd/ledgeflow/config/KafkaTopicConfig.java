package dev.simd.ledgeflow.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Map;

@Configuration
public class KafkaTopicConfig {

    public static final String ACCOUNT_EVENTS = "account.events";
    public static final String ACCOUNT_ALERTS = "account.alerts";
    public static final String ACCOUNT_EVENTS_DLT = "account.events.DLT";

    /**
     * Creates the topics declared below at startup, before the listeners and the Streams
     * topology start. The project uses spring-kafka without Spring Boot's Kafka module, so
     * nothing else registers a {@code KafkaAdmin}; without it the broker auto-created each
     * topic on first use with its own defaults. {@code modifyTopicConfigs} also applies the
     * declared settings to a topic that already exists.
     */
    @Bean
    public KafkaAdmin kafkaAdmin(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        KafkaAdmin admin = new KafkaAdmin(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers));
        admin.setModifyTopicConfigs(true);
        return admin;
    }

    /**
     * The event log is the source of truth and a rebuild replays it from the first event, so
     * it must never expire: {@code retention.ms=-1} replaces the broker default of 7 days.
     * The cleanup policy stays {@code delete}; compaction would keep only the latest event
     * per account.
     * <p>
     * It also has exactly one partition, instead of the broker default. Kafka keeps order only
     * within a partition, and events are keyed by account, so with several partitions a rebuild
     * could replay a transfer before the {@code AccountCreated} of its destination account and
     * fail. One partition keeps every event in the order it was written.
     */
    @Bean
    public NewTopic accountEventsTopic() {
        return TopicBuilder.name(ACCOUNT_EVENTS)
                .partitions(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, "-1")
                .build();
    }

    @Bean
    public NewTopic accountAlertsTopic() {
        return TopicBuilder.name(ACCOUNT_ALERTS).build();
    }

    @Bean
    public NewTopic accountEventsDltTopic() {
        return TopicBuilder.name(ACCOUNT_EVENTS_DLT).build();
    }
}
