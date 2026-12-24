package dev.simd.ledgeflow.service;

import dev.simd.ledgeflow.config.KafkaTopicConfig;
import dev.simd.ledgeflow.exception.RebuildFailedException;
import dev.simd.ledgeflow.exception.RebuildInProgressException;
import dev.simd.ledgeflow.kafka.EventConsumer;
import dev.simd.ledgeflow.metrics.LedgeFlowMetrics;
import dev.simd.ledgeflow.repository.AccountRepository;
import dev.simd.ledgeflow.repository.ProcessedEventRepository;
import dev.simd.ledgeflow.repository.TransactionRepository;
import jakarta.persistence.EntityManager;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
public class AdminService {

    private static final Logger log = LoggerFactory.getLogger(AdminService.class);

    private final AccountRepository accountRepository;
    private final TransactionRepository transactionRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final EventConsumer eventConsumer;
    private final EntityManager entityManager;
    private final LedgeFlowMetrics metrics;
    private final TransactionTemplate transactionTemplate;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private final AtomicBoolean rebuilding = new AtomicBoolean(false);

    public AdminService(AccountRepository accountRepository,
                        TransactionRepository transactionRepository,
                        ProcessedEventRepository processedEventRepository,
                        EventConsumer eventConsumer,
                        EntityManager entityManager,
                        LedgeFlowMetrics metrics,
                        PlatformTransactionManager transactionManager) {
        this.accountRepository = accountRepository;
        this.transactionRepository = transactionRepository;
        this.processedEventRepository = processedEventRepository;
        this.eventConsumer = eventConsumer;
        this.entityManager = entityManager;
        this.metrics = metrics;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    public void rebuild() {
        metrics.getRebuildTimer().record(() -> doRebuild());
    }

    private void doRebuild() {
        if (!rebuilding.compareAndSet(false, true)) {
            throw new RebuildInProgressException();
        }
        try {
            doRebuildInternal();
        } finally {
            rebuilding.set(false);
        }
    }

    /**
     * Wipes the read model and replays {@code account.events} from offset 0 in one transaction,
     * which {@link EventConsumer#consume} joins. A rebuild therefore either completes or changes
     * nothing: if any event cannot be projected, the wipe rolls back with everything replayed so
     * far, and readers keep seeing the old data until the commit. The trade-off is one long
     * transaction, during which writes to existing account rows wait.
     *
     * <p>The replay uses a throwaway consumer group so no committed offset interferes. End offsets
     * are snapshotted after the wipe, so the loop terminates even if new events arrive during the
     * rebuild; the regular consumer applies those.
     */
    private void doRebuildInternal() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // random group ID so Kafka never has a committed offset for this consumer; replay() always seeks to the beginning
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ledgeflow-rebuild-" + UUID.randomUUID());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<TopicPartition> partitions = consumer.partitionsFor(KafkaTopicConfig.ACCOUNT_EVENTS)
                    .stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition()))
                    .toList();
            consumer.assign(partitions);

            log.info("Rebuild started: wiping read model and replaying events from offset 0");
            // Users are kept: they are not in the event log, and every account references its owner
            Integer replayed = transactionTemplate.execute(status -> {
                transactionRepository.deleteAllInBatch();
                processedEventRepository.deleteAllInBatch();
                accountRepository.deleteAllInBatch();
                return replay(consumer, partitions);
            });
            log.info("Rebuild complete: {} events replayed", replayed);
        }
    }

    private int replay(KafkaConsumer<String, String> consumer, List<TopicPartition> partitions) {
        consumer.seekToBeginning(partitions);

        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);
        Set<TopicPartition> remaining = new HashSet<>(endOffsets.keySet());
        remaining.removeIf(tp -> endOffsets.get(tp) == 0);

        int replayed = 0;
        while (!remaining.isEmpty()) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(5));
            for (var record : records) {
                try {
                    eventConsumer.consume(record.value());
                    // Write this event's rows now. Otherwise Hibernate sends them with the next event's first
                    // query, or at the commit, and a violated constraint would name the wrong event or none.
                    entityManager.flush();
                } catch (RuntimeException e) {
                    throw new RebuildFailedException(record.topic(), record.partition(), record.offset(), e);
                }
                replayed++;
            }
            remaining.removeIf(tp -> consumer.position(tp) >= endOffsets.get(tp));
        }
        return replayed;
    }
}
