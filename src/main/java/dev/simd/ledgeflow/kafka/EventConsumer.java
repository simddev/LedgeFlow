package dev.simd.ledgeflow.kafka;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.simd.ledgeflow.event.AccountEvent;
import dev.simd.ledgeflow.model.Account;
import dev.simd.ledgeflow.model.ProcessedEvent;
import dev.simd.ledgeflow.model.Transaction;
import dev.simd.ledgeflow.repository.AccountRepository;
import dev.simd.ledgeflow.repository.ProcessedEventRepository;
import dev.simd.ledgeflow.repository.TransactionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

@Component
public class EventConsumer {

    private static final Logger log = LoggerFactory.getLogger(EventConsumer.class);

    private final AccountRepository accountRepository;
    private final TransactionRepository transactionRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    public EventConsumer(AccountRepository accountRepository,
                         TransactionRepository transactionRepository,
                         ProcessedEventRepository processedEventRepository,
                         ObjectMapper objectMapper) {
        this.accountRepository = accountRepository;
        this.transactionRepository = transactionRepository;
        this.processedEventRepository = processedEventRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Idempotent: each event is deduplicated by {@code correlationId} via the
     * {@code processed_events} table, so redelivery and admin rebuild replays are both safe.
     */
    @KafkaListener(topics = "${kafka.topic.account-events:account.events}",
                   groupId = "${spring.kafka.consumer.group-id}")
    @Transactional
    public void consume(String message) {
        AccountEvent event;
        try {
            event = objectMapper.readValue(message, AccountEvent.class);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to deserialize event", e);
        }

        if (event.getCorrelationId() == null) {
            throw new RuntimeException("Event of type '" + event.getType() + "' is missing correlationId");
        }

        if (processedEventRepository.existsById(event.getCorrelationId())) {
            return;
        }

        boolean handled = switch (event.getType()) {
            case "AccountCreated"    -> { createAccount(event);     yield true; }
            case "MoneyDeposited"    -> { processDeposit(event);    yield true; }
            case "MoneyWithdrawn"    -> { processWithdrawal(event); yield true; }
            case "TransferCompleted" -> { processTransfer(event);   yield true; }
            default -> {
                log.warn("Unrecognised event type '{}' for account {}, skipping",
                        event.getType(), event.getAccountId());
                yield false;
            }
        };

        if (handled) {
            ProcessedEvent processed = new ProcessedEvent();
            processed.setCorrelationId(event.getCorrelationId());
            processed.setProcessedAt(LocalDateTime.now(ZoneOffset.UTC));
            processedEventRepository.save(processed);
        }
    }

    private void createAccount(AccountEvent event) {
        // AccountService.createAccount() already saves directly to the DB, so the event arrives after the row exists.
        // Skip on normal delivery; on rebuild the row is gone and this insert is required.
        if (accountRepository.existsById(event.getAccountId())) {
            return;
        }
        LocalDateTime createdAt = eventTime(event);
        Account account = new Account();
        account.setId(event.getAccountId());
        account.setOwnerId(event.getOwnerId());
        account.setCurrency(event.getCurrency());
        account.setBalance(BigDecimal.ZERO);
        account.setCreatedAt(createdAt);
        account.setUpdatedAt(createdAt);
        accountRepository.save(account);
    }

    private void processDeposit(AccountEvent event) {
        LocalDateTime occurredAt = eventTime(event);
        Account account = getAccount(event.getAccountId());
        account.setBalance(account.getBalance().add(event.getAmount()));
        account.setUpdatedAt(occurredAt);
        accountRepository.save(account);
        insertTransaction(event.getAccountId(), "DEPOSIT", event.getAmount(), account.getBalance(), event.getCorrelationId(), occurredAt);
    }

    private void processWithdrawal(AccountEvent event) {
        LocalDateTime occurredAt = eventTime(event);
        Account account = getAccount(event.getAccountId());
        account.setBalance(account.getBalance().subtract(event.getAmount()));
        account.setUpdatedAt(occurredAt);
        accountRepository.save(account);
        insertTransaction(event.getAccountId(), "WITHDRAWAL", event.getAmount(), account.getBalance(), event.getCorrelationId(), occurredAt);
    }

    private void processTransfer(AccountEvent event) {
        LocalDateTime occurredAt = eventTime(event);
        Account source = getAccount(event.getAccountId());
        source.setBalance(source.getBalance().subtract(event.getAmount()));
        source.setUpdatedAt(occurredAt);
        accountRepository.save(source);
        insertTransaction(event.getAccountId(), "TRANSFER_OUT", event.getAmount(), source.getBalance(), event.getCorrelationId(), occurredAt);

        Account destination = getAccount(event.getToAccountId());
        destination.setBalance(destination.getBalance().add(event.getAmount()));
        destination.setUpdatedAt(occurredAt);
        accountRepository.save(destination);
        insertTransaction(event.getToAccountId(), "TRANSFER_IN", event.getAmount(), destination.getBalance(), event.getCorrelationId(), occurredAt);
    }

    // Locks the row: withdraw and transfer publish their event before their version bump commits, so
    // the projection waits for that commit instead of reading the old version and failing the version
    // check. Intentionally throws RuntimeException so the @KafkaListener error handler retries rather
    // than silently skipping.
    private Account getAccount(UUID id) {
        return accountRepository.findByIdForUpdate(id)
                .orElseThrow(() -> new RuntimeException("Account not found: " + id));
    }

    /**
     * When the event happened, as recorded by its producer. Rows take their dates from the event
     * instead of the time it is processed, so a rebuild leaves them unchanged.
     */
    private static LocalDateTime eventTime(AccountEvent event) {
        if (event.getTimestamp() == null) {
            throw new RuntimeException("Event of type '" + event.getType() + "' is missing timestamp");
        }
        return LocalDateTime.ofInstant(Instant.parse(event.getTimestamp()), ZoneOffset.UTC);
    }

    /**
     * Derived from the event instead of generated randomly, so a rebuild gives every transaction
     * the same ID again. The type tells apart the two entries of a transfer, which share one event.
     */
    private static UUID transactionId(UUID correlationId, String type) {
        return UUID.nameUUIDFromBytes((correlationId + ":" + type).getBytes(StandardCharsets.UTF_8));
    }

    private void insertTransaction(UUID accountId, String type, BigDecimal amount,
                                   BigDecimal balanceAfter, UUID correlationId, LocalDateTime occurredAt) {
        Transaction transaction = new Transaction();
        transaction.setId(transactionId(correlationId, type));
        transaction.setAccountId(accountId);
        transaction.setType(type);
        transaction.setAmount(amount);
        transaction.setBalanceAfter(balanceAfter);
        transaction.setCorrelationId(correlationId);
        transaction.setOccurredAt(occurredAt);
        transactionRepository.save(transaction);
    }
}
