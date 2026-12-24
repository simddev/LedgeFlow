package dev.simd.ledgeflow;

import dev.simd.ledgeflow.config.KafkaTopicConfig;
import dev.simd.ledgeflow.exception.RebuildFailedException;
import dev.simd.ledgeflow.model.Account;
import dev.simd.ledgeflow.model.User;
import dev.simd.ledgeflow.repository.AccountRepository;
import dev.simd.ledgeflow.repository.TransactionRepository;
import dev.simd.ledgeflow.repository.UserRepository;
import dev.simd.ledgeflow.service.AccountService;
import dev.simd.ledgeflow.service.AdminService;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * Uses its own Kafka and PostgreSQL containers: the corrupt event it writes stays in
 * {@code account.events}, so every later rebuild against the same topic would fail too.
 */
@SpringBootTest
@Testcontainers
@DirtiesContext
class RebuildIntegrationTest {

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16");

    @Container
    static ConfluentKafkaContainer kafka = new ConfluentKafkaContainer("confluentinc/cp-kafka:8.4.1");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
        registry.add("spring.jpa.database-platform", () -> "org.hibernate.dialect.PostgreSQLDialect");
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);

        Flyway.configure()
                .dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                .load()
                .migrate();
    }

    @Autowired
    private AccountService accountService;

    @Autowired
    private AdminService adminService;

    @Autowired
    private AccountRepository accountRepository;

    @Autowired
    private TransactionRepository transactionRepository;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private PasswordEncoder passwordEncoder;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void rebuild_rollsBack_whenAnEventCannotBeProjected() throws Exception {
        String owner = createUser();

        // offsets 0 and 1
        Account first = accountService.createAccount(owner, "EUR");
        accountService.deposit(first.getId(), new BigDecimal("100.00"), "EUR");
        awaitBalance(first, "100.00");

        // offset 2: the regular consumer dead-letters it after its retries and moves on
        kafkaTemplate.send(KafkaTopicConfig.ACCOUNT_EVENTS, "corrupt", "not json").get(10, SECONDS);

        // offsets 3 and 4: only survive the failed rebuild if the wipe is rolled back
        Account second = accountService.createAccount(owner, "EUR");
        accountService.deposit(second.getId(), new BigDecimal("50.00"), "EUR");
        awaitBalance(second, "50.00");

        Throwable failure = catchThrowable(() -> adminService.rebuild());

        assertThat(accountRepository.findById(first.getId()))
                .hasValueSatisfying(a -> assertThat(a.getBalance()).isEqualByComparingTo("100.00"));
        assertThat(accountRepository.findById(second.getId()))
                .hasValueSatisfying(a -> assertThat(a.getBalance()).isEqualByComparingTo("50.00"));
        assertThat(transactionRepository.count()).isEqualTo(2);
        assertThat(failure)
                .isInstanceOf(RebuildFailedException.class)
                .hasMessageContaining("account.events partition 0, offset 2");
    }

    private String createUser() {
        User user = new User();
        user.setId(UUID.randomUUID());
        user.setUsername("rebuild-" + UUID.randomUUID());
        user.setPassword(passwordEncoder.encode("password"));
        user.setRole("USER");
        user.setCreatedAt(LocalDateTime.now());
        userRepository.save(user);
        return user.getUsername();
    }

    private void awaitBalance(Account account, String expected) {
        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account current = accountRepository.findById(account.getId()).orElseThrow();
            assertThat(current.getBalance()).isEqualByComparingTo(expected);
        });
    }
}
