package dev.simd.ledgeflow;

import dev.simd.ledgeflow.exception.RebuildFailedException;
import dev.simd.ledgeflow.model.Account;
import dev.simd.ledgeflow.model.User;
import dev.simd.ledgeflow.repository.AccountRepository;
import dev.simd.ledgeflow.repository.ProcessedEventRepository;
import dev.simd.ledgeflow.repository.TransactionRepository;
import dev.simd.ledgeflow.repository.UserRepository;
import dev.simd.ledgeflow.service.AccountService;
import dev.simd.ledgeflow.service.AdminService;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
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
 * Uses its own Kafka and PostgreSQL containers, so the replay starts with this test's own events
 * at known offsets, and the users it deletes cannot break the rebuilds of other tests.
 */
@SpringBootTest
@Testcontainers
@DirtiesContext
class EmptyDatabaseRebuildIntegrationTest {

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
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private PasswordEncoder passwordEncoder;

    @Test
    void rebuild_namesTheAccountCreated_whoseOwnerIsMissing() {
        String owner = createUser();

        // offset 0: AccountCreated, offset 1: MoneyDeposited
        Account account = accountService.createAccount(owner, "EUR");
        accountService.deposit(account.getId(), new BigDecimal("100.00"), "EUR");
        await().atMost(15, SECONDS).untilAsserted(() ->
                assertThat(accountRepository.findById(account.getId()).orElseThrow().getBalance())
                        .isEqualByComparingTo("100.00"));

        // An empty database, as after the PostgreSQL volume is lost: users are not in the event log
        transactionRepository.deleteAllInBatch();
        processedEventRepository.deleteAllInBatch();
        accountRepository.deleteAllInBatch();
        userRepository.deleteAllInBatch();

        Throwable failure = catchThrowable(() -> adminService.rebuild());

        assertThat(failure)
                .isInstanceOf(RebuildFailedException.class)
                .hasMessage("Rebuild failed at account.events partition 0, offset 0");
        assertThat(failure).rootCause().hasMessageContaining("fk_accounts_owner");
        assertThat(accountRepository.count()).isZero();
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
}
