package dev.simd.ledgeflow;

import dev.simd.ledgeflow.config.KafkaTopicConfig;
import dev.simd.ledgeflow.event.AccountEvent;
import dev.simd.ledgeflow.exception.EventPublishException;
import dev.simd.ledgeflow.kafka.KafkaEventPublisher;
import dev.simd.ledgeflow.model.Account;
import dev.simd.ledgeflow.model.Transaction;
import dev.simd.ledgeflow.model.User;
import dev.simd.ledgeflow.repository.AccountRepository;
import dev.simd.ledgeflow.repository.TransactionRepository;
import dev.simd.ledgeflow.repository.UserRepository;
import dev.simd.ledgeflow.service.AccountService;
import dev.simd.ledgeflow.service.AdminService;
import dev.simd.ledgeflow.service.JwtService;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.data.domain.Pageable;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.hamcrest.Matchers.containsString;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@DirtiesContext
class DepositIntegrationTest {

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

        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic("account.events", 1, (short) 1),
                    new NewTopic("account.alerts", 1, (short) 1),
                    new NewTopic("account.events.DLT", 1, (short) 1)
            )).all().get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new RuntimeException("Failed to create Kafka topics", e);
        }
    }

    @Autowired
    private AccountService accountService;

    @Autowired
    private AccountRepository accountRepository;

    @Autowired
    private TransactionRepository transactionRepository;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private PasswordEncoder passwordEncoder;

    @MockitoSpyBean
    private KafkaEventPublisher kafkaEventPublisher;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private AdminService adminService;

    @Autowired
    private DataSource dataSource;

    private String testOwnerUsername;

    @BeforeEach
    void setUp() {
        User owner = new User();
        owner.setId(UUID.randomUUID());
        owner.setUsername("testuser-" + UUID.randomUUID());
        owner.setPassword(passwordEncoder.encode("password"));
        owner.setRole("USER");
        owner.setCreatedAt(LocalDateTime.now());
        userRepository.save(owner);
        testOwnerUsername = owner.getUsername();
    }

    @Test
    void deposit_updatesBalance_inReadModel() {
        Account account = accountService.createAccount(testOwnerUsername, "EUR");
        accountService.deposit(account.getId(), new BigDecimal("100.00"), "EUR");

        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(account.getId()).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("100.00");
        });
    }

    @Test
    void history_listsTransactions_inStablePageFormat() throws Exception {
        Account account = accountService.createAccount(testOwnerUsername, "EUR");
        accountService.deposit(account.getId(), new BigDecimal("100.00"), "EUR");
        await().atMost(15, SECONDS).untilAsserted(() -> onlyTransaction(account));

        String token = "Bearer " + jwtService.generateToken(testOwnerUsername, "USER");
        mockMvc.perform(get("/accounts/" + account.getId() + "/history").header("Authorization", token))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].type").value("DEPOSIT"))
                .andExpect(jsonPath("$.page.totalElements").value(1))
                .andExpect(jsonPath("$.pageable").doesNotExist());
    }

    @Test
    void withdrawal_updatesBalance_inReadModel() {
        Account account = accountService.createAccount(testOwnerUsername, "EUR");
        accountService.deposit(account.getId(), new BigDecimal("200.00"), "EUR");

        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(account.getId()).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("200.00");
        });

        accountService.withdraw(account.getId(), new BigDecimal("50.00"), "EUR");

        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(account.getId()).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("150.00");
        });
    }

    @Test
    void deposit_isIdempotent_duplicateEventIgnored() {
        Account account = accountService.createAccount(testOwnerUsername, "EUR");

        UUID correlationId = UUID.randomUUID();
        AccountEvent event = new AccountEvent(
                "MoneyDeposited", account.getId(), null,
                new BigDecimal("100.00"), "EUR", correlationId, Instant.now().toString(), null);

        kafkaEventPublisher.publish(account.getId().toString(), event);
        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(account.getId()).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("100.00");
        });

        // send exact same event again; consumer must ignore it
        kafkaEventPublisher.publish(account.getId().toString(), event);
        await().during(4, SECONDS).atMost(6, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(account.getId()).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("100.00");
        });
    }

    @Test
    void rebuild_restoresReadModel_fromKafkaEventLog() {
        Account account = accountService.createAccount(testOwnerUsername, "EUR");
        accountService.deposit(account.getId(), new BigDecimal("100.00"), "EUR");

        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(account.getId()).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("100.00");
        });
        Account before = accountRepository.findById(account.getId()).orElseThrow();
        Transaction deposit = onlyTransaction(account);

        adminService.rebuild();

        Account rebuilt = accountRepository.findById(account.getId()).orElseThrow();
        assertThat(rebuilt.getBalance()).isEqualByComparingTo("100.00");
        // dates and transaction IDs come from the events, so replaying them must reproduce the same rows
        assertThat(rebuilt.getCreatedAt()).isEqualTo(before.getCreatedAt());
        assertThat(rebuilt.getUpdatedAt()).isEqualTo(before.getUpdatedAt());
        Transaction rebuiltDeposit = onlyTransaction(account);
        assertThat(rebuiltDeposit.getId()).isEqualTo(deposit.getId());
        assertThat(rebuiltDeposit.getOccurredAt()).isEqualTo(deposit.getOccurredAt());
    }

    @Test
    void accountEventsTopic_retainsEventsForever() throws Exception {
        // properties() created the topic with broker defaults before the app started,
        // so this also checks that the app corrects the settings of an existing topic.
        ConfigResource topic = new ConfigResource(ConfigResource.Type.TOPIC, KafkaTopicConfig.ACCOUNT_EVENTS);
        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            Config config = admin.describeConfigs(List.of(topic)).all().get(10, SECONDS).get(topic);
            assertThat(config.get(TopicConfig.RETENTION_MS_CONFIG).value()).isEqualTo("-1");
        }
    }

    @Test
    void transfer_updatesBalances_inReadModel() {
        Account source = accountService.createAccount(testOwnerUsername, "EUR");
        accountService.deposit(source.getId(), new BigDecimal("300.00"), "EUR");

        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(source.getId()).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("300.00");
        });

        Account destination = accountService.createAccount(testOwnerUsername, "EUR");

        accountService.transfer(source.getId(), destination.getId(), new BigDecimal("75.00"), "EUR");

        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updatedSource = accountRepository.findById(source.getId()).orElseThrow();
            Account updatedDest = accountRepository.findById(destination.getId()).orElseThrow();
            assertThat(updatedSource.getBalance()).isEqualByComparingTo("225.00");
            assertThat(updatedDest.getBalance()).isEqualByComparingTo("75.00");
        });

        // both entries of the transfer come from one event; each account must keep its own
        assertThat(transactionRepository.findByAccountId(source.getId(), Pageable.unpaged()))
                .extracting(Transaction::getType)
                .containsExactlyInAnyOrder("DEPOSIT", "TRANSFER_OUT");
        assertThat(onlyTransaction(destination).getType()).isEqualTo("TRANSFER_IN");
    }

    @Test
    void concurrentWithdrawals_onlyOneIsPublished() throws Exception {
        Account account = accountService.createAccount(testOwnerUsername, "EUR");
        UUID id = account.getId();
        accountService.deposit(id, new BigDecimal("100.00"), "EUR");

        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(id).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("100.00");
        });

        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (Connection lockHolder = dataSource.getConnection()) {
            // Lock the account row first, so both withdrawals pass the balance check against the
            // same version and then wait at the same point, like two requests arriving at once.
            lockHolder.setAutoCommit(false);
            try (PreparedStatement selectForUpdate = lockHolder.prepareStatement(
                    "SELECT 1 FROM accounts WHERE id = ? FOR UPDATE")) {
                selectForUpdate.setObject(1, id);
                selectForUpdate.executeQuery();
            }
            List<Future<?>> withdrawals = List.of(
                    executor.submit(() -> accountService.withdraw(id, new BigDecimal("100.00"), "EUR")),
                    executor.submit(() -> accountService.withdraw(id, new BigDecimal("100.00"), "EUR")));
            await().atMost(15, SECONDS).until(() -> accountUpdatesWaitingForLock() == 2);
            lockHolder.rollback();

            int succeeded = 0;
            for (Future<?> withdrawal : withdrawals) {
                try {
                    withdrawal.get(15, SECONDS);
                    succeeded++;
                } catch (ExecutionException e) {
                    assertThat(e.getCause()).isInstanceOf(ObjectOptimisticLockingFailureException.class);
                }
            }
            assertThat(succeeded).isEqualTo(1);
        } finally {
            executor.shutdownNow();
        }

        // The rejected withdrawal must never reach the event log: the balance settles at 0, not -100.
        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(id).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("0.00");
        });
        await().during(3, SECONDS).atMost(5, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(id).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("0.00");
        });
    }

    @Test
    void unconfirmedEvent_returns503_andLeavesTheDatabaseUnchanged() throws Exception {
        Account account = accountService.createAccount(testOwnerUsername, "EUR");
        accountService.deposit(account.getId(), new BigDecimal("100.00"), "EUR");
        await().atMost(15, SECONDS).untilAsserted(() -> {
            Account updated = accountRepository.findById(account.getId()).orElseThrow();
            assertThat(updated.getBalance()).isEqualByComparingTo("100.00");
        });
        Account before = accountRepository.findById(account.getId()).orElseThrow();
        long accountsBefore = accountRepository.count();
        String token = "Bearer " + jwtService.generateToken(testOwnerUsername, "USER");
        doThrow(new EventPublishException("test", account.getId().toString(), new RuntimeException("Kafka is down")))
                .when(kafkaEventPublisher).publish(any(), any());

        mockMvc.perform(post("/accounts/" + account.getId() + "/withdraw").header("Authorization", token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"amount\":40,\"currency\":\"EUR\"}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.detail").value(containsString("did not confirm")));
        mockMvc.perform(post("/accounts").header("Authorization", token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"currency\":\"EUR\"}"))
                .andExpect(status().isServiceUnavailable());

        // the withdrawal's version bump was rolled back, and the new account was removed again
        Account after = accountRepository.findById(account.getId()).orElseThrow();
        assertThat(after.getVersion()).isEqualTo(before.getVersion());
        assertThat(after.getUpdatedAt()).isEqualTo(before.getUpdatedAt());
        assertThat(after.getBalance()).isEqualByComparingTo("100.00");
        assertThat(accountRepository.count()).isEqualTo(accountsBefore);
    }

    private Transaction onlyTransaction(Account account) {
        List<Transaction> transactions =
                transactionRepository.findByAccountId(account.getId(), Pageable.unpaged()).getContent();
        assertThat(transactions).hasSize(1);
        return transactions.get(0);
    }

    private long accountUpdatesWaitingForLock() {
        Long waiting = new JdbcTemplate(dataSource).queryForObject(
                "SELECT count(*) FROM pg_stat_activity"
                        + " WHERE wait_event_type = 'Lock' AND query ILIKE 'update accounts%'",
                Long.class);
        return waiting == null ? 0 : waiting;
    }
}
