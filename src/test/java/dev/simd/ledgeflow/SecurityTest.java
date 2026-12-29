package dev.simd.ledgeflow;

import dev.simd.ledgeflow.repository.UserRepository;
import dev.simd.ledgeflow.service.AccountService;
import dev.simd.ledgeflow.service.AuthService;
import dev.simd.ledgeflow.service.JwtService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = {"account.events", "account.alerts", "account.events.DLT"})
class SecurityTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private JwtService jwtService;

    @Autowired
    private AuthService authService;

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private AccountService accountService;

    @Autowired
    private ApplicationContext context;

    @Test
    void unauthenticated_request_is_rejected() throws Exception {
        mockMvc.perform(get("/accounts/" + UUID.randomUUID()))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void user_role_cannot_access_admin_rebuild() throws Exception {
        String token = jwtService.generateToken("user", "USER");
        mockMvc.perform(post("/admin/rebuild")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isForbidden());
    }

    @Test
    void admin_role_can_access_admin_rebuild() throws Exception {
        String token = jwtService.generateToken("admin", "ADMIN");
        mockMvc.perform(post("/admin/rebuild")
                        .header("Authorization", "Bearer " + token))
                .andExpect(status().isOk());
    }

    @Test
    void malformed_jwt_is_rejected() throws Exception {
        mockMvc.perform(get("/accounts/" + UUID.randomUUID())
                        .header("Authorization", "Bearer not.a.real.token"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void blank_bearer_token_is_rejected() throws Exception {
        mockMvc.perform(get("/accounts/" + UUID.randomUUID())
                        .header("Authorization", "Bearer "))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void account_owner_is_taken_from_token_not_request_body() throws Exception {
        String username = "owner-" + UUID.randomUUID();
        String token = authService.register(username, "password1");
        UUID callerId = userRepository.findByUsername(username).orElseThrow().getId();

        mockMvc.perform(post("/accounts")
                        .header("Authorization", "Bearer " + token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"ownerId\":\"" + UUID.randomUUID() + "\",\"currency\":\"EUR\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.ownerId").value(callerId.toString()));
    }

    @Test
    void owner_can_view_and_deposit_to_own_account() throws Exception {
        String alice = "alice-" + UUID.randomUUID();
        String token = "Bearer " + authService.register(alice, "password1");
        UUID accountId = accountService.createAccount(alice, "EUR").getId();

        mockMvc.perform(get("/accounts/" + accountId).header("Authorization", token))
                .andExpect(status().isOk());
        mockMvc.perform(get("/accounts/" + accountId + "/history").header("Authorization", token))
                .andExpect(status().isOk());
        mockMvc.perform(post("/accounts/" + accountId + "/deposit").header("Authorization", token)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"amount\":10,\"currency\":\"EUR\"}"))
                .andExpect(status().isAccepted());
    }

    @Test
    void non_owner_cannot_view_or_move_money_on_an_account() throws Exception {
        String alice = "alice-" + UUID.randomUUID();
        authService.register(alice, "password1");
        UUID accountId = accountService.createAccount(alice, "EUR").getId();
        String bob = "Bearer " + authService.register("bob-" + UUID.randomUUID(), "password1");
        String amount = "{\"amount\":10,\"currency\":\"EUR\"}";
        String transfer = "{\"toAccountId\":\"" + UUID.randomUUID() + "\",\"amount\":10,\"currency\":\"EUR\"}";

        mockMvc.perform(get("/accounts/" + accountId).header("Authorization", bob))
                .andExpect(status().isForbidden());
        mockMvc.perform(get("/accounts/" + accountId + "/history").header("Authorization", bob))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/accounts/" + accountId + "/deposit").header("Authorization", bob)
                        .contentType(MediaType.APPLICATION_JSON).content(amount))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/accounts/" + accountId + "/withdraw").header("Authorization", bob)
                        .contentType(MediaType.APPLICATION_JSON).content(amount))
                .andExpect(status().isForbidden());
        mockMvc.perform(post("/accounts/" + accountId + "/transfer").header("Authorization", bob)
                        .contentType(MediaType.APPLICATION_JSON).content(transfer))
                .andExpect(status().isForbidden());
    }

    @Test
    void no_in_memory_default_user_is_created() {
        assertThat(context.getBeanNamesForType(InMemoryUserDetailsManager.class)).isEmpty();
    }

    @Test
    void api_docs_are_public_and_mark_the_endpoints_that_need_a_token() throws Exception {
        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.components.securitySchemes['bearer-jwt'].scheme").value("bearer"))
                .andExpect(jsonPath("$.paths['/accounts/{id}/deposit'].post.security[0]['bearer-jwt']").isArray())
                .andExpect(jsonPath("$.paths['/admin/rebuild'].post.security[0]['bearer-jwt']").isArray())
                .andExpect(jsonPath("$.paths['/auth/login'].post.security").doesNotExist())
                .andExpect(jsonPath("$.paths['/accounts/{id}/history'].get.parameters[*].name")
                        .value(containsInAnyOrder("id", "page", "size", "sort")));
    }

    @Test
    void swagger_ui_is_public() throws Exception {
        mockMvc.perform(get("/swagger-ui.html"))
                .andExpect(status().isFound())
                .andExpect(redirectedUrl("/swagger-ui/index.html"));
        mockMvc.perform(get("/swagger-ui/index.html"))
                .andExpect(status().isOk());
    }
}
