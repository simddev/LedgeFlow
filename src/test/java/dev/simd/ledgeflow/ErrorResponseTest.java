package dev.simd.ledgeflow;

import dev.simd.ledgeflow.service.AccountService;
import dev.simd.ledgeflow.service.AuthService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.web.servlet.MockMvc;

import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.startsWith;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** A request the client got wrong is answered with the matching 4xx status, never with a 500. */
@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = {"account.events", "account.alerts", "account.events.DLT"})
class ErrorResponseTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private AuthService authService;

    @Autowired
    private AccountService accountService;

    private String token;
    private UUID accountId;

    @BeforeEach
    void createUserWithAccount() {
        String username = "user-" + UUID.randomUUID();
        token = "Bearer " + authService.register(username, "password1");
        accountId = accountService.createAccount(username, "EUR").getId();
    }

    @Test
    void unknown_url_returns_404() throws Exception {
        mockMvc.perform(get("/accounts/" + accountId + "/statement").header("Authorization", token))
                .andExpect(status().isNotFound());
    }

    @Test
    void unsupported_method_returns_405_and_lists_the_allowed_ones() throws Exception {
        mockMvc.perform(get("/auth/login"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(header().string("Allow", containsString("POST")));
    }

    @Test
    void unsupported_content_type_returns_415() throws Exception {
        mockMvc.perform(post("/accounts/" + accountId + "/deposit").header("Authorization", token)
                        .contentType(MediaType.TEXT_PLAIN).content("10"))
                .andExpect(status().isUnsupportedMediaType());
    }

    @Test
    void unsupported_response_type_returns_406() throws Exception {
        mockMvc.perform(get("/accounts/" + accountId).header("Authorization", token)
                        .accept(MediaType.APPLICATION_XML))
                .andExpect(status().isNotAcceptable());
    }

    @Test
    void sorting_the_history_by_an_unknown_field_returns_400() throws Exception {
        mockMvc.perform(get("/accounts/" + accountId + "/history").param("sort", "nope")
                        .header("Authorization", token))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("Cannot sort by 'nope'"));
    }

    // The handler gives these its own detail instead of the base class's default

    @Test
    void invalid_field_returns_400_naming_the_field() throws Exception {
        mockMvc.perform(post("/accounts/" + accountId + "/deposit").header("Authorization", token)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"amount\":-5,\"currency\":\"EUR\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(startsWith("amount: ")));
    }

    @Test
    void malformed_body_returns_400() throws Exception {
        mockMvc.perform(post("/accounts/" + accountId + "/deposit").header("Authorization", token)
                        .contentType(MediaType.APPLICATION_JSON).content("{\"amount\":"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("Malformed or missing request body"));
    }

    @Test
    void account_id_that_is_not_a_uuid_returns_400() throws Exception {
        mockMvc.perform(get("/accounts/not-a-uuid").header("Authorization", token))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value("Invalid value for parameter 'id'"));
    }
}
