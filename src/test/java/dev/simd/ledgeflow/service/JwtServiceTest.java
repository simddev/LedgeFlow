package dev.simd.ledgeflow.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class JwtServiceTest {

    @Test
    void warns_when_the_compose_default_secret_is_used(CapturedOutput output) {
        new JwtService(JwtService.COMPOSE_DEFAULT_SECRET, 60_000);
        assertThat(output).contains("Set JWT_SECRET in production");
    }

    @Test
    void does_not_warn_for_any_other_secret(CapturedOutput output) {
        new JwtService("0123456789abcdef".repeat(4), 60_000);
        assertThat(output).doesNotContain("Set JWT_SECRET");
    }
}
