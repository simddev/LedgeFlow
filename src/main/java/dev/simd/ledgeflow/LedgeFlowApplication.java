package dev.simd.ledgeflow;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.security.autoconfigure.UserDetailsServiceAutoConfiguration;
import org.springframework.kafka.annotation.EnableKafka;

// @EnableKafka is required: the project uses spring-kafka without Spring Boot's Kafka module,
// so no auto-configuration registers the @KafkaListener infrastructure.
// UserDetailsServiceAutoConfiguration is excluded: AuthService checks passwords and
// JwtAuthenticationFilter checks tokens, so Spring Boot's in-memory default user,
// with its generated password, would never be used.
@SpringBootApplication(exclude = UserDetailsServiceAutoConfiguration.class)
@EnableKafka
public class LedgeFlowApplication {

    public static void main(String[] args) {
        SpringApplication.run(LedgeFlowApplication.class, args);
    }

}
