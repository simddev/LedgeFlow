package dev.simd.ledgeflow;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

// @EnableKafka is required: the project uses spring-kafka without Spring Boot's Kafka module,
// so no auto-configuration registers the @KafkaListener infrastructure.
@SpringBootApplication
@EnableKafka
public class LedgeFlowApplication {

    public static void main(String[] args) {
        SpringApplication.run(LedgeFlowApplication.class, args);
    }

}
