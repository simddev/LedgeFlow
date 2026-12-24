package dev.simd.ledgeflow.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.simd.ledgeflow.metrics.LedgeFlowMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

class BalanceTopologyConfigTest {

    private final BalanceTopology topology = new BalanceTopology("dummy:9092", new ObjectMapper(),
            new LedgeFlowMetrics(new SimpleMeterRegistry()));

    @Test
    void streamsConsumer_isAStaticMember_whenAnInstanceIdIsSet() {
        Properties props = topology.defaultKafkaStreamsConfig("state", "ledgeflow-app").asProperties();
        assertThat(props).containsEntry("main.consumer.group.instance.id", "ledgeflow-app");
    }

    @Test
    void streamsConsumer_staysADynamicMember_withoutAnInstanceId() {
        Properties props = topology.defaultKafkaStreamsConfig("state", "").asProperties();
        assertThat(props).doesNotContainKey("main.consumer.group.instance.id");
    }
}
