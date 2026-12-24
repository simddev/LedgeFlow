package dev.simd.ledgeflow.config;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaTopicConfigTest {

    @Test
    void accountEventsTopic_hasExactlyOnePartition() {
        // Set explicitly rather than left to the broker default, which a rebuild cannot rely on
        assertThat(new KafkaTopicConfig().accountEventsTopic().numPartitions()).isEqualTo(1);
    }
}
