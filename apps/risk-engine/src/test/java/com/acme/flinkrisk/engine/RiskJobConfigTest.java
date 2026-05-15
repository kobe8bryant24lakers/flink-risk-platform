package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RiskJobConfigTest {

  @Test
  void readsEnvironmentOverrides() {
    RiskJobConfig config = RiskJobConfig.from(Map.of(
        "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092",
        "PAYMENT_EVENTS_TOPIC", "payments",
        "RISK_DECISIONS_TOPIC", "decisions",
        "RISK_CONSUMER_GROUP", "risk-engine",
        "VELOCITY_MAX_PAYMENTS", "7",
        "VELOCITY_MAX_AMOUNT", "2500.00",
        "LARGE_AMOUNT_THRESHOLD", "900.00",
        "CHECKPOINT_INTERVAL_SECONDS", "15"));

    assertThat(config.kafkaBootstrapServers()).isEqualTo("kafka:9092");
    assertThat(config.paymentEventsTopic()).isEqualTo("payments");
    assertThat(config.riskDecisionsTopic()).isEqualTo("decisions");
    assertThat(config.consumerGroup()).isEqualTo("risk-engine");
    assertThat(config.velocityMaxPayments()).isEqualTo(7);
    assertThat(config.velocityMaxAmount()).isEqualByComparingTo(new BigDecimal("2500.00"));
    assertThat(config.largeAmountThreshold()).isEqualByComparingTo(new BigDecimal("900.00"));
    assertThat(config.checkpointInterval().toSeconds()).isEqualTo(15);
  }
}
