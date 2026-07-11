package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RiskJobConfigTest {

  @Test
  void readsPropertiesFile(@TempDir Path tempDir) throws Exception {
    Path configFile = tempDir.resolve("risk-engine.properties");
    Files.writeString(configFile, """
        kafka.bootstrap.servers=kafka:9092
        kafka.topic.payment-events=payments
        kafka.topic.risk-decisions=decisions
        kafka.topic.dead-letter=dead-letter
        kafka.topic.late-events=late-events
        kafka.topic.duplicate-events=duplicate-events
        kafka.consumer.group-id=risk-engine
        kafka.source.starting-offsets=COMMITTED
        kafka.sink.transactional-id-prefix=risk-prod-v1
        kafka.sink.transaction-timeout=PT10M
        dead-letter.max-raw-value-characters=32768
        watermark.out-of-orderness=PT45S
        watermark.idleness=PT1M
        risk.velocity.window=PT2M
        risk.velocity.max-payments=7
        risk.velocity.max-amount=2500.00
        risk.large-amount-threshold=900.00
        risk.review-threshold=55
        risk.decline-threshold=95
        risk.dedup-retention=PT48H
        risk.currency=USD
        """);

    RiskJobConfig config = RiskJobConfig.from(configFile);

    assertThat(config.kafkaBootstrapServers()).isEqualTo("kafka:9092");
    assertThat(config.paymentEventsTopic()).isEqualTo("payments");
    assertThat(config.riskDecisionsTopic()).isEqualTo("decisions");
    assertThat(config.deadLetterTopic()).isEqualTo("dead-letter");
    assertThat(config.lateEventsTopic()).isEqualTo("late-events");
    assertThat(config.duplicateEventsTopic()).isEqualTo("duplicate-events");
    assertThat(config.consumerGroup()).isEqualTo("risk-engine");
    assertThat(config.sourceStartingOffsets()).isEqualTo(SourceStartingOffsets.COMMITTED);
    assertThat(config.transactionalIdPrefix()).isEqualTo("risk-prod-v1");
    assertThat(config.kafkaTransactionTimeout()).isEqualTo(Duration.ofMinutes(10));
    assertThat(config.deadLetterMaxRawValueCharacters()).isEqualTo(32768);
    assertThat(config.outOfOrderness()).isEqualTo(Duration.ofSeconds(45));
    assertThat(config.watermarkIdleness()).isEqualTo(Duration.ofMinutes(1));
    assertThat(config.velocityWindow()).isEqualTo(Duration.ofMinutes(2));
    assertThat(config.velocityMaxPayments()).isEqualTo(7);
    assertThat(config.velocityMaxAmount()).isEqualByComparingTo(new BigDecimal("2500.00"));
    assertThat(config.largeAmountThreshold()).isEqualByComparingTo(new BigDecimal("900.00"));
    assertThat(config.reviewThreshold()).isEqualTo(55);
    assertThat(config.declineThreshold()).isEqualTo(95);
    assertThat(config.dedupRetention()).isEqualTo(Duration.ofHours(48));
    assertThat(config.riskCurrency()).isEqualTo("USD");
  }

  @Test
  void rejectsInvalidProductionSettings() {
    assertThatThrownBy(() -> RiskJobConfig.from(Map.of(
        "risk.velocity.window", "PT0S")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("risk.velocity.window");

    assertThatThrownBy(() -> RiskJobConfig.from(Map.of(
        "risk.review-threshold", "95",
        "risk.decline-threshold", "50")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("review threshold");

    assertThatThrownBy(() -> RiskJobConfig.from(Map.of(
        "risk.velocity.max-payment", "10")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("Unknown risk config property");
  }

  @Test
  void expandsEnvironmentReferencesAndFailsWhenMissing(@TempDir Path tempDir) throws Exception {
    Path configFile = tempDir.resolve("risk-engine.properties");
    Files.writeString(configFile, "kafka.bootstrap.servers=${KAFKA_SERVERS}\n");

    RiskJobConfig config = RiskJobConfig.from(
        configFile, Map.of("KAFKA_SERVERS", "broker-a:9092,broker-b:9092"));

    assertThat(config.kafkaBootstrapServers()).isEqualTo("broker-a:9092,broker-b:9092");
    assertThatThrownBy(() -> RiskJobConfig.from(configFile, Map.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("KAFKA_SERVERS");
  }
}
