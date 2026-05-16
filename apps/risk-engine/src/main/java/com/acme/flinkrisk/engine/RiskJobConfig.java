package com.acme.flinkrisk.engine;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;

public record RiskJobConfig(
    String kafkaBootstrapServers,
    String paymentEventsTopic,
    String riskDecisionsTopic,
    String consumerGroup,
    Duration outOfOrderness,
    Duration velocityWindow,
    int velocityMaxPayments,
    BigDecimal velocityMaxAmount,
    BigDecimal largeAmountThreshold,
    int reviewThreshold,
    int declineThreshold,
    Duration checkpointInterval) implements Serializable {

  public static RiskJobConfig localDefaults() {
    return new RiskJobConfig(
        "localhost:29092",
        "payment-events",
        "risk-decisions",
        "risk-engine-local",
        Duration.ofSeconds(30),
        Duration.ofMinutes(1),
        3,
        new BigDecimal("1000.00"),
        new BigDecimal("500.00"),
        50,
        90,
        Duration.ofSeconds(10));
  }

  public static RiskJobConfig fromEnvironment() {
    return from(System.getenv());
  }

  static RiskJobConfig from(Map<String, String> env) {
    RiskJobConfig defaults = localDefaults();
    return new RiskJobConfig(
        env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", defaults.kafkaBootstrapServers()),
        env.getOrDefault("PAYMENT_EVENTS_TOPIC", defaults.paymentEventsTopic()),
        env.getOrDefault("RISK_DECISIONS_TOPIC", defaults.riskDecisionsTopic()),
        env.getOrDefault("RISK_CONSUMER_GROUP", defaults.consumerGroup()),
        Duration.ofSeconds(readLong(env, "OUT_OF_ORDERNESS_SECONDS", defaults.outOfOrderness().toSeconds())),
        Duration.ofSeconds(readLong(env, "VELOCITY_WINDOW_SECONDS", defaults.velocityWindow().toSeconds())),
        readInt(env, "VELOCITY_MAX_PAYMENTS", defaults.velocityMaxPayments()),
        readDecimal(env, "VELOCITY_MAX_AMOUNT", defaults.velocityMaxAmount()),
        readDecimal(env, "LARGE_AMOUNT_THRESHOLD", defaults.largeAmountThreshold()),
        readInt(env, "REVIEW_THRESHOLD", defaults.reviewThreshold()),
        readInt(env, "DECLINE_THRESHOLD", defaults.declineThreshold()),
        Duration.ofSeconds(readLong(env, "CHECKPOINT_INTERVAL_SECONDS", defaults.checkpointInterval().toSeconds())));
  }

  private static int readInt(Map<String, String> env, String key, int defaultValue) {
    return env.containsKey(key) ? Integer.parseInt(env.get(key)) : defaultValue;
  }

  private static long readLong(Map<String, String> env, String key, long defaultValue) {
    return env.containsKey(key) ? Long.parseLong(env.get(key)) : defaultValue;
  }

  private static BigDecimal readDecimal(Map<String, String> env, String key, BigDecimal defaultValue) {
    return env.containsKey(key) ? new BigDecimal(env.get(key)) : defaultValue;
  }
}
