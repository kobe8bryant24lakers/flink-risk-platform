package com.acme.flinkrisk.engine;

import java.io.IOException;
import java.io.Reader;
import java.io.Serializable;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collections;
import java.util.Currency;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public record RiskJobConfig(
    String kafkaBootstrapServers,
    String paymentEventsTopic,
    String riskDecisionsTopic,
    String deadLetterTopic,
    String lateEventsTopic,
    String duplicateEventsTopic,
    String consumerGroup,
    SourceStartingOffsets sourceStartingOffsets,
    String transactionalIdPrefix,
    Duration kafkaTransactionTimeout,
    Map<String, String> kafkaClientProperties,
    int deadLetterMaxRawValueCharacters,
    Duration outOfOrderness,
    Duration watermarkIdleness,
    Duration velocityWindow,
    int velocityMaxPayments,
    BigDecimal velocityMaxAmount,
    BigDecimal largeAmountThreshold,
    int reviewThreshold,
    int declineThreshold,
    Duration dedupRetention,
    String riskCurrency) implements Serializable {

  private static final String DEFAULT_CONFIG_PATH = "infra/flink/risk-engine.properties";
  private static final String KAFKA_CLIENT_PREFIX = "kafka.client.";
  private static final Pattern ENV_REFERENCE = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)}");
  private static final Set<String> KNOWN_PROPERTIES = Set.of(
      "kafka.bootstrap.servers",
      "kafka.topic.payment-events",
      "kafka.topic.risk-decisions",
      "kafka.topic.dead-letter",
      "kafka.topic.late-events",
      "kafka.topic.duplicate-events",
      "kafka.consumer.group-id",
      "kafka.source.starting-offsets",
      "kafka.sink.transactional-id-prefix",
      "kafka.sink.transaction-timeout",
      "dead-letter.max-raw-value-characters",
      "watermark.out-of-orderness",
      "watermark.idleness",
      "risk.velocity.window",
      "risk.velocity.max-payments",
      "risk.velocity.max-amount",
      "risk.large-amount-threshold",
      "risk.review-threshold",
      "risk.decline-threshold",
      "risk.dedup-retention",
      "risk.currency");
  private static final Set<String> RESERVED_KAFKA_PROPERTIES = Set.of(
      "bootstrap.servers", "group.id", "transactional.id", "transaction.timeout.ms",
      "key.serializer", "value.serializer", "key.deserializer", "value.deserializer",
      "client.id", "auto.offset.reset", "enable.auto.commit", "commit.offsets.on.checkpoint",
      "isolation.level", "acks", "enable.idempotence");

  public RiskJobConfig {
    requireNonBlank("kafka.bootstrap.servers", kafkaBootstrapServers);
    requireNonBlank("kafka.consumer.group-id", consumerGroup);
    requireNonBlank("kafka.sink.transactional-id-prefix", transactionalIdPrefix);
    requireNonBlank("risk.currency", riskCurrency);
    riskCurrency = riskCurrency.toUpperCase(Locale.ROOT);
    try {
      Currency.getInstance(riskCurrency);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("risk.currency must be a valid ISO-4217 currency", e);
    }
    if (sourceStartingOffsets == null) {
      throw new IllegalArgumentException("kafka.source.starting-offsets is required");
    }

    Set<String> topics = new HashSet<>();
    addTopic(topics, "kafka.topic.payment-events", paymentEventsTopic);
    addTopic(topics, "kafka.topic.risk-decisions", riskDecisionsTopic);
    addTopic(topics, "kafka.topic.dead-letter", deadLetterTopic);
    addTopic(topics, "kafka.topic.late-events", lateEventsTopic);
    addTopic(topics, "kafka.topic.duplicate-events", duplicateEventsTopic);

    requirePositive("kafka.sink.transaction-timeout", kafkaTransactionTimeout);
    if (kafkaTransactionTimeout.toMillis() > Integer.MAX_VALUE) {
      throw new IllegalArgumentException(
          "kafka.sink.transaction-timeout must not exceed " + Integer.MAX_VALUE + " milliseconds");
    }
    requireNonNegative("watermark.out-of-orderness", outOfOrderness);
    requirePositive("watermark.idleness", watermarkIdleness);
    requirePositive("risk.velocity.window", velocityWindow);
    requirePositive("risk.dedup-retention", dedupRetention);
    if (dedupRetention.compareTo(velocityWindow.plus(outOfOrderness)) < 0) {
      throw new IllegalArgumentException(
          "risk.dedup-retention must cover risk.velocity.window plus watermark.out-of-orderness");
    }
    if (velocityMaxPayments <= 0) {
      throw new IllegalArgumentException("risk.velocity.max-payments must be greater than zero");
    }
    requirePositive("risk.velocity.max-amount", velocityMaxAmount);
    requirePositive("risk.large-amount-threshold", largeAmountThreshold);
    if (reviewThreshold < 0 || reviewThreshold > 100 || declineThreshold < 0 || declineThreshold > 100) {
      throw new IllegalArgumentException("risk score thresholds must be between 0 and 100");
    }
    if (reviewThreshold > declineThreshold) {
      throw new IllegalArgumentException("review threshold must not exceed decline threshold");
    }
    if (kafkaClientProperties == null) {
      throw new IllegalArgumentException("kafkaClientProperties must not be null");
    }
    for (String key : kafkaClientProperties.keySet()) {
      if (RESERVED_KAFKA_PROPERTIES.contains(key)) {
        throw new IllegalArgumentException("Reserved Kafka property must use a typed setting: " + key);
      }
    }
    if (deadLetterMaxRawValueCharacters <= 0 || deadLetterMaxRawValueCharacters > 1_000_000) {
      throw new IllegalArgumentException(
          "dead-letter.max-raw-value-characters must be between 1 and 1000000");
    }

    kafkaClientProperties = Collections.unmodifiableMap(new HashMap<>(kafkaClientProperties));
  }

  public static RiskJobConfig localDefaults() {
    return new RiskJobConfig(
        "localhost:29092",
        "payment-events",
        "risk-decisions",
        "payment-events-dlq",
        "payment-events-late",
        "payment-events-duplicate",
        "risk-engine-local",
        SourceStartingOffsets.COMMITTED,
        "risk-engine-local-v1",
        Duration.ofMinutes(10),
        Map.of(),
        65_536,
        Duration.ofSeconds(30),
        Duration.ofMinutes(1),
        Duration.ofMinutes(1),
        3,
        new BigDecimal("1000.00"),
        new BigDecimal("500.00"),
        50,
        90,
        Duration.ofHours(24),
        "USD");
  }

  public static RiskJobConfig fromEnvironment() {
    String configuredPath = System.getenv("RISK_CONFIG_FILE");
    Path path = configuredPath == null || configuredPath.isBlank()
        ? Path.of(DEFAULT_CONFIG_PATH)
        : Path.of(configuredPath);
    return from(path, System.getenv());
  }

  static RiskJobConfig from(Path path) {
    return from(path, System.getenv());
  }

  static RiskJobConfig from(Path path, Map<String, String> environment) {
    Properties properties = new Properties();
    try (Reader reader = Files.newBufferedReader(path)) {
      properties.load(reader);
    } catch (IOException e) {
      throw new IllegalArgumentException("Unable to read risk config file: " + path, e);
    }

    Map<String, String> values = new HashMap<>();
    for (String key : properties.stringPropertyNames()) {
      values.put(key, expandEnvironment(properties.getProperty(key), environment));
    }
    return from(values);
  }

  static RiskJobConfig from(Map<String, String> properties) {
    validatePropertyNames(properties);
    RiskJobConfig defaults = localDefaults();
    return new RiskJobConfig(
        read(properties, "kafka.bootstrap.servers", defaults.kafkaBootstrapServers()),
        read(properties, "kafka.topic.payment-events", defaults.paymentEventsTopic()),
        read(properties, "kafka.topic.risk-decisions", defaults.riskDecisionsTopic()),
        read(properties, "kafka.topic.dead-letter", defaults.deadLetterTopic()),
        read(properties, "kafka.topic.late-events", defaults.lateEventsTopic()),
        read(properties, "kafka.topic.duplicate-events", defaults.duplicateEventsTopic()),
        read(properties, "kafka.consumer.group-id", defaults.consumerGroup()),
        readEnum(properties, "kafka.source.starting-offsets", defaults.sourceStartingOffsets()),
        read(properties, "kafka.sink.transactional-id-prefix", defaults.transactionalIdPrefix()),
        readDuration(properties, "kafka.sink.transaction-timeout", defaults.kafkaTransactionTimeout()),
        kafkaClientProperties(properties),
        readInt(
            properties,
            "dead-letter.max-raw-value-characters",
            defaults.deadLetterMaxRawValueCharacters()),
        readDuration(properties, "watermark.out-of-orderness", defaults.outOfOrderness()),
        readDuration(properties, "watermark.idleness", defaults.watermarkIdleness()),
        readDuration(properties, "risk.velocity.window", defaults.velocityWindow()),
        readInt(properties, "risk.velocity.max-payments", defaults.velocityMaxPayments()),
        readDecimal(properties, "risk.velocity.max-amount", defaults.velocityMaxAmount()),
        readDecimal(properties, "risk.large-amount-threshold", defaults.largeAmountThreshold()),
        readInt(properties, "risk.review-threshold", defaults.reviewThreshold()),
        readInt(properties, "risk.decline-threshold", defaults.declineThreshold()),
        readDuration(properties, "risk.dedup-retention", defaults.dedupRetention()),
        read(properties, "risk.currency", defaults.riskCurrency()));
  }

  private static Map<String, String> kafkaClientProperties(Map<String, String> properties) {
    Map<String, String> kafkaProperties = new HashMap<>();
    properties.forEach((key, value) -> {
      if (key.startsWith(KAFKA_CLIENT_PREFIX)) {
        kafkaProperties.put(key.substring(KAFKA_CLIENT_PREFIX.length()), value);
      }
    });
    return kafkaProperties;
  }

  private static void validatePropertyNames(Map<String, String> properties) {
    for (String key : properties.keySet()) {
      if (!KNOWN_PROPERTIES.contains(key) && !key.startsWith(KAFKA_CLIENT_PREFIX)) {
        throw new IllegalArgumentException("Unknown risk config property: " + key);
      }
    }
  }

  private static String expandEnvironment(String value, Map<String, String> environment) {
    Matcher matcher = ENV_REFERENCE.matcher(value);
    StringBuilder expanded = new StringBuilder();
    while (matcher.find()) {
      String variable = matcher.group(1);
      String replacement = environment.get(variable);
      if (replacement == null) {
        throw new IllegalArgumentException("Missing environment variable referenced by config: " + variable);
      }
      matcher.appendReplacement(expanded, Matcher.quoteReplacement(replacement));
    }
    matcher.appendTail(expanded);
    return expanded.toString();
  }

  private static String read(Map<String, String> values, String key, String defaultValue) {
    return values.getOrDefault(key, defaultValue).trim();
  }

  private static int readInt(Map<String, String> values, String key, int defaultValue) {
    try {
      return values.containsKey(key) ? Integer.parseInt(values.get(key).trim()) : defaultValue;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(key + " must be an integer", e);
    }
  }

  private static BigDecimal readDecimal(
      Map<String, String> values,
      String key,
      BigDecimal defaultValue) {
    try {
      return values.containsKey(key) ? new BigDecimal(values.get(key).trim()) : defaultValue;
    } catch (NumberFormatException e) {
      throw new IllegalArgumentException(key + " must be a decimal", e);
    }
  }

  private static Duration readDuration(
      Map<String, String> values,
      String key,
      Duration defaultValue) {
    try {
      return values.containsKey(key) ? Duration.parse(values.get(key).trim()) : defaultValue;
    } catch (RuntimeException e) {
      throw new IllegalArgumentException(key + " must be an ISO-8601 duration", e);
    }
  }

  private static SourceStartingOffsets readEnum(
      Map<String, String> values,
      String key,
      SourceStartingOffsets defaultValue) {
    try {
      return values.containsKey(key)
          ? SourceStartingOffsets.valueOf(values.get(key).trim().toUpperCase(Locale.ROOT))
          : defaultValue;
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(key + " must be COMMITTED, EARLIEST, or LATEST", e);
    }
  }

  private static void requireNonBlank(String key, String value) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(key + " must not be blank");
    }
  }

  private static void addTopic(Set<String> topics, String key, String value) {
    requireNonBlank(key, value);
    if (value.length() > 249
        || value.equals(".")
        || value.equals("..")
        || !value.matches("[A-Za-z0-9._-]+")) {
      throw new IllegalArgumentException(key + " is not a valid Kafka topic name");
    }
    if (!topics.add(value)) {
      throw new IllegalArgumentException("Kafka topics must be distinct: " + value);
    }
  }

  private static void requirePositive(String key, Duration value) {
    if (value == null || value.isZero() || value.isNegative() || value.toMillis() == 0) {
      throw new IllegalArgumentException(key + " must be at least one millisecond");
    }
  }

  private static void requireNonNegative(String key, Duration value) {
    if (value == null || value.isNegative()) {
      throw new IllegalArgumentException(key + " must not be negative");
    }
  }

  private static void requirePositive(String key, BigDecimal value) {
    if (value == null || value.signum() <= 0) {
      throw new IllegalArgumentException(key + " must be greater than zero");
    }
  }
}
