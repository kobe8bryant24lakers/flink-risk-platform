package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.DeadLetterRecord;
import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RejectedPaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import java.util.Map;
import java.util.Properties;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerConfig;

public final class PaymentRiskJob {
  private PaymentRiskJob() {
  }

  public static void main(String[] args) throws Exception {
    RiskJobConfig config = RiskJobConfig.fromEnvironment();
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    validateRuntimeConfiguration(env, config);
    buildKafkaPipeline(env, config);
    env.execute("payment-risk-job");
  }

  static void buildKafkaPipeline(StreamExecutionEnvironment env, RiskJobConfig config) {
    KafkaSource<PaymentKafkaRecord> source = KafkaSource.<PaymentKafkaRecord>builder()
        .setProperties(sourceProperties(config))
        .setBootstrapServers(config.kafkaBootstrapServers())
        .setTopics(config.paymentEventsTopic())
        .setGroupId(config.consumerGroup())
        .setStartingOffsets(startingOffsets(config.sourceStartingOffsets()))
        .setDeserializer(new PaymentKafkaRecordDeserializationSchema(config))
        .build();

    DataStream<PaymentKafkaRecord> sourceRecords = env
        .fromSource(
            source,
            new PaymentRecordWatermarkStrategy(config.outOfOrderness(), config.watermarkIdleness()),
            "payment-events-kafka-source")
        .uid("payment-events-kafka-source-v1");

    SingleOutputStreamOperator<PaymentEvent> paymentEvents = sourceRecords
        .process(new PaymentRecordRouter(config))
        .name("validate-and-route-payment-events")
        .uid("parse-payment-events-v1");
    DataStream<DeadLetterRecord> deadLetters = paymentEvents
        .getSideOutput(PaymentRecordRouter.DEAD_LETTERS);

    SingleOutputStreamOperator<RiskDecision> decisions =
        PaymentRiskPipeline.decisions(paymentEvents, config);
    DataStream<RejectedPaymentEvent> lateEvents = decisions
        .getSideOutput(AccountRiskProcessFunction.LATE_EVENTS);
    DataStream<RejectedPaymentEvent> duplicateEvents = decisions
        .getSideOutput(AccountRiskProcessFunction.DUPLICATE_EVENTS);

    decisions
        .sinkTo(kafkaSink(
            config,
            config.riskDecisionsTopic(),
            "decisions",
            RiskDecision::accountId))
        .name("risk-decisions-kafka-sink")
        .uid("risk-decisions-kafka-sink-v1");

    deadLetters
        .sinkTo(kafkaSink(
            config,
            config.deadLetterTopic(),
            "dead-letter",
            record -> record.sourceTopic() + "-" + record.sourcePartition() + "-" + record.sourceOffset()))
        .name("payment-events-dead-letter-kafka-sink")
        .uid("payment-events-dead-letter-kafka-sink-v1");

    lateEvents
        .sinkTo(kafkaSink(
            config,
            config.lateEventsTopic(),
            "late-events",
            record -> record.event().accountId()))
        .name("late-payment-events-kafka-sink")
        .uid("late-payment-events-kafka-sink-v1");

    duplicateEvents
        .sinkTo(kafkaSink(
            config,
            config.duplicateEventsTopic(),
            "duplicate-events",
            record -> record.event().accountId()))
        .name("duplicate-payment-events-kafka-sink")
        .uid("duplicate-payment-events-kafka-sink-v1");
  }

  private static Properties sourceProperties(RiskJobConfig config) {
    Properties properties = kafkaProperties(config.kafkaClientProperties());
    properties.setProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
    properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    properties.setProperty("commit.offsets.on.checkpoint", "true");
    return properties;
  }

  static void validateRuntimeConfiguration(
      StreamExecutionEnvironment env,
      RiskJobConfig config) {
    CheckpointConfig checkpoints = env.getCheckpointConfig();
    if (!checkpoints.isCheckpointingEnabled()) {
      throw new IllegalStateException(
          "Flink checkpointing must be enabled in config.yaml for exactly-once sinks");
    }
    if (checkpoints.getCheckpointingConsistencyMode() != CheckpointingMode.EXACTLY_ONCE) {
      throw new IllegalStateException("Flink checkpointing mode must be EXACTLY_ONCE");
    }
    if (!checkpoints.isExternalizedCheckpointsEnabled()) {
      throw new IllegalStateException("Externalized checkpoint retention must be enabled");
    }
    if (config.kafkaTransactionTimeout().toMillis() <= checkpoints.getCheckpointTimeout()) {
      throw new IllegalStateException(
          "Kafka transaction timeout must be greater than the Flink checkpoint timeout");
    }
  }

  private static Properties producerProperties(RiskJobConfig config) {
    Properties properties = kafkaProperties(config.kafkaClientProperties());
    properties.setProperty(ProducerConfig.ACKS_CONFIG, "all");
    properties.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
    properties.setProperty(
        ProducerConfig.TRANSACTION_TIMEOUT_CONFIG,
        Long.toString(config.kafkaTransactionTimeout().toMillis()));
    return properties;
  }

  private static Properties kafkaProperties(Map<String, String> values) {
    Properties properties = new Properties();
    values.forEach(properties::setProperty);
    return properties;
  }

  @SuppressWarnings("deprecation")
  private static OffsetsInitializer startingOffsets(SourceStartingOffsets offsets) {
    return switch (offsets) {
      case COMMITTED -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
      case EARLIEST -> OffsetsInitializer.earliest();
      case LATEST -> OffsetsInitializer.latest();
    };
  }

  private static <T> KafkaSink<T> kafkaSink(
      RiskJobConfig config,
      String topic,
      String transactionSuffix,
      JsonKafkaRecordSerializationSchema.SerializableFunction<T, String> keyExtractor) {
    return KafkaSink.<T>builder()
        .setBootstrapServers(config.kafkaBootstrapServers())
        .setKafkaProducerConfig(producerProperties(config))
        .setRecordSerializer(new JsonKafkaRecordSerializationSchema<>(topic, keyExtractor))
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix(config.transactionalIdPrefix() + "-" + transactionSuffix + "-")
        .build();
  }
}
