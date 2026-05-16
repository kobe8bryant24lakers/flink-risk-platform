package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.JsonSerde;
import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class PaymentRiskJob {
  private PaymentRiskJob() {
  }

  public static void main(String[] args) throws Exception {
    RiskJobConfig config = RiskJobConfig.fromEnvironment();
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    configureEnvironment(env, config);
    buildKafkaPipeline(env, config);
    env.execute("payment-risk-job");
  }

  static void configureEnvironment(StreamExecutionEnvironment env, RiskJobConfig config) {
    env.enableCheckpointing(config.checkpointInterval().toMillis());
    env.getCheckpointConfig().setCheckpointingConsistencyMode(CheckpointingMode.AT_LEAST_ONCE);
  }

  static void buildKafkaPipeline(StreamExecutionEnvironment env, RiskJobConfig config) {
    KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers(config.kafkaBootstrapServers())
        .setTopics(config.paymentEventsTopic())
        .setGroupId(config.consumerGroup())
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .build();

    DataStream<String> rawEvents = env
        .fromSource(source, WatermarkStrategy.noWatermarks(), "payment-events-kafka-source")
        .uid("payment-events-kafka-source-v1");

    SingleOutputStreamOperator<PaymentEvent> paymentEvents = rawEvents
        .map(JsonSerde::paymentEventFromJson)
        .returns(PaymentEvent.class)
        .name("parse-payment-events")
        .uid("parse-payment-events-v1");

    DataStream<RiskDecision> decisions = PaymentRiskPipeline.decisions(paymentEvents, config);

    KafkaSink<String> decisionSink = KafkaSink.<String>builder()
        .setBootstrapServers(config.kafkaBootstrapServers())
        .setRecordSerializer(KafkaRecordSerializationSchema.builder()
            .setTopic(config.riskDecisionsTopic())
            .setValueSerializationSchema(new SimpleStringSchema())
            .build())
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();

    decisions
        .map(JsonSerde::riskDecisionToJson)
        .returns(String.class)
        .name("serialize-risk-decisions")
        .uid("serialize-risk-decisions-v1")
        .sinkTo(decisionSink)
        .name("risk-decisions-kafka-sink")
        .uid("risk-decisions-kafka-sink-v1");
  }
}
