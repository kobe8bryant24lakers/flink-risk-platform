package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.JsonSerde;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.function.Function;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

final class JsonKafkaRecordSerializationSchema<T> implements KafkaRecordSerializationSchema<T> {
  private final String topic;
  private final SerializableFunction<T, String> keyExtractor;

  JsonKafkaRecordSerializationSchema(
      String topic,
      SerializableFunction<T, String> keyExtractor) {
    this.topic = topic;
    this.keyExtractor = keyExtractor;
  }

  @Override
  public ProducerRecord<byte[], byte[]> serialize(
      T element,
      KafkaSinkContext context,
      Long timestamp) {
    String key = keyExtractor.apply(element);
    return new ProducerRecord<>(
        topic,
        key == null ? null : key.getBytes(StandardCharsets.UTF_8),
        JsonSerde.toJson(element).getBytes(StandardCharsets.UTF_8));
  }

  @FunctionalInterface
  interface SerializableFunction<T, R> extends Function<T, R>, Serializable {
  }
}
