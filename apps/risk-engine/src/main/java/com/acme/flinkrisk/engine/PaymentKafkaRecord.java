package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.PaymentEvent;
import java.io.Serializable;

record PaymentKafkaRecord(
    String topic,
    int partition,
    long offset,
    long kafkaTimestamp,
    String key,
    String rawValue,
    PaymentEvent paymentEvent,
    String failureCode,
    String failureReason) implements Serializable {

  static PaymentKafkaRecord valid(
      String topic,
      int partition,
      long offset,
      long kafkaTimestamp,
      String key,
      String rawValue,
      PaymentEvent paymentEvent) {
    return new PaymentKafkaRecord(
        topic, partition, offset, kafkaTimestamp, key, rawValue, paymentEvent, null, null);
  }

  static PaymentKafkaRecord invalid(
      String topic,
      int partition,
      long offset,
      long kafkaTimestamp,
      String key,
      String rawValue,
      String failureCode,
      String failureReason) {
    return new PaymentKafkaRecord(
        topic, partition, offset, kafkaTimestamp, key, rawValue, null, failureCode, failureReason);
  }

  boolean valid() {
    return paymentEvent != null;
  }

  long eventTimestamp() {
    return valid() ? paymentEvent.eventTime().toEpochMilli() : Long.MIN_VALUE;
  }
}
