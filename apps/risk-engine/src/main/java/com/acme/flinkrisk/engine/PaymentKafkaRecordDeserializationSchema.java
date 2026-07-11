package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.EventType;
import com.acme.flinkrisk.domain.JsonSerde;
import com.acme.flinkrisk.domain.PaymentEvent;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

final class PaymentKafkaRecordDeserializationSchema
    implements KafkaRecordDeserializationSchema<PaymentKafkaRecord> {

  private final String riskCurrency;

  PaymentKafkaRecordDeserializationSchema(RiskJobConfig config) {
    this.riskCurrency = config.riskCurrency();
  }

  @Override
  public void deserialize(
      ConsumerRecord<byte[], byte[]> source,
      Collector<PaymentKafkaRecord> out) throws IOException {
    String key = decode(source.key());
    String rawValue = decode(source.value());
    if (rawValue == null) {
      out.collect(invalid(source, key, null, "INVALID_JSON", "Kafka record value is null"));
      return;
    }

    PaymentEvent event;
    try {
      event = JsonSerde.paymentEventFromJson(rawValue);
    } catch (RuntimeException e) {
      out.collect(invalid(source, key, rawValue, "INVALID_JSON", failureMessage(e)));
      return;
    }

    String validationFailure = validate(event);
    if (validationFailure != null) {
      out.collect(invalid(source, key, rawValue, "INVALID_EVENT", validationFailure));
      return;
    }

    out.collect(PaymentKafkaRecord.valid(
        source.topic(),
        source.partition(),
        source.offset(),
        source.timestamp(),
        key,
        rawValue,
        event));
  }

  @Override
  public TypeInformation<PaymentKafkaRecord> getProducedType() {
    return TypeInformation.of(PaymentKafkaRecord.class);
  }

  private String validate(PaymentEvent event) {
    if (event == null) {
      return "event must not be null";
    }
    if (isBlank(event.eventId())) {
      return "eventId must not be blank";
    }
    if (isBlank(event.paymentId())) {
      return "paymentId must not be blank";
    }
    if (isBlank(event.accountId())) {
      return "accountId must not be blank";
    }
    if (isBlank(event.cardId())) {
      return "cardId must not be blank";
    }
    if (isBlank(event.merchantId())) {
      return "merchantId must not be blank";
    }
    if (event.eventType() != EventType.PAYMENT_AUTHORIZED) {
      return "eventType must be PAYMENT_AUTHORIZED";
    }
    if (event.eventTime() == null) {
      return "eventTime must not be null";
    }
    if (event.amount() == null || event.amount().signum() <= 0) {
      return "amount must be greater than zero";
    }
    if (isBlank(event.currency()) || !riskCurrency.equalsIgnoreCase(event.currency())) {
      return "currency must equal configured risk currency " + riskCurrency;
    }
    return null;
  }

  private static PaymentKafkaRecord invalid(
      ConsumerRecord<byte[], byte[]> source,
      String key,
      String rawValue,
      String failureCode,
      String failureReason) {
    return PaymentKafkaRecord.invalid(
        source.topic(),
        source.partition(),
        source.offset(),
        source.timestamp(),
        key,
        rawValue,
        failureCode,
        failureReason);
  }

  private static String decode(byte[] value) {
    return value == null ? null : new String(value, StandardCharsets.UTF_8);
  }

  private static boolean isBlank(String value) {
    return value == null || value.isBlank();
  }

  private static String failureMessage(RuntimeException failure) {
    Throwable cause = failure;
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    String message = cause.getMessage();
    return message == null || message.isBlank() ? failure.getClass().getSimpleName() : message;
  }
}
