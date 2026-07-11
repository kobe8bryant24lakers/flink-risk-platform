package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class PaymentKafkaRecordDeserializationSchemaTest {

  @Test
  void convertsInvalidJsonToADeadLetterCandidate() throws Exception {
    PaymentKafkaRecordDeserializationSchema schema =
        new PaymentKafkaRecordDeserializationSchema(RiskJobConfig.localDefaults());

    PaymentKafkaRecord result = deserialize(schema, "not-json");

    assertThat(result.valid()).isFalse();
    assertThat(result.failureCode()).isEqualTo("INVALID_JSON");
    assertThat(result.rawValue()).isEqualTo("not-json");
  }

  @Test
  void rejectsEventsOutsideTheConfiguredCurrency() throws Exception {
    PaymentKafkaRecordDeserializationSchema schema =
        new PaymentKafkaRecordDeserializationSchema(RiskJobConfig.localDefaults());
    String json = """
        {"eventId":"evt-1","paymentId":"pay-1","accountId":"acct-1","cardId":"card-1",
         "merchantId":"merchant-1","eventType":"PAYMENT_AUTHORIZED","eventTime":"2026-05-15T13:00:00Z",
         "amount":100.00,"currency":"EUR","country":"DE","deviceId":"device-1",
         "merchantCategory":"grocery"}
        """;

    PaymentKafkaRecord result = deserialize(schema, json);

    assertThat(result.valid()).isFalse();
    assertThat(result.failureCode()).isEqualTo("INVALID_EVENT");
    assertThat(result.failureReason()).contains("currency");
  }

  @Test
  void rejectsDuplicateJsonFields() throws Exception {
    PaymentKafkaRecordDeserializationSchema schema =
        new PaymentKafkaRecordDeserializationSchema(RiskJobConfig.localDefaults());
    String json = """
        {"eventId":"evt-1","eventId":"evt-2","paymentId":"pay-1","accountId":"acct-1",
         "cardId":"card-1","merchantId":"merchant-1","eventType":"PAYMENT_AUTHORIZED",
         "eventTime":"2026-05-15T13:00:00Z","amount":100.00,"currency":"USD"}
        """;

    PaymentKafkaRecord result = deserialize(schema, json);

    assertThat(result.valid()).isFalse();
    assertThat(result.failureCode()).isEqualTo("INVALID_JSON");
  }

  private static PaymentKafkaRecord deserialize(
      PaymentKafkaRecordDeserializationSchema schema,
      String value) throws Exception {
    ConsumerRecord<byte[], byte[]> source = new ConsumerRecord<>(
        "payment-events", 1, 42L,
        "acct-1".getBytes(StandardCharsets.UTF_8),
        value.getBytes(StandardCharsets.UTF_8));
    List<PaymentKafkaRecord> output = new ArrayList<>();
    schema.deserialize(source, new ListCollector<>(output));
    return output.get(0);
  }

  private record ListCollector<T>(List<T> values) implements Collector<T> {
    @Override
    public void collect(T record) {
      values.add(record);
    }

    @Override
    public void close() {
    }
  }
}
