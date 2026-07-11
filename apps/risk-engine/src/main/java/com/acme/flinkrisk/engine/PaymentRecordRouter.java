package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.DeadLetterRecord;
import com.acme.flinkrisk.domain.PaymentEvent;
import java.time.Instant;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

final class PaymentRecordRouter extends ProcessFunction<PaymentKafkaRecord, PaymentEvent> {
  static final OutputTag<DeadLetterRecord> DEAD_LETTERS = new OutputTag<>(
      "payment-events-dead-letter", TypeInformation.of(DeadLetterRecord.class));

  private static final int MAX_FAILURE_REASON_CHARACTERS = 2_048;

  private final int maxRawValueCharacters;
  private transient Counter validCounter;
  private transient Counter invalidCounter;
  private transient Counter truncatedCounter;

  PaymentRecordRouter(RiskJobConfig config) {
    this.maxRawValueCharacters = config.deadLetterMaxRawValueCharacters();
  }

  @Override
  public void open(OpenContext openContext) {
    validCounter = getRuntimeContext().getMetricGroup().counter("valid_payment_events_total");
    invalidCounter = getRuntimeContext().getMetricGroup().counter("invalid_payment_events_total");
    truncatedCounter = getRuntimeContext().getMetricGroup().counter("truncated_dead_letters_total");
  }

  @Override
  public void processElement(
      PaymentKafkaRecord record,
      Context context,
      Collector<PaymentEvent> out) {
    if (record.valid()) {
      validCounter.inc();
      out.collect(record.paymentEvent());
      return;
    }

    invalidCounter.inc();
    String rawValue = record.rawValue();
    int rawValueLength = rawValue == null ? 0 : rawValue.length();
    boolean truncated = rawValueLength > maxRawValueCharacters;
    if (truncated) {
      rawValue = rawValue.substring(0, maxRawValueCharacters);
      truncatedCounter.inc();
    }
    context.output(PaymentRecordRouter.DEAD_LETTERS, new DeadLetterRecord(
        record.topic(),
        record.partition(),
        record.offset(),
        record.kafkaTimestamp() < 0 ? null : Instant.ofEpochMilli(record.kafkaTimestamp()),
        record.key(),
        rawValue,
        rawValueLength,
        truncated,
        record.failureCode(),
        truncate(record.failureReason(), MAX_FAILURE_REASON_CHARACTERS)));
  }

  private static String truncate(String value, int maxCharacters) {
    return value == null || value.length() <= maxCharacters
        ? value
        : value.substring(0, maxCharacters);
  }
}
