package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.acme.flinkrisk.domain.DeadLetterRecord;
import com.acme.flinkrisk.domain.PaymentEvent;
import java.util.Map;
import org.apache.flink.streaming.api.operators.ProcessOperator;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class PaymentRecordRouterTest {

  @Test
  void truncatesOversizedDeadLetterValues() throws Exception {
    RiskJobConfig config = RiskJobConfig.from(Map.of(
        "dead-letter.max-raw-value-characters", "3"));
    ProcessOperator<PaymentKafkaRecord, PaymentEvent> operator =
        new ProcessOperator<>(new PaymentRecordRouter(config));
    OneInputStreamOperatorTestHarness<PaymentKafkaRecord, PaymentEvent> harness =
        new OneInputStreamOperatorTestHarness<>(operator);
    harness.open();

    PaymentKafkaRecord invalid = PaymentKafkaRecord.invalid(
        "payment-events", 1, 42L, 100L, "acct-1", "abcdef", "INVALID_JSON", "bad JSON");
    harness.processElement(new StreamRecord<>(invalid));

    DeadLetterRecord deadLetter = harness
        .getSideOutput(PaymentRecordRouter.DEAD_LETTERS)
        .stream()
        .map(StreamRecord::getValue)
        .findFirst()
        .orElseThrow();
    assertThat(deadLetter.rawValue()).isEqualTo("abc");
    assertThat(deadLetter.rawValueLength()).isEqualTo(6);
    assertThat(deadLetter.rawValueTruncated()).isTrue();
    harness.close();
  }
}
