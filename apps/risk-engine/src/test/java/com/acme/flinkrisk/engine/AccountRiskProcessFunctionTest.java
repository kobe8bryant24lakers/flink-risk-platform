package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RejectedPaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.domain.RiskDecisionType;
import com.acme.flinkrisk.domain.RuleHit;
import com.acme.flinkrisk.testkit.PaymentEvents;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.runtime.checkpoint.OperatorSubtaskState;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class AccountRiskProcessFunctionTest {

  @Test
  void emitsReviewForLargePayment() throws Exception {
    RiskJobConfig config = testConfig(3, "1000.00", "500.00");
    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> harness = harness(config);

    harness.processElement(
        PaymentEvents.authorized("pay-001", "acct-001", "750.00", Instant.parse("2026-05-15T13:00:00Z")),
        Instant.parse("2026-05-15T13:00:00Z").toEpochMilli());

    List<RiskDecision> decisions = harness.extractOutputValues();
    assertThat(decisions).hasSize(1);
    assertThat(decisions.get(0).decision()).isEqualTo(RiskDecisionType.REVIEW);
    assertThat(decisions.get(0).ruleHits()).extracting(RuleHit::ruleName).containsExactly("large-amount");
  }

  @Test
  void emitsDeclineWhenVelocityAndLargeAmountRulesHitTogether() throws Exception {
    RiskJobConfig config = testConfig(1, "1000.00", "500.00");
    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> harness = harness(config);

    harness.processElement(
        PaymentEvents.authorized("pay-001", "acct-001", "100.00", Instant.parse("2026-05-15T13:00:00Z")),
        Instant.parse("2026-05-15T13:00:00Z").toEpochMilli());
    harness.processElement(
        PaymentEvents.authorized("pay-002", "acct-001", "1250.00", Instant.parse("2026-05-15T13:00:10Z")),
        Instant.parse("2026-05-15T13:00:10Z").toEpochMilli());

    RiskDecision secondDecision = harness.extractOutputValues().get(1);
    assertThat(secondDecision.decision()).isEqualTo(RiskDecisionType.DECLINE);
    assertThat(secondDecision.ruleHits()).extracting(RuleHit::ruleName)
        .containsExactly("large-amount", "velocity");
  }

  @Test
  void keepsIndependentWindowStateWhenEventsArriveOutOfOrder() throws Exception {
    RiskJobConfig config = testConfig(1, "1000.00", "500.00");
    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> harness = harness(config);

    harness.processElement(
        PaymentEvents.authorized("pay-001", "acct-001", "100.00", Instant.parse("2026-05-15T13:01:05Z")),
        Instant.parse("2026-05-15T13:01:05Z").toEpochMilli());
    harness.processElement(
        PaymentEvents.authorized("pay-002", "acct-001", "100.00", Instant.parse("2026-05-15T13:00:50Z")),
        Instant.parse("2026-05-15T13:00:50Z").toEpochMilli());
    harness.processElement(
        PaymentEvents.authorized("pay-003", "acct-001", "100.00", Instant.parse("2026-05-15T13:01:10Z")),
        Instant.parse("2026-05-15T13:01:10Z").toEpochMilli());

    RiskDecision thirdDecision = harness.extractOutputValues().get(2);
    assertThat(thirdDecision.ruleHits()).extracting(RuleHit::ruleName).containsExactly("velocity");
  }

  @Test
  void routesEventsBehindTheWatermarkToLateOutput() throws Exception {
    RiskJobConfig config = testConfig(3, "1000.00", "500.00");
    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> harness = harness(config);

    harness.processWatermark(new Watermark(Instant.parse("2026-05-15T13:01:00Z").toEpochMilli()));
    harness.processElement(
        PaymentEvents.authorized("pay-late", "acct-001", "100.00", Instant.parse("2026-05-15T13:00:50Z")),
        Instant.parse("2026-05-15T13:00:50Z").toEpochMilli());

    assertThat(harness.extractOutputValues()).isEmpty();
    assertThat(sideOutputValues(harness, AccountRiskProcessFunction.LATE_EVENTS))
        .singleElement()
        .extracting(RejectedPaymentEvent::reasonCode)
        .isEqualTo("LATE_EVENT");
  }

  @Test
  void suppressesDuplicateEventIds() throws Exception {
    RiskJobConfig config = testConfig(3, "1000.00", "500.00");
    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> harness = harness(config);
    PaymentEvent event = PaymentEvents.authorized(
        "pay-duplicate", "acct-001", "100.00", Instant.parse("2026-05-15T13:00:10Z"));

    harness.processElement(event, event.eventTime().toEpochMilli());
    harness.processElement(event, event.eventTime().toEpochMilli());

    assertThat(harness.extractOutputValues()).hasSize(1);
    assertThat(sideOutputValues(harness, AccountRiskProcessFunction.DUPLICATE_EVENTS))
        .singleElement()
        .extracting(RejectedPaymentEvent::reasonCode)
        .isEqualTo("DUPLICATE_EVENT");
  }

  @Test
  void restoresWindowStateFromCheckpoint() throws Exception {
    RiskJobConfig config = testConfig(1, "1000.00", "500.00");
    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> original = harness(config);
    PaymentEvent first = PaymentEvents.authorized(
        "pay-001", "acct-001", "100.00", Instant.parse("2026-05-15T13:00:00Z"));
    original.processElement(first, first.eventTime().toEpochMilli());

    OperatorSubtaskState checkpoint = original.snapshot(1L, 1L);
    original.close();

    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> restored =
        createHarness(config);
    restored.initializeState(checkpoint);
    restored.open();
    restored.processElement(first, first.eventTime().toEpochMilli());
    PaymentEvent second = PaymentEvents.authorized(
        "pay-002", "acct-001", "100.00", Instant.parse("2026-05-15T13:00:10Z"));
    restored.processElement(second, second.eventTime().toEpochMilli());

    assertThat(sideOutputValues(restored, AccountRiskProcessFunction.DUPLICATE_EVENTS)).hasSize(1);
    RiskDecision restoredDecision = restored.extractOutputValues().get(0);
    assertThat(restoredDecision.ruleHits())
        .extracting(RuleHit::ruleName)
        .containsExactly("velocity");
    restored.close();
  }

  private static KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision>
      harness(RiskJobConfig config) throws Exception {
    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> harness =
        createHarness(config);
    harness.open();
    return harness;
  }

  private static KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision>
      createHarness(RiskJobConfig config) throws Exception {
    KeyedProcessOperator<String, PaymentEvent, RiskDecision> operator =
        new KeyedProcessOperator<>(new AccountRiskProcessFunction(config));
    return new KeyedOneInputStreamOperatorTestHarness<>(
        operator, PaymentEvent::accountId, Types.STRING);
  }

  private static RiskJobConfig testConfig(int velocityMaxPayments, String velocityMaxAmount, String largeAmountThreshold) {
    return RiskJobConfig.from(Map.of(
        "risk.velocity.max-payments", Integer.toString(velocityMaxPayments),
        "risk.velocity.max-amount", velocityMaxAmount,
        "risk.large-amount-threshold", largeAmountThreshold));
  }

  private static List<RejectedPaymentEvent> sideOutputValues(
      KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> harness,
      org.apache.flink.util.OutputTag<RejectedPaymentEvent> outputTag) {
    return harness.getSideOutput(outputTag).stream()
        .map(StreamRecord::getValue)
        .toList();
  }
}
