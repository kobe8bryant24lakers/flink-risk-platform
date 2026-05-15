package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.domain.RiskDecisionType;
import com.acme.flinkrisk.domain.RuleHit;
import com.acme.flinkrisk.testkit.PaymentEvents;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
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
    assertThat(decisions.getFirst().decision()).isEqualTo(RiskDecisionType.REVIEW);
    assertThat(decisions.getFirst().ruleHits()).extracting(RuleHit::ruleName).containsExactly("large-amount");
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

  private static KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision>
      harness(RiskJobConfig config) throws Exception {
    KeyedProcessOperator<String, PaymentEvent, RiskDecision> operator =
        new KeyedProcessOperator<>(new AccountRiskProcessFunction(config));
    KeyedOneInputStreamOperatorTestHarness<String, PaymentEvent, RiskDecision> harness =
        new KeyedOneInputStreamOperatorTestHarness<>(operator, PaymentEvent::accountId, Types.STRING);
    harness.open();
    return harness;
  }

  private static RiskJobConfig testConfig(int velocityMaxPayments, String velocityMaxAmount, String largeAmountThreshold) {
    return new RiskJobConfig(
        "localhost:29092",
        "payment-events",
        "risk-decisions",
        "risk-engine-test",
        Duration.ofSeconds(30),
        Duration.ofMinutes(1),
        velocityMaxPayments,
        new BigDecimal(velocityMaxAmount),
        new BigDecimal(largeAmountThreshold),
        50,
        90,
        Duration.ofSeconds(10));
  }
}
