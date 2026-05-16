package com.acme.flinkrisk.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.acme.flinkrisk.domain.EventType;
import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.domain.RiskDecisionType;
import com.acme.flinkrisk.domain.RuleHit;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class RiskScorerTest {

  @Test
  void approvesLowRiskPayment() {
    RiskScorer scorer = new RiskScorer(
        List.of(new LargeAmountRule(new BigDecimal("500.00"), 60)),
        50,
        90);

    RiskDecision decision = scorer.score(
        payment("pay-001", "acct-001", "25.00"),
        new PaymentRiskFacts(payment("pay-001", "acct-001", "25.00"), 1, new BigDecimal("25.00")),
        Instant.parse("2026-05-15T13:00:01Z"));

    assertThat(decision.decision()).isEqualTo(RiskDecisionType.APPROVE);
    assertThat(decision.score()).isZero();
    assertThat(decision.ruleHits()).isEmpty();
  }

  @Test
  void reviewsLargePayment() {
    RiskScorer scorer = new RiskScorer(
        List.of(new LargeAmountRule(new BigDecimal("500.00"), 60)),
        50,
        90);

    PaymentEvent event = payment("pay-002", "acct-001", "1250.00");
    RiskDecision decision = scorer.score(
        event,
        new PaymentRiskFacts(event, 1, new BigDecimal("1250.00")),
        Instant.parse("2026-05-15T13:00:01Z"));

    assertThat(decision.decision()).isEqualTo(RiskDecisionType.REVIEW);
    assertThat(decision.score()).isEqualTo(60);
    assertThat(decision.ruleHits()).extracting(RuleHit::ruleName).containsExactly("large-amount");
  }

  @Test
  void declinesWhenVelocityAndAmountAreBothRisky() {
    RiskScorer scorer = new RiskScorer(
        List.of(
            new LargeAmountRule(new BigDecimal("500.00"), 60),
            new VelocityRule(2, new BigDecimal("1000.00"), 50)),
        50,
        90);

    PaymentEvent event = payment("pay-003", "acct-001", "1250.00");
    RiskDecision decision = scorer.score(
        event,
        new PaymentRiskFacts(event, 3, new BigDecimal("1500.00")),
        Instant.parse("2026-05-15T13:00:01Z"));

    assertThat(decision.decision()).isEqualTo(RiskDecisionType.DECLINE);
    assertThat(decision.score()).isEqualTo(100);
    assertThat(decision.ruleHits()).extracting(RuleHit::ruleName)
        .containsExactly("large-amount", "velocity");
  }

  private static PaymentEvent payment(String paymentId, String accountId, String amount) {
    return new PaymentEvent(
        "evt-" + paymentId,
        paymentId,
        accountId,
        "card-001",
        "merchant-001",
        EventType.PAYMENT_AUTHORIZED,
        Instant.parse("2026-05-15T13:00:00Z"),
        new BigDecimal(amount),
        "USD",
        "US",
        "device-001",
        "electronics");
  }
}
