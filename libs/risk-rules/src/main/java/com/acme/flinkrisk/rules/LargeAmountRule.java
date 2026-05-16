package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.RuleHit;
import java.math.BigDecimal;
import java.util.List;

public final class LargeAmountRule implements RiskRule {
  private final BigDecimal threshold;
  private final int score;

  public LargeAmountRule(BigDecimal threshold, int score) {
    this.threshold = threshold;
    this.score = score;
  }

  @Override
  public List<RuleHit> evaluate(PaymentRiskFacts facts) {
    BigDecimal amount = facts.event().amount();
    if (amount.compareTo(threshold) <= 0) {
      return List.of();
    }
    return List.of(new RuleHit(
        "large-amount",
        score,
        "amount " + amount + " exceeds threshold " + threshold));
  }
}
