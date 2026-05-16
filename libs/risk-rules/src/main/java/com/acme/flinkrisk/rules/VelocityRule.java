package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.RuleHit;
import java.math.BigDecimal;
import java.util.List;

public final class VelocityRule implements RiskRule {
  private final int maxPaymentsInWindow;
  private final BigDecimal maxAmountInWindow;
  private final int score;

  public VelocityRule(int maxPaymentsInWindow, BigDecimal maxAmountInWindow, int score) {
    this.maxPaymentsInWindow = maxPaymentsInWindow;
    this.maxAmountInWindow = maxAmountInWindow;
    this.score = score;
  }

  @Override
  public List<RuleHit> evaluate(PaymentRiskFacts facts) {
    boolean tooManyPayments = facts.paymentsInWindow() > maxPaymentsInWindow;
    boolean tooMuchAmount = facts.amountInWindow().compareTo(maxAmountInWindow) > 0;
    if (!tooManyPayments && !tooMuchAmount) {
      return List.of();
    }
    return List.of(new RuleHit(
        "velocity",
        score,
        "window has " + facts.paymentsInWindow()
            + " payments and amount " + facts.amountInWindow()));
  }
}
