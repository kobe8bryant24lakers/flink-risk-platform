package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.domain.RiskDecisionType;
import com.acme.flinkrisk.domain.RuleHit;
import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public final class RiskScorer implements Serializable {
  private final List<RiskRule> rules;
  private final int reviewThreshold;
  private final int declineThreshold;

  public RiskScorer(List<RiskRule> rules, int reviewThreshold, int declineThreshold) {
    this.rules = List.copyOf(rules);
    this.reviewThreshold = reviewThreshold;
    this.declineThreshold = declineThreshold;
  }

  public RiskDecision score(PaymentEvent event, PaymentRiskFacts facts, Instant evaluatedAt) {
    List<RuleHit> hits = new ArrayList<>();
    for (RiskRule rule : rules) {
      hits.addAll(rule.evaluate(facts));
    }

    int cappedScore = Math.min(100, hits.stream().mapToInt(RuleHit::score).sum());
    RiskDecisionType decision = decisionFor(cappedScore);

    return new RiskDecision(
        event.eventId(),
        event.paymentId(),
        event.accountId(),
        decision,
        cappedScore,
        List.copyOf(hits),
        evaluatedAt);
  }

  private RiskDecisionType decisionFor(int score) {
    if (score >= declineThreshold) {
      return RiskDecisionType.DECLINE;
    }
    if (score >= reviewThreshold) {
      return RiskDecisionType.REVIEW;
    }
    return RiskDecisionType.APPROVE;
  }
}
