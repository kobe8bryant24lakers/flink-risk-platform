package com.acme.flinkrisk.domain;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;

public record RiskDecision(
    String eventId,
    String paymentId,
    String accountId,
    RiskDecisionType decision,
    int score,
    List<RuleHit> ruleHits,
    Instant evaluatedAt) implements Serializable {
}
