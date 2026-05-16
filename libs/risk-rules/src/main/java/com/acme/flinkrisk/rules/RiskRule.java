package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.RuleHit;
import java.io.Serializable;
import java.util.List;

public interface RiskRule extends Serializable {
  List<RuleHit> evaluate(PaymentRiskFacts facts);
}
