package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.PaymentEvent;
import java.io.Serializable;
import java.math.BigDecimal;

public record PaymentRiskFacts(
    PaymentEvent event,
    int paymentsInWindow,
    BigDecimal amountInWindow) implements Serializable {
}
