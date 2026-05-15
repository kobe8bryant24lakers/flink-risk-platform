package com.acme.flinkrisk.testkit;

import com.acme.flinkrisk.domain.EventType;
import com.acme.flinkrisk.domain.PaymentEvent;
import java.math.BigDecimal;
import java.time.Instant;

public final class PaymentEvents {
  private PaymentEvents() {
  }

  public static PaymentEvent authorized(String paymentId, String accountId, String amount, Instant eventTime) {
    return new PaymentEvent(
        "evt-" + paymentId,
        paymentId,
        accountId,
        "card-" + accountId,
        "merchant-001",
        EventType.PAYMENT_AUTHORIZED,
        eventTime,
        new BigDecimal(amount),
        "USD",
        "US",
        "device-" + accountId,
        "electronics");
  }
}
