package com.acme.flinkrisk.domain;

import java.io.Serializable;
import java.time.Instant;

public record RejectedPaymentEvent(
    String reasonCode,
    String reason,
    PaymentEvent event,
    Instant observedAt) implements Serializable {
}
