package com.acme.flinkrisk.domain;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

public record PaymentEvent(
    String eventId,
    String paymentId,
    String accountId,
    String cardId,
    String merchantId,
    EventType eventType,
    Instant eventTime,
    BigDecimal amount,
    String currency,
    String country,
    String deviceId,
    String merchantCategory) implements Serializable {
}
