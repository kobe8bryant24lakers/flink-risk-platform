package com.acme.flinkrisk.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class JsonSerdeTest {

  @Test
  void parsesPaymentEventJson() {
    String json = """
        {
          "eventId": "evt-001",
          "paymentId": "pay-001",
          "accountId": "acct-001",
          "cardId": "card-001",
          "merchantId": "m-001",
          "eventType": "PAYMENT_AUTHORIZED",
          "eventTime": "2026-05-15T13:00:00Z",
          "amount": 125.50,
          "currency": "USD",
          "country": "US",
          "deviceId": "device-001",
          "merchantCategory": "electronics"
        }
        """;

    PaymentEvent event = JsonSerde.paymentEventFromJson(json);

    assertThat(event.eventId()).isEqualTo("evt-001");
    assertThat(event.eventType()).isEqualTo(EventType.PAYMENT_AUTHORIZED);
    assertThat(event.eventTime()).isEqualTo(Instant.parse("2026-05-15T13:00:00Z"));
    assertThat(event.amount()).isEqualByComparingTo(new BigDecimal("125.50"));
  }

  @Test
  void writesRiskDecisionJson() {
    RiskDecision decision = new RiskDecision(
        "evt-001",
        "pay-001",
        "acct-001",
        RiskDecisionType.REVIEW,
        65,
        List.of(new RuleHit("large-amount", 65, "amount 1250.00 exceeds threshold 500.00")),
        Instant.parse("2026-05-15T13:00:01Z"));

    String json = JsonSerde.riskDecisionToJson(decision);

    assertThat(json).contains("\"decision\":\"REVIEW\"");
    assertThat(json).contains("\"ruleName\":\"large-amount\"");
  }
}
