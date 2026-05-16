package com.acme.flinkrisk.domain;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.io.UncheckedIOException;

public final class JsonSerde {
  private static final ObjectMapper MAPPER = new ObjectMapper()
      .registerModule(new JavaTimeModule())
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

  private JsonSerde() {
  }

  public static PaymentEvent paymentEventFromJson(String json) {
    try {
      return MAPPER.readValue(json, PaymentEvent.class);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to parse payment event JSON", e);
    }
  }

  public static String riskDecisionToJson(RiskDecision decision) {
    try {
      return MAPPER.writeValueAsString(decision);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write risk decision JSON", e);
    }
  }
}
