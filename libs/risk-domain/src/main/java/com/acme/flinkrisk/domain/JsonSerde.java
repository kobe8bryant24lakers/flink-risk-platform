package com.acme.flinkrisk.domain;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;
import java.io.UncheckedIOException;

public final class JsonSerde {
  private static final ObjectMapper MAPPER = JsonMapper.builder()
      .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
      .addModule(new JavaTimeModule())
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .build();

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
    return toJson(decision);
  }

  public static String toJson(Object value) {
    try {
      return MAPPER.writeValueAsString(value);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to write JSON", e);
    }
  }
}
