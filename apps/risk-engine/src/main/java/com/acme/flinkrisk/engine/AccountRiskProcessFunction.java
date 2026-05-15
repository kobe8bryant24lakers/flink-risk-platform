package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.rules.LargeAmountRule;
import com.acme.flinkrisk.rules.PaymentRiskFacts;
import com.acme.flinkrisk.rules.RiskScorer;
import com.acme.flinkrisk.rules.VelocityRule;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class AccountRiskProcessFunction extends KeyedProcessFunction<String, PaymentEvent, RiskDecision> {
  private final RiskJobConfig config;
  private transient ValueState<Integer> paymentsInWindow;
  private transient ValueState<BigDecimal> amountInWindow;
  private transient ValueState<Long> windowEndState;
  private transient RiskScorer scorer;

  public AccountRiskProcessFunction(RiskJobConfig config) {
    this.config = config;
  }

  @Override
  public void open(OpenContext openContext) {
    paymentsInWindow = getRuntimeContext().getState(
        new ValueStateDescriptor<>("payments-in-window", Integer.class));
    amountInWindow = getRuntimeContext().getState(
        new ValueStateDescriptor<>("amount-in-window", BigDecimal.class));
    windowEndState = getRuntimeContext().getState(
        new ValueStateDescriptor<>("window-end", Long.class));
    scorer = new RiskScorer(
        List.of(
            new LargeAmountRule(config.largeAmountThreshold(), 60),
            new VelocityRule(config.velocityMaxPayments(), config.velocityMaxAmount(), 50)),
        config.reviewThreshold(),
        config.declineThreshold());
  }

  @Override
  public void processElement(PaymentEvent event, Context context, Collector<RiskDecision> out) throws Exception {
    long eventTimeMillis = event.eventTime().toEpochMilli();
    long windowEnd = windowEndFor(eventTimeMillis);
    Long activeWindowEnd = windowEndState.value();
    if (activeWindowEnd == null || activeWindowEnd.longValue() != windowEnd) {
      paymentsInWindow.update(0);
      amountInWindow.update(BigDecimal.ZERO);
      windowEndState.update(windowEnd);
      context.timerService().registerEventTimeTimer(windowEnd);
    }

    int updatedCount = valueOrZero(paymentsInWindow.value()) + 1;
    BigDecimal updatedAmount = valueOrZero(amountInWindow.value()).add(event.amount());
    paymentsInWindow.update(updatedCount);
    amountInWindow.update(updatedAmount);

    PaymentRiskFacts facts = new PaymentRiskFacts(event, updatedCount, updatedAmount);
    out.collect(scorer.score(event, facts, Instant.ofEpochMilli(eventTimeMillis)));
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<RiskDecision> out) throws Exception {
    Long activeWindowEnd = windowEndState.value();
    if (activeWindowEnd != null && activeWindowEnd.longValue() == timestamp) {
      paymentsInWindow.clear();
      amountInWindow.clear();
      windowEndState.clear();
    }
  }

  private long windowEndFor(long eventTimeMillis) {
    long windowMillis = config.velocityWindow().toMillis();
    return ((eventTimeMillis / windowMillis) + 1) * windowMillis;
  }

  private static int valueOrZero(Integer value) {
    return value == null ? 0 : value;
  }

  private static BigDecimal valueOrZero(BigDecimal value) {
    return value == null ? BigDecimal.ZERO : value;
  }
}
