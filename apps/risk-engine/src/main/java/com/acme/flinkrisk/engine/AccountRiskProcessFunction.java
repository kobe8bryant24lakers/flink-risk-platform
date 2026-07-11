package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RejectedPaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.rules.LargeAmountRule;
import com.acme.flinkrisk.rules.PaymentRiskFacts;
import com.acme.flinkrisk.rules.RiskScorer;
import com.acme.flinkrisk.rules.VelocityRule;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public final class AccountRiskProcessFunction extends KeyedProcessFunction<String, PaymentEvent, RiskDecision> {
  static final OutputTag<RejectedPaymentEvent> LATE_EVENTS = new OutputTag<>(
      "late-payment-events", TypeInformation.of(RejectedPaymentEvent.class));
  static final OutputTag<RejectedPaymentEvent> DUPLICATE_EVENTS = new OutputTag<>(
      "duplicate-payment-events", TypeInformation.of(RejectedPaymentEvent.class));

  private final RiskJobConfig config;
  private transient MapState<Long, WindowAccumulator> windows;
  private transient MapState<String, Long> seenEventIds;
  private transient RiskScorer scorer;
  private transient Counter decisionCounter;
  private transient Counter duplicateCounter;
  private transient Counter lateCounter;

  public AccountRiskProcessFunction(RiskJobConfig config) {
    this.config = config;
  }

  @Override
  public void open(OpenContext openContext) {
    windows = getRuntimeContext().getMapState(new MapStateDescriptor<>(
        "velocity-windows-v2",
        Types.LONG,
        TypeInformation.of(WindowAccumulator.class)));

    MapStateDescriptor<String, Long> seenEventIdsDescriptor =
        new MapStateDescriptor<>("seen-event-ids-v1", Types.STRING, Types.LONG);
    seenEventIdsDescriptor.enableTimeToLive(StateTtlConfig
        .newBuilder(config.dedupRetention())
        .updateTtlOnCreateAndWrite()
        .neverReturnExpired()
        .build());
    seenEventIds = getRuntimeContext().getMapState(seenEventIdsDescriptor);

    scorer = new RiskScorer(
        List.of(
            new LargeAmountRule(config.largeAmountThreshold(), 60),
            new VelocityRule(config.velocityMaxPayments(), config.velocityMaxAmount(), 50)),
        config.reviewThreshold(),
        config.declineThreshold());

    decisionCounter = getRuntimeContext().getMetricGroup().counter("risk_decisions_total");
    duplicateCounter = getRuntimeContext().getMetricGroup().counter("duplicate_events_total");
    lateCounter = getRuntimeContext().getMetricGroup().counter("late_events_total");
  }

  @Override
  public void processElement(PaymentEvent event, Context context, Collector<RiskDecision> out) throws Exception {
    long eventTimeMillis = event.eventTime().toEpochMilli();
    long currentWatermark = context.timerService().currentWatermark();
    if (eventTimeMillis <= currentWatermark) {
      lateCounter.inc();
      context.output(LATE_EVENTS, new RejectedPaymentEvent(
          "LATE_EVENT",
          "event time is not greater than the current watermark " + currentWatermark,
          event,
          observedAt(context)));
      return;
    }

    if (seenEventIds.get(event.eventId()) != null) {
      duplicateCounter.inc();
      context.output(DUPLICATE_EVENTS, new RejectedPaymentEvent(
          "DUPLICATE_EVENT",
          "eventId has already been processed",
          event,
          observedAt(context)));
      return;
    }
    seenEventIds.put(event.eventId(), eventTimeMillis);

    long windowEnd = windowEndFor(eventTimeMillis);
    WindowAccumulator accumulator = windows.get(windowEnd);
    if (accumulator == null) {
      accumulator = WindowAccumulator.empty();
      context.timerService().registerEventTimeTimer(windowEnd);
    }
    WindowAccumulator updated = accumulator.add(event.amount());
    windows.put(windowEnd, updated);

    PaymentRiskFacts facts = new PaymentRiskFacts(event, updated.paymentCount(), updated.amount());
    out.collect(scorer.score(event, facts, observedAt(context)));
    decisionCounter.inc();
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext context, Collector<RiskDecision> out) throws Exception {
    windows.remove(timestamp);
  }

  private long windowEndFor(long eventTimeMillis) {
    long windowMillis = config.velocityWindow().toMillis();
    long windowNumber = Math.floorDiv(eventTimeMillis, windowMillis);
    return Math.multiplyExact(Math.addExact(windowNumber, 1), windowMillis);
  }

  private static Instant observedAt(Context context) {
    return Instant.ofEpochMilli(context.timerService().currentProcessingTime());
  }

  public static final class WindowAccumulator implements Serializable {
    private int paymentCount;
    private BigDecimal amount;

    public WindowAccumulator() {
      this(0, BigDecimal.ZERO);
    }

    private WindowAccumulator(int paymentCount, BigDecimal amount) {
      this.paymentCount = paymentCount;
      this.amount = amount;
    }

    private static WindowAccumulator empty() {
      return new WindowAccumulator(0, BigDecimal.ZERO);
    }

    private WindowAccumulator add(BigDecimal paymentAmount) {
      return new WindowAccumulator(paymentCount + 1, amount.add(paymentAmount));
    }

    public int getPaymentCount() {
      return paymentCount;
    }

    public void setPaymentCount(int paymentCount) {
      this.paymentCount = paymentCount;
    }

    public BigDecimal getAmount() {
      return amount;
    }

    public void setAmount(BigDecimal amount) {
      this.amount = amount;
    }

    private int paymentCount() {
      return paymentCount;
    }

    private BigDecimal amount() {
      return amount;
    }
  }
}
