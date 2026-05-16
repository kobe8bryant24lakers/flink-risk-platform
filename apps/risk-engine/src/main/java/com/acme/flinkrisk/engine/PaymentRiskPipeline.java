package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;

public final class PaymentRiskPipeline {
  private PaymentRiskPipeline() {
  }

  public static SingleOutputStreamOperator<RiskDecision> decisions(
      DataStream<PaymentEvent> events,
      RiskJobConfig config) {
    WatermarkStrategy<PaymentEvent> watermarks = WatermarkStrategy
        .<PaymentEvent>forBoundedOutOfOrderness(config.outOfOrderness())
        .withTimestampAssigner((event, previousTimestamp) -> event.eventTime().toEpochMilli());

    return events
        .assignTimestampsAndWatermarks(watermarks)
        .name("payment-event-time-watermarks")
        .uid("payment-event-time-watermarks-v1")
        .keyBy(PaymentEvent::accountId)
        .process(new AccountRiskProcessFunction(config))
        .name("account-risk-decisions")
        .uid("account-risk-decisions-v1");
  }
}
