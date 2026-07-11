package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;

public final class PaymentRiskPipeline {
  private PaymentRiskPipeline() {
  }

  public static SingleOutputStreamOperator<RiskDecision> decisions(
      DataStream<PaymentEvent> events,
      RiskJobConfig config) {
    return events
        .keyBy(PaymentEvent::accountId)
        .process(new AccountRiskProcessFunction(config))
        .name("account-risk-decisions")
        .uid("account-risk-decisions-v1");
  }
}
