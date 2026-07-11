package com.acme.flinkrisk.engine;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.TimestampAssigner;
import org.apache.flink.api.common.eventtime.TimestampAssignerSupplier;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.util.clock.RelativeClock;

final class PaymentRecordWatermarkStrategy implements WatermarkStrategy<PaymentKafkaRecord> {
  private final Duration outOfOrderness;
  private final Duration idleness;

  PaymentRecordWatermarkStrategy(Duration outOfOrderness, Duration idleness) {
    this.outOfOrderness = outOfOrderness;
    this.idleness = idleness;
  }

  @Override
  public TimestampAssigner<PaymentKafkaRecord> createTimestampAssigner(
      TimestampAssignerSupplier.Context context) {
    return (record, previousTimestamp) -> record.eventTimestamp();
  }

  @Override
  public WatermarkGenerator<PaymentKafkaRecord> createWatermarkGenerator(
      WatermarkGeneratorSupplier.Context context) {
    return new ValidPaymentWatermarkGenerator(
        outOfOrderness.toMillis(),
        idleness.toMillis(),
        context.getInputActivityClock());
  }

  private static final class ValidPaymentWatermarkGenerator
      implements WatermarkGenerator<PaymentKafkaRecord> {
    private final long outOfOrdernessMillis;
    private final long idleTimeoutMillis;
    private final RelativeClock clock;
    private long maxTimestamp;
    private long lastValidEventMillis;
    private boolean idle;

    private ValidPaymentWatermarkGenerator(
        long outOfOrdernessMillis,
        long idleTimeoutMillis,
        RelativeClock clock) {
      this.outOfOrdernessMillis = outOfOrdernessMillis;
      this.idleTimeoutMillis = idleTimeoutMillis;
      this.clock = clock;
      this.maxTimestamp = Long.MIN_VALUE + outOfOrdernessMillis + 1;
      this.lastValidEventMillis = clock.relativeTimeMillis();
    }

    @Override
    public void onEvent(PaymentKafkaRecord record, long eventTimestamp, WatermarkOutput output) {
      if (!record.valid()) {
        return;
      }

      maxTimestamp = Math.max(maxTimestamp, eventTimestamp);
      lastValidEventMillis = clock.relativeTimeMillis();
      if (idle) {
        output.markActive();
        idle = false;
      }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      if (clock.relativeTimeMillis() - lastValidEventMillis >= idleTimeoutMillis) {
        if (!idle) {
          output.markIdle();
          idle = true;
        }
        return;
      }

      output.emitWatermark(new Watermark(maxTimestamp - outOfOrdernessMillis - 1));
    }
  }
}
