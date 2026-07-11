package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.testkit.PaymentEvents;
import java.time.Duration;
import java.time.Instant;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkGeneratorSupplier;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.util.clock.RelativeClock;
import org.junit.jupiter.api.Test;

class PaymentRecordWatermarkStrategyTest {

  @Test
  void invalidTrafficDoesNotAdvanceOrKeepWatermarksActive() {
    MutableClock clock = new MutableClock();
    PaymentRecordWatermarkStrategy strategy =
        new PaymentRecordWatermarkStrategy(Duration.ofSeconds(30), Duration.ofMinutes(1));
    WatermarkGenerator<PaymentKafkaRecord> generator =
        strategy.createWatermarkGenerator(context(clock));
    CapturingOutput output = new CapturingOutput();
    PaymentKafkaRecord invalid = PaymentKafkaRecord.invalid(
        "payment-events", 0, 1L, 999_999L, null, "bad", "INVALID_JSON", "bad JSON");

    generator.onEvent(invalid, invalid.eventTimestamp(), output);
    generator.onPeriodicEmit(output);
    assertThat(output.watermark).isEqualTo(Long.MIN_VALUE);

    clock.millis = Duration.ofMinutes(1).toMillis();
    generator.onEvent(invalid, invalid.eventTimestamp(), output);
    generator.onPeriodicEmit(output);
    assertThat(output.idle).isTrue();

    PaymentEvent event = PaymentEvents.authorized(
        "pay-1", "acct-1", "100.00", Instant.ofEpochMilli(100_000L));
    PaymentKafkaRecord valid = PaymentKafkaRecord.valid(
        "payment-events", 0, 2L, 1_000_000L, "acct-1", "{}", event);
    long eventTimestamp = strategy.createTimestampAssigner(null).extractTimestamp(valid, -1L);
    generator.onEvent(valid, eventTimestamp, output);
    generator.onPeriodicEmit(output);

    assertThat(output.idle).isFalse();
    assertThat(output.watermark).isEqualTo(69_999L);
  }

  private static WatermarkGeneratorSupplier.Context context(RelativeClock clock) {
    return new WatermarkGeneratorSupplier.Context() {
      @Override
      public MetricGroup getMetricGroup() {
        return null;
      }

      @Override
      public RelativeClock getInputActivityClock() {
        return clock;
      }
    };
  }

  private static final class MutableClock implements RelativeClock {
    private long millis;

    @Override
    public long relativeTimeMillis() {
      return millis;
    }

    @Override
    public long relativeTimeNanos() {
      return Duration.ofMillis(millis).toNanos();
    }
  }

  private static final class CapturingOutput implements WatermarkOutput {
    private long watermark;
    private boolean idle;

    @Override
    public void emitWatermark(Watermark watermark) {
      this.watermark = watermark.getTimestamp();
    }

    @Override
    public void markIdle() {
      idle = true;
    }

    @Override
    public void markActive() {
      idle = false;
    }
  }
}
