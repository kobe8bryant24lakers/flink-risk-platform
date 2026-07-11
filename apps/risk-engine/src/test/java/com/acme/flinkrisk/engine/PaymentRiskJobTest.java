package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThatCode;

import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

class PaymentRiskJobTest {

  @Test
  void buildsAProductionConfiguredJobGraph() {
    Path root = projectRoot();
    Configuration flinkConfig = GlobalConfiguration.loadConfiguration(
        root.resolve("infra/flink/conf").toString());
    RiskJobConfig jobConfig = RiskJobConfig.from(root.resolve("infra/flink/risk-engine.properties"));
    StreamExecutionEnvironment env =
        StreamExecutionEnvironment.getExecutionEnvironment(flinkConfig);

    assertThatCode(() -> {
      PaymentRiskJob.validateRuntimeConfiguration(env, jobConfig);
      PaymentRiskJob.buildKafkaPipeline(env, jobConfig);
      env.getStreamGraph();
    }).doesNotThrowAnyException();
  }

  private static Path projectRoot() {
    Path candidate = Path.of(System.getProperty("user.dir")).toAbsolutePath();
    while (candidate != null) {
      if (Files.isRegularFile(candidate.resolve("pom.xml"))
          && Files.isDirectory(candidate.resolve("infra/flink"))) {
        return candidate;
      }
      candidate = candidate.getParent();
    }
    throw new IllegalStateException("Unable to locate project root");
  }
}
