package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.GlobalConfiguration;
import org.apache.flink.configuration.HighAvailabilityOptions;
import org.apache.flink.configuration.JobManagerOptions;
import org.apache.flink.configuration.MemorySize;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.configuration.TaskManagerOptions;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessSpec;
import org.apache.flink.runtime.clusterframework.TaskExecutorProcessUtils;
import org.junit.jupiter.api.Test;

class FlinkConfigurationFileTest {

  @Test
  void enablesDurableExactlyOnceRecovery() {
    Path configDirectory = projectRoot().resolve("infra/flink/conf");
    Configuration config = GlobalConfiguration.loadConfiguration(configDirectory.toString());

    assertThat(config.get(CheckpointingOptions.CHECKPOINTING_INTERVAL))
        .isEqualTo(Duration.ofSeconds(30));
    assertThat(config.get(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE).name())
        .isEqualTo("EXACTLY_ONCE");
    assertThat(config.get(CheckpointingOptions.CHECKPOINT_STORAGE)).isEqualTo("filesystem");
    assertThat(config.get(CheckpointingOptions.CHECKPOINTS_DIRECTORY))
        .isEqualTo("s3://flink-risk/checkpoints");
    assertThat(config.get(CheckpointingOptions.SAVEPOINT_DIRECTORY))
        .isEqualTo("s3://flink-risk/savepoints");
    assertThat(config.get(CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION))
        .isEqualTo(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
    assertThat(config.get(CheckpointingOptions.INCREMENTAL_CHECKPOINTS)).isTrue();
    assertThat(config.get(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS)).isEqualTo(5);
    assertThat(config.get(StateBackendOptions.STATE_BACKEND)).isEqualTo("rocksdb");
    assertThat(config.get(PipelineOptions.AUTO_GENERATE_UIDS)).isFalse();
    assertThat(config.get(RestartStrategyOptions.RESTART_STRATEGY))
        .isEqualTo("exponential-delay");
    assertThat(config.get(
        RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_INITIAL_BACKOFF))
        .isEqualTo(Duration.ofSeconds(5));
    assertThat(config.get(
        RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_MAX_BACKOFF))
        .isEqualTo(Duration.ofMinutes(2));
    assertThat(config.get(
        RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_BACKOFF_MULTIPLIER))
        .isEqualTo(2.0);
    assertThat(config.get(
        RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_RESET_BACKOFF_THRESHOLD))
        .isEqualTo(Duration.ofMinutes(10));
    assertThat(config.get(
        RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_JITTER_FACTOR))
        .isEqualTo(0.1);
    assertThat(config.get(
        RestartStrategyOptions.RESTART_STRATEGY_EXPONENTIAL_DELAY_ATTEMPTS))
        .isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void enablesZooKeeperHaForTwoJobManagers() throws Exception {
    Path projectRoot = projectRoot();
    Configuration config = GlobalConfiguration.loadConfiguration(
        projectRoot.resolve("infra/flink/conf").toString());

    assertThat(config.get(HighAvailabilityOptions.HA_MODE)).isEqualTo("ZOOKEEPER");
    assertThat(config.get(HighAvailabilityOptions.HA_CLUSTER_ID)).isEqualTo("/flink-risk");
    assertThat(config.get(HighAvailabilityOptions.HA_STORAGE_PATH))
        .isEqualTo("s3://flink-risk/ha");
    assertThat(config.get(HighAvailabilityOptions.HA_JOB_MANAGER_PORT_RANGE)).isEqualTo("6123");
    assertThat(config.get(HighAvailabilityOptions.HA_ZOOKEEPER_QUORUM))
        .isEqualTo("zookeeper-1:2181,zookeeper-2:2181,zookeeper-3:2181");
    assertThat(config.get(HighAvailabilityOptions.HA_ZOOKEEPER_ROOT)).isEqualTo("/flink");

    String compose = Files.readString(projectRoot.resolve("infra/docker-compose/compose.yaml"));
    assertThat(compose)
        .contains("  jobmanager:\n", "  jobmanager-standby:\n")
        .contains("  zookeeper-1:\n", "  zookeeper-2:\n", "  zookeeper-3:\n")
        .contains("../flink/conf/config.yaml:/opt/flink/config.yaml.source:ro");
  }

  @Test
  void reservesAValidatedMemoryEnvelopeForFiftyQps() {
    Configuration config = GlobalConfiguration.loadConfiguration(
        projectRoot().resolve("infra/flink/conf").toString());

    assertThat(config.get(JobManagerOptions.TOTAL_PROCESS_MEMORY))
        .isEqualTo(MemorySize.ofMebiBytes(2048));
    assertThat(config.get(TaskManagerOptions.TOTAL_PROCESS_MEMORY))
        .isEqualTo(MemorySize.ofMebiBytes(4096));
    assertThat(config.get(TaskManagerOptions.KILL_ON_OUT_OF_MEMORY)).isTrue();
    assertThat(config.get(CoreOptions.FLINK_TM_JVM_OPTIONS))
        .contains("HeapDumpOnOutOfMemoryError", "ExitOnOutOfMemoryError");
    assertThat(config.getString("env.java.default-opts.all", ""))
        .contains("--add-opens=java.base/java.util=ALL-UNNAMED");

    TaskExecutorProcessSpec memory = TaskExecutorProcessUtils.processSpecFromConfig(config);
    assertThat(memory.getTotalProcessMemorySize()).isEqualTo(MemorySize.ofMebiBytes(4096));
    assertThat(memory.getTaskHeapSize()).isEqualTo(MemorySize.ofMebiBytes(1152));
    assertThat(memory.getTaskOffHeapSize()).isEqualTo(MemorySize.ofMebiBytes(128));
    assertThat(memory.getNetworkMemSize()).isEqualTo(MemorySize.ofMebiBytes(256));
    assertThat(memory.getManagedMemorySize()).isEqualTo(MemorySize.ofMebiBytes(1536));
    assertThat(memory.getJvmMetaspaceSize()).isEqualTo(MemorySize.ofMebiBytes(256));
    assertThat(memory.getJvmOverheadSize()).isEqualTo(MemorySize.ofMebiBytes(512));
  }

  @Test
  void packagesAndScrapesThePrometheusReporter() throws Exception {
    Path projectRoot = projectRoot();
    Configuration config = GlobalConfiguration.loadConfiguration(
        projectRoot.resolve("infra/flink/conf").toString());

    assertThat(config.getString("metrics.reporters", "")).isEqualTo("prom");
    assertThat(config.getString("metrics.reporter.prom.factory.class", ""))
        .isEqualTo("org.apache.flink.metrics.prometheus.PrometheusReporterFactory");
    assertThat(Integer.parseInt(config.getString("metrics.reporter.prom.port", "-1")))
        .isEqualTo(9249);

    String dockerfile = Files.readString(projectRoot.resolve("infra/flink/Dockerfile"));
    assertThat(dockerfile)
        .contains("FROM ${FLINK_BASE_IMAGE}")
        .contains("flink-metrics-prometheus-2.2.1.jar")
        .contains("sha256:8d15ef6c3291b86afaac9ee89c7c15f76af41ee20edae69970f4750b9be6038c");

    String compose = Files.readString(projectRoot.resolve("infra/docker-compose/compose.yaml"));
    assertThat(compose)
        .contains("image: flink-risk:2.2.1-java17")
        .contains("image: prom/prometheus:v3.13.0")
        .contains("image: grafana/grafana:13.1.0")
        .contains("flink-metrics-prometheus-2.2.1.jar");

    String prometheus = Files.readString(
        projectRoot.resolve("infra/prometheus/prometheus.yml"));
    assertThat(prometheus)
        .contains("jobmanager:9249", "jobmanager-standby:9249", "taskmanager:9249")
        .contains("/etc/prometheus/rules/*.yml");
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
