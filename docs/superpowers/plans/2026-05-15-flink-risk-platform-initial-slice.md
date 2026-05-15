# Flink Risk Platform Initial Slice Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the first runnable Java/Maven vertical slice of the payment risk Flink platform.

**Architecture:** Create a multi-module Maven repo with isolated domain models, pure risk rules, and one deployable Flink job. The first job reads normalized payment events from Kafka, evaluates account-level velocity and large-amount risk, and writes risk decisions back to Kafka.

**Tech Stack:** Java 17, Maven 3.9+, Apache Flink 2.2.0, Flink Kafka connector, Jackson, JUnit 5, AssertJ, Docker Compose.

---

## Scope

This plan implements the first vertical slice from `docs/superpowers/specs/2026-05-15-flink-risk-platform-design.md`.

Included:

- Maven multi-module skeleton
- domain event and decision models
- JSON serialization/deserialization
- velocity and large-amount rules
- `PaymentRiskJob`
- Flink process-function test
- Docker Compose stack with Kafka and Flink
- sample payment events
- local run documentation
- basic CI

Outside this first plan:

- Postgres enrichment and analytics sinks
- MinIO checkpoint storage
- Grafana dashboards
- Kind and Flink Kubernetes Operator deployment
- high availability drills
- savepoint upgrade exercises

Those items need separate follow-on plans after this vertical slice works.

## File Structure

Create these files:

- `.gitignore`: excludes Java, Maven, IDE, and runtime artifacts.
- `pom.xml`: root Maven aggregator and shared dependency/plugin versions.
- `libs/risk-domain/pom.xml`: domain module build config.
- `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/EventType.java`: supported event types.
- `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RiskDecisionType.java`: risk decision enum.
- `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/PaymentEvent.java`: normalized payment event.
- `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RuleHit.java`: explainable rule output.
- `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RiskDecision.java`: job output model.
- `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/JsonSerde.java`: Jackson helpers for Kafka payloads.
- `libs/risk-domain/src/test/java/com/acme/flinkrisk/domain/JsonSerdeTest.java`: domain JSON tests.
- `libs/risk-rules/pom.xml`: risk rules module build config.
- `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/PaymentRiskFacts.java`: state facts used by rules.
- `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/RiskRule.java`: rule interface.
- `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/LargeAmountRule.java`: large amount rule.
- `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/VelocityRule.java`: account velocity rule.
- `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/RiskScorer.java`: aggregates rule hits into final decisions.
- `libs/risk-rules/src/test/java/com/acme/flinkrisk/rules/RiskScorerTest.java`: pure rule tests.
- `libs/risk-testkit/pom.xml`: shared test utility module build config.
- `libs/risk-testkit/src/main/java/com/acme/flinkrisk/testkit/PaymentEvents.java`: reusable event fixtures.
- `apps/risk-engine/pom.xml`: Flink job module build config and shaded JAR setup.
- `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/RiskJobConfig.java`: runtime config.
- `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/AccountRiskProcessFunction.java`: keyed stateful risk evaluation.
- `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/PaymentRiskPipeline.java`: DataStream pipeline assembly.
- `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/PaymentRiskJob.java`: Kafka source/sink entry point.
- `apps/risk-engine/src/test/java/com/acme/flinkrisk/engine/AccountRiskProcessFunctionTest.java`: Flink operator test.
- `data/sample-events/payments.ndjson`: replayable payment events.
- `infra/docker-compose/compose.yaml`: local Kafka and Flink cluster.
- `scripts/start-local.sh`: starts Docker Compose stack.
- `scripts/create-topics.sh`: creates Kafka topics.
- `scripts/replay-sample-events.sh`: replays sample events into Kafka.
- `scripts/submit-job.sh`: submits the shaded JAR to the local Flink cluster.
- `Makefile`: common local commands.
- `README.md`: project entry point.
- `docs/00-architecture.md`: first architecture guide.
- `docs/01-local-development.md`: local workflow guide.
- `docs/02-flink-api-walkthrough.md`: API concepts in the first job.
- `.github/workflows/ci.yml`: Maven CI.

## Tasks

### Task 1: Maven Skeleton

**Files:**

- Create: `.gitignore`
- Create: `pom.xml`
- Create: `libs/risk-domain/pom.xml`
- Create: `libs/risk-rules/pom.xml`
- Create: `libs/risk-testkit/pom.xml`
- Create: `apps/risk-engine/pom.xml`

- [ ] **Step 1: Create `.gitignore`**

```gitignore
.DS_Store
.idea/
*.iml
.vscode/

target/
dependency-reduced-pom.xml

.classpath
.project
.settings/

*.log
tmp/
```

- [ ] **Step 2: Create root `pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <groupId>com.acme.flinkrisk</groupId>
  <artifactId>flink-risk-platform</artifactId>
  <version>0.1.0-SNAPSHOT</version>
  <packaging>pom</packaging>

  <modules>
    <module>libs/risk-domain</module>
    <module>libs/risk-rules</module>
    <module>libs/risk-testkit</module>
    <module>apps/risk-engine</module>
  </modules>

  <properties>
    <java.version>17</java.version>
    <maven.compiler.release>${java.version}</maven.compiler.release>
    <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    <project.reporting.outputEncoding>UTF-8</project.reporting.outputEncoding>

    <flink.version>2.2.0</flink.version>
    <jackson.version>2.17.2</jackson.version>
    <junit.version>5.10.3</junit.version>
    <assertj.version>3.26.3</assertj.version>
    <slf4j.version>2.0.13</slf4j.version>
    <logback.version>1.5.6</logback.version>
    <maven.compiler.plugin.version>3.13.0</maven.compiler.plugin.version>
    <maven.surefire.plugin.version>3.2.5</maven.surefire.plugin.version>
    <maven.shade.plugin.version>3.6.0</maven.shade.plugin.version>
  </properties>

  <dependencyManagement>
    <dependencies>
      <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-streaming-java</artifactId>
        <version>${flink.version}</version>
      </dependency>
      <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-clients</artifactId>
        <version>${flink.version}</version>
      </dependency>
      <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-connector-kafka</artifactId>
        <version>${flink.version}</version>
      </dependency>
      <dependency>
        <groupId>org.apache.flink</groupId>
        <artifactId>flink-test-utils</artifactId>
        <version>${flink.version}</version>
      </dependency>
      <dependency>
        <groupId>com.fasterxml.jackson.core</groupId>
        <artifactId>jackson-databind</artifactId>
        <version>${jackson.version}</version>
      </dependency>
      <dependency>
        <groupId>com.fasterxml.jackson.datatype</groupId>
        <artifactId>jackson-datatype-jsr310</artifactId>
        <version>${jackson.version}</version>
      </dependency>
      <dependency>
        <groupId>org.junit.jupiter</groupId>
        <artifactId>junit-jupiter</artifactId>
        <version>${junit.version}</version>
      </dependency>
      <dependency>
        <groupId>org.assertj</groupId>
        <artifactId>assertj-core</artifactId>
        <version>${assertj.version}</version>
      </dependency>
      <dependency>
        <groupId>org.slf4j</groupId>
        <artifactId>slf4j-api</artifactId>
        <version>${slf4j.version}</version>
      </dependency>
      <dependency>
        <groupId>ch.qos.logback</groupId>
        <artifactId>logback-classic</artifactId>
        <version>${logback.version}</version>
      </dependency>
    </dependencies>
  </dependencyManagement>

  <build>
    <pluginManagement>
      <plugins>
        <plugin>
          <groupId>org.apache.maven.plugins</groupId>
          <artifactId>maven-compiler-plugin</artifactId>
          <version>${maven.compiler.plugin.version}</version>
          <configuration>
            <release>${maven.compiler.release}</release>
          </configuration>
        </plugin>
        <plugin>
          <groupId>org.apache.maven.plugins</groupId>
          <artifactId>maven-surefire-plugin</artifactId>
          <version>${maven.surefire.plugin.version}</version>
          <configuration>
            <useModulePath>false</useModulePath>
          </configuration>
        </plugin>
        <plugin>
          <groupId>org.apache.maven.plugins</groupId>
          <artifactId>maven-shade-plugin</artifactId>
          <version>${maven.shade.plugin.version}</version>
        </plugin>
      </plugins>
    </pluginManagement>
  </build>
</project>
```

- [ ] **Step 3: Create `libs/risk-domain/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <parent>
    <groupId>com.acme.flinkrisk</groupId>
    <artifactId>flink-risk-platform</artifactId>
    <version>0.1.0-SNAPSHOT</version>
    <relativePath>../../pom.xml</relativePath>
  </parent>

  <artifactId>risk-domain</artifactId>

  <dependencies>
    <dependency>
      <groupId>com.fasterxml.jackson.core</groupId>
      <artifactId>jackson-databind</artifactId>
    </dependency>
    <dependency>
      <groupId>com.fasterxml.jackson.datatype</groupId>
      <artifactId>jackson-datatype-jsr310</artifactId>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.assertj</groupId>
      <artifactId>assertj-core</artifactId>
      <scope>test</scope>
    </dependency>
  </dependencies>
</project>
```

- [ ] **Step 4: Create `libs/risk-rules/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <parent>
    <groupId>com.acme.flinkrisk</groupId>
    <artifactId>flink-risk-platform</artifactId>
    <version>0.1.0-SNAPSHOT</version>
    <relativePath>../../pom.xml</relativePath>
  </parent>

  <artifactId>risk-rules</artifactId>

  <dependencies>
    <dependency>
      <groupId>com.acme.flinkrisk</groupId>
      <artifactId>risk-domain</artifactId>
      <version>${project.version}</version>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.assertj</groupId>
      <artifactId>assertj-core</artifactId>
      <scope>test</scope>
    </dependency>
  </dependencies>
</project>
```

- [ ] **Step 5: Create `libs/risk-testkit/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <parent>
    <groupId>com.acme.flinkrisk</groupId>
    <artifactId>flink-risk-platform</artifactId>
    <version>0.1.0-SNAPSHOT</version>
    <relativePath>../../pom.xml</relativePath>
  </parent>

  <artifactId>risk-testkit</artifactId>

  <dependencies>
    <dependency>
      <groupId>com.acme.flinkrisk</groupId>
      <artifactId>risk-domain</artifactId>
      <version>${project.version}</version>
    </dependency>
    <dependency>
      <groupId>com.acme.flinkrisk</groupId>
      <artifactId>risk-rules</artifactId>
      <version>${project.version}</version>
    </dependency>
  </dependencies>
</project>
```

- [ ] **Step 6: Create `apps/risk-engine/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>

  <parent>
    <groupId>com.acme.flinkrisk</groupId>
    <artifactId>flink-risk-platform</artifactId>
    <version>0.1.0-SNAPSHOT</version>
    <relativePath>../../pom.xml</relativePath>
  </parent>

  <artifactId>risk-engine</artifactId>

  <dependencies>
    <dependency>
      <groupId>com.acme.flinkrisk</groupId>
      <artifactId>risk-domain</artifactId>
      <version>${project.version}</version>
    </dependency>
    <dependency>
      <groupId>com.acme.flinkrisk</groupId>
      <artifactId>risk-rules</artifactId>
      <version>${project.version}</version>
    </dependency>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-streaming-java</artifactId>
      <scope>provided</scope>
    </dependency>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-clients</artifactId>
      <scope>provided</scope>
    </dependency>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-connector-kafka</artifactId>
    </dependency>
    <dependency>
      <groupId>org.slf4j</groupId>
      <artifactId>slf4j-api</artifactId>
    </dependency>
    <dependency>
      <groupId>ch.qos.logback</groupId>
      <artifactId>logback-classic</artifactId>
      <scope>runtime</scope>
    </dependency>
    <dependency>
      <groupId>com.acme.flinkrisk</groupId>
      <artifactId>risk-testkit</artifactId>
      <version>${project.version}</version>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.apache.flink</groupId>
      <artifactId>flink-test-utils</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.junit.jupiter</groupId>
      <artifactId>junit-jupiter</artifactId>
      <scope>test</scope>
    </dependency>
    <dependency>
      <groupId>org.assertj</groupId>
      <artifactId>assertj-core</artifactId>
      <scope>test</scope>
    </dependency>
  </dependencies>

  <build>
    <plugins>
      <plugin>
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>maven-shade-plugin</artifactId>
        <executions>
          <execution>
            <phase>package</phase>
            <goals>
              <goal>shade</goal>
            </goals>
            <configuration>
              <createDependencyReducedPom>false</createDependencyReducedPom>
              <transformers>
                <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                  <mainClass>com.acme.flinkrisk.engine.PaymentRiskJob</mainClass>
                </transformer>
                <transformer implementation="org.apache.maven.plugins.shade.resource.ServicesResourceTransformer"/>
              </transformers>
            </configuration>
          </execution>
        </executions>
      </plugin>
    </plugins>
  </build>
</project>
```

- [ ] **Step 7: Verify empty multi-module build**

Run:

```bash
mvn -q -DskipTests package
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 8: Commit Maven skeleton**

```bash
git add .gitignore pom.xml libs/risk-domain/pom.xml libs/risk-rules/pom.xml libs/risk-testkit/pom.xml apps/risk-engine/pom.xml
git commit -m "chore: create Maven multi-module skeleton"
```

### Task 2: Domain Models And JSON Serde

**Files:**

- Create: `libs/risk-domain/src/test/java/com/acme/flinkrisk/domain/JsonSerdeTest.java`
- Create: `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/EventType.java`
- Create: `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RiskDecisionType.java`
- Create: `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/PaymentEvent.java`
- Create: `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RuleHit.java`
- Create: `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RiskDecision.java`
- Create: `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/JsonSerde.java`

- [ ] **Step 1: Write failing JSON serde test**

Create `libs/risk-domain/src/test/java/com/acme/flinkrisk/domain/JsonSerdeTest.java`:

```java
package com.acme.flinkrisk.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class JsonSerdeTest {

  @Test
  void parsesPaymentEventJson() {
    String json = """
        {
          "eventId": "evt-001",
          "paymentId": "pay-001",
          "accountId": "acct-001",
          "cardId": "card-001",
          "merchantId": "m-001",
          "eventType": "PAYMENT_AUTHORIZED",
          "eventTime": "2026-05-15T13:00:00Z",
          "amount": 125.50,
          "currency": "USD",
          "country": "US",
          "deviceId": "device-001",
          "merchantCategory": "electronics"
        }
        """;

    PaymentEvent event = JsonSerde.paymentEventFromJson(json);

    assertThat(event.eventId()).isEqualTo("evt-001");
    assertThat(event.eventType()).isEqualTo(EventType.PAYMENT_AUTHORIZED);
    assertThat(event.eventTime()).isEqualTo(Instant.parse("2026-05-15T13:00:00Z"));
    assertThat(event.amount()).isEqualByComparingTo(new BigDecimal("125.50"));
  }

  @Test
  void writesRiskDecisionJson() {
    RiskDecision decision = new RiskDecision(
        "evt-001",
        "pay-001",
        "acct-001",
        RiskDecisionType.REVIEW,
        65,
        List.of(new RuleHit("large-amount", 65, "amount 1250.00 exceeds threshold 500.00")),
        Instant.parse("2026-05-15T13:00:01Z"));

    String json = JsonSerde.riskDecisionToJson(decision);

    assertThat(json).contains("\"decision\":\"REVIEW\"");
    assertThat(json).contains("\"ruleName\":\"large-amount\"");
  }
}
```

- [ ] **Step 2: Run domain test to verify failure**

Run:

```bash
mvn -q -pl libs/risk-domain test
```

Expected: FAIL with compilation errors for missing `PaymentEvent`, `JsonSerde`, `RiskDecision`, `RiskDecisionType`, and `RuleHit`.

- [ ] **Step 3: Add domain model implementation**

Create `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/EventType.java`:

```java
package com.acme.flinkrisk.domain;

public enum EventType {
  PAYMENT_AUTHORIZED,
  PAYMENT_CAPTURED,
  CHARGEBACK_OPENED,
  ACCOUNT_UPDATED
}
```

Create `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RiskDecisionType.java`:

```java
package com.acme.flinkrisk.domain;

public enum RiskDecisionType {
  APPROVE,
  REVIEW,
  DECLINE
}
```

Create `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/PaymentEvent.java`:

```java
package com.acme.flinkrisk.domain;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

public record PaymentEvent(
    String eventId,
    String paymentId,
    String accountId,
    String cardId,
    String merchantId,
    EventType eventType,
    Instant eventTime,
    BigDecimal amount,
    String currency,
    String country,
    String deviceId,
    String merchantCategory) implements Serializable {
}
```

Create `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RuleHit.java`:

```java
package com.acme.flinkrisk.domain;

import java.io.Serializable;

public record RuleHit(String ruleName, int score, String reason) implements Serializable {
}
```

Create `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/RiskDecision.java`:

```java
package com.acme.flinkrisk.domain;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;

public record RiskDecision(
    String eventId,
    String paymentId,
    String accountId,
    RiskDecisionType decision,
    int score,
    List<RuleHit> ruleHits,
    Instant evaluatedAt) implements Serializable {
}
```

Create `libs/risk-domain/src/main/java/com/acme/flinkrisk/domain/JsonSerde.java`:

```java
package com.acme.flinkrisk.domain;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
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
    } catch (java.io.IOException e) {
      throw new UncheckedIOException("Failed to parse payment event JSON", e);
    }
  }

  public static String riskDecisionToJson(RiskDecision decision) {
    try {
      return MAPPER.writeValueAsString(decision);
    } catch (java.io.IOException e) {
      throw new UncheckedIOException("Failed to write risk decision JSON", e);
    }
  }
}
```

- [ ] **Step 4: Run domain tests**

Run:

```bash
mvn -q -pl libs/risk-domain test
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 5: Commit domain model**

```bash
git add libs/risk-domain
git commit -m "feat: add payment risk domain model"
```

### Task 3: Pure Risk Rules

**Files:**

- Create: `libs/risk-rules/src/test/java/com/acme/flinkrisk/rules/RiskScorerTest.java`
- Create: `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/PaymentRiskFacts.java`
- Create: `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/RiskRule.java`
- Create: `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/LargeAmountRule.java`
- Create: `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/VelocityRule.java`
- Create: `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/RiskScorer.java`

- [ ] **Step 1: Write failing rule tests**

Create `libs/risk-rules/src/test/java/com/acme/flinkrisk/rules/RiskScorerTest.java`:

```java
package com.acme.flinkrisk.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.acme.flinkrisk.domain.EventType;
import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.domain.RiskDecisionType;
import com.acme.flinkrisk.domain.RuleHit;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class RiskScorerTest {

  @Test
  void approvesLowRiskPayment() {
    RiskScorer scorer = new RiskScorer(
        List.of(new LargeAmountRule(new BigDecimal("500.00"), 60)),
        50,
        90);

    RiskDecision decision = scorer.score(
        payment("pay-001", "acct-001", "25.00"),
        new PaymentRiskFacts(payment("pay-001", "acct-001", "25.00"), 1, new BigDecimal("25.00")),
        Instant.parse("2026-05-15T13:00:01Z"));

    assertThat(decision.decision()).isEqualTo(RiskDecisionType.APPROVE);
    assertThat(decision.score()).isZero();
    assertThat(decision.ruleHits()).isEmpty();
  }

  @Test
  void reviewsLargePayment() {
    RiskScorer scorer = new RiskScorer(
        List.of(new LargeAmountRule(new BigDecimal("500.00"), 60)),
        50,
        90);

    PaymentEvent event = payment("pay-002", "acct-001", "1250.00");
    RiskDecision decision = scorer.score(
        event,
        new PaymentRiskFacts(event, 1, new BigDecimal("1250.00")),
        Instant.parse("2026-05-15T13:00:01Z"));

    assertThat(decision.decision()).isEqualTo(RiskDecisionType.REVIEW);
    assertThat(decision.score()).isEqualTo(60);
    assertThat(decision.ruleHits()).extracting(RuleHit::ruleName).containsExactly("large-amount");
  }

  @Test
  void declinesWhenVelocityAndAmountAreBothRisky() {
    RiskScorer scorer = new RiskScorer(
        List.of(
            new LargeAmountRule(new BigDecimal("500.00"), 60),
            new VelocityRule(2, new BigDecimal("1000.00"), 50)),
        50,
        90);

    PaymentEvent event = payment("pay-003", "acct-001", "1250.00");
    RiskDecision decision = scorer.score(
        event,
        new PaymentRiskFacts(event, 3, new BigDecimal("1500.00")),
        Instant.parse("2026-05-15T13:00:01Z"));

    assertThat(decision.decision()).isEqualTo(RiskDecisionType.DECLINE);
    assertThat(decision.score()).isEqualTo(100);
    assertThat(decision.ruleHits()).extracting(RuleHit::ruleName)
        .containsExactly("large-amount", "velocity");
  }

  private static PaymentEvent payment(String paymentId, String accountId, String amount) {
    return new PaymentEvent(
        "evt-" + paymentId,
        paymentId,
        accountId,
        "card-001",
        "merchant-001",
        EventType.PAYMENT_AUTHORIZED,
        Instant.parse("2026-05-15T13:00:00Z"),
        new BigDecimal(amount),
        "USD",
        "US",
        "device-001",
        "electronics");
  }
}
```

- [ ] **Step 2: Run rule tests to verify failure**

Run:

```bash
mvn -q -pl libs/risk-rules -am test
```

Expected: FAIL with compilation errors for missing rule classes.

- [ ] **Step 3: Add rule implementation**

Create `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/PaymentRiskFacts.java`:

```java
package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.PaymentEvent;
import java.io.Serializable;
import java.math.BigDecimal;

public record PaymentRiskFacts(
    PaymentEvent event,
    int paymentsInWindow,
    BigDecimal amountInWindow) implements Serializable {
}
```

Create `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/RiskRule.java`:

```java
package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.RuleHit;
import java.io.Serializable;
import java.util.List;

public interface RiskRule extends Serializable {
  List<RuleHit> evaluate(PaymentRiskFacts facts);
}
```

Create `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/LargeAmountRule.java`:

```java
package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.RuleHit;
import java.math.BigDecimal;
import java.util.List;

public final class LargeAmountRule implements RiskRule {
  private final BigDecimal threshold;
  private final int score;

  public LargeAmountRule(BigDecimal threshold, int score) {
    this.threshold = threshold;
    this.score = score;
  }

  @Override
  public List<RuleHit> evaluate(PaymentRiskFacts facts) {
    BigDecimal amount = facts.event().amount();
    if (amount.compareTo(threshold) <= 0) {
      return List.of();
    }
    return List.of(new RuleHit(
        "large-amount",
        score,
        "amount " + amount + " exceeds threshold " + threshold));
  }
}
```

Create `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/VelocityRule.java`:

```java
package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.RuleHit;
import java.math.BigDecimal;
import java.util.List;

public final class VelocityRule implements RiskRule {
  private final int maxPaymentsInWindow;
  private final BigDecimal maxAmountInWindow;
  private final int score;

  public VelocityRule(int maxPaymentsInWindow, BigDecimal maxAmountInWindow, int score) {
    this.maxPaymentsInWindow = maxPaymentsInWindow;
    this.maxAmountInWindow = maxAmountInWindow;
    this.score = score;
  }

  @Override
  public List<RuleHit> evaluate(PaymentRiskFacts facts) {
    boolean tooManyPayments = facts.paymentsInWindow() > maxPaymentsInWindow;
    boolean tooMuchAmount = facts.amountInWindow().compareTo(maxAmountInWindow) > 0;
    if (!tooManyPayments && !tooMuchAmount) {
      return List.of();
    }
    return List.of(new RuleHit(
        "velocity",
        score,
        "window has " + facts.paymentsInWindow()
            + " payments and amount " + facts.amountInWindow()));
  }
}
```

Create `libs/risk-rules/src/main/java/com/acme/flinkrisk/rules/RiskScorer.java`:

```java
package com.acme.flinkrisk.rules;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.domain.RiskDecisionType;
import com.acme.flinkrisk.domain.RuleHit;
import com.acme.flinkrisk.domain.RuleHit;
import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public final class RiskScorer implements Serializable {
  private final List<RiskRule> rules;
  private final int reviewThreshold;
  private final int declineThreshold;

  public RiskScorer(List<RiskRule> rules, int reviewThreshold, int declineThreshold) {
    this.rules = List.copyOf(rules);
    this.reviewThreshold = reviewThreshold;
    this.declineThreshold = declineThreshold;
  }

  public RiskDecision score(PaymentEvent event, PaymentRiskFacts facts, Instant evaluatedAt) {
    List<RuleHit> hits = new ArrayList<>();
    for (RiskRule rule : rules) {
      hits.addAll(rule.evaluate(facts));
    }

    int score = hits.stream().mapToInt(RuleHit::score).sum();
    int cappedScore = Math.min(100, score);
    RiskDecisionType decision = decisionFor(cappedScore);

    return new RiskDecision(
        event.eventId(),
        event.paymentId(),
        event.accountId(),
        decision,
        cappedScore,
        List.copyOf(hits),
        evaluatedAt);
  }

  private RiskDecisionType decisionFor(int score) {
    if (score >= declineThreshold) {
      return RiskDecisionType.DECLINE;
    }
    if (score >= reviewThreshold) {
      return RiskDecisionType.REVIEW;
    }
    return RiskDecisionType.APPROVE;
  }
}
```

- [ ] **Step 4: Run rule tests**

Run:

```bash
mvn -q -pl libs/risk-rules -am test
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 5: Commit risk rules**

```bash
git add libs/risk-rules
git commit -m "feat: add initial risk scoring rules"
```

### Task 4: Test Fixtures And Stateful Flink Function

**Files:**

- Create: `libs/risk-testkit/src/main/java/com/acme/flinkrisk/testkit/PaymentEvents.java`
- Create: `apps/risk-engine/src/test/java/com/acme/flinkrisk/engine/AccountRiskProcessFunctionTest.java`
- Create: `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/RiskJobConfig.java`
- Create: `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/AccountRiskProcessFunction.java`
- Create: `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/PaymentRiskPipeline.java`

- [ ] **Step 1: Add test fixture helper**

Create `libs/risk-testkit/src/main/java/com/acme/flinkrisk/testkit/PaymentEvents.java`:

```java
package com.acme.flinkrisk.testkit;

import com.acme.flinkrisk.domain.EventType;
import com.acme.flinkrisk.domain.PaymentEvent;
import java.math.BigDecimal;
import java.time.Instant;

public final class PaymentEvents {
  private PaymentEvents() {
  }

  public static PaymentEvent authorized(String paymentId, String accountId, String amount, Instant eventTime) {
    return new PaymentEvent(
        "evt-" + paymentId,
        paymentId,
        accountId,
        "card-" + accountId,
        "merchant-001",
        EventType.PAYMENT_AUTHORIZED,
        eventTime,
        new BigDecimal(amount),
        "USD",
        "US",
        "device-" + accountId,
        "electronics");
  }
}
```

- [ ] **Step 2: Write failing Flink process-function test**

Create `apps/risk-engine/src/test/java/com/acme/flinkrisk/engine/AccountRiskProcessFunctionTest.java`:

```java
package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import com.acme.flinkrisk.domain.RiskDecision;
import com.acme.flinkrisk.domain.RiskDecisionType;
import com.acme.flinkrisk.testkit.PaymentEvents;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

class AccountRiskProcessFunctionTest {

  @Test
  void emitsReviewForLargePayment() throws Exception {
    RiskJobConfig config = testConfig(3, "1000.00", "500.00");
    KeyedOneInputStreamOperatorTestHarness<String, com.acme.flinkrisk.domain.PaymentEvent, RiskDecision> harness =
        harness(config);

    harness.processElement(
        PaymentEvents.authorized("pay-001", "acct-001", "750.00", Instant.parse("2026-05-15T13:00:00Z")),
        Instant.parse("2026-05-15T13:00:00Z").toEpochMilli());

    List<RiskDecision> decisions = harness.extractOutputValues();
    assertThat(decisions).hasSize(1);
    assertThat(decisions.get(0).decision()).isEqualTo(RiskDecisionType.REVIEW);
    assertThat(decisions.get(0).ruleHits()).extracting(RuleHit::ruleName).containsExactly("large-amount");
  }

  @Test
  void emitsDeclineWhenVelocityAndLargeAmountRulesHitTogether() throws Exception {
    RiskJobConfig config = testConfig(1, "1000.00", "500.00");
    KeyedOneInputStreamOperatorTestHarness<String, com.acme.flinkrisk.domain.PaymentEvent, RiskDecision> harness =
        harness(config);

    harness.processElement(
        PaymentEvents.authorized("pay-001", "acct-001", "100.00", Instant.parse("2026-05-15T13:00:00Z")),
        Instant.parse("2026-05-15T13:00:00Z").toEpochMilli());
    harness.processElement(
        PaymentEvents.authorized("pay-002", "acct-001", "1250.00", Instant.parse("2026-05-15T13:00:10Z")),
        Instant.parse("2026-05-15T13:00:10Z").toEpochMilli());

    RiskDecision secondDecision = harness.extractOutputValues().get(1);
    assertThat(secondDecision.decision()).isEqualTo(RiskDecisionType.DECLINE);
    assertThat(secondDecision.ruleHits()).extracting(RuleHit::ruleName)
        .containsExactly("large-amount", "velocity");
  }

  private static KeyedOneInputStreamOperatorTestHarness<String, com.acme.flinkrisk.domain.PaymentEvent, RiskDecision>
      harness(RiskJobConfig config) throws Exception {
    KeyedProcessOperator<String, com.acme.flinkrisk.domain.PaymentEvent, RiskDecision> operator =
        new KeyedProcessOperator<>(new AccountRiskProcessFunction(config));
    KeyedOneInputStreamOperatorTestHarness<String, com.acme.flinkrisk.domain.PaymentEvent, RiskDecision> harness =
        new KeyedOneInputStreamOperatorTestHarness<>(operator, com.acme.flinkrisk.domain.PaymentEvent::accountId, Types.STRING);
    harness.open();
    return harness;
  }

  private static RiskJobConfig testConfig(int velocityMaxPayments, String velocityMaxAmount, String largeAmountThreshold) {
    return new RiskJobConfig(
        "localhost:29092",
        "payment-events",
        "risk-decisions",
        "risk-engine-test",
        Duration.ofSeconds(30),
        Duration.ofMinutes(1),
        velocityMaxPayments,
        new BigDecimal(velocityMaxAmount),
        new BigDecimal(largeAmountThreshold),
        50,
        90,
        Duration.ofSeconds(10));
  }
}
```

- [ ] **Step 3: Run engine test to verify failure**

Run:

```bash
mvn -q -pl apps/risk-engine -am test
```

Expected: FAIL with compilation errors for missing `RiskJobConfig`, `AccountRiskProcessFunction`, and `PaymentRiskPipeline`.

- [ ] **Step 4: Add Flink config and pipeline code**

Create `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/RiskJobConfig.java`:

```java
package com.acme.flinkrisk.engine;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;

public record RiskJobConfig(
    String kafkaBootstrapServers,
    String paymentEventsTopic,
    String riskDecisionsTopic,
    String consumerGroup,
    Duration outOfOrderness,
    Duration velocityWindow,
    int velocityMaxPayments,
    BigDecimal velocityMaxAmount,
    BigDecimal largeAmountThreshold,
    int reviewThreshold,
    int declineThreshold,
    Duration checkpointInterval) implements Serializable {

  public static RiskJobConfig localDefaults() {
    return new RiskJobConfig(
        "localhost:29092",
        "payment-events",
        "risk-decisions",
        "risk-engine-local",
        Duration.ofSeconds(30),
        Duration.ofMinutes(1),
        3,
        new BigDecimal("1000.00"),
        new BigDecimal("500.00"),
        50,
        90,
        Duration.ofSeconds(10));
  }

  public static RiskJobConfig fromEnvironment() {
    return from(System.getenv());
  }

  static RiskJobConfig from(Map<String, String> env) {
    RiskJobConfig defaults = localDefaults();
    return new RiskJobConfig(
        env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", defaults.kafkaBootstrapServers()),
        env.getOrDefault("PAYMENT_EVENTS_TOPIC", defaults.paymentEventsTopic()),
        env.getOrDefault("RISK_DECISIONS_TOPIC", defaults.riskDecisionsTopic()),
        env.getOrDefault("RISK_CONSUMER_GROUP", defaults.consumerGroup()),
        Duration.ofSeconds(readLong(env, "OUT_OF_ORDERNESS_SECONDS", defaults.outOfOrderness().toSeconds())),
        Duration.ofSeconds(readLong(env, "VELOCITY_WINDOW_SECONDS", defaults.velocityWindow().toSeconds())),
        readInt(env, "VELOCITY_MAX_PAYMENTS", defaults.velocityMaxPayments()),
        readDecimal(env, "VELOCITY_MAX_AMOUNT", defaults.velocityMaxAmount()),
        readDecimal(env, "LARGE_AMOUNT_THRESHOLD", defaults.largeAmountThreshold()),
        readInt(env, "REVIEW_THRESHOLD", defaults.reviewThreshold()),
        readInt(env, "DECLINE_THRESHOLD", defaults.declineThreshold()),
        Duration.ofSeconds(readLong(env, "CHECKPOINT_INTERVAL_SECONDS", defaults.checkpointInterval().toSeconds())));
  }

  private static int readInt(Map<String, String> env, String key, int defaultValue) {
    return env.containsKey(key) ? Integer.parseInt(env.get(key)) : defaultValue;
  }

  private static long readLong(Map<String, String> env, String key, long defaultValue) {
    return env.containsKey(key) ? Long.parseLong(env.get(key)) : defaultValue;
  }

  private static BigDecimal readDecimal(Map<String, String> env, String key, BigDecimal defaultValue) {
    return env.containsKey(key) ? new BigDecimal(env.get(key)) : defaultValue;
  }
}
```

Create `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/AccountRiskProcessFunction.java`:

```java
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
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class AccountRiskProcessFunction extends KeyedProcessFunction<String, PaymentEvent, RiskDecision> {
  private final RiskJobConfig config;
  private transient ValueState<Integer> paymentsInWindow;
  private transient ValueState<Double> amountInWindow;
  private transient ValueState<Long> windowEndState;
  private transient RiskScorer scorer;

  public AccountRiskProcessFunction(RiskJobConfig config) {
    this.config = config;
  }

  @Override
  public void open(Configuration parameters) {
    paymentsInWindow = getRuntimeContext().getState(
        new ValueStateDescriptor<>("payments-in-window", Integer.class));
    amountInWindow = getRuntimeContext().getState(
        new ValueStateDescriptor<>("amount-in-window", Double.class));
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
      amountInWindow.update(0.0d);
      windowEndState.update(windowEnd);
      context.timerService().registerEventTimeTimer(windowEnd);
    }

    int updatedCount = valueOrZero(paymentsInWindow.value()) + 1;
    double updatedAmount = valueOrZero(amountInWindow.value()) + event.amount().doubleValue();
    paymentsInWindow.update(updatedCount);
    amountInWindow.update(updatedAmount);

    PaymentRiskFacts facts = new PaymentRiskFacts(
        event,
        updatedCount,
        BigDecimal.valueOf(updatedAmount));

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

  private static double valueOrZero(Double value) {
    return value == null ? 0.0d : value;
  }
}
```

Create `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/PaymentRiskPipeline.java`:

```java
package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.datastream.DataStream;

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
```

- [ ] **Step 5: Run engine tests**

Run:

```bash
mvn -q -pl apps/risk-engine -am test
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 6: Commit stateful function**

```bash
git add libs/risk-testkit apps/risk-engine/src/main/java/com/acme/flinkrisk/engine apps/risk-engine/src/test/java/com/acme/flinkrisk/engine
git commit -m "feat: add stateful account risk processor"
```

### Task 5: Kafka-Backed Flink Job Entrypoint

**Files:**

- Create: `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/PaymentRiskJob.java`
- Create: `apps/risk-engine/src/test/java/com/acme/flinkrisk/engine/RiskJobConfigTest.java`

- [ ] **Step 1: Write failing config test**

Create `apps/risk-engine/src/test/java/com/acme/flinkrisk/engine/RiskJobConfigTest.java`:

```java
package com.acme.flinkrisk.engine;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.Map;
import org.junit.jupiter.api.Test;

class RiskJobConfigTest {

  @Test
  void readsEnvironmentOverrides() {
    RiskJobConfig config = RiskJobConfig.from(Map.of(
        "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092",
        "PAYMENT_EVENTS_TOPIC", "payments",
        "RISK_DECISIONS_TOPIC", "decisions",
        "RISK_CONSUMER_GROUP", "risk-engine",
        "VELOCITY_MAX_PAYMENTS", "7",
        "VELOCITY_MAX_AMOUNT", "2500.00",
        "LARGE_AMOUNT_THRESHOLD", "900.00",
        "CHECKPOINT_INTERVAL_SECONDS", "15"));

    assertThat(config.kafkaBootstrapServers()).isEqualTo("kafka:9092");
    assertThat(config.paymentEventsTopic()).isEqualTo("payments");
    assertThat(config.riskDecisionsTopic()).isEqualTo("decisions");
    assertThat(config.consumerGroup()).isEqualTo("risk-engine");
    assertThat(config.velocityMaxPayments()).isEqualTo(7);
    assertThat(config.velocityMaxAmount()).isEqualByComparingTo(new BigDecimal("2500.00"));
    assertThat(config.largeAmountThreshold()).isEqualByComparingTo(new BigDecimal("900.00"));
    assertThat(config.checkpointInterval().toSeconds()).isEqualTo(15);
  }
}
```

- [ ] **Step 2: Run config test**

Run:

```bash
mvn -q -pl apps/risk-engine -am test
```

Expected: `BUILD SUCCESS`, because `RiskJobConfig.from(Map<String, String>)` was added in Task 4.

- [ ] **Step 3: Add Kafka job entrypoint**

Create `apps/risk-engine/src/main/java/com/acme/flinkrisk/engine/PaymentRiskJob.java`:

```java
package com.acme.flinkrisk.engine;

import com.acme.flinkrisk.domain.JsonSerde;
import com.acme.flinkrisk.domain.PaymentEvent;
import com.acme.flinkrisk.domain.RiskDecision;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class PaymentRiskJob {
  private PaymentRiskJob() {
  }

  public static void main(String[] args) throws Exception {
    RiskJobConfig config = RiskJobConfig.fromEnvironment();
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    configureEnvironment(env, config);
    buildKafkaPipeline(env, config);
    env.execute("payment-risk-job");
  }

  static void configureEnvironment(StreamExecutionEnvironment env, RiskJobConfig config) {
    env.enableCheckpointing(config.checkpointInterval().toMillis());
    env.getCheckpointConfig().setCheckpointingConsistencyMode(CheckpointingMode.AT_LEAST_ONCE);
  }

  static void buildKafkaPipeline(StreamExecutionEnvironment env, RiskJobConfig config) {
    KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers(config.kafkaBootstrapServers())
        .setTopics(config.paymentEventsTopic())
        .setGroupId(config.consumerGroup())
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .build();

    DataStream<String> rawEvents = env
        .fromSource(source, WatermarkStrategy.noWatermarks(), "payment-events-kafka-source")
        .uid("payment-events-kafka-source-v1");

    SingleOutputStreamOperator<PaymentEvent> paymentEvents = rawEvents
        .map(JsonSerde::paymentEventFromJson)
        .returns(PaymentEvent.class)
        .name("parse-payment-events")
        .uid("parse-payment-events-v1");

    DataStream<RiskDecision> decisions = PaymentRiskPipeline.decisions(paymentEvents, config);

    KafkaSink<String> decisionSink = KafkaSink.<String>builder()
        .setBootstrapServers(config.kafkaBootstrapServers())
        .setRecordSerializer(KafkaRecordSerializationSchema.builder()
            .setTopic(config.riskDecisionsTopic())
            .setValueSerializationSchema(new SimpleStringSchema())
            .build())
        .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build();

    decisions
        .map(JsonSerde::riskDecisionToJson)
        .returns(String.class)
        .name("serialize-risk-decisions")
        .uid("serialize-risk-decisions-v1")
        .sinkTo(decisionSink)
        .name("risk-decisions-kafka-sink")
        .uid("risk-decisions-kafka-sink-v1");
  }
}
```

- [ ] **Step 4: Build shaded JAR**

Run:

```bash
mvn -q -pl apps/risk-engine -am package
```

Expected: `BUILD SUCCESS` and a shaded JAR at `apps/risk-engine/target/risk-engine-0.1.0-SNAPSHOT.jar`.

- [ ] **Step 5: Commit Flink job entrypoint**

```bash
git add apps/risk-engine
git commit -m "feat: add Kafka-backed payment risk job"
```

### Task 6: Local Docker Compose Runtime And Scripts

**Files:**

- Create: `data/sample-events/payments.ndjson`
- Create: `infra/docker-compose/compose.yaml`
- Create: `scripts/start-local.sh`
- Create: `scripts/create-topics.sh`
- Create: `scripts/replay-sample-events.sh`
- Create: `scripts/submit-job.sh`
- Create: `Makefile`

- [ ] **Step 1: Add sample events**

Create `data/sample-events/payments.ndjson`:

```json
{"eventId":"evt-001","paymentId":"pay-001","accountId":"acct-001","cardId":"card-001","merchantId":"merchant-001","eventType":"PAYMENT_AUTHORIZED","eventTime":"2026-05-15T13:00:00Z","amount":25.00,"currency":"USD","country":"US","deviceId":"device-001","merchantCategory":"grocery"}
{"eventId":"evt-002","paymentId":"pay-002","accountId":"acct-001","cardId":"card-001","merchantId":"merchant-002","eventType":"PAYMENT_AUTHORIZED","eventTime":"2026-05-15T13:00:10Z","amount":750.00,"currency":"USD","country":"US","deviceId":"device-001","merchantCategory":"electronics"}
{"eventId":"evt-003","paymentId":"pay-003","accountId":"acct-001","cardId":"card-001","merchantId":"merchant-003","eventType":"PAYMENT_AUTHORIZED","eventTime":"2026-05-15T13:00:20Z","amount":1250.00,"currency":"USD","country":"US","deviceId":"device-001","merchantCategory":"travel"}
{"eventId":"evt-004","paymentId":"pay-004","accountId":"acct-002","cardId":"card-002","merchantId":"merchant-004","eventType":"PAYMENT_AUTHORIZED","eventTime":"2026-05-15T13:01:05Z","amount":15.00,"currency":"USD","country":"US","deviceId":"device-002","merchantCategory":"coffee"}
```

- [ ] **Step 2: Add Docker Compose stack**

Create `infra/docker-compose/compose.yaml`:

```yaml
services:
  kafka:
    image: apache/kafka:3.9.0
    container_name: flink-risk-kafka
    ports:
      - "29092:29092"
    environment:
      KAFKA_NODE_ID: "1"
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:9093"
      KAFKA_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093,PLAINTEXT_HOST://:29092"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1"
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1"
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0"
      KAFKA_NUM_PARTITIONS: "3"

  jobmanager:
    image: apache/flink:2.2.0-scala_2.12
    container_name: flink-risk-jobmanager
    command: jobmanager
    ports:
      - "8081:8081"
    environment:
      KAFKA_BOOTSTRAP_SERVERS: "kafka:9092"
      PAYMENT_EVENTS_TOPIC: "payment-events"
      RISK_DECISIONS_TOPIC: "risk-decisions"
      RISK_CONSUMER_GROUP: "risk-engine-local"
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: jobmanager
        rest.bind-address: 0.0.0.0
        parallelism.default: 2

  taskmanager:
    image: apache/flink:2.2.0-scala_2.12
    container_name: flink-risk-taskmanager
    command: taskmanager
    depends_on:
      - jobmanager
    environment:
      KAFKA_BOOTSTRAP_SERVERS: "kafka:9092"
      PAYMENT_EVENTS_TOPIC: "payment-events"
      RISK_DECISIONS_TOPIC: "risk-decisions"
      RISK_CONSUMER_GROUP: "risk-engine-local"
      FLINK_PROPERTIES: |
        jobmanager.rpc.address: jobmanager
        taskmanager.numberOfTaskSlots: 4
        parallelism.default: 2
```

- [ ] **Step 3: Add local scripts**

Create `scripts/start-local.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail

docker compose -f infra/docker-compose/compose.yaml up -d
```

Create `scripts/create-topics.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail

docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic payment-events --partitions 3 --replication-factor 1

docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic risk-decisions --partitions 3 --replication-factor 1
```

Create `scripts/replay-sample-events.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail

while IFS= read -r event; do
  printf '%s\n' "$event" | docker compose -f infra/docker-compose/compose.yaml exec -T kafka \
    /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic payment-events
done < data/sample-events/payments.ndjson
```

Create `scripts/submit-job.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail

mvn -q -pl apps/risk-engine -am package

docker cp apps/risk-engine/target/risk-engine-0.1.0-SNAPSHOT.jar \
  flink-risk-jobmanager:/opt/flink/usrlib/risk-engine.jar

docker compose -f infra/docker-compose/compose.yaml exec jobmanager \
  ./bin/flink run \
  -c com.acme.flinkrisk.engine.PaymentRiskJob \
  /opt/flink/usrlib/risk-engine.jar
```

- [ ] **Step 4: Add Makefile**

Create `Makefile`:

```makefile
.PHONY: build test package local-up topics submit replay local-down

build:
	mvn -q -DskipTests package

test:
	mvn test

package:
	mvn -q -pl apps/risk-engine -am package

local-up:
	./scripts/start-local.sh

topics:
	./scripts/create-topics.sh

submit:
	./scripts/submit-job.sh

replay:
	./scripts/replay-sample-events.sh

local-down:
	docker compose -f infra/docker-compose/compose.yaml down
```

- [ ] **Step 5: Make scripts executable**

Run:

```bash
chmod +x scripts/start-local.sh scripts/create-topics.sh scripts/replay-sample-events.sh scripts/submit-job.sh
```

Expected: command exits with status `0`.

- [ ] **Step 6: Verify package still works**

Run:

```bash
mvn -q -pl apps/risk-engine -am package
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 7: Commit local runtime**

```bash
git add data infra scripts Makefile
git commit -m "feat: add local Kafka and Flink runtime"
```

### Task 7: Documentation

**Files:**

- Create: `README.md`
- Create: `docs/00-architecture.md`
- Create: `docs/01-local-development.md`
- Create: `docs/02-flink-api-walkthrough.md`

- [ ] **Step 1: Add README**

Create `README.md`:

````markdown
# Flink Risk Platform

A production-style Java project for learning Apache Flink end to end through a real-time payment risk and fraud detection system.

## First Vertical Slice

The first runnable slice reads payment events from Kafka, evaluates account-level velocity and large-amount rules in Flink, and writes risk decisions to Kafka.

## Requirements

- Java 17
- Maven 3.9+
- Docker
- Docker Compose

## Quick Start

```bash
make test
make package
make local-up
make topics
make submit
make replay
```

Open the Flink UI at http://localhost:8081.

Read decisions:

```bash
docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic risk-decisions \
  --from-beginning
```

Stop local services:

```bash
make local-down
```

## Modules

- `libs/risk-domain`: event and decision models plus JSON helpers
- `libs/risk-rules`: pure risk scoring rules
- `libs/risk-testkit`: shared test fixtures
- `apps/risk-engine`: deployable Flink job

## Documentation

- `docs/00-architecture.md`
- `docs/01-local-development.md`
- `docs/02-flink-api-walkthrough.md`
- `docs/superpowers/specs/2026-05-15-flink-risk-platform-design.md`
````

- [ ] **Step 2: Add architecture doc**

Create `docs/00-architecture.md`:

````markdown
# Architecture

The first slice contains one Flink application: `PaymentRiskJob`.

```text
payment-events Kafka topic
  -> PaymentRiskJob
      -> parse JSON into PaymentEvent
      -> assign event time and watermarks
      -> key by accountId
      -> maintain per-account velocity state
      -> evaluate large-amount and velocity rules
      -> serialize RiskDecision
  -> risk-decisions Kafka topic
```

The code is split so business rules can be tested without Flink:

- `risk-domain` owns stable event and decision contracts.
- `risk-rules` owns deterministic scoring logic.
- `risk-engine` owns Flink sources, sinks, watermarks, keyed state, and operator UIDs.
````

- [ ] **Step 3: Add local development doc**

Create `docs/01-local-development.md`:

````markdown
# Local Development

Run all tests:

```bash
make test
```

Build the deployable JAR:

```bash
make package
```

Start Kafka and Flink:

```bash
make local-up
```

Create Kafka topics:

```bash
make topics
```

Submit the Flink job:

```bash
make submit
```

Replay sample events:

```bash
make replay
```

Inspect the Flink UI:

```text
http://localhost:8081
```

Consume risk decisions:

```bash
docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic risk-decisions \
  --from-beginning
```
````

- [ ] **Step 4: Add Flink API walkthrough**

Create `docs/02-flink-api-walkthrough.md`:

````markdown
# Flink API Walkthrough

`PaymentRiskJob` introduces the core Flink APIs used in the first slice.

## Kafka Source

The job uses `KafkaSource<String>` to read normalized JSON payment events.

## Parsing

`JsonSerde.paymentEventFromJson` maps raw JSON into `PaymentEvent`.

## Event Time

`PaymentRiskPipeline.decisions` assigns timestamps from `PaymentEvent.eventTime` and uses bounded out-of-orderness watermarks.

## Keyed State

`AccountRiskProcessFunction` keys by `accountId` and stores:

- count of payments in the active window
- total amount in the active window
- active window end timestamp

## Timers

The process function registers an event-time timer at the end of each velocity window. When the timer fires, per-account window state is cleared.

## Operator UIDs

The first slice assigns stable UIDs to source, parse, watermark, process, serialize, and sink operators. Stable UIDs are required for reliable savepoint restore during future upgrade exercises.
````

- [ ] **Step 5: Commit documentation**

```bash
git add README.md docs/00-architecture.md docs/01-local-development.md docs/02-flink-api-walkthrough.md
git commit -m "docs: document initial Flink risk slice"
```

### Task 8: CI

**Files:**

- Create: `.github/workflows/ci.yml`

- [ ] **Step 1: Add Maven CI workflow**

Create `.github/workflows/ci.yml`:

```yaml
name: ci

on:
  push:
    branches:
      - main
  pull_request:

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - name: Checkout
        uses: actions/checkout@v4

      - name: Set up Java
        uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: "17"
          cache: maven

      - name: Test
        run: mvn -B test
```

- [ ] **Step 2: Verify local CI command**

Run:

```bash
mvn -B test
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 3: Commit CI**

```bash
git add .github/workflows/ci.yml
git commit -m "ci: add Maven test workflow"
```

## Final Verification

- [ ] **Step 1: Check git status**

Run:

```bash
git status --short
```

Expected: no output.

- [ ] **Step 2: Run full test suite**

Run:

```bash
mvn test
```

Expected: `BUILD SUCCESS`.

- [ ] **Step 3: Build deployable JAR**

Run:

```bash
mvn -q -pl apps/risk-engine -am package
```

Expected: `BUILD SUCCESS` and `apps/risk-engine/target/risk-engine-0.1.0-SNAPSHOT.jar`.

- [ ] **Step 4: Optional local smoke test**

Run:

```bash
make local-up
make topics
make submit
make replay
```

Expected:

- Flink UI is available at `http://localhost:8081`.
- `payment-risk-job` appears in the Flink UI.
- `risk-decisions` contains four decisions for the four sample payment events.

## Self-Review

Spec coverage for this plan:

- Maven multi-module skeleton: Task 1.
- Domain event models: Task 2.
- One Kafka source topic: Task 5 and Task 6.
- One `PaymentRiskJob`: Task 5.
- Velocity and large-amount rules: Task 3 and Task 4.
- Kafka output for `RiskDecision`: Task 5.
- Unit tests for rules: Task 3.
- Basic Flink job behavior test: Task 4.
- Docker Compose stack with Kafka and Flink: Task 6.
- Initial README and local run instructions: Task 7.
- Basic CI: Task 8.

Deferred design-spec areas:

- Postgres enrichment, MinIO checkpoint storage, Grafana dashboards, Kubernetes deployment, HA drills, alert topics, dead-letter topics, and savepoint upgrade drills are not part of this first vertical slice. Each should be implemented through a separate plan once this slice is running and tested.

Red-flag scan:

- The plan contains concrete file paths, code snippets, commands, and expected outcomes for every task.

Type consistency:

- Domain names used by rules and engine match the records created in Task 2.
- `RiskJobConfig` fields used in `AccountRiskProcessFunction` and `PaymentRiskJob` are defined in Task 4.
- Kafka topic names in scripts match the defaults in `RiskJobConfig.localDefaults()`.
