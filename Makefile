.PHONY: build test verify package infra-verify flink-image local-up observability-up topics submit replay savepoint recovery-point recover stop ha-status ha-drill tm-drill local-down

build:
	mvn -q -DskipTests package

test:
	mvn test

verify:
	mvn -B clean verify

package:
	mvn -q -pl apps/risk-engine -am package

infra-verify:
	docker compose -f infra/docker-compose/compose.yaml config --quiet
	docker run --rm --entrypoint /bin/promtool \
		-v "$(CURDIR)/infra/prometheus:/etc/prometheus:ro" \
		prom/prometheus:v3.13.0 check config /etc/prometheus/prometheus.yml
	jq -e . infra/grafana/dashboards/flink-risk-overview.json >/dev/null

flink-image:
	docker compose -f infra/docker-compose/compose.yaml build jobmanager

local-up:
	./scripts/start-local.sh

observability-up:
	docker compose --profile observability -f infra/docker-compose/compose.yaml \
		up -d --wait --wait-timeout 180 prometheus grafana

topics:
	./scripts/create-topics.sh

submit:
	./scripts/submit-job.sh

replay:
	./scripts/replay-sample-events.sh

savepoint:
	./scripts/trigger-savepoint.sh

recovery-point:
	./scripts/latest-checkpoint.sh

recover:
	./scripts/recover-job.sh

stop:
	./scripts/stop-job.sh

ha-status:
	./scripts/ha-status.sh

ha-drill:
	./scripts/test-jobmanager-failover.sh

tm-drill:
	./scripts/test-taskmanager-failover.sh

local-down:
	docker compose --profile observability -f infra/docker-compose/compose.yaml down
