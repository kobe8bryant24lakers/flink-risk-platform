.PHONY: build test verify package local-up topics submit replay savepoint recovery-point recover stop ha-status ha-drill local-down

build:
	mvn -q -DskipTests package

test:
	mvn test

verify:
	mvn -B clean verify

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

local-down:
	docker compose -f infra/docker-compose/compose.yaml down
