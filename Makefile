.PHONY: build test package local-up topics submit replay savepoint local-down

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

savepoint:
	./scripts/trigger-savepoint.sh

local-down:
	docker compose -f infra/docker-compose/compose.yaml down
