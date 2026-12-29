.PHONY: fmt fmt-check vet test build check-server check-sdk-go check-sdk-typescript \
	generate-sdk check-generated-sdk check test-race env db-up db-stop infra-up infra-stop \
	up migrate startup-check serve test-integration test-phase4-restart test-phase2-broker

go_format_paths := cmd internal sdk/go test/integration *.go

fmt:
	gofmt -w $(go_format_paths)

fmt-check:
	@unformatted="$$(gofmt -l $(go_format_paths))" || exit $$?; \
	if [ -n "$$unformatted" ]; then \
		printf 'Run make fmt to format these files:\n%s\n' "$$unformatted"; \
		exit 1; \
	fi

vet:
	GOWORK=off go vet ./...
	cd sdk/go && GOWORK=off go vet ./...

test:
	GOWORK=off go test ./...
	cd sdk/go && GOWORK=off go test ./...

build:
	GOWORK=off go build ./...
	cd sdk/go && GOWORK=off go build ./...

check-server:
	GOWORK=off go vet ./...
	GOWORK=off go test ./...
	GOWORK=off go build ./...

check-sdk-go:
	cd sdk/go && GOWORK=off go vet ./... && GOWORK=off go test ./... && GOWORK=off go build ./...

check-sdk-typescript:
	npm --prefix sdk/typescript run typecheck
	npm --prefix sdk/typescript test

generate-sdk:
	node scripts/generate-sdk.mjs

check-generated-sdk:
	node scripts/generate-sdk.mjs --check
	cmp LICENSE sdk/go/LICENSE
	cmp LICENSE sdk/typescript/LICENSE

check: fmt-check check-server check-sdk-go check-sdk-typescript check-generated-sdk

test-race:
	GOWORK=off go test -race ./...
	cd sdk/go && GOWORK=off go test -race ./...

env:
	@sh scripts/dev-env.sh

# Runs the full stack for other products on the dark-platform network.
up:
	@docker network inspect dark-platform > /dev/null 2>&1 || \
		docker network create dark-platform > /dev/null || \
		docker network inspect dark-platform > /dev/null
	docker compose up -d --build --wait --remove-orphans

db-up:
	docker compose up -d --wait postgres

db-stop:
	docker compose stop postgres

# Publishes the broker on loopback for an engine, workers and tests on the host.
host_compose = COMPOSE_FILE="$${COMPOSE_FILE:-compose.yaml:compose.host.yaml}" docker compose

infra-up:
	$(host_compose) up -d --wait --remove-orphans postgres rabbitmq
	$(host_compose) run --rm -T broker-init

infra-stop:
	docker compose stop postgres rabbitmq

migrate:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		go run ./cmd/workflow-engine migrate

startup-check:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		go run ./cmd/workflow-engine check

serve:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		go run ./cmd/workflow-engine serve

.PHONY: demo demo-stop
demo:
	sh scripts/demo.sh run

demo-stop:
	sh scripts/demo.sh stop

# These scenarios exercise real lease expiry, restart, schedules and independent
# consumer builds. Give them their own package test deadline.
integration_subprocess_tests = ^Test(WorkerProcessKilledAfterClaimRecoversAndRenewsLease|WorkerProcessKilledOnFinalAttemptIsNotRetriedByBroker|WorkerProcessKilledAfterOutcomeCommitDoesNotRunAgain|PausedWorkerCannotResumeSupersededOwnership|ActiveHeartbeatsStopAtAbsoluteDeadline|QuarantinedValidDispatchIsReconciled|CheckpointAndAcknowledgementSurviveWorkerProcessDeath|OrchestrationRollsBackUncommittedTransaction|WorkflowRunReferenceConsumer|FixedDelayScheduleThroughWorkers)$$

test-integration:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		export TEST_DATABASE_URL="$${TEST_DATABASE_URL:-$$DATABASE_URL}" \
			TEST_BROKER_URL="$${TEST_BROKER_URL:-$$BROKER_URL}"; \
		go test -race -tags=integration -count=1 -timeout=120s \
			-skip '$(integration_subprocess_tests)' \
			./internal/taskdefinition/internal/postgres ./internal/schedule/internal/postgres \
			./internal/platform/postgres ./internal/execution/internal/postgres \
			./internal/dispatch/internal/rabbitmq ./internal/integrationtest ./cmd/workflow-engine && \
		go test -race -tags=integration -count=1 -timeout=120s \
			-run '$(integration_subprocess_tests)' ./cmd/workflow-engine

# Restart only a PostgreSQL container created by this test. The configured
# integration broker remains available and sees only generated test queues.
test-phase4-restart:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		TEST_BROKER_URL="$${TEST_BROKER_URL:-$$BROKER_URL}" PHASE4_TEST_DATABASE_RESTART=1 \
		go test -race -tags=integration -count=1 -timeout=60s \
		-run '^TestRetrySurvivesIsolatedPostgresServiceAndWorkerRestart$$' ./cmd/workflow-engine

# Use an isolated RabbitMQ container for permission checks and broker restart.
test-phase2-broker:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		TEST_DATABASE_URL="$${TEST_DATABASE_URL:-$$DATABASE_URL}" PHASE2_TEST_BROKER_RESTART=1 \
		go test -race -tags=integration -count=1 -timeout=120s \
		-run '^Test(RestrictedWorkerCredentialsAndRabbitMQRestart|AssignmentOutlivesBrokerAcknowledgementTimeout|DevelopmentBrokerUpgradeKeepsUsersAndQueues|BrokerRefusesAVolumeWithSeveralNodes|AcknowledgementTimeoutPolicyKeepsOtherSettings|TenantProvisioningAgainstRabbitMQ)$$' ./cmd/workflow-engine

# Additional Phase 6 coverage uses owned schemas, queue names and subprocesses.
.PHONY: test-workflow-reliability test-workflow-fault-injection benchmark-workflow
test-workflow-reliability:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		TEST_DATABASE_URL="$${TEST_DATABASE_URL:-$$DATABASE_URL}" \
		TEST_BROKER_URL="$${TEST_BROKER_URL:-$$BROKER_URL}" \
		go test -race -tags=integration,reliability -count=1 -timeout=100s \
		-run '^TestReliability' ./cmd/workflow-engine ./test/integration

# The RabbitMQ stop/start scenario starts and removes its own broker container.
test-workflow-fault-injection:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		TEST_DATABASE_URL="$${TEST_DATABASE_URL:-$$DATABASE_URL}" \
		TEST_BROKER_URL="$${TEST_BROKER_URL:-$$BROKER_URL}" WORKFLOW_TEST_RESUME_BROKER_RESTART=1 \
		go test -race -tags=integration,reliability -count=1 -timeout=110s \
		-run '^Test(EngineProcessRestartsAfterSuspensionAndResumeCommit|RabbitMQRestartsWhileResumeTransactionIsOpen|PublisherRecoversLostRabbitMQConfirmation|AdmissionRecoversWhenPostgresCommitReplyIsLost)$$' ./test/integration

benchmark-workflow:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		TEST_DATABASE_URL="$${TEST_DATABASE_URL:-$$DATABASE_URL}" \
		TEST_BROKER_URL="$${TEST_BROKER_URL:-$$BROKER_URL}" WORKFLOW_TEST_PERFORMANCE=1 \
		go test -tags=integration,reliability -v -count=1 -timeout=7m \
		-run '^TestWorkflowPerformanceBaseline$$' ./test/integration

.PHONY: test-typescript-client-integration
test-typescript-client-integration:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		sh scripts/test-typescript-client.sh

.PHONY: test-typescript-worker-integration
test-typescript-worker-integration:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		sh scripts/test-typescript-client.sh worker
