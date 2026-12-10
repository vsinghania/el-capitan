.PHONY: fmt fmt-check vet test build check env db-up db-stop infra-up infra-stop migrate startup-check serve test-integration test-phase4-restart test-phase2-broker

fmt:
	gofmt -w .

fmt-check:
	@unformatted="$$(gofmt -l .)" || exit $$?; \
	if [ -n "$$unformatted" ]; then \
		printf 'Run make fmt to format these files:\n%s\n' "$$unformatted"; \
		exit 1; \
	fi

vet:
	go vet ./...

test:
	go test ./...

build:
	go build ./...

check: fmt-check vet test build

env:
	@sh scripts/dev-env.sh

db-up:
	docker compose up -d --wait postgres

db-stop:
	docker compose stop postgres

infra-up:
	docker compose up -d --wait postgres rabbitmq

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

# Subprocess scenarios exercise real lease expiry, restart and independent
# consumer builds. Give them their own package test deadline.
integration_subprocess_tests = ^Test(WorkerProcessKilledAfterACKRecoversAndRenewsLease|PausedWorkerCannotResumeSupersededOwnership|ActiveHeartbeatsStopAtAbsoluteDeadline|QuarantinedValidDispatchIsReconciled|CheckpointAndAcknowledgementSurviveWorkerProcessDeath|OrchestrationRollsBackUncommittedTransaction|WorkflowRunReferenceConsumer)$$

test-integration:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		export TEST_DATABASE_URL="$${TEST_DATABASE_URL:-$$DATABASE_URL}" \
			TEST_BROKER_URL="$${TEST_BROKER_URL:-$$BROKER_URL}"; \
		go test -race -tags=integration -count=1 -timeout=60s \
			-skip '$(integration_subprocess_tests)' \
			./internal/taskdefinition/internal/postgres \
			./internal/platform/postgres ./internal/dispatch/internal/rabbitmq ./cmd/workflow-engine && \
		go test -race -tags=integration -count=1 -timeout=60s \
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
		go test -race -tags=integration -count=1 -timeout=90s \
		-run '^TestRestrictedWorkerCredentialsAndRabbitMQRestart$$' ./cmd/workflow-engine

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
