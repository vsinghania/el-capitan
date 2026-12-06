.PHONY: fmt fmt-check vet test build check env db-up db-stop infra-up infra-stop migrate startup-check serve test-integration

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

test-integration:
	@if [ -f .env ]; then set -a; . ./.env; set +a; fi; \
		TEST_DATABASE_URL="$${TEST_DATABASE_URL:-$$DATABASE_URL}" \
		TEST_BROKER_URL="$${TEST_BROKER_URL:-$$BROKER_URL}" \
		go test -race -tags=integration -count=1 -timeout=60s \
		./internal/job/internal/postgres ./internal/task/internal/postgres \
		./internal/platform/postgres ./internal/dispatch/internal/rabbitmq ./cmd/workflow-engine
