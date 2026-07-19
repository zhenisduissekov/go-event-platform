.DEFAULT_GOAL := help

# Only targets that are actually implemented are listed (PLAN.md §21).

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

.PHONY: deps
deps: ## Download and tidy module dependencies
	go mod tidy

.PHONY: fmt
fmt: ## Format all Go code
	gofmt -w .

.PHONY: vet
vet: ## Run go vet
	go vet ./...

.PHONY: test
test: ## Run all tests
	go test ./...

.PHONY: test-unit
test-unit: ## Run unit tests only (short mode)
	go test -short ./...

.PHONY: build
build: ## Build all binaries into ./bin
	go build -o bin/api ./cmd/api
	go build -o bin/publisher ./cmd/publisher
	go build -o bin/worker ./cmd/worker

.PHONY: run-api
run-api: ## Run the API service locally
	go run ./cmd/api

.PHONY: run-publisher
run-publisher: ## Run the publisher service locally
	go run ./cmd/publisher

.PHONY: run-worker
run-worker: ## Run the worker service locally
	go run ./cmd/worker

.PHONY: up
up: ## Start the local stack (Docker Compose)
	docker compose up --build

.PHONY: down
down: ## Stop the local stack and remove volumes
	docker compose down -v

.PHONY: logs
logs: ## Tail logs from the local stack
	docker compose logs -f

.PHONY: compose-config
compose-config: ## Validate the Docker Compose file
	docker compose config

.PHONY: smoke
smoke: ## Run the end-to-end smoke test against the running stack
	API=$(or $(API),http://localhost:8088) ./scripts/smoke.sh

.PHONY: test-integration
test-integration: ## Run integration tests (starts throwaway containers)
	go test ./internal/repository/...
