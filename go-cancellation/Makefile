DATABASE_URL ?= postgres://demo:demo@localhost:54329/canceldemo?sslmode=disable
SERVER       ?= http://localhost:8080
SCENARIO     ?= happy-path
LOAD         ?= dropped-context

.DEFAULT_GOAL := help

.PHONY: help
help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-18s %s\n", $$1, $$2}'

.PHONY: db-up
db-up: ## Start Postgres in Docker and wait until it accepts connections
	docker compose up -d --wait postgres

.PHONY: db-down
db-down: ## Stop Postgres and delete its data
	docker compose down -v

.PHONY: build
build: ## Build bin/canceldemo
	go build -o bin/canceldemo ./cmd/canceldemo

.PHONY: test
test: ## Run unit tests with the race detector
	go test -race ./...

.PHONY: test-integration
test-integration: db-up ## Run unit and Postgres integration tests
	CANCELDEMO_TEST_DATABASE_URL='$(DATABASE_URL)' go test -race -count=1 ./...

.PHONY: lint
lint: ## Check formatting and run go vet and staticcheck
	@test -z "$$(gofmt -l .)" || { gofmt -l .; echo "gofmt needed"; exit 1; }
	go vet ./...
	staticcheck ./...

.PHONY: serve
serve: build ## Run the server with the UI on :8080; it accepts shutdown requests from this machine
	./bin/canceldemo serve --db-url '$(DATABASE_URL)' --allow-shutdown

.PHONY: demo
demo: build ## Run SCENARIO from the CLI against SERVER
	./bin/canceldemo run --server '$(SERVER)' --scenario '$(SCENARIO)'

.PHONY: load
load: build ## Burst LOAD runs (dropped-context or client-abort) at SERVER and time a healthy run alongside
	./bin/canceldemo load --server '$(SERVER)' --scenario '$(LOAD)'
