# Standard NSaaS commands for humans and coding agents.
# `make help` lists the targets; `make verify` is the definition of done.

.DEFAULT_GOAL := help

UV ?= uv run
GO ?= go

.PHONY: help sync docs test lint worker worker-test verify verify-python e2e

help: ## show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) \
		| sort \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

sync: ## create/refresh the uv virtualenv
	uv sync

docs: ## restore local-only docs (ARCHITECTURE.md, PROGRESS.md) from git history
	bash scripts/restore_docs.sh

test: ## run the pytest suite (control plane + adapters)
	$(UV) pytest

lint: ## ruff over the Python tree
	$(UV) ruff check .

verify-python: ## Python-only gate (test + lint)
	$(MAKE) test
	$(MAKE) lint

worker: ## build the Go worker for this host (no CGO)
	cd worker && CGO_ENABLED=0 $(GO) build -o nsaas-worker .

worker-test: ## gofmt + go vet + go test -race for the Go worker
	cd worker && test -z "$$(gofmt -l .)" && $(GO) vet ./... && $(GO) test -race ./...

verify: ## full gate: pytest + ruff + Go checks
	$(MAKE) verify-python
	$(MAKE) worker-test

e2e: ## submit the mock smoke experiment to the joined cluster
	$(UV) nsaas submit examples/mock_exp.yaml
