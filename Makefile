COMPOSE ?= docker compose

.DEFAULT_GOAL := help

.PHONY: help up down status stop cleanup dev test test-rust test-python lint fixtures

help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

dev: ## Create the venv and build/install burmese in develop mode
	@test -d .venv || uv venv
	uv pip install maturin
	uv pip install -e '.[test]'
	.venv/bin/maturin develop

test: test-rust test-python ## Run Rust and Python tests

test-rust: ## Run Rust workspace tests
	BURMESE_PY=$(CURDIR)/.venv/bin/python cargo test --workspace

test-python: ## Run Python tests
	uv run pytest tests

lint: ## Check formatting and run clippy
	cargo fmt --all --check
	cargo clippy --workspace --all-targets -- -D warnings

up: ## Start services in the background and wait until healthy
	@$(COMPOSE) up -d --wait

down: ## Stop and remove containers and networks
	@$(COMPOSE) down

status: ## Show service status
	@$(COMPOSE) ps

stop: ## Stop services without removing containers
	@$(COMPOSE) stop

cleanup: ## Remove containers, networks, volumes and orphans
	@$(COMPOSE) down --volumes --remove-orphans

FIXTURES_DIR := crates/burmese-core/tests/fixtures

fixtures: ## Capture golden wire fixtures from real Celery 5.3 and 5.7 (needs `make up`)
	./tests/capture_all.sh 5.3 'celery[redis]==5.3.6 kombu<5.4 billiard<4.3' $(FIXTURES_DIR)
	./tests/capture_all.sh 5.7 'celery[redis]>=5.7,<5.8' $(FIXTURES_DIR)
