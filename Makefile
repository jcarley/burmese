COMPOSE ?= docker compose

.DEFAULT_GOAL := help

.PHONY: help up down status stop cleanup dev test test-rust test-python test-no-celery lint fixtures test-matrix test-linux test-linux-image test-linux-memory

help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

dev: ## Create the venv and build/install burmese in develop mode
	@test -d .venv || uv venv
	uv pip install maturin
	uv pip install -e '.[test,interop]'
	.venv/bin/maturin develop

test: test-rust test-python ## Run Rust and Python tests

# Overridden by test-matrix to run against another venv.
BURMESE_PY ?= $(CURDIR)/.venv/bin/python
PYTEST ?= uv run pytest

test-rust: ## Run Rust workspace tests
	BURMESE_PY=$(BURMESE_PY) cargo test --workspace

test-python: ## Run Python tests
	$(PYTEST) tests

NO_CELERY_VENV := .no-celery-venv

test-no-celery: ## Run the Python tests in a venv without Celery, kombu or billiard (Celery legs skip)
	@test -d $(NO_CELERY_VENV) || uv venv --python 3.12 $(NO_CELERY_VENV)
	uv pip install --python $(NO_CELERY_VENV)/bin/python maturin -e '.[test]'
	VIRTUAL_ENV=$(CURDIR)/$(NO_CELERY_VENV) $(NO_CELERY_VENV)/bin/maturin develop
	$(NO_CELERY_VENV)/bin/python -c 'import importlib.util as u; bad = [m for m in ("celery", "kombu", "billiard") if u.find_spec(m)]; assert not bad, bad'
	$(NO_CELERY_VENV)/bin/python -m pytest tests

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

# redis-py 5.3.x guards PubSub commands with a non-reentrant Lock; Celery 5.3's
# AsyncResult.__del__ unsubscribes from a GC finalizer, which can deadlock the
# producer (test) process mid-subscribe. 5.2 has no such lock (6.x+ uses an RLock).
CELERY_53 := 'celery[redis]==5.3.6' 'kombu<5.4' 'billiard<4.3' 'redis<5.3'
CELERY_57 := 'celery[redis]>=5.7,<5.8'
MATRIX_VENV_53 := .matrix-venv-5.3

test-matrix: ## Run `make test` on Celery 5.3.6 (throwaway venv) and latest 5.7 (.venv); needs `make up`
	@test -d $(MATRIX_VENV_53) || uv venv --python 3.12 $(MATRIX_VENV_53)
	uv pip install --python $(MATRIX_VENV_53)/bin/python maturin -e '.[test,interop]' $(CELERY_53)
	VIRTUAL_ENV=$(CURDIR)/$(MATRIX_VENV_53) $(MATRIX_VENV_53)/bin/maturin develop
	$(MATRIX_VENV_53)/bin/python -c 'import celery, redis; assert celery.__version__ == "5.3.6", celery.__version__; print("celery", celery.__version__, "redis-py", redis.__version__)'
	$(MAKE) test BURMESE_PY=$(CURDIR)/$(MATRIX_VENV_53)/bin/python PYTEST='$(MATRIX_VENV_53)/bin/python -m pytest'
	uv pip install --upgrade $(CELERY_57)
	.venv/bin/python -c 'import celery, redis; assert celery.__version__.startswith("5.7."), celery.__version__; print("celery", celery.__version__, "redis-py", redis.__version__)'
	$(MAKE) test
	$(MAKE) test-no-celery

# The container joins the Redis container's network namespace (no host port
# forwarding in the path) and uses DB 14, so it never collides with host runs on DB 15.
LINUX_IMAGE := burmese-linux-test
REDIS_CONTAINER = $(shell $(COMPOSE) ps -q redis)

LINUX_RUN = docker run --rm --cpus 2 --memory 2g --network container:$(REDIS_CONTAINER) \
	-e BURMESE_TEST_REDIS_URL=redis://localhost:6379/14 $(LINUX_IMAGE)

test-linux-image:
	@test -n "$(REDIS_CONTAINER)" || { echo "Redis is not running; run 'make up'"; exit 1; }
	docker build -t $(LINUX_IMAGE) -f tests/linux/Dockerfile .

test-linux: test-linux-image ## Run the full Rust + Python suites in a Linux container (2 CPUs, 2 GiB); needs `make up`
	$(LINUX_RUN) sh -c 'cargo test --workspace && pytest tests -rs'

test-linux-memory: test-linux-image ## Run the PSS memory test vs Celery in a Linux container (2 CPUs, 2 GiB); needs `make up`
	$(LINUX_RUN) pytest tests/test_e2e_interop.py -k memory -s -rs
