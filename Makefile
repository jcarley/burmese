COMPOSE ?= docker compose

.DEFAULT_GOAL := help

.PHONY: help up down status stop cleanup

help: ## Show this help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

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
