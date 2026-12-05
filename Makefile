-include .env
export

COMPOSE := docker compose
COMPOSE_FILE := docker-compose.yaml
DC := $(COMPOSE) -f $(COMPOSE_FILE)

.PHONY: help build up down down-all restart logs ps clean up-db db-shell

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'


build: ## Build or rebuild service images
	$(DC) build
	
up: ## build and stand up all services and run in detached mode
	$(DC) up -d

down: ## stop all services
	$(DC) down

restart: ## restarts all services - does not delete volumes
	down up

down-all: ## stop all services and remove all volumes
	$(DC) down --volumes

up-db: ## Stand up only the database container and run ingestion process
	$(COMPOSE) up --build -d coffee_db

db-shell: ## starts a postgresql shell and connects to the coffee_db
	$(DC) exec coffee_db psql -U $(POSTGRES_USER) -d $(POSTGRES_DB)
ps: ## list running containers
	$(DC) ps

logs: ## follow logs for all services
	$(DC) logs -f --tail=100 $(s)

clean: ## Stop containers and delete named volumes (wipes DB)
	$(DC) down -v --remove-orphans