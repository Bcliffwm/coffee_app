-include .env

COMPOSE := docker compose
COMPOSE_FILE := docker-compose.yaml
DC := $(COMPOSE) -f $(COMPOSE_FILE)
PYTHON ?= python

.PHONY: help build up down restart up-db db-shell ingest ingest-local ps clean up-and-ingest

help:
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-15s\033[0m %s\n", $$1, $$2}'

build: ## Build or rebuild service images
	$(DC) build

up: ## Start all Compose services in detached mode
	$(DC) up -d

down: ## Stop Compose services without deleting volumes
	$(DC) down

restart: ## Recreate the running stack without deleting volumes
	$(DC) down
	$(DC) up -d

up-db: ## Start only PostgreSQL
	$(DC) up -d coffee_db

db-shell: ## Open a PostgreSQL shell inside the database container
	$(DC) exec coffee_db psql -U "$(POSTGRES_USER)" -d "$(POSTGRES_DB)"

ingest: ## Run ingestion inside Docker
	$(DC) run --rm ingest

ingest-local: ## Run local Python against the Docker PostgreSQL database
	DATABASE_URL="$(DEV_DATABASE_URL)" $(PYTHON) -m src.utils.data_ingest

ps: ## Show all running containers
	$(DC) ps -a

clean: ## Stops all containers and deletes named volumes (wipes DB)
	$(DC) down -v --remove-orphans

up-and-ingest: ## Start the app and database, then run ingestion
	$(DC) up -d app coffee_db
	$(DC) run --rm ingest