COMPOSE := docker compose

.PHONY: up
up: ## build and stand up all services
	$(COMPOSE) up --build --abort-on-container-exit

.PHONY: down-all
down-all: ## stop all services and remove all volumes
	$(COMPOSE) down --volumes

.PHONY: down
down: ## stop all services
	$(COMPOSE) down

.PHONY: up-db
up-db: ## Stand up only the database container and run ingestion process
	$(COMPOSE) up --build -d postgres ingest