# Coffee Application

A coffee-shopping data engineering project that loads product search results into PostgreSQL, generates simulated users and orders, and streams order events through Kafka. A Flask application exposes the data and displays a live event feed.

This is a development and learning project. The current event generator and consumer are a starting point for a fuller order-processing pipeline.

## Architecture

1. **Data requesting** obtains coffee search response pages from SerpApi and saves them to `data/streaming_coffee_data_raw.json`. Run this once to create the initial input, or reuse the file supplied with the archive.
2. **Ingestion** reads that raw JSON, lands the pages in PostgreSQL as JSONB, cleans the results, and loads search metadata, products, search results, and generated users.
3. **Producer** reads users and products from PostgreSQL, creates simulated order events, and publishes them to a Kafka topic approximately every five seconds.
4. **Consumer** subscribes to the topic and logs events. It does not yet persist orders or event history.
5. **Web application** serves data endpoints and streams Kafka messages to a browser using server-sent events (SSE).

The stack uses Python 3.13, Flask, Gunicorn, PostgreSQL 17.4, Kafka, Quix Streams, SQLAlchemy, pandas, and Docker Compose.

## Prerequisites

- Docker Engine or Docker Desktop with the Docker Compose plugin
- `make` for the commands below (or use the equivalent `docker compose` commands)
- The `data/` directory, including `streaming_coffee_data_raw.json`, and `src/sql/backup.sql.gz` from the project archive. Compose mounts these paths; the backup is not automatically restored.

## Setting up your environment
1. Create your local development environment:
```
python -m venv {name_of_your_environment}
activate {name_of_your_environment}
pip install -r requirements.txt
```
2. Download Docker - Docker Desktop is highly recommended
3. Download 
## Getting started

1. Extract the project and open a terminal in the `coffee_app` directory, alongside `docker-compose.yaml` and `Makefile`.
2. Create or update `.env` in that directory. The following is an example for local development; choose your own password and use the same credentials in both database URLs:

   ```dotenv
   POSTGRES_USER=coffee_user
   POSTGRES_PASSWORD=change_me
   POSTGRES_DB=coffee_db
   DB_PORT=5432
   APP_PORT=8000

   DOCKER_DATABASE_URL=postgresql+psycopg2://coffee_user:change_me@coffee_db:5432/coffee_db
   DEV_DATABASE_URL=postgresql+psycopg2://coffee_user:change_me@localhost:5432/coffee_db

   KAFKA_BOOTSTRAP_SERVERS=kafka:9092
   KAFKA_TOPIC=coffee-orders
   KAFKA_CONSUMER_GROUP=coffee-processing-group
   KAFKA_GROUP_ID=flask-sse-group
   ```

   If you change `DB_PORT`, update the port in `DEV_DATABASE_URL` too. The Docker URL uses the Compose service name `coffee_db` and internal port 5432. The Python database helper selects `DOCKER_DATABASE_URL` in containers and `DEV_DATABASE_URL` outside containers; setting `DATABASE_URL` alone is insufficient. The application code reads `KAFKA_BOOTSTRAP_SERVERS`, even though the producer's Compose configuration also sets a differently named `BOOTSTRAP_SERVERS` variable.

3. **Prepare the raw data.** If `data/streaming_coffee_data_raw.json` already exists, use it and skip data requesting. If you need to generate it, follow [Requesting the initial data](#requesting-the-initial-data) before starting ingestion.

4. Build and start the services:

   ```bash
   make build
   make up
   ```

   Compose starts PostgreSQL and Kafka, runs the one-time ingestion service, and starts the producer after the ingestion service completes successfully. The consumer and web application run as separate services. Database initialization runs `src/sql/schema.sql` when the PostgreSQL volume is first created.

5. Check status and logs:

   ```bash
   make ps
   docker compose logs -f ingest coffee_producer coffee_consumer app
   ```

   An exited ingestion container with exit code 0 is expected. Once events are being produced, visit [http://localhost:8000](http://localhost:8000) and open [the live stream](http://localhost:8000/live). If you changed `APP_PORT`, use that port instead.

6. Stop the stack when finished:

   ```bash
   make down
   ```

   This retains the PostgreSQL named volume for later use.

## Web routes

| Route | Purpose |
| --- | --- |
| `GET /` | Landing page |
| `GET /data` | Data page |
| `GET /data/products` | Product records as JSON |
| `GET /data/users` | User records as JSON |
| `GET /data/metadata` | Search metadata as JSON |
| `GET /live` | Browser page for the live feed |
| `GET /stream` | SSE endpoint backed by a Kafka consumer |

Each browser stream uses a unique consumer group and starts at the latest offset, so it displays new events rather than replaying the entire topic.

## Requesting the initial data

`src/utils/etl/data_requesting.py` is the extraction step. It requests Amazon coffee search results through SerpApi, follows the pagination links returned by the API, and writes the collected response pages as a JSON list to `data/streaming_coffee_data_raw.json`. The Compose stack does not run this script automatically.

The project archive already includes the raw JSON, so you can use it directly. To create the initial file yourself, run the requesting script once from the project root before starting the ingestion service:

```bash
mkdir -p data
python -m src.utils.etl.data_requesting
```

This requires Python with `requests` installed, network access, and any SerpApi account or authentication required by the service. The current script does not read an API key from an environment variable or otherwise configure one, so you may need to add authentication to the request before it works with your account. Avoid hard-coding or committing credentials. Check that the resulting file contains a list of successful search response pages before ingesting it; the script does not currently validate HTTP status or API error responses. Running it again overwrites the raw JSON file, so keep a copy if you need the existing data. Run it again only when you intentionally want a fresh extract.

## Data and ingestion

After the initial extraction, `data/streaming_coffee_data_raw.json` is the input to the ingestion service. The ingestion script creates a new batch ID, stores raw pages in `raw_search_pages`, and processes them into:

- `search_metadata`: one row per search ID.
- `products`: catalog records keyed by ASIN; existing products are left unchanged.
- `search_results`: product appearances and prices for each search.
- `users`: generated user records.
- `processed_ingestions`: a marker for batches processed successfully.

The marker and supporting-table inserts are committed together. Reprocessing an **existing batch ID** skips a batch that has already succeeded:

```bash
docker compose run --rm ingest python -m src.utils.etl.data_ingest --ingestion-id YOUR-INGESTION-UUID
```

Running ingestion without an ID lands a **new** batch every time. It does not deduplicate the source file across batches; rerunning the same input can fail on existing search IDs or users. Check `docker compose logs ingest` before retrying. `make ingest` runs ingestion again without an ID, so it is generally unnecessary after a successful `make up`.

The schema is initialized only for a new PostgreSQL data volume. Changing `schema.sql` does not migrate an existing database; moreover, the script contains `DROP TABLE` statements, so running it manually destroys the corresponding tables and data.

## Useful commands

| Command | Action |
| --- | --- |
| `make help` | List Makefile commands |
| `make build` | Build service images |
| `make up` | Start all services |
| `make ps` | Show container status, including exited containers |
| `make db-shell` | Open `psql` in the database container |
| `make down` | Stop services and retain the database volume |
| `make dump-db` | Write a compressed database dump to `src/sql/backup.sql.gz` by default |
| `make restore-db` | Restore the configured dump into the running database |
| `make clean` | Stop services and delete named volumes, including the database |

`make up-and-restore` also deletes the database volume and recreates the public schema before restoring the backup. Review the Makefile and back up any data you want to keep before using either destructive command. The existing `ingest-local` Make target references an outdated module path; use `python -m src.utils.etl.data_ingest` from the project root for local execution after configuring Python dependencies and `DEV_DATABASE_URL`.

## Tests

The current test checks that the database contains the expected tables. It requires a running PostgreSQL database initialized with the project schema, Python dependencies installed locally, and a working `DEV_DATABASE_URL` in `.env`. From the project root:

```bash
python -m pytest tests/tests.py
```

This is a database integration test, not an isolated unit test. It expects the public schema's table names to match the six specified tables exactly.

## Project layout

```text
coffee_app/
├── docker-compose.yaml       # Services and dependencies
├── Makefile                  # Development and database commands
├── requirements.txt          # Python dependencies
├── data/                     # Raw and processed coffee search data
├── data_models/              # Streaming data models
├── src/
│   ├── kafka/                # Kafka producer and consumers
│   ├── sql/                  # Database schema and compressed backup
│   ├── utils/
│   │   ├── data_generator/   # Simulated users and order events
│   │   └── etl/              # Data requesting, cleaning, and ingestion
│   └── web_app/              # Flask app, templates, and Dockerfile
└── tests/                    # Database schema test
```

## Current limitations and development notes

- The producer generates a new order and then randomly chooses an event type. A status-change event can therefore be the first event emitted for that order; the code does not yet model a sequence of status changes for the same order. `create_order()` itself starts with `ORDER PENDING`.
- The standalone consumer currently prints events; order persistence, event history, and end-to-end idempotency are not implemented. The schema does not yet include order tables.
- Faker-generated user records include simulated sensitive fields. The user endpoint and emitted events can expose these fields, including card numbers. Use only synthetic data in a trusted development environment; do not expose this configuration publicly.
- Kafka is advertised as `kafka:9092` for containers on the Compose network and has no host port mapping. A host-based Kafka client needs a separately configured advertised listener.
- `src/web_app/default.conf` is present, but the current Compose stack does not start an Nginx service.
- Do not commit `.env` or real credentials. The provided `.gitignore` excludes `.env` and `data/`; supply the data separately when sharing the project.
