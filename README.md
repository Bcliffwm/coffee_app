# Coffee Application

A data engineering practice project that collects coffee product search results from Amazon and Google Shopping through SerpApi, loads them into PostgreSQL, and generates simulated orders for a Kafka stream. A FastAPI web application exposes selected data and a live event feed, while Metabase connects to PostgreSQL for analytics.

## Architecture

1. **Extract:** `src/utils/etl/data_requesting.py` fetches search pages from SerpApi and writes separate raw JSON files for Amazon and Google Shopping. This is a manual step; the archive already includes raw files.
2. **Load:** `src/utils/etl/data_ingest.py` lands each source's raw pages in PostgreSQL, cleans them using source-specific manifests, loads the catalog and search-result tables, and seeds simulated users.
3. **Produce:** the Kafka producer reads users and eligible products from PostgreSQL, generates simulated order events, and publishes approximately one event every five seconds.
4. **Consume:** the database consumer writes events to `order_events`. A PostgreSQL trigger projects each new event into the `orders` table. The consumer commits the Kafka offset after the database transaction succeeds.
5. **Explore:** FastAPI serves data endpoints and a server-sent events (SSE) feed. Metabase provides a separate interface for querying and visualizing the database.

The container stack uses Python 3.13, FastAPI, Gunicorn with Uvicorn workers, PostgreSQL 17.4, Kafka, Quix Streams, and Metabase. The application image installs dependencies with `uv` using `pyproject.toml` and `uv.lock`.

## Prerequisites

- Docker Desktop or Docker Engine with the Compose plugin.
- `make` for the examples below, or use the equivalent `docker compose` commands.
- The archive's `data/raw/` files and `src/sql/backup.sql.gz`. Compose mounts the backup, but does not automatically restore it.
- For local Python commands: Python 3.12 or newer and the dependencies in `pyproject.toml`. For example, install [uv](https://docs.astral.sh/uv/) and run `uv sync` from the project root. Docker builds use Python 3.13 and a frozen lockfile.

## Getting started

1. Extract the archive and open a terminal in the directory containing `docker-compose.yaml` and `Makefile`.

2. Create a `.env` file in that directory. Replace the example credentials with your own values:

   ```dotenv
   POSTGRES_USER=coffee_user
   POSTGRES_PASSWORD=change_me
   POSTGRES_DB=coffee
   DB_PORT=5432
   APP_PORT=8000

   DOCKER_DATABASE_URL=postgresql+psycopg2://coffee_user:change_me@coffee_db:5432/coffee
   DEV_DATABASE_URL=postgresql+psycopg2://coffee_user:change_me@localhost:5432/coffee

   KAFKA_BOOTSTRAP_SERVERS=kafka:9092
   KAFKA_TOPIC=coffee-orders
   KAFKA_GROUP_ID=coffee-live-viewers

   MB_ADMIN_EMAIL=admin@example.com
   MB_ADMIN_PASSWORD=choose_a_strong_password
   MB_DB_USER=metabase
   MB_DB_PASS=replace_with_matching_metabase_database_password
   ```

   The PostgreSQL username and password must match both database URLs. If `DB_PORT` changes, update the port in `DEV_DATABASE_URL`; the container-to-container URL still uses port 5432. `POSTGRES_DB=coffee` matches the database name hard-coded in the supplied Metabase setup and initialization scripts.

   **Metabase credential configuration:** `MB_DB_USER` and `MB_DB_PASS` are used by `metabase_init.sh` to create a PostgreSQL role and by `metabase-init` to connect the analytics database. The `metabase` service also has its application database username and password hard-coded in `docker-compose.yaml`. Set these to the same `MB_DB_USER` and `MB_DB_PASS` values (for example, change the Compose entries to `${MB_DB_USER}` and `${MB_DB_PASS}`) before starting. Keep credentials out of version control.

   The database helper reads `DOCKER_DATABASE_URL` in containers and `DEV_DATABASE_URL` locally. The consumer uses `DATABASE_URL`, which Compose sets from `DOCKER_DATABASE_URL`. All Kafka clients need `KAFKA_BOOTSTRAP_SERVERS`; the producer reads that variable from `.env` even though Compose also sets a differently named `BOOTSTRAP_SERVERS` variable. Compose fixes the database consumer group to `coffee-postgres-v1`.

3. **Prepare the raw data.** Use the included files in `data/raw/`, or run the extraction step described below before starting ingestion. Extraction is not part of `make up`.

4. Build and start the stack:

   ```bash
   make build
   make up
   ```

   PostgreSQL initializes its database scripts on a new volume. Compose starts Kafka, the application, Metabase, and the ingestion and streaming services. The producer waits for successful ingestion. The one-time `ingest` and `metabase-init` containers are expected to exit after completing their work; check their exit codes and logs. Metabase does not declare a database startup dependency in the supplied Compose file, so if it starts before PostgreSQL is ready, inspect its logs and restart it if needed.

5. Check the services:

   ```bash
   make ps
   docker compose logs -f ingest coffee_producer coffee_consumer app metabase metabase-init
   ```

   Open [the application](http://localhost:8000), [the live stream](http://localhost:8000/live), or [Metabase](http://localhost:3000). Use the configured `APP_PORT` if it differs from 8000. Metabase initialization attempts to create the admin account and add a connection named `Coffee DB`; check the `metabase-init` logs to confirm that it succeeded.

6. Stop the stack with `make down`. The PostgreSQL named volume remains available for the next run.

## Requesting the initial data

The archive contains `data/raw/amazon_streaming_data_raw.json` and `data/raw/google_streaming_data_raw.json`, so a fresh API request is not required to use those inputs. When you intentionally want to fetch initial or refreshed data, run the script once from the project root:

```bash
mkdir -p data/raw
uv run python -m src.utils.etl.data_requesting
```

The script requests Amazon coffee results and Google Shopping results for its configured locations, follows returned pagination links, and writes the two files. It overwrites both files when it runs; retain copies if needed. Network access and any required SerpApi account and authentication are necessary. The current script does not configure an API key, so you may need to add authentication to the requests. It also does not validate HTTP status or API error responses: verify the resulting files contain successful search pages before ingesting them. Do not commit credentials.

## Ingestion and data model

The default `ingest` service processes both sources and then seeds users. It lands each source under a newly generated ingestion ID in `raw_search_pages`; the transformation stage cleans the pages and commits the processed marker and source-table inserts in a single transaction. The raw landing is a separate transaction. Google prices are converted in memory with the fixed exchange rates in `data_cleaning.py`; they are illustrative, not live rates.

| Tables | Purpose |
| --- | --- |
| `raw_search_pages`, `processed_ingestions` | Raw JSON pages and successful batch markers |
| `search_metadata` | Search metadata shared by both source pipelines |
| `amazon_products`, `amazon_search_results` | Amazon catalog and search appearances, identified by ASIN |
| `google_products`, `google_search_results` | Google Shopping catalog and search appearances, identified by product ID |
| `users` | Generated users |
| `order_events` | Persisted Kafka events, payloads, timestamps, and Kafka location |
| `orders` | An order projection updated by a database trigger |

The ingestion process uses existing Amazon products without updating them; for Google products it updates `current_price` when a new non-null value is supplied. The producer uses Amazon catalog prices and the latest non-null Google search-result price by search timestamp. Source processing does not automatically rewrite the included `data/processed/` files.

To process one source, seed users separately, or retry a previously landed batch:

```bash
docker compose run --rm ingest python -m src.utils.etl.data_ingest --source amazon
docker compose run --rm ingest python -m src.utils.etl.data_ingest --seed-users
docker compose run --rm ingest python -m src.utils.etl.data_ingest --source google --ingestion-id YOUR-INGESTION-UUID
```

Use `amazon` or `google` with `--ingestion-id`. A successfully processed batch ID is skipped, but running without an ID creates a new batch even for the same file. Existing search IDs can cause a duplicate-key failure. `make ingest` also runs without an ID, so avoid rerunning it blindly against an already populated database. Check logs to identify the source and batch before retrying.

The initialization scripts run automatically only when the PostgreSQL volume is first created. Changes to the SQL files do not automatically migrate an existing volume. `schema.sql` contains destructive `DROP TABLE` statements; do not run it manually against data you want to retain.

## Order events and live streaming

The producer selects a user and an orderable Amazon or Google product, generates an order and one event, and sends it to the configured Kafka topic. The event can be either `ORDER CREATED` or `STATUS CHANGE`; its current random selection can emit a status change as the first event for a newly generated order. It does not yet simulate a sequence of lifecycle events for that order.

The consumer inserts by `event_id`. A duplicate with an identical payload is accepted as already stored; a duplicate ID with a different payload raises an error. After a successful database transaction, the consumer synchronously commits the Kafka offset. This supports safe replay of the same event, though an error stops the consumer and the configured restart policy may retry it.

The database trigger maps `ORDER PENDING`, `ORDERED`, `SHIPPED`, and `DELAYED` to `PROCESSING`; `DELIVERED` to `COMPLETED`; and `CANCELLED` to `CANCELLED`. On an existing order, it updates status as events are inserted. It does not compare event timestamps or enforce terminal-state rules, so an out-of-order event can overwrite a newer status.

Each `/stream` connection uses a unique Kafka consumer group and starts at the latest offset. It displays newly arriving events rather than replaying the full history.

## Web routes

| Route | Purpose |
| --- | --- |
| `GET /` | Landing page |
| `GET /data` | Links to data endpoints |
| `GET /data/amazon_products` | Amazon products as JSON |
| `GET /data/google_products` | Google Shopping products as JSON |
| `GET /data/users` | Generated users as JSON |
| `GET /data/metadata` | Search metadata as JSON |
| `GET /live` | Browser live-feed page |
| `GET /stream` | SSE stream of Kafka messages |
| `GET /docs` | FastAPI interactive API documentation |

## Useful commands

| Command | Action |
| --- | --- |
| `make help` | List available Makefile targets |
| `make build` | Build service images |
| `make up` | Start the Compose services |
| `make ps` | Show container status, including exited containers |
| `make db-shell` | Open `psql` in the database container |
| `make down` | Stop services while retaining the database volume |
| `make dump-db` | Write a compressed database dump to `src/sql/backup.sql.gz` by default |
| `make restore-db` | Restore the configured dump into the running database |
| `make clean` | Stop services and delete named volumes, including PostgreSQL data |

`make up-and-restore` also deletes the database volume and recreates the public schema before restoring the backup. Back up data you need before using either destructive target. The existing `make ingest-local` target references an outdated module path; after installing local dependencies and configuring `DEV_DATABASE_URL`, use `uv run python -m src.utils.etl.data_ingest` from the project root instead. It runs ingestion immediately, so the duplicate-batch caveat above still applies.

## Tests

The repository includes a PostgreSQL schema integration test:

```bash
uv run python -m pytest tests/tests.py
```

It requires a running database and `DEV_DATABASE_URL`. **The current test's expected table names reflect the older schema**, including `products` and `search_results`; it needs updating to the Amazon and Google tables and the order tables before it can pass against the current schema. `check_schema()` also reads `src/sql/schema.sql` relative to the working directory, so run the test from the project root.

## Project layout

```text
.
├── docker-compose.yaml       # Services and dependencies
├── Makefile                  # Development and database commands
├── pyproject.toml            # Python project and dependencies
├── uv.lock                   # Locked Python dependencies
├── data/
│   ├── raw/                  # Amazon and Google source pages
│   └── processed/            # Processed JSON examples
├── data_models/              # Streaming data models
├── src/
│   ├── kafka/                # Kafka producer, database consumer, SSE helper
│   ├── sql/                  # Schema, order projection, Metabase initialization
│   ├── utils/
│   │   ├── data_generator/   # Simulated users and order events
│   │   └── etl/              # Requesting, cleaning, and ingestion
│   └── web_app/              # FastAPI app, templates, and Dockerfile
└── tests/                    # Schema integration test
```

## Development notes

- This is a development project. Faker-generated user records include simulated sensitive fields; the users endpoint and event payloads expose fields such as card numbers. Keep the stack in a trusted environment and use synthetic data only.
- Kafka is advertised as `kafka:9092` inside the Compose network and has no host port mapping. Host-based clients require an additional listener configuration.
- The SQL projection script includes a backfill insert without conflict handling. Reapplying it to a populated database may fail; review it and back up data before rerunning it.
- `src/web_app/default.conf` exists, but the current Compose stack does not start an Nginx service. The repository's `requirements.txt` is present, while the Docker build uses `pyproject.toml` and `uv.lock`.
