FROM python:3.13-slim

# Copying uv binary from official image
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

WORKDIR /coffee_app

COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

# Putting virtual env PATH so for python and gunicorn
ENV PATH="/coffee_app/.venv/bin:$PATH"

# COPY requirements.txt /tmp/requirements.txt
# RUN python -m pip install --upgrade pip && python -m pip install --no-cache-dir -r /tmp/requirements.txt && rm -f /tmp/requirements.txt

COPY ./src/web_app /coffee_app/app/
COPY ./src /coffee_app/src
COPY src/sql/schema.sql /coffee_app/app/sql/schema.sql

CMD ["sh", "-c", "gunicorn -k uvicorn.workers.UvicornWorker --bind 0.0.0.0:${APP_PORT:-8000} app.app:app"]