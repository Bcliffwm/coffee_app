FROM python:3.13-slim

WORKDIR /coffee_app

COPY requirements.txt /tmp/requirements.txt
RUN python -m pip install --upgrade pip && python -m pip install --no-cache-dir -r /tmp/requirements.txt && rm -f /tmp/requirements.txt

COPY ./src/web_app /coffee_app/app/
COPY ./src /coffee_app/src
COPY src/sql/schema.sql /coffee_app/app/sql/schema.sql


CMD ["sh", "-c", "gunicorn -k uvicorn.workers.UvicornWorker --bind 0.0.0.0:${APP_PORT:-8000} app.app:app"]