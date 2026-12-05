FROM python:3.13-slim

WORKDIR /coffee_app

COPY requirements.txt /tmp/requirements.txt
RUN python -m pip install --upgrade pip && python -m pip install --no-cache-dir -r /tmp/requirements.txt

COPY ./src/web_app /coffee_app/app/
COPY ./src /coffee_app/src
COPY ./src/sql/create_tables.sql /coffee_app/app/sql/create_tables.sql
COPY ./data/processed_coffee_data.json /coffee_app/data/processed_coffee_data.json

CMD ["sh", "-c", "gunicorn --bind 0.0.0.0:${APP_PORT:-8000} app.app:app"]