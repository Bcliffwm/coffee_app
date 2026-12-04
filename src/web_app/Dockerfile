FROM python:3.11-slim

WORKDIR /app

COPY ./requirments.txt /tmp/requirements.txt
COPY ./src /app/src

RUN python -m pip install --upgrade pip && python -m pip install --no-cache-dir -r /tmp/requirements.txt

CMD ["gunicorn", "--bind", "0.0.0.0:8000", "app:app"]