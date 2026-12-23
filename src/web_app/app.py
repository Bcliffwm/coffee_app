import logging
import sys
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.templating import Jinja2Templates

from src.kafka.consumer import stream_kafka_messages
from src.utils.comms import read_table

app = FastAPI()

# Points to the "templates" directory relative to this file (matching Flask's default)
BASE_DIR = Path(__file__).resolve().parent
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))


def _serialize_rows(rows) -> list[dict]:
    """Converts row mappings to JSON-safe dicts (casting sets to lists)."""
    return [
        {k: list(v) if isinstance(v, set) else v for k, v in dict(row).items()}
        for row in rows
    ]


@app.get("/", response_class=HTMLResponse)
def landing_page(request: Request):
    return templates.TemplateResponse(request=request, name="index.html")


@app.get("/data", response_class=HTMLResponse)
def data_landing_page(request: Request):
    return templates.TemplateResponse(request=request, name="data.html")


@app.get("/data/amazon_products")
def get_amazon_products():
    products_data = read_table("amazon_products")
    if products_data is None:
        raise HTTPException(status_code=404, detail="Amazon products data issue")
    return _serialize_rows(products_data)

@app.get("/data/google_products")
def get_google_products():
    products_data = read_table("google_products")
    if products_data is None:
        raise HTTPException(status_code=404, detail="Google products data issue")
    return _serialize_rows(products_data)

@app.get("/data/users")
def get_users():
    users_data = read_table("users")
    if users_data is None:
        raise HTTPException(status_code=404, detail="Users data issue")
    return _serialize_rows(users_data)


@app.get("/data/metadata")
def get_search_metadata():
    search_metadata = read_table("search_metadata")
    if search_metadata is None:
        raise HTTPException(status_code=404, detail="Search metadata data issue")
    return _serialize_rows(search_metadata)


@app.get("/stream")
def get_streaming_data():
    return StreamingResponse(
        stream_kafka_messages(),
        media_type="text/event-stream",
    )


@app.get("/live", response_class=HTMLResponse)
def stream_page(request: Request):
    return templates.TemplateResponse(request=request, name="stream.html")


def main():
    uvicorn.run("app.app:app", host="0.0.0.0", port=8000, reload=True)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    sys.exit(main())
