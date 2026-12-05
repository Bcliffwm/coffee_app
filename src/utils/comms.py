import os

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

load_dotenv()

ENGINES = {}


def get_sqlalchemy_engine() -> Engine:
    if "local" not in ENGINES:
        connection_string = os.getenv("DATABASE_URL")

        if not connection_string:
            raise ValueError("DATABASE_URL is not set.")

        ENGINES["local"] = create_engine(
            connection_string,
            pool_pre_ping=True,
        )

    return ENGINES["local"]


def test_connection():
    try:
        eng = get_sqlalchemy_engine()

        with eng.connect() as con:
            database_name = con.execute(
                text("SELECT current_database()")
            ).scalar_one()

        print(f"SQLAlchemy connection succeeded! Database: {database_name}")

    except Exception as exc:
        print(f"SQLAlchemy connection failed: {exc}")
        # Re-raise so you can see the traceback and the program reports failure.
        raise


if __name__ == "__main__":
    test_connection()