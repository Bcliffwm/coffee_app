import os
from pathlib import Path
from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

load_dotenv()
ENGINES = {}

def is_running_in_docker() -> bool:
    return Path("/.dockerenv").exists() or os.getenv("RUNNING_IN_DOCKER") == "true"

def get_sqlalchemy_engine() -> Engine:
    if "local" not in ENGINES:
        if is_running_in_docker():
            connection_string = os.getenv("DOCKER_DATABASE_URL")
        else:
            connection_string = os.getenv("DEV_DATABASE_URL")

        if not connection_string:
            raise ValueError("Database connection URL is not set for the current environment.")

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

def read_table(table_name: str, desired_keys: list = [], condition: str = "", limit: int = 0):
    eng = get_sqlalchemy_engine()
    if desired_keys == [] and condition == "":
        try:
            with eng.connect() as con:
                table = con.execute(text(f"""SELECT * FROM {table_name}"""))
                all_table_rows = table.mappings().fetchall()

                return all_table_rows
        except Exception as exec:
                print(f"Failed to read from table: {exec}")
    elif desired_keys and condition == "":
        select_cols = ",".join(field for field in desired_keys)
        try:
            with eng.connect() as con:
                table = con.execute(text(f"""
                SELECT {select_cols} FROM {table_name}
                """))
                table_rows = table.mappings().fetchall()
            filtered_table = [{k: d[k] for k in desired_keys} for d in table_rows]
            return filtered_table
        except Exception as exec:
            print(f"Failed to read from table: {exec}")
    elif desired_keys == [] and limit > 0:
        if desired_keys == [] and condition == "":
                try:
                    with eng.connect() as con:
                        table = con.execute(text(f"""SELECT * FROM {table_name} LIMIT {limit}"""))
                        all_table_rows = table.mappings().fetchall()
        
                        return all_table_rows
                except Exception as exec:
                    print(f"Failed to process read: {exec}")
    else:
        raise ValueError("Cannot process this read to database")
if __name__ == "__main__":
    test_connection()
    print(read_table('products'))