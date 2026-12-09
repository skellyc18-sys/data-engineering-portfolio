import psycopg
import os
from dotenv import load_dotenv

def get_db_config():

    load_dotenv(".env")

    db_config = {}

    db_config["dbname"] = os.getenv("POSTGRES_DB")
    db_config["user"] = os.getenv("POSTGRES_USER")
    db_config["password"] = os.getenv("POSTGRES_PASSWORD")
    db_config["host"] = os.getenv("POSTGRES_HOST", "127.0.0.1")
    db_config["port"] = os.getenv("POSTGRES_PORT", "5432")

    required_fields = ["dbname", "user", "password"]
    for field in required_fields:
        if not db_config[field]:
            raise ValueError(f"Invalid value for {field}")

    return db_config

def get_connection():

    return psycopg.connect(**get_db_config(),connect_timeout=5)

if __name__ == "__main__":
    with get_connection() as connection:
        print(f"connection closed: {connection.closed}")

        with connection.cursor() as cursor:
            cursor.execute("""
                SELECT current_database(), current_user;
            """)

            print(cursor.fetchone())

    print(f"connection closed: {connection.closed}")
