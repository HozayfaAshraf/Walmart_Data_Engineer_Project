import os
import sys
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

import psycopg2

PROJECT_ROOT = Path(__file__).resolve().parent
ENV_PATH = PROJECT_ROOT / ".env"

CSV_FILES = {
    "customers.csv": "raw.customers",
    "stores.csv": "raw.stores",
    "products.csv": "raw.products",
    "employees.csv": "raw.employees",
    "orders.csv": "raw.orders",
    "order_items.csv": "raw.order_items",
}


def read_env_file(path: Path) -> dict[str, str]:
    if not path.exists():
        return {}

    for encoding in ("utf-8", "utf-16", "utf-16-le", "utf-16-be"):
        try:
            text = path.read_text(encoding=encoding)
        except UnicodeDecodeError:
            continue
        except OSError:
            continue

        env = {}
        for line in text.splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
        if env:
            return env

    return {}


def get_connection_string() -> str | None:
    if load_dotenv is not None:
        load_dotenv(ENV_PATH, encoding="utf-16")
        conn_string = os.environ.get("POSTGRES_CONNECTION_STRING")
        if conn_string:
            return conn_string

    env = read_env_file(ENV_PATH)
    return env.get("POSTGRES_CONNECTION_STRING")


def load_csv_data(conn_string: str):
    data_dir = PROJECT_ROOT / "walmart_dataset" / "data"
    if not data_dir.exists():
        raise FileNotFoundError(f"Data directory not found: {data_dir}")

    with psycopg2.connect(conn_string) as conn:
        with conn.cursor() as cursor:
            for csv_file, table_name in CSV_FILES.items():
                csv_path = data_dir / csv_file
                if not csv_path.exists():
                    print(f"✗ File not found: {csv_path}")
                    continue

                print(f"Loading {csv_file} into {table_name}...")
                with csv_path.open("r", encoding="utf-8", newline="") as file_handle:
                    cursor.copy_expert(
                        f"COPY {table_name} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)",
                        file_handle,
                    )
                conn.commit()
                print(f"✓ Successfully loaded {csv_file}")

    print("\n✓ All data loaded successfully!")


def main() -> int:
    conn_string = get_connection_string()
    if not conn_string:
        print("Error: POSTGRES_CONNECTION_STRING not found in .env.")
        return 1

    try:
        load_csv_data(conn_string)
    except Exception as error:
        print(f"Error: {error}")
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
