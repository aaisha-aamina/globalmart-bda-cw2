"""Shared Cosmos DB connection used by the Phase 3 scripts.

The address and key are read from .env, so they never appear in the code.
"""
import os
from pathlib import Path

from azure.cosmos import CosmosClient
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

DATABASE = "globalmart"
CONTAINER = "products"


def get_setting(name):
    """Read a setting from .env and stop with a clear message if missing."""
    value = os.getenv(name)
    if not value or value == "PASTE_KEY_HERE":
        raise SystemExit(f"{name} is missing. Add it to the .env file.")
    return value


def get_container(key_name="COSMOS_KEY"):
    """Connect to the products container and check its partition key.

    COSMOS_KEY can change data. COSMOS_READ_KEY can only read it.
    """
    client = CosmosClient(get_setting("COSMOS_ENDPOINT"),
                          credential=get_setting(key_name))
    container = client.get_database_client(DATABASE).get_container_client(
        CONTAINER)
    paths = container.read()["partitionKey"]["paths"]
    if paths != ["/product_id"]:
        raise SystemExit(f"Expected partition key /product_id, found {paths}")
    return container


def request_charge(headers):
    """Read the Request Units (RU) that Cosmos DB says a request used."""
    return float(headers["x-ms-request-charge"])
