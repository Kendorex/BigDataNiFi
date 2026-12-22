import json
import os
from pathlib import Path

from common import request


DASHBOARD_NAME = "BigDataNiFi — продажи"
DATABASE_NAME = "BigDataNiFi PostgreSQL"


def mb(path, method="GET", payload=None, token=None):
    return request(os.getenv("METABASE_URL", "http://metabase:3000"), path, method, payload,
                   {"X-Metabase-Session": token} if token else None)


def credentials():
    return {"username": os.getenv("METABASE_EMAIL", "lab@example.com"),
            "password": os.getenv("METABASE_PASSWORD", "LabMetabase123!")}


def login():
    return mb("/api/session", "POST", credentials())["id"]


def dashboard(token):
    items = mb("/api/dashboard", token=token)
    return next(item for item in items if item["name"] == DASHBOARD_NAME and not item.get("archived"))


def setup_metabase():
    properties = mb("/api/session/properties")
    setup_token = properties.get("setup-token")
    if setup_token and not properties.get("has-user-setup", False):
        account = credentials()
        mb("/api/setup", "POST", {
            "token": setup_token,
            "user": {"first_name": "Lab", "last_name": "NiFi", "email": account["username"],
                     "password": account["password"]},
            "prefs": {"site_name": "BigDataNiFi", "site_locale": "ru", "allow_tracking": False},
        })
    token = login()
    databases = mb("/api/database", token=token)["data"]
    database = next((item for item in databases if item["name"] == DATABASE_NAME), None)
    if database is None:
        database = mb("/api/database", "POST", {
            "name": DATABASE_NAME, "engine": "postgres", "is_full_sync": True,
            "details": {"host": "postgres", "port": 5432, "dbname": "lab_db", "user": "metabase_reader",
                        "password": "MetabaseReader123!", "ssl": False},
        }, token)
    database_id = database["id"]
    definitions = json.loads(Path("/dashboards/cards.json").read_text(encoding="utf-8"))
    existing_cards = mb("/api/card", token=token)
    card_ids = []
    for definition in definitions:
        card = next((item for item in existing_cards if item["name"] == definition["name"]
                     and item["database_id"] == database_id and not item.get("archived")), None)
        payload = {
            "name": definition["name"], "display": definition["display"],
            "visualization_settings": definition["visualization_settings"],
            "dataset_query": {"database": database_id, "type": "native",
                              "native": {"query": definition["query"], "template-tags": {}}},
        }
        if card is None:
            card = mb("/api/card", "POST", payload, token)
        else:
            card = mb(f"/api/card/{card['id']}", "PUT", payload, token)
        card_ids.append(card["id"])
    dashboards = mb("/api/dashboard", token=token)
    board = next((item for item in dashboards if item["name"] == DASHBOARD_NAME and not item.get("archived")), None)
    if board is None:
        board = mb("/api/dashboard", "POST", {
            "name": DASHBOARD_NAME,
            "description": "Kafka → NiFi → PostgreSQL: шесть SQL-витрин и 18 визуализаций",
            "parameters": [],
        }, token)
    board = mb(f"/api/dashboard/{board['id']}", token=token)
    old_cards = {item["card_id"]: item for item in board["dashcards"]}
    dashcards = []
    for index, card_id in enumerate(card_ids):
        dashcards.append({
            "id": old_cards[card_id]["id"] if card_id in old_cards else -index - 1,
            "card_id": card_id, "row": index // 3 * 5, "col": index % 3 * 8,
            "size_x": 8, "size_y": 5, "parameter_mappings": [], "visualization_settings": {},
        })
    mb(f"/api/dashboard/{board['id']}", "PUT", {"dashcards": dashcards}, token)
    print(f"METABASE OK: 18 cards, dashboard http://localhost:3000/dashboard/{board['id']}", flush=True)
