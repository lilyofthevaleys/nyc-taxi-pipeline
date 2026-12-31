"""Set up Metabase from a fresh clone: admin user, BigQuery connection, questions, dashboard.

Runs as the one-shot `metabase-setup` service in docker-compose.yml after Metabase is up.
Running it again changes nothing: every step first looks whether its object already exists.

The questions are plain SQL on the marts (questions.py), so anyone can open them in
Metabase and see exactly how each number is computed.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).parent))
from questions import DASHBOARD_NAME, QUESTIONS  # noqa: E402

METABASE_URL = os.environ.get("METABASE_URL", "http://metabase:3000")
ADMIN_EMAIL = os.environ.get("METABASE_ADMIN_EMAIL", "admin@example.com")
ADMIN_PASSWORD = os.environ.get("METABASE_ADMIN_PASSWORD", "")
if not ADMIN_PASSWORD or ADMIN_PASSWORD == "your-metabase-password":
    raise RuntimeError("METABASE_ADMIN_PASSWORD is not set: choose a password in .env")
DATABASE_NAME = "NYC Taxi (BigQuery)"
COLLECTION_NAME = "NYC Taxi pipeline"


def api(session: requests.Session, method: str, path: str, **kwargs):
    response = session.request(method, f"{METABASE_URL}/api{path}", timeout=120, **kwargs)
    if response.status_code >= 400:
        raise RuntimeError(f"{method} {path}: {response.status_code} {response.text[:500]}")
    return response.json() if response.content else None


def wait_until_ready(session: requests.Session) -> None:
    for _ in range(60):
        try:
            if session.get(f"{METABASE_URL}/api/health", timeout=10).json().get("status") == "ok":
                return
        except requests.RequestException:
            pass
        time.sleep(5)
    raise RuntimeError("Metabase did not start")


def create_admin_if_needed(session: requests.Session) -> None:
    properties = api(session, "GET", "/session/properties")
    token = properties.get("setup-token")
    if properties.get("has-user-setup") or not token:
        print("admin user: already set up")
        return
    api(session, "POST", "/setup", json={
        "token": token,
        "user": {
            "email": ADMIN_EMAIL,
            "password": ADMIN_PASSWORD,
            "first_name": os.environ.get("METABASE_ADMIN_FIRST_NAME", "Data"),
            "last_name": os.environ.get("METABASE_ADMIN_LAST_NAME", "Team"),
            "site_name": "NYC Taxi pipeline",
        },
        "prefs": {"site_name": "NYC Taxi pipeline", "site_locale": "en", "allow_tracking": False},
    })
    print(f"admin user: created {ADMIN_EMAIL}")


def log_in(session: requests.Session) -> None:
    result = api(session, "POST", "/session", json={"username": ADMIN_EMAIL, "password": ADMIN_PASSWORD})
    session.headers["X-Metabase-Session"] = result["id"]


def find(items, name: str):
    for item in items:
        if item.get("name") == name and not item.get("archived"):
            return item
    return None


def ensure_dataset() -> None:
    """Metabase refuses a BigQuery connection whose dataset filter matches nothing. A shared
    project already has the dataset; in your own project, create it (still empty) now."""
    sys.path.insert(0, "/opt/project")
    from ingestion import bq

    bq.ensure_dataset(bq.client())


def bigquery_database(session: requests.Session, marts_dataset: str) -> int:
    key_path = Path(os.environ["GOOGLE_APPLICATION_CREDENTIALS"])
    if not key_path.exists():
        raise RuntimeError(f"no service account key at {key_path}: see keys/README.md")
    details = {
        "project-id": os.environ["GCP_PROJECT_ID"],
        "service-account-json": key_path.read_text(),
        # "Only these...": with "All", Metabase also tries other datasets in a shared
        # project, gets Access Denied and shows no tables at all
        "dataset-filters-type": "inclusion",
        "dataset-filters-patterns": marts_dataset,
    }

    databases = api(session, "GET", "/database")
    databases = databases.get("data", databases) if isinstance(databases, dict) else databases
    existing = find(databases, DATABASE_NAME)
    if existing:
        current = api(session, "GET", f"/database/{existing['id']}").get("details", {})
        if (current.get("project-id") == details["project-id"]
                and current.get("dataset-filters-patterns") == marts_dataset):
            print(f"database: already connected (id {existing['id']})")
            return existing["id"]
        # .env now names another project or dataset (e.g. the lecturer's shared project)
        ensure_dataset()
        api(session, "PUT", f"/database/{existing['id']}", json={"details": details})
        print(f"database: reconnected to {details['project-id']}.{marts_dataset} (id {existing['id']})")
        return existing["id"]

    ensure_dataset()
    database = api(session, "POST", "/database", json={
        "engine": "bigquery-cloud-sdk",
        "name": DATABASE_NAME,
        "details": details,
    })
    print(f"database: connected to BigQuery (id {database['id']})")
    return database["id"]


def collection(session: requests.Session) -> int:
    existing = find(api(session, "GET", "/collection"), COLLECTION_NAME)
    if existing:
        return existing["id"]
    return api(session, "POST", "/collection", json={"name": COLLECTION_NAME, "color": "#509EE3"})["id"]


def question(session: requests.Session, database_id: int, collection_id: int, spec: dict, marts: str) -> int:
    cards = api(session, "GET", f"/collection/{collection_id}/items", params={"models": "card"})
    cards = cards.get("data", cards) if isinstance(cards, dict) else cards
    existing = find(cards, spec["name"])
    body = {
        "name": spec["name"],
        "description": spec.get("description"),
        "display": spec["display"],
        "collection_id": collection_id,
        "visualization_settings": spec.get("visualization_settings", {}),
        "dataset_query": {
            "type": "native",
            "database": database_id,
            "native": {"query": spec["sql"].format(marts=marts), "template-tags": {}},
        },
    }
    if existing:
        # keep the question in step with questions.py
        api(session, "PUT", f"/card/{existing['id']}", json=body)
        return existing["id"]
    return api(session, "POST", "/card", json=body)["id"]


def dashboard(session: requests.Session, collection_id: int, card_ids: list[tuple[int, dict]]) -> int:
    items = api(session, "GET", f"/collection/{collection_id}/items", params={"models": "dashboard"})
    items = items.get("data", items) if isinstance(items, dict) else items
    existing = find(items, DASHBOARD_NAME)
    if existing:
        dashboard_id = existing["id"]
    else:
        dashboard_id = api(session, "POST", "/dashboard", json={
            "name": DASHBOARD_NAME,
            "collection_id": collection_id,
            "description": "Package 2: what the two snowstorms of 2026 did to NYC yellow taxis.",
        })["id"]

    dashcards = []
    for i, (card_id, spec) in enumerate(card_ids):
        row, col, width, height = spec["position"]
        dashcards.append({
            "id": -(i + 1),  # negative id = a new card on the dashboard
            "card_id": card_id,
            "row": row,
            "col": col,
            "size_x": width,
            "size_y": height,
            "parameter_mappings": [],
            "visualization_settings": {},
        })
    api(session, "PUT", f"/dashboard/{dashboard_id}", json={"dashcards": dashcards})
    return dashboard_id


def main() -> None:
    marts = os.environ["BQ_DATASET"]
    session = requests.Session()
    wait_until_ready(session)
    create_admin_if_needed(session)
    log_in(session)
    database_id = bigquery_database(session, marts)
    collection_id = collection(session)
    card_ids = [(question(session, database_id, collection_id, spec, marts), spec) for spec in QUESTIONS]
    dashboard_id = dashboard(session, collection_id, card_ids)
    print(json.dumps({"dashboard": f"http://localhost:{os.environ.get('METABASE_PORT', '3000')}"
                                   f"/dashboard/{dashboard_id}", "questions": len(card_ids)}))


if __name__ == "__main__":
    main()
