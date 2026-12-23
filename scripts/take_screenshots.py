"""Capture the ALP's browser evidence from a running local stack.

Run from the repo root with Playwright and its Chromium browser installed:
    python scripts/take_screenshots.py [airflow lineage metabase]
"""

import os
import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "images"


def setting(name):
    if name in os.environ:
        return os.environ[name]
    for path in (ROOT / ".env", ROOT / ".env.example"):
        if path.exists():
            for line in path.read_text().splitlines():
                key, _, value = line.partition("=")
                if key.strip() == name:
                    return value.strip().strip("\"'")
    raise ValueError(f"Missing {name}")


def airflow_login(page):
    base = f"http://localhost:{setting('AIRFLOW_PORT')}"
    page.goto(f"{base}/auth/login/")
    page.get_by_label("Username").fill(setting("AIRFLOW_ADMIN_USER"))
    page.get_by_label("Password").fill(setting("AIRFLOW_ADMIN_PASSWORD"))
    page.locator("input[type=submit]").click()
    page.wait_for_url(lambda url: "/auth/login/" not in url)
    return base


def shoot_airflow(page):
    base = airflow_login(page)
    page.goto(f"{base}/dags/nyc_taxi_pipeline/runs")
    page.get_by_text("report", exact=True).first.wait_for()
    page.screenshot(path=OUT / "airflow-grid.png")


def shoot_lineage(page):
    page.goto(f"http://localhost:{setting('DBT_DOCS_PORT')}/")
    page.locator('[title="View Lineage Graph"]').click()
    page.locator("canvas:visible").first.wait_for()
    page.wait_for_timeout(1800)
    page.screenshot(path=OUT / "dbt-lineage.png")


def shoot_metabase(page):
    page.set_viewport_size({"width": 1680, "height": 2500})
    base = f"http://localhost:{setting('METABASE_PORT')}"
    page.goto(f"{base}/auth/login")
    page.get_by_label("Email address").fill(setting("METABASE_ADMIN_EMAIL"))
    page.get_by_label("Password").fill(setting("METABASE_ADMIN_PASSWORD"))
    page.get_by_role("button", name="Sign in").click()
    page.wait_for_url(lambda url: "/auth/login" not in url)
    response = page.request.get(f"{base}/api/search", params={"q": "NYC Taxi - Snowstorms 2026"})
    if not response.ok:
        raise RuntimeError(f"Metabase dashboard lookup failed ({response.status})")
    dashboard = next(item for item in response.json()["data"] if item["model"] == "dashboard")
    page.goto(f"{base}/dashboard/{dashboard['id']}")
    page.get_by_text("6. Q2: trips lost per borough while it snows (%)", exact=True).wait_for()
    page.get_by_text("Storm 1 (25 Jan)", exact=True).first.wait_for(timeout=60000)
    page.wait_for_load_state("networkidle", timeout=60000)
    page.screenshot(path=OUT / "dashboard.png", full_page=True)


def main():
    steps = {"airflow": shoot_airflow, "lineage": shoot_lineage, "metabase": shoot_metabase}
    OUT.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        for name in sys.argv[1:] or steps:
            page = browser.new_page(viewport={"width": 1680, "height": 1080})
            steps[name](page)
            page.close()
            print(f"Captured {name}")
        browser.close()


if __name__ == "__main__":
    main()
