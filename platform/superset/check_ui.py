"""Open every retail dashboard in a headless browser, as a person would.

Logs in, loads each dashboard, waits for the charts to render, saves a
full-page screenshot and fails if any chart shows an error. Catches what a
query check can't: chart settings the browser can't draw.

Usage: python check_ui.py [--url http://localhost:8088] [--out screenshots/]
Needs Playwright with Chromium (pip install playwright; playwright install chromium).
"""

import argparse
import os
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

DASHBOARDS = [
    "retail-sales",
    "retail-delivery",
    "retail-vouchers",
    "retail-funnel",
    "retail-customers",
    "retail-operations",
]
CHART = ".dashboard-component-chart-holder"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:8088")
    parser.add_argument("--out", type=Path, default=Path("data/bi/screenshots"))
    parser.add_argument("--user", default="admin")
    parser.add_argument("--password", default=os.environ.get("SUPERSET_ADMIN_PASSWORD", "admin"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    failures = 0
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1600, "height": 1300})
        page.goto(f"{args.url}/login/")
        page.fill("#username", args.user)
        page.fill("#password", args.password)
        page.keyboard.press("Enter")
        page.wait_for_load_state("networkidle")
        for slug in DASHBOARDS:
            page.goto(f"{args.url}/superset/dashboard/{slug}/")
            page.wait_for_selector(CHART, timeout=90_000)
            # charts query and draw on their own; wait until none is still loading
            deadline = time.monotonic() + 90
            while page.locator(f"{CHART} .loading").count() and time.monotonic() < deadline:
                time.sleep(1)
            time.sleep(3)
            errors = page.locator(f"{CHART} .ant-alert-error").all_inner_texts()
            page.screenshot(path=str(args.out / f"{slug}.png"), full_page=True)
            charts = page.locator(CHART).count()
            status = "ok  " if not errors else "FAIL"
            print(f"{status}  {slug:<18} {charts} components, {len(errors)} chart errors")
            for error in errors:
                print(f"        {' '.join(error.split())[:200]}")
            failures += bool(errors)
        browser.close()
    print(f"Screenshots in {args.out}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
