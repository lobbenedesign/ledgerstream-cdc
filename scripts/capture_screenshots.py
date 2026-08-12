"""
One-off script to capture real screenshots of the running dashboard for the
README. Not part of the app itself — run manually, requires `playwright`
(not in requirements.txt) and a dashboard already running on localhost:8501.

Usage:
    pip install playwright && playwright install chromium
    streamlit run dashboard.py &
    python scripts/capture_screenshots.py
"""

import time
from pathlib import Path

from playwright.sync_api import sync_playwright

OUT_DIR = Path(__file__).resolve().parent.parent / "docs" / "screenshots"
OUT_DIR.mkdir(parents=True, exist_ok=True)
BASE_URL = "http://localhost:8501"


def click_nav_radio(page, label_text):
    # The actual <input type="radio"> is visually hidden (React Aria a11y
    # pattern: clip-path trick) so it never satisfies Playwright's default
    # "visible" actionability check — click the visible label instead, which
    # is what a real user's cursor actually lands on.
    page.locator("label", has_text=label_text).first.click()
    page.wait_for_load_state("networkidle")
    page.wait_for_timeout(1200)


def main():
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 950})
        page.goto(BASE_URL)
        page.wait_for_timeout(3000)

        # Ensure Dark theme
        page.locator("label", has_text="🌙 Dark").first.click()
        page.wait_for_timeout(1500)

        # Populate this session's in-memory broker (historical Bronze/Silver/Gold/
        # Iceberg data is already seeded on disk by running `python main.py` a few
        # times before starting the dashboard). The guided-simulation button has a
        # multi-step animated progress bar with several server-side time.sleep()
        # calls that reliably desyncs Playwright's click-actionability retry loop
        # (element detaches mid-rerender); the single manual-transaction button is
        # a plain one-shot click handler and doesn't have that problem.
        details = page.locator("details", has_text="Transazione SQL manuale").first
        details.locator("summary").click()
        page.wait_for_timeout(1200)
        for _ in range(4):
            page.get_by_role("button", name="⚡ Invia transazione").click()
            page.wait_for_timeout(2000)

        # 1. Guida rapida (executive summary)
        click_nav_radio(page, "Guida rapida")
        page.screenshot(path=str(OUT_DIR / "01_executive_summary.png"), full_page=True)

        # 2. Control Tower
        click_nav_radio(page, "Control Tower")
        page.screenshot(path=str(OUT_DIR / "02_control_tower.png"), full_page=True)

        # 3. Real CDC Stream
        click_nav_radio(page, "Real CDC Stream")
        page.wait_for_timeout(1200)
        # expand first event row for a richer screenshot
        expander = page.locator('[data-testid="stExpander"]').first
        if expander.count():
            expander.locator("summary").click()
            page.wait_for_timeout(1200)
        page.screenshot(path=str(OUT_DIR / "03_real_cdc_stream.png"), full_page=True)

        # 4. DB Studio & SQL
        click_nav_radio(page, "DB Studio & SQL")
        page.screenshot(path=str(OUT_DIR / "04_db_studio.png"), full_page=True)

        # 5. Medallion Layers
        click_nav_radio(page, "Medallion Layers")
        page.screenshot(path=str(OUT_DIR / "05_medallion.png"), full_page=True)

        # 6. Iceberg & Time Travel
        click_nav_radio(page, "Iceberg & Time Travel")
        page.wait_for_timeout(1200)
        page.screenshot(path=str(OUT_DIR / "06_iceberg_time_travel.png"), full_page=True)

        # 7. Smart DLQ — inject a corrupted event first so the screenshot shows the feature working
        click_nav_radio(page, "Smart DLQ")
        page.get_by_role("button", name="Inietta evento corrotto").click()
        page.wait_for_timeout(1500)
        page.screenshot(path=str(OUT_DIR / "07_smart_dlq.png"), full_page=True)

        # 8. Audit & Compliance
        click_nav_radio(page, "Audit & Compliance")
        page.wait_for_timeout(1200)
        page.screenshot(path=str(OUT_DIR / "08_audit_compliance.png"), full_page=True)

        # 9. Configuration Studio (Database tab, default selected)
        click_nav_radio(page, "Configuration Studio")
        page.wait_for_timeout(1200)
        page.screenshot(path=str(OUT_DIR / "09_configuration_studio.png"), full_page=True)

        browser.close()
        print("Done. Screenshots in", OUT_DIR)


if __name__ == "__main__":
    main()
