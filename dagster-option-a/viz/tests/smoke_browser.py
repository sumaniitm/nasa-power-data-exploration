"""Browser smoke test against tests/serve_fake.py (start it first).

    python -m tests.serve_fake &   python -m tests.smoke_browser [out_dir]

Checks: no console errors or CSP violations; map initialises; metric toggle switches
legend/table/URL; region selection works from the dropdown, the map, the table and the
URL, with breadcrumb + summary card; clearing returns to All India. Phase 2b: a region
shows its states; a state is chosen from the map, the State dropdown, the table and the
URL; India › Region › State breadcrumb; coarse-estimate note. Saves screenshots.
"""

import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright

URL = "http://127.0.0.1:8099/"
out = Path(sys.argv[1] if len(sys.argv) > 1 else "/tmp")
out.mkdir(parents=True, exist_ok=True)


def wait_js(page, expr, timeout=20.0):
    """Poll a JS expression. page.wait_for_function evaluates via `new Function`,
    which the app's CSP correctly blocks; page.evaluate goes through DevTools."""
    end = time.time() + timeout
    while time.time() < end:
        if page.evaluate(expr):
            return
        time.sleep(0.2)
    raise TimeoutError(expr)


def click_lonlat(page, lon, lat):
    x, y = page.evaluate(f"(() => {{ const p = window.__map.project([{lon}, {lat}]); return [p.x, p.y]; }})()")
    box = page.locator("#map").bounding_box()
    page.mouse.click(box["x"] + x, box["y"] + y)


def hover_lonlat(page, lon, lat):
    x, y = page.evaluate(f"(() => {{ const p = window.__map.project([{lon}, {lat}]); return [p.x, p.y]; }})()")
    box = page.locator("#map").bounding_box()
    page.mouse.move(box["x"] + x, box["y"] + y)


def wait_text(page, selector, text, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        if text in page.inner_text(selector):
            return
        time.sleep(0.1)
    raise TimeoutError(f"{selector!r} never contained {text!r}; has {page.inner_text(selector)!r}")


with sync_playwright() as p:
    kwargs = {"args": ["--use-angle=swiftshader", "--enable-unsafe-swiftshader", "--ignore-gpu-blocklist"]}
    browser = p.chromium.launch(**kwargs)
    page = browser.new_page(viewport={"width": 1280, "height": 800})
    problems = []
    page.on("console", lambda m: m.type in ("error", "warning") and problems.append(f"{m.type}: {m.text}"))
    page.on("pageerror", lambda e: problems.append(f"pageerror: {e}"))

    # --- phase 1: load, metric toggle
    page.goto(URL)
    wait_js(page, "window.__mapReady === true")
    page.wait_for_selector("#values tbody tr")
    wait_text(page, "#summary", "vs normal")
    page.wait_for_timeout(800)
    assert "December 2026" in page.inner_text("#period")
    assert "Average daily high" in page.inner_text("#legend")
    assert page.locator("#values tbody tr").count() == 6
    assert page.inner_text("#breadcrumb").strip() == "India"
    assert "India" in page.inner_text("#summary .summary-head")
    page.screenshot(path=str(out / "p2a_india_temperature.png"))

    page.click("label[for=m-precipitation]")
    wait_js(page, "document.querySelector('#legend').innerText.includes('Total rainfall')")
    assert "square-root" in page.inner_text("#legend")
    wait_text(page, "#summary", "to date")          # partial month -> pro-rata wording
    assert "metric=precipitation" in page.url

    # --- phase 2a: dropdown
    page.select_option("#region-select", "east")
    wait_text(page, "#breadcrumb", "East")
    wait_text(page, "#summary .summary-head", "East")
    assert "region=east" in page.url
    assert "Odisha" in page.inner_text("#summary")   # states of the region
    assert "All India" in page.inner_text("#summary")
    assert page.locator("#values tbody tr.selected").get_attribute("data-key") == "east"
    page.wait_for_timeout(900)                        # zoom animation
    page.screenshot(path=str(out / "p2a_east_precipitation.png"))

    # --- breadcrumb back to India
    page.click("#breadcrumb a")
    wait_text(page, "#summary .summary-head", "India")
    assert "region=" not in page.url and page.input_value("#region-select") == ""
    page.wait_for_timeout(900)

    # --- map click (South sits bottom-centre of India at the initial fit)
    box = page.locator("#map").bounding_box()
    page.mouse.click(box["x"] + box["width"] * 0.42, box["y"] + box["height"] * 0.80)
    wait_text(page, "#summary .summary-head", "South")
    assert page.input_value("#region-select") == "south" and "region=south" in page.url

    # --- table row click (the India row goes back to all regions, then pick West)
    page.click("#values tbody tr[data-key=india]")
    wait_text(page, "#summary .summary-head", "India")
    page.click("#values tbody tr[data-key=west]")
    wait_text(page, "#summary .summary-head", "West")
    assert page.input_value("#region-select") == "west"

    # --- metric switch keeps the region
    page.click("label[for=m-temperature]")
    wait_text(page, "#summary .summary-head", "West · Average daily high")
    assert "°C vs normal" in page.inner_text("#summary")
    page.wait_for_timeout(900)
    page.screenshot(path=str(out / "p2a_west_temperature.png"))

    # --- deep link
    page.goto(URL + "?metric=temperature&region=central")
    wait_js(page, "window.__mapReady === true")
    wait_text(page, "#summary .summary-head", "Central")
    assert page.input_value("#region-select") == "central"

    # ================================================================ phase 2b: states
    # A region shows its states in the table and the legend
    page.select_option("#region-select", "east")
    wait_text(page, "#summary .summary-head", "East")
    keys = page.eval_on_selector_all("#values tbody tr", "rs => rs.map(r => r.dataset.key)")
    assert keys[:2] == ["india", "east"] and sorted(keys[2:]) == ["odisha", "west-bengal"], keys
    assert "East's states" in page.inner_text("#legend")
    opts = page.eval_on_selector_all("#state-select option", "os => os.map(o => o.value)")
    assert opts == ["", "odisha", "west-bengal"], opts
    page.wait_for_timeout(900)

    # Hover + click a state on the map
    hover_lonlat(page, 85.7, 20.7)
    wait_text(page, "#tooltip", "grid cells")
    assert "Odisha" in page.inner_text("#tooltip")
    click_lonlat(page, 85.7, 20.7)
    wait_text(page, "#summary .summary-head", "Odisha")
    assert page.inner_text("#breadcrumb").replace("\n", "").replace(" ", "") == "India›East›Odisha"
    assert "state=odisha" in page.url and "region=east" in page.url
    assert page.input_value("#state-select") == "odisha"
    assert "East region" in page.inner_text("#summary") and "All India" in page.inner_text("#summary")
    assert "52 grid cells" in page.inner_text("#summary")
    assert page.locator("#values tbody tr.selected").get_attribute("data-key") == "odisha"
    page.wait_for_timeout(900)
    page.screenshot(path=str(out / "p2b_odisha_temperature.png"))

    # Table row -> the other state; breadcrumb middle link -> back to the region
    page.click("#values tbody tr[data-key=west-bengal]")
    wait_text(page, "#summary .summary-head", "West Bengal")
    page.click("#breadcrumb a >> text=East")
    wait_text(page, "#summary .summary-head", "East")
    assert "state=" not in page.url and page.input_value("#state-select") == ""

    # State dropdown from All India (grouped by region) jumps region too; tiny UT -> coarse note
    page.click("#breadcrumb a >> text=India")
    wait_text(page, "#summary .summary-head", "India")
    groups = page.eval_on_selector_all("#state-select optgroup", "gs => gs.map(g => g.label)")
    assert groups == ["North", "South", "East", "West", "Central"], groups
    page.click("label[for=m-precipitation]")
    page.select_option("#state-select", "chandigarh")
    wait_text(page, "#summary .summary-head", "Chandigarh")
    assert page.input_value("#region-select") == "north"
    assert "Coarse estimate" in page.inner_text("#summary")
    assert "North region" in page.inner_text("#summary")
    page.wait_for_timeout(900)
    page.screenshot(path=str(out / "p2b_chandigarh_precipitation.png"))

    # The region stays in view with a state chosen: click a neighbouring state
    click_lonlat(page, 74.5, 31)  # Punjab
    wait_text(page, "#summary .summary-head", "Punjab")
    assert "state=punjab" in page.url and page.input_value("#region-select") == "north"

    # Deep link to a state; a bad state key falls back to India
    page.goto(URL + "?metric=precipitation&state=kerala")
    wait_js(page, "window.__mapReady === true")
    wait_text(page, "#summary .summary-head", "Kerala")
    assert page.input_value("#region-select") == "south" and page.input_value("#state-select") == "kerala"
    page.wait_for_timeout(900)
    page.screenshot(path=str(out / "p2b_kerala_deeplink.png"))
    page.goto(URL + "?state=atlantis")
    wait_js(page, "window.__mapReady === true")
    wait_text(page, "#summary .summary-head", "India")

    browser.close()

bad = [p for p in problems if "WebGL" not in p and "GPU stall" not in p]
print("console problems:", bad or "none")
assert not bad, bad
print("SMOKE OK")
