"""Focused checks that the Scrapy fetch wrappers delegate to the shared core.

The shared ``cityscape.browser.fetch`` module owns the JS builder and header
filter; these tests prove the ``PlaywrightEngine`` compatibility wrappers
produce byte-identical output to the shared core (so existing Scrapy fetch
behavior — flags, meta, redirects — is unchanged).
"""

from scrapy_playwright.playwright import PlaywrightEngine
from scrapy.http import Request
from cityscape.browser.fetch import (
    FetchRequest,
    build_fetch_js,
    normalize_fetch_response,
    sanitize_fetch_headers,
)


def test_sanitize_fetch_headers_wrapper_delegates_to_shared_core():
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Origin": "https://www.vivareal.com.br",
        "Referer": "https://www.vivareal.com.br/",
        "Accept-Encoding": "gzip, deflate, br",
        "Connection": "keep-alive",
        "Priority": "u=1, i",
        "Sec-Fetch-Site": "cross-site",
        "X-Domain": ".vivareal.com.br",
        "Accept": "*/*",
    }
    assert PlaywrightEngine._sanitize_fetch_headers(headers) == sanitize_fetch_headers(headers)


def test_build_fetch_js_wrapper_delegates_to_shared_core():
    kwargs = dict(
        url="https://catalog.example/api/listings",
        method="POST",
        headers={"Accept": "*/*", "Content-Type": "application/json"},
        body='{"city":"Curitiba"}',
        credentials="same-origin",
    )
    wrapper_js = PlaywrightEngine.build_fetch_js(**kwargs)
    shared_js = build_fetch_js(FetchRequest(**kwargs))
    assert wrapper_js == shared_js


def test_shared_normalization_preserves_scrapy_fetch_payload_shape():
    """The shared normalizer keeps the exact payload keys the engine consumes."""
    resp = normalize_fetch_response(
        {
            "ok": True,
            "status": 200,
            "statusText": "OK",
            "type": "basic",
            "redirected": True,
            "finalUrl": "https://other.example/api/listings",
            "headers": {"content-type": "application/json"},
            "body": "{}",
            "bodyError": None,
        }
    )
    assert resp.status == 200
    assert resp.redirected is True
    assert resp.final_url == "https://other.example/api/listings"


# ── A6: real engine adapter over a fake page ───────────────────────────────

import asyncio

import pytest


def _make_engine():
    return PlaywrightEngine(
        browser_type_name="chromium",
        launch_options={"headless": True},
        max_pages_per_context=1,
    )


class _FakeFetchPage:
    def __init__(self, payload):
        self._payload = payload

    async def evaluate(self, expression):
        return self._payload


def _stub_engine(engine, payload):
    async def fake_get_page(request, spider):
        return _FakeFetchPage(payload)

    async def fake_describe(page, url):
        return {
            "cookies_for_url": [],
            "page_url": "https://catalog.example/",
            "cross_origin": False,
            "context_cookie_count": 0,
            "document_cookie_len": 0,
            "context_cookies": [],
            "storage": None,
        }

    engine.get_or_create_fetch_page = fake_get_page
    engine._describe_fetch_state = fake_describe


def test_download_with_fetch_locked_returns_scrapy_response_and_redirect_meta():
    """A6: the real engine method builds the Scrapy response with the original
    URL, body, flags, and redirect metadata from the normalized fetch result."""

    async def run():
        engine = _make_engine()
        _stub_engine(
            engine,
            {
                "ok": True,
                "status": 200,
                "statusText": "OK",
                "type": "cors",
                "redirected": True,
                "finalUrl": "https://other.example/api/listings",
                "headers": {"content-type": "application/json"},
                "body": "{}",
                "bodyError": None,
            },
        )
        request = Request(
            url="https://catalog.example/api/listings",
            meta={"playwright_fetch_credentials": "same-origin"},
        )

        response = await engine._download_with_fetch_locked(request, None)

        assert response.url == "https://catalog.example/api/listings"
        assert response.status == 200
        assert response.body == b"{}"
        assert set(response.flags) == {"playwright", "playwright_fetch"}
        assert request.meta["playwright_fetch_redirected"] is True
        assert request.meta["playwright_fetch_final_url"] == "https://other.example/api/listings"

    asyncio.run(run())


def test_download_with_fetch_locked_raises_runtime_error_on_browser_throw():
    """A6: a thrown in-page fetch still surfaces the existing RuntimeError."""

    async def run():
        engine = _make_engine()
        _stub_engine(
            engine,
            {
                "ok": False,
                "errorName": "TypeError",
                "errorMessage": "Failed to fetch",
                "errorStack": "at <anonymous>:1:1",
            },
        )

        async def fake_capture(**kwargs):
            return None

        engine._capture_fetch_failure_artifacts = fake_capture

        request = Request(url="https://catalog.example/api/listings")
        with pytest.raises(RuntimeError, match=r"in-page fetch\(\) threw TypeError"):
            await engine._download_with_fetch_locked(request, None)

    asyncio.run(run())


# ── playwright_fetch_body_patterns: keep the body inside the page ──────────

import json
import subprocess

from playwright._impl._driver import compute_driver_executable


def _run_in_node(patterns, *, status=200, body="", read_error=False):
    """Run the real in-page JavaScript against a stubbed ``fetch()``."""
    fetch_js = PlaywrightEngine.build_fetch_js(
        url="https://catalog.example/x", method="GET", headers={}, body=None,
        credentials="same-origin",
    )
    read = "throw new TypeError('aborted')" if read_error else f"return {json.dumps(body)}"
    script = (
        f"globalThis.fetch = async () => ({{status: {status}, statusText: '', type: 'basic',"
        " redirected: false, url: 'https://catalog.example/x', headers: new Map(),"
        f" text: async () => {{ {read}; }}}});"
        f"({PlaywrightEngine._keep_body_in_page(fetch_js, patterns)})()"
        ".then(r => console.log(JSON.stringify(r)));"
    )
    driver = compute_driver_executable()
    node = driver[0] if isinstance(driver, tuple) else driver
    out = subprocess.run([node, "-e", script], capture_output=True, text=True, timeout=20)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)


@pytest.mark.parametrize("status", [200, 404, 410])
def test_body_patterns_match_in_page_and_drop_body(status):
    result = _run_in_node({"gone": "NOINDEX", "other": "absent"}, status=status, body="é🏠 noindex")
    assert result["body"] == ""
    assert result["bodyLength"] == len("é🏠 noindex") + 1  # UTF-16 units
    assert result["bodyMatches"] == {"gone": True, "other": False}


@pytest.mark.parametrize("status", [403, 429, 503])
def test_body_patterns_keep_body_cloudflare_detection_needs(status):
    result = _run_in_node({}, status=status, body="challenge")
    assert result["body"] == "challenge"
    assert "bodyMatches" not in result


def test_unread_body_reports_no_matches_instead_of_false():
    assert _run_in_node({"gone": "noindex"}, read_error=True)["bodyMatches"] is None


@pytest.mark.parametrize("matches", [{"gone": True}, None])
def test_download_exposes_body_matches_in_meta(matches):
    async def run():
        engine = _make_engine()
        _stub_engine(engine, {
            "ok": True, "status": 200, "headers": {"content-type": "text/html"},
            "body": "", "bodyLength": 500_000, "bodyMatches": matches, "bodyError": None,
        })
        request = Request("https://catalog.example/x", meta={"playwright_fetch_body_patterns": {"gone": "x"}})
        response = await engine._download_with_fetch_locked(request, None)
        assert response.body == b""
        assert response.meta["playwright_fetch_body_matches"] == matches

    asyncio.run(run())
