"""Cloudflare challenge types, state, and shared helpers."""

import asyncio
import enum
import re as _re
from dataclasses import dataclass
from typing import Optional
from urllib.parse import urlparse

from playwright.async_api import Page

from scrapy.http import Request

from cityscape.browser.detection import (
    classify_cloudflare_response,
    is_private_token_challenge,
)


# ── Challenge classification ──────────────────────────────────────────

class ChallengeType(enum.Enum):
    """Classification of Cloudflare challenge responses."""
    NONE = "none"
    JS_CHALLENGE = "js_challenge"
    MANAGED_CHALLENGE = "managed_challenge"
    PRIVATE_TOKEN = "private_token"
    TURNSTILE = "turnstile"
    PLAIN_403 = "plain_403"


class ChallengeState(enum.Enum):
    """Per-context challenge solving state."""
    IDLE = "idle"
    SOLVING = "solving"
    VALIDATED = "validated"
    FAILED = "failed"


# Body patterns that indicate an active Cloudflare challenge page.
CF_CHALLENGE_BODY_PATTERNS = [
    _re.compile(r'challenge-platform/\S+orchestrate/(captcha|managed|jsch)/v1', _re.M | _re.S),
    _re.compile(r'class="cf-turnstile"', _re.M | _re.S),
    _re.compile(r'challenges\.cloudflare\.com/turnstile', _re.M | _re.S),
    _re.compile(r'data-sitekey="[0-9A-Za-z]+"', _re.M | _re.S),
    _re.compile(r'window\._cf_chl_opt', _re.M | _re.S),
    _re.compile(r'id="challenge-form"', _re.M | _re.S),
]

# Known Cloudflare challenge page title markers (case-insensitive).
CF_TITLE_MARKERS = ("just a moment", "um momento")


# ── Per-context challenge state ───────────────────────────────────────

@dataclass
class ContextChallengeInfo:
    """Per-context Cloudflare challenge solving state."""
    state: ChallengeState = ChallengeState.IDLE
    challenge_type: ChallengeType = ChallengeType.NONE
    attempt_count: int = 0
    last_validated_url: Optional[str] = None
    carrier_page: Optional[Page] = None
    solve_event: Optional[asyncio.Event] = None
    error: Optional[Exception] = None
    solver_marker: object = None


# ── Shared helpers ────────────────────────────────────────────────────

def has_cf_clearance(cookies: list) -> bool:
    """Return *True* if the cookie list contains ``cf_clearance``."""
    return any(c["name"] == "cf_clearance" for c in cookies)


def body_has_challenge_markers(body: str) -> bool:
    """Return *True* if *body* still contains Cloudflare challenge markers."""
    if not body:
        return False
    return any(pat.search(body) for pat in CF_CHALLENGE_BODY_PATTERNS)


def _headers_to_text(headers) -> dict:
    """Convert Scrapy/Playwright headers to a ``{str: str}`` mapping.

    Uses the first value of a multi-valued header and replacement decoding for
    bytes, matching the classification predicates' existing behavior.
    """
    out = {}
    for key, value in headers.items():
        name = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)
        if isinstance(value, (list, tuple)):
            value = value[0] if value else b""
        if isinstance(value, bytes):
            value = value.decode("utf-8", errors="replace")
        out[name] = str(value)
    return out


def classify_challenge(response) -> ChallengeType:
    """Inspect a Scrapy *response* and return its Cloudflare challenge type.

    Delegates to the shared ``cityscape.browser.detection`` classifier so the
    standalone SDK and the Scrapy adapter cannot drift.
    """
    body = ""
    if response.body:
        try:
            body = response.body.decode("utf-8", errors="replace")
        except Exception:
            pass

    result = classify_cloudflare_response(
        url=response.url,
        status=response.status,
        headers=_headers_to_text(response.headers),
        body=body,
    )
    return ChallengeType(result.value)


def is_private_token_challenge_response(url: str, status: int, headers: dict) -> bool:
    """Return True when response metadata matches a Cloudflare PAT challenge.

    Delegates to the shared private-token predicate so the rules stay in one
    place.
    """
    return is_private_token_challenge(url, status, _headers_to_text(headers))


def resolve_first_party_url(
    request: Request,
    seed_url: Optional[str] = None,
    *,
    for_fetch: bool = False,
) -> str:
    """Resolve the primary first-party URL for a request.

    Used for both challenge solving and clearance validation.

    *for_fetch* should be True when the request uses ``playwright_fetch`` —
    API endpoints won't render a challenge page, so we fall back to
    Referer / Origin / domain root.
    """
    if seed_url:
        return seed_url

    if for_fetch or request.meta.get("playwright_fetch"):
        referer = request.headers.get("Referer")
        if referer:
            return referer.decode("utf-8") if isinstance(referer, bytes) else referer
        origin = request.headers.get("Origin")
        if origin:
            o = origin.decode("utf-8") if isinstance(origin, bytes) else origin
            return o.rstrip("/") + "/"
        parsed = urlparse(request.url)
        return f"{parsed.scheme}://{parsed.netloc}/"

    return request.url
