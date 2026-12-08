"""Parity checks that the Scrapy Cloudflare adapter matches the shared SDK.

Every existing ``ChallengeType`` value is exercised through
``classify_challenge`` against a Scrapy ``Response``, and compared to the
shared ``classify_cloudflare_response`` result for the same observation.
"""

from scrapy.http import Response

from scrapy_playwright.cloudflare.types import (
    ChallengeType,
    classify_challenge,
    is_private_token_challenge_response,
)
from cityscape.browser.detection import (
    classify_cloudflare_response,
)


def _response(url, status, headers, body=b""):
    return Response(url=url, status=status, headers=headers, body=body)


def _assert_parity(response, expected):
    assert classify_challenge(response) == ChallengeType(expected)
    # Cross-check against the shared SDK for the same decoded observation.
    headers = {}
    for k, v in response.headers.items():
        key = k.decode("utf-8", errors="replace") if isinstance(k, bytes) else str(k)
        if isinstance(v, (list, tuple)):
            v = v[0] if v else b""
        if isinstance(v, bytes):
            v = v.decode("utf-8", errors="replace")
        headers[key] = str(v)
    body = response.body.decode("utf-8", errors="replace")
    assert classify_cloudflare_response(
        url=response.url, status=response.status, headers=headers, body=body
    ).value == expected


def test_none_when_not_cloudflare():
    _assert_parity(_response("https://x.test/", 403, {"Server": "nginx"}), "none")


def test_plain_403():
    _assert_parity(_response("https://x.test/", 403, {"Server": "cloudflare"}), "plain_403")


def test_js_challenge_via_cf_mitigated_header():
    _assert_parity(
        _response("https://x.test/", 403, {"Server": "cloudflare", "Cf-Mitigated": "challenge"}),
        "js_challenge",
    )


def test_js_challenge_via_body_marker():
    _assert_parity(
        _response(
            "https://x.test/",
            403,
            {"Server": "cloudflare"},
            body=b"challenge-platform/a/orchestrate/jsch/v1",
        ),
        "js_challenge",
    )


def test_managed_challenge_via_body_marker():
    _assert_parity(
        _response(
            "https://x.test/",
            403,
            {"Server": "cloudflare"},
            body=b"challenge-platform/a/orchestrate/managed/v1",
        ),
        "managed_challenge",
    )


def test_turnstile_via_body_marker():
    _assert_parity(
        _response(
            "https://x.test/",
            403,
            {"Server": "cloudflare"},
            body=b'<div class="cf-turnstile" data-sitekey="abc123"></div>',
        ),
        "turnstile",
    )


def test_private_token_challenge():
    _assert_parity(
        _response(
            "https://x.test/cdn-cgi/challenge-platform/pat/abc",
            401,
            {"Server": "cloudflare", "WWW-Authenticate": "PrivateToken challenge=abc"},
        ),
        "private_token",
    )


def test_private_token_predicate_delegates():
    assert is_private_token_challenge_response(
        "https://x.test/cdn-cgi/challenge-platform/pat/abc",
        401,
        {"www-authenticate": "PrivateToken challenge=abc, token-key=xyz"},
    )
    assert not is_private_token_challenge_response(
        "https://x.test/cdn-cgi/challenge-platform/pat/abc",
        200,
        {"www-authenticate": "PrivateToken challenge=abc"},
    )


def test_200_is_none():
    _assert_parity(_response("https://x.test/", 200, {"Server": "cloudflare"}), "none")
