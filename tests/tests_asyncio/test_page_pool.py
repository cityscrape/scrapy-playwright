import asyncio
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch

from scrapy_playwright.handler import PagePool


def _make_mock_page(closed=False):
    page = MagicMock()
    page.is_closed.return_value = closed
    page.close = AsyncMock()
    page.on = MagicMock()
    page.remove_listener = MagicMock()
    page.add_init_script = AsyncMock()
    return page


def _make_mock_context():
    ctx = MagicMock()
    # `pages` must be empty so `_create_page_as_window` falls back to new_page()
    # instead of trying the popup-window path.
    ctx.pages = []

    async def new_page():
        return _make_mock_page()

    ctx.new_page = new_page
    return ctx


class TestPagePool(IsolatedAsyncioTestCase):
    async def test_acquire_creates_new_page_when_empty(self):
        pool = PagePool(max_pages=4)
        ctx = _make_mock_context()

        page, is_new = await pool.acquire(ctx)
        assert is_new is True
        assert not page.is_closed()
        assert pool.idle_count == 0

    async def test_release_and_acquire_reuses_page(self):
        pool = PagePool(max_pages=4)
        ctx = _make_mock_context()

        page1, _ = await pool.acquire(ctx)
        pool.release(page1)
        assert pool.idle_count == 1

        page2, is_new = await pool.acquire(ctx)
        assert is_new is False
        assert page2 is page1
        assert pool.idle_count == 0

    async def test_release_closed_page_is_noop(self):
        pool = PagePool(max_pages=4)

        closed_page = _make_mock_page(closed=True)
        pool.release(closed_page)
        assert pool.idle_count == 0

    async def test_acquire_skips_dead_pages(self):
        pool = PagePool(max_pages=4)
        ctx = _make_mock_context()

        page1, _ = await pool.acquire(ctx)
        pool.release(page1)
        page1.is_closed.return_value = True

        page2, is_new = await pool.acquire(ctx)
        assert is_new is True
        assert page2 is not page1
        assert pool.idle_count == 0

    async def test_drain_closes_idle_pages(self):
        pool = PagePool(max_pages=4)
        ctx = _make_mock_context()

        pages = []
        for _ in range(3):
            page, _ = await pool.acquire(ctx)
            pages.append(page)

        for page in pages:
            pool.release(page)
        assert pool.idle_count == 3

        await pool.drain()
        assert pool.idle_count == 0
        for page in pages:
            page.close.assert_called_once()

    async def test_drain_skips_already_closed(self):
        pool = PagePool(max_pages=4)
        ctx = _make_mock_context()

        page, _ = await pool.acquire(ctx)
        pool.release(page)
        page.is_closed.return_value = True

        await pool.drain()
        page.close.assert_not_called()

    async def test_idle_count(self):
        pool = PagePool(max_pages=4)
        ctx = _make_mock_context()

        assert pool.idle_count == 0
        page, _ = await pool.acquire(ctx)
        assert pool.idle_count == 0
        pool.release(page)
        assert pool.idle_count == 1
        await pool.acquire(ctx)
        assert pool.idle_count == 0


class TestPagePoolCreateFirst(IsolatedAsyncioTestCase):
    """Tests for the 'create_first' strategy."""

    async def test_creates_new_pages_while_capacity_available(self):
        pool = PagePool(max_pages=3, strategy="create_first")
        ctx = _make_mock_context()

        pages = []
        for i in range(3):
            page, is_new = await pool.acquire(ctx)
            assert is_new is True
            pages.append(page)
        assert pool.idle_count == 0

        for page in pages:
            pool.release(page)
        assert pool.idle_count == 3

    async def test_reuses_only_when_at_capacity(self):
        pool = PagePool(max_pages=2, strategy="create_first")
        ctx = _make_mock_context()

        page1, _ = await pool.acquire(ctx)
        page2, _ = await pool.acquire(ctx)

        pool.release(page1)
        assert pool.idle_count == 1

        page3, is_new = await pool.acquire(ctx)
        assert is_new is False
        assert page3 is page1
        assert pool.idle_count == 0

    async def test_prefers_new_over_idle(self):
        pool = PagePool(max_pages=3, strategy="create_first")
        ctx = _make_mock_context()

        page1, _ = await pool.acquire(ctx)
        pool.release(page1)
        assert pool.idle_count == 1

        page2, is_new = await pool.acquire(ctx)
        assert is_new is True
        assert page2 is not page1
        assert pool.idle_count == 1

    async def test_skips_dead_idle_pages(self):
        pool = PagePool(max_pages=1, strategy="create_first")
        ctx = _make_mock_context()

        page1, _ = await pool.acquire(ctx)
        pool.release(page1)
        page1.is_closed.return_value = True

        # The dead idle page is purged, so the next acquire creates a new one.
        page2, is_new = await pool.acquire(ctx)
        assert is_new is True
        assert page2 is not page1

    async def test_reuse_first_default(self):
        """Verify default strategy is reuse_first."""
        pool = PagePool(max_pages=3)
        assert pool.strategy == "reuse_first"
        ctx = _make_mock_context()

        page1, _ = await pool.acquire(ctx)
        pool.release(page1)

        page2, is_new = await pool.acquire(ctx)
        assert is_new is False
        assert page2 is page1
