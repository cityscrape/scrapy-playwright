import asyncio
import logging
from contextlib import suppress
from logging import Logger
from typing import Any
from typing import Callable, Dict, Tuple, Type, Union

from playwright.async_api import BrowserContext, Page
from playwright.async_api import Error as PlaywrightError

from cityscape.browser.page_pool import PagePool as _SharedPagePool

async def _create_page_as_window(context: BrowserContext, logger: Logger) -> Page:
    """Helper to create a new page as an OS window if possible."""
    if not context.pages:
        logger.debug("No base page available, creating normal tab.")
        return await context.new_page()
    
    base_page = context.pages[0]
    try:
        async with context.expect_page() as page_info:
            await base_page.evaluate("window.open('about:blank', '_blank', 'popup=yes')")
        page = await page_info.value
        logger.debug("Created new page as popup window.")
        return page
    except Exception as e:
        logger.warning(f"Failed to create popup window, falling back to new_page: {e}")
        return await context.new_page()


class PageMethod:
    """
    Represents a method to be called (and awaited if necessary) on a
    Playwright page, such as "click", "screenshot", "evaluate", etc.

    If a callable is received, it will be called with the page as its first argument.
    Any additional arguments are passed to the callable after the page.
    """

    def __init__(self, method: Union[str, Callable], *args, **kwargs) -> None:
        self.method: Union[str, Callable] = method
        self.args: tuple = args
        self.kwargs: dict = kwargs
        self.result: Any = None

    def __str__(self) -> str:
        return f"<{self.__class__.__name__} for method '{self.method}'>"

    __repr__ = __str__


# Pool strategies
POOL_STRATEGY_REUSE_FIRST = "reuse_first"
POOL_STRATEGY_CREATE_FIRST = "create_first"
VALID_POOL_STRATEGIES = {POOL_STRATEGY_REUSE_FIRST, POOL_STRATEGY_CREATE_FIRST}


class PagePool:
    """Per-context async pool of reusable Playwright pages.

    Thin wrapper over :class:`cityscape.browser.page_pool.PagePool`. The shared
    pool owns the strategy, capacity accounting and close-event retirement; this
    wrapper keeps the original constructor and public surface
    (``acquire(context)``, ``release``, ``adopt``, ``drain``, ``init_page``) so
    ``PlaywrightContext`` and the download handler keep working unchanged.

    The shared pool is bound to a context lazily, on the first ``acquire`` or
    ``adopt``, using that call's context. Pages are created through
    :func:`_create_page_as_window` (popup-window opener) and initialized with
    the configured ``init_scripts``.
    """

    def __init__(
            self,
            max_pages: int,
            strategy: str = POOL_STRATEGY_REUSE_FIRST,
            init_scripts=None
    ) -> None:
        if init_scripts is None:
            init_scripts = []
        if strategy not in VALID_POOL_STRATEGIES:
            raise ValueError(
                f"Unknown pool strategy {strategy!r}. "
                f"Valid values: {', '.join(sorted(VALID_POOL_STRATEGIES))}"
            )
        self._max_pages = max_pages
        self._strategy_name = strategy
        self.init_scripts = init_scripts
        self.logger = logging.getLogger(__name__)

        self._shared: _SharedPagePool | None = None
        self._context: BrowserContext | None = None

    @property
    def strategy(self) -> str:
        """Return the strategy name (backward-compat with code that reads
        ``pool.strategy``)."""
        return self._strategy_name

    @property
    def idle_count(self) -> int:
        return self._shared.idle_count if self._shared is not None else 0

    def _bind(self, context: BrowserContext) -> None:
        self._context = context
        self._shared = _SharedPagePool(
            max_pages=self._max_pages,
            open_page=lambda: _create_page_as_window(context, self.logger),
            strategy=self._strategy_name,
            initialize=self.init_page,
        )

    async def acquire(self, context: BrowserContext) -> Tuple[Page, bool]:
        """Return an idle page or create a new one.

        Returns ``(page, is_new)`` where *is_new* is ``False`` when the page
        came from the idle pool (a "pool hit").
        """
        if self._shared is None or self._context is not context:
            self._bind(context)
        return await self._shared.acquire()

    async def adopt(self, page: Page) -> bool:
        """Register an already-open page with the pool as an idle page.

        Persistent contexts can start with one or more tabs already open.
        Those pages consume real browser slots, so the pool must account for
        them instead of immediately creating additional tabs.
        """
        context = page.context
        if self._shared is None or self._context is not context:
            self._bind(context)
        return await self._shared.adopt(page)

    def release(self, page: Page) -> None:
        """Return a page to the pool (or drop it if it died)."""
        if self._shared is not None:
            self._shared.release(page)

    def retire(self, page: Page) -> None:
        """Retire a managed page without closing it (close/crash observed).

        The download handler's page-close callback calls this to release the
        slot of a page the browser already took down.
        """
        if self._shared is not None:
            self._shared.retire(page)

    async def discard(self, page: Page) -> None:
        """Retire a managed page and close it once."""
        if self._shared is not None:
            await self._shared.discard(page)

    async def drain(self) -> None:
        """Close all idle and leased pages (for shutdown)."""
        if self._shared is not None:
            await self._shared.drain()

    async def init_page(self, page):
        for init_script in self.init_scripts:
            await page.add_init_script(init_script)
