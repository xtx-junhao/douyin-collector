"""Read first-level comment pages actually delivered to a visible Edge session.

No private profile, signing code, token collection, replayed requests or raw-body logs.
The site controls whether the page exposes comments. Missing data is never an empty page.
"""
import asyncio
from urllib.parse import parse_qs, urlsplit

from source_mode import AccessPaused, require_online


def page_key(url, video_id):
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname not in {"www.douyin.com", "douyin.com"}
            or parsed.path.rstrip("/") != "/aweme/v1/web/comment/list"):
        return None
    params = parse_qs(parsed.query)
    if params.get("aweme_id") != [str(video_id)]:
        return None
    cursor = params.get("cursor", ["0"])[0]
    return cursor if cursor.isdecimal() else None


async def blocked(page):
    return await page.evaluate("""() => {
        const shown = e => e && e.getClientRects().length;
        if ([...document.querySelectorAll('iframe')].some(e =>
            shown(e) && /captcha|verify|验证/i.test(e.title + ' ' + e.src))) return true;
        const boxes = [...document.querySelectorAll('[role=dialog], [class*=captcha], [class*=login-mask]')];
        return boxes.some(e => shown(e) && /验证|登录|访问受限/.test(e.innerText || '')) ||
            /请完成安全验证|访问过于频繁|登录后查看评论|无权查看该内容/.test(document.body?.innerText || '');
    }""")


class VisibleComments:
    def __init__(self):
        self.manager = self.browser = self.page = None
        self.vid = None
        self.pending = asyncio.Queue(maxsize=12)
        self.cache = {}

    async def close(self):
        try:
            if self.browser:
                await self.browser.close()
        finally:
            if self.manager:
                await self.manager.stop()
            self.page = self.browser = self.manager = None

    async def open_video(self, vid):
        require_online()
        from playwright.async_api import async_playwright
        from runtime_environment import find_edge
        from app_policy import request_slot
        if not vid.isdecimal() or not find_edge():
            raise AccessPaused("visible_page_unavailable")
        if not self.browser:
            self.manager = await async_playwright().start()
            self.browser = await self.manager.chromium.launch(
                executable_path=str(find_edge()), headless=False)
        if self.page:
            await self.page.close()
        self.vid = vid
        self.cache.clear()
        self.page = await self.browser.new_page(locale="zh-CN", timezone_id="Asia/Shanghai")
        inbox = self.pending = asyncio.Queue(maxsize=12)

        def notice(response):
            key = page_key(response.url, vid)
            if key is not None and not inbox.full():
                inbox.put_nowait((key, response))

        self.page.on("response", notice)
        await request_slot()
        address = "https://www.douyin.com/video/" + vid
        response = await self.page.goto(address, wait_until="domcontentloaded", timeout=30000)
        if not response or response.status >= 400 or await blocked(self.page):
            raise AccessPaused("visible_page_access_review")
        target = urlsplit(self.page.url)
        if target.hostname != 'www.douyin.com' or target.path.rstrip("/") != "/video/" + vid:
            raise AccessPaused("visible_page_redirect")

    async def page_for(self, vid, cursor):
        from local_config import HERE
        from comment_options import options
        from app_policy import request_slot
        from configurable_comments import CommentPolicyReload
        require_online()
        if self.vid != str(vid):
            await self.open_video(str(vid))
        wanted = str(cursor)
        idle = 0
        opened = False
        history = set()
        while True:
            if (HERE / "pipeline_runtime/STOP").exists():
                raise CommentPolicyReload()
            if self.page.is_closed() or await blocked(self.page):
                raise AccessPaused("visible_page_access_review")
            if wanted in self.cache:
                return self.cache.pop(wanted)
            try:
                key, response = await asyncio.wait_for(self.pending.get(), timeout=2)
            except asyncio.TimeoutError:
                idle += 1
                if idle > 4:
                    raise AccessPaused("visible_comment_page_unavailable")
                await request_slot()
                button = self.page.locator('[data-e2e="feed-comment-icon"],[data-e2e="video-comment-icon"]').first
                pane = self.page.locator('[data-e2e="comment-list"],[data-e2e="comment-item"]').last
                if await pane.is_visible():
                    await pane.hover(timeout=2500)
                    await self.page.mouse.wheel(0, 620)
                elif not opened and await button.is_visible():
                    await button.click(timeout=2500)
                    opened = True
                await asyncio.sleep(options()["request_interval_seconds"])
                continue
            if response.status != 200:
                raise AccessPaused("visible_comments_access_review")
            try:
                data = await response.json()
            except Exception as exc:
                raise AccessPaused("visible_comments_unavailable") from exc
            if not isinstance(data, dict) or data.get("status_code") != 0:
                raise AccessPaused("visible_comments_unavailable")
            if key == wanted:
                return data
            if key in history:
                raise AccessPaused("visible_comments_no_progress")
            history.add(key)
            # At a saved checkpoint the page can first deliver earlier pages.
            if int(key) > int(wanted) and len(self.cache) < 8:
                self.cache[key] = data
            if len(history) > 1000 or not data.get("has_more"):
                raise AccessPaused("visible_checkpoint_changed")
            idle = 0
