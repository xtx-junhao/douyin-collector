"""One conservative page refresh per login interruption; keep the profile."""
import asyncio
import time


class LoginRefresh:
    def __init__(self):
        self.attempted = False
        self.healthy_since = None

    async def check(self, page, data, observe):
        if data.get('challenge'):
            self.healthy_since = None
            return data
        if not data.get('login'):
            if self.healthy_since is None:
                self.healthy_since = time.monotonic()
            if time.monotonic() - self.healthy_since >= 60:
                self.attempted = False
            return data
        self.healthy_since = None
        if self.attempted:
            return data
        self.attempted = True
        await page.reload(wait_until='domcontentloaded', timeout=15000)
        await asyncio.sleep(2)
        return await asyncio.wait_for(page.evaluate(observe), timeout=8)
