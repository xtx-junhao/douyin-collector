"""Identify only the signed-in user from the site's own self-profile response.

Never infer the login from visited creators, cookies, or a lane's display name.
Identity is scoped to the browser profile and refreshed by ordinary page traffic.
"""
import asyncio
import time
from urllib.parse import urlsplit
from local_config import atomic, read


def is_self_response(url):
    u = urlsplit(url)
    return u.scheme == 'https' and u.hostname in ('www.douyin.com', 'douyin.com') and u.path.rstrip('/') == '/aweme/v1/web/user/profile/self'


def parse_identity(payload):
    if not isinstance(payload, dict) or payload.get('status_code') != 0:
        return None
    user = payload.get('user')
    if not isinstance(user, dict):
        return None
    uid = str(user.get('uid') or '')
    name = user.get('nickname')
    if not uid or uid == '0' or not isinstance(name, str) or not name.strip():
        return None
    return {'nickname': name.strip()[:100], 'douyin_id': str(user.get('unique_id') or user.get('short_id') or '')[:100]}


def status(runtime, alive):
    settings = read(runtime/'browser_settings.json')
    from pathlib import Path
    profile = Path(settings.get('browser_profile_path') or runtime/'browser_profile')
    try:
        value = read(profile/'collector_account.json')
    except (ValueError, OSError):
        return {'state': 'unknown'}
    if not value.get('nickname'):
        return {'state': 'unknown'}
    process = read(runtime/'process.json')
    current = alive and value.get('at', 0) >= process.get('started', float('inf'))
    return {k: value[k] for k in ('nickname', 'douyin_id', 'at') if k in value} | {'state': 'confirmed' if current else 'previous'}


def attach(context, profile):
    tasks = set()
    sequence = 0
    async def receive(response, version):
        try:
            payload = await asyncio.wait_for(response.json(), timeout=5)
            if version != sequence:
                return
            value = parse_identity(payload)
            # A successful self response without a user explicitly clears old identity.
            if isinstance(payload, dict) and payload.get('status_code') == 0:
                atomic(profile/'collector_account.json', {**(value or {}), 'at': time.time()})
        except Exception:
            pass  # Display identity never interrupts collection or login.
    def listener(response):
        nonlocal sequence
        if is_self_response(response.url):
            sequence += 1
            task = asyncio.create_task(receive(response, sequence))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
    context.on('response', listener)
    async def close():
        context.remove_listener('response', listener)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    return close
