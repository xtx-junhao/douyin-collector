"""Bound diagnostic work and detect stalled collection without resetting queues."""
import asyncio
import json
import time


async def idle_checkpoint(runtime):
    """Idle browser windows must still acknowledge pause/allocation requests."""
    from visible_jobs import control_checkpoint
    from local_config import read, atomic
    previous = read(runtime / 'progress.json')
    await control_checkpoint()
    if previous.get('state') == 'queue_finished':
        atomic(runtime / 'progress.json', {**previous, 'at': time.time()})


async def screenshot(page, path, on_error=None):
    try:
        await asyncio.wait_for(page.screenshot(path=str(path), timeout=8000), 10)
        return True
    except Exception as error:
        if on_error:
            on_error({'at': time.time(), 'type': type(error).__name__, 'path': str(path)})
        return False


def stalled(progress, started, now):
    if progress.get('state') in {'user_paused', 'author_cooldown', 'waiting_site_recovery',
                                 'waiting_works_retry', 'waiting_verification', 'waiting_login'}:
        return False
    return now - max(started, float(progress.get('at') or 0)) > 180


async def run_guarded(awaitable, runtime):
    started = time.time()
    task = asyncio.create_task(awaitable)
    try:
        while not task.done():
            done, _ = await asyncio.wait({task}, timeout=10)
            if done:
                break
            try:
                progress = json.loads((runtime / 'progress.json').read_text(encoding='utf-8'))
            except (OSError, ValueError):
                progress = {}
            if not (runtime / 'PAUSE_SCHEDULER').exists() and stalled(progress, started, time.time()):
                raise TimeoutError('collection_no_heartbeat_180s')
        return await task
    finally:
        if not task.done():
            task.cancel()
            try:
                await asyncio.wait_for(task, 5)
            except (asyncio.CancelledError, Exception):
                pass
