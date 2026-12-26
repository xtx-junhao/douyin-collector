"""Bounded replacement retry for brief Windows reader or scanner locks."""
import os
import time


def atomic_replace(source, destination):
    for attempt in range(8):
        try:
            os.replace(source, destination)
            return
        except PermissionError:
            if attempt == 7:
                raise
            time.sleep(min(0.05 * 2 ** attempt, 0.8))
