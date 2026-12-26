"""Persistent lane-wide cooldown; never rotates identities or clears access gates."""
import time
from local_config import read, atomic

VERSION = 2
SESSION_ALERT_SECONDS = 65 * 60

class ServiceCircuit:
    def __init__(self, path):
        self.path = path
        self.state = read(path)
        # Older states only have the latest failure time; do not invent an earlier onset.
        if self.state.get('failures') and 'first_failure_at' not in self.state:
            self.note_error(self.state.get('author'), self.state.get('at', time.time()))

    def note_error(self, author, at=None):
        at = time.time() if at is None else at
        if 'first_failure_at' not in self.state:
            self.state.update(first_failure_at=at, rebuild_session_after=at + SESSION_ALERT_SECONDS,
                              first_failed_author=author, version=VERSION)
            atomic(self.path, self.state)

    def needs_session_rebuild(self, at=None):
        at = time.time() if at is None else at
        deadline = self.state.get('rebuild_session_after')
        return deadline is not None and at >= deadline

    def failure(self, author, at=None):
        at = time.time() if at is None else at
        self.note_error(author, at)
        count = int(self.state.get('failures', 0)) + 1
        delays = (0, 600, 1800, 3600)
        delay = delays[min(count - 1, 3)]
        self.state = dict(self.state, version=VERSION, failures=count, author=author,
                          until=at + delay, at=at, active=count >= 2,
                          manual_required=count > 4, reason='repeated_works_service_error')
        atomic(self.path, self.state)
        return self.state

    def success(self, author, at=None):
        if self.state.get('failures') or 'first_failure_at' in self.state:
            self.state = dict(version=VERSION, failures=0, active=False,
                              recovered_author=author, recovered_at=time.time() if at is None else at)
            atomic(self.path, self.state)

    def remaining(self, at=None):
        return max(0, self.state.get('until', 0) - (time.time() if at is None else at))
