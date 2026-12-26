"""Shared, process-safe publication primitives for creator profile exports."""
from contextlib import AbstractContextManager
import errno
import json
import msvcrt
import os
from pathlib import Path
import time
import uuid

from atomic_files import atomic_replace
from creator_profile_data import export_profile_csv


PROFILE_PUBLICATION_LOCK = 'profile_publication.lock'
DEFAULT_LOCK_TIMEOUT_SECONDS = 120


class ProfilePublicationLock(AbstractContextManager):
    """A bounded Windows byte-range lock shared by both profile publishers."""

    def __init__(self, work, timeout_seconds=DEFAULT_LOCK_TIMEOUT_SECONDS, poll_seconds=0.05):
        self.path = Path(work) / PROFILE_PUBLICATION_LOCK
        self.timeout_seconds = timeout_seconds
        self.poll_seconds = poll_seconds
        self._stream = None
        self._locked = False

    def acquire(self):
        if self._locked:
            return self
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._stream = self.path.open('a+b')
        try:
            self._stream.seek(0, os.SEEK_END)
            if self._stream.tell() == 0:
                self._stream.write(b'\0')
                self._stream.flush()
                os.fsync(self._stream.fileno())

            deadline = time.monotonic() + self.timeout_seconds
            while True:
                self._stream.seek(0)
                try:
                    msvcrt.locking(self._stream.fileno(), msvcrt.LK_NBLCK, 1)
                    self._locked = True
                    return self
                except OSError as error:
                    winerror = getattr(error, 'winerror', None)
                    contention = (error.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK)
                                  or winerror in (33, 36))
                    if not contention:
                        raise
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError(f'Timed out waiting for profile publication lock: {self.path}') from error
                    time.sleep(min(self.poll_seconds, remaining))
        except BaseException:
            self.release()
            raise

    def release(self):
        if self._stream is None:
            return
        stream, self._stream = self._stream, None
        try:
            if self._locked:
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
        finally:
            self._locked = False
            stream.close()

    def __enter__(self):
        return self.acquire()

    def __exit__(self, exc_type, exc_value, traceback):
        self.release()
        return False


def _temporary_path(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    return path.with_name(f'{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp')


def atomic_write_text(path, text):
    path = Path(path)
    temporary = _temporary_path(path)
    try:
        with temporary.open('w', encoding='utf-8', newline='') as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        atomic_replace(temporary, path)
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except PermissionError:
            pass


def atomic_write_json(path, value, *, indent=2):
    atomic_write_text(path, json.dumps(value, ensure_ascii=False, indent=indent))


def _jsonl_text(records):
    lines = []
    for record in records:
        encoded = json.dumps(record, ensure_ascii=False)
        for char in ('\u0085', '\u2028', '\u2029'):
            encoded = encoded.replace(char, '\\u' + format(ord(char), '04x'))
        lines.append(encoded + '\n')
    return ''.join(lines)


def profile_publication_summary(records, creators):
    saved = sum(row.get('collection_status') == 'collected_public_page' for row in records)
    observed = [row.get('observed_at') for row in records
                if row.get('collection_status') == 'collected_public_page' and row.get('observed_at')]
    return {
        'profile_details_saved': saved,
        'profile_details_pending': len(records) - saved,
        'source_unique_douyin_ids': len({row['douyin_id'] for row in creators}),
        'latest_observed_at': max(observed, default=None),
    }


def publish_profile_exports(profile_path, csv_path, progress_path, records, creators, progress):
    """Atomically replace each profile artifact; callers must hold the shared lock."""
    atomic_write_text(profile_path, _jsonl_text(records))
    export_profile_csv(csv_path, records, creators)
    atomic_write_json(progress_path, progress)
