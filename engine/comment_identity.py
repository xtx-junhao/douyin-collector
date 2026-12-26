"""Keep uncertain video/comment associations pending without blocking other work."""
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from atomic_files import atomic_replace

from local_config import HERE as ROOT, CODE, worker_command
REVIEW_DIR = ROOT / 'comment_identity_review'
REVIEW_DELAY = 180


class CommentVideoMismatch(RuntimeError):
    def __init__(self, evidence):
        super().__init__('comment_video_mismatch')
        self.evidence = evidence


def defer_identity_review(evidence, directory=None, clock=None):
    directory = Path(directory) if directory is not None else REVIEW_DIR
    directory.mkdir(exist_ok=True, parents=True)
    clock = time.time() if clock is None else clock
    vid = str(evidence['requested_video_id'])
    if not vid.isdigit():
        raise ValueError('Invalid public video ID')
    value = dict(evidence, collection_status='pending_identity_review',
                 retry_after=clock + REVIEW_DELAY,
                 recorded_at=datetime.now(timezone.utc).isoformat())
    path = directory / (vid + '.json')
    temp = path.with_suffix('.tmp')
    temp.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')
    atomic_replace(temp, path)
    return value


def pending_identity_reviews(directory=None):
    directory = Path(directory) if directory is not None else REVIEW_DIR
    result = {}
    for path in directory.glob('*.json'):
        for attempt in range(5):
            try:
                row = json.loads(path.read_text(encoding='utf-8-sig'))
                break
            except PermissionError:
                if attempt == 4:
                    raise
                time.sleep(.05 * (attempt + 1))
        if row.get('collection_status') == 'pending_identity_review':
            result[str(row['requested_video_id'])] = row
    return result
