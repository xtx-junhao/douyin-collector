"""Storage shared by the page reader, metadata collector and queue."""
from datetime import datetime, timezone
from local_config import HERE as ROOT

DEST = ROOT / "guest_comments"


def now():
    return datetime.now(timezone.utc).isoformat()
