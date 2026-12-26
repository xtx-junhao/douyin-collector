"""Active registry; archived storage is retained but never scheduled."""
from pathlib import Path
from local_config import HERE, CODE
def browser_lanes():
    from local_config import lanes
    return [x['id'] for x in lanes() if x.get('desired') != 'archived' and (HERE/x['id']/'collection.sqlite3').exists()]
