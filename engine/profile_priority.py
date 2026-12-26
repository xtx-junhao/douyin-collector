"""Global public-profile evidence used to order both durable author queues."""
import json,sqlite3,time
from pathlib import Path
import importlib, lane_registry
importlib.reload(lane_registry)
from lane_registry import browser_lanes
from local_config import HERE, CODE
LEGACY=HERE
_cache=None;_at=0
def evidence(force=False):
    global _cache,_at
    if _cache is not None and not force and time.time()-_at<30:return _cache
    from creator_profile_data import read_profile_observations
    verified=set(read_profile_observations(LEGACY))
    observed=set(verified)|{p.stem.removeprefix('profile_') for p in LEGACY.glob('profile_*.json')}
    for lane in browser_lanes():
        with sqlite3.connect('file:'+str(HERE/lane/'collection.sqlite3')+'?mode=ro',uri=True,timeout=5) as db:
            observed.update(a for a, in db.execute('SELECT id FROM authors WHERE profile_json IS NOT NULL'))
    _cache=(observed,verified);_at=time.time();return _cache

def priority(identifier,observed,verified):
    return 0 if identifier not in observed else 1 if identifier not in verified else 2
