"""Offline state and lease store for ordinary, visible browser workers.

This module deliberately has no browser or network dependency. A worker observes a
public page through the approved browser interface, then records that observation
here. Each creator has separate profile/history tasks, but only one task for a
creator may be leased at a time.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence
from urllib.parse import urlparse


TASK_STATUSES = {
    "pending",
    "running",
    "waiting_verification",
    "waiting_login",
    "cooldown",
    "complete",
    "empty",  # Explicitly empty directory observation; never means list-end.
    "error",
}
LANES = {"profile", "history"}
NO_WORK_MARKERS = {
    "暂无作品",
    "暂无内容",
    "该账号还未发布过作品",
    "还没有作品",
    "还没有发布作品",
}
PROFILE_FIELDS = (
    "following_display",
    "followers_display",
    "total_likes_display",
    "official_douyin_id_display",
    "ip_location_display",
    "gender_display",
    "bio_display",
    "verification_display",
)
PROFILE_STATUSES = {"observed", "not_displayed"}
REQUIRED_NONEMPTY_PROFILE_FIELDS = (
    "following_display",
    "followers_display",
    "total_likes_display",
    "official_douyin_id_display",
)
_WORK_PATH = re.compile(r"^/(video|note)/(\d+)/?$")


class StateError(RuntimeError):
    """Raised when a state transition would violate collection invariants."""


def _utc(value: datetime | str | None = None) -> datetime:
    if value is None:
        value = datetime.now(timezone.utc)
    elif isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _stamp(value: datetime | str | None = None) -> str:
    return _utc(value).isoformat(timespec="milliseconds")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _row_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


class StateStore:
    """SQLite-backed task queue and deduplicated directory store.

    Args:
        root: State directory. ``state.sqlite3`` and the default JSON export live
            here. Pass ``":memory:"`` only for short-lived tests.
        max_workers: Maximum number of concurrent leases. The default is three.

    The public methods are intentionally small so an autonomous UI worker can:
    seed a creator, claim a lane, confirm exact identity, save each visible batch,
    and then complete or release only its own lease.
    """

    def __init__(self, root: str | os.PathLike[str], max_workers: int = 3, read_only: bool = False):
        if max_workers < 1:
            raise ValueError("max_workers must be positive")
        self.root = str(root)
        self.max_workers = max_workers
        self.read_only = bool(read_only)
        self._lock = threading.RLock()
        if self.root == ":memory:":
            if self.read_only:
                raise ValueError("an in-memory StateStore cannot be opened read-only")
            db_path = ":memory:"
            self.export_path = None
            connection_path = db_path
            connection_uri = False
        else:
            root_path = Path(root)
            db_path = str(root_path / "state.sqlite3")
            self.export_path = root_path / "state.json"
            if self.read_only:
                if not Path(db_path).is_file():
                    raise FileNotFoundError(f"read-only StateStore database does not exist: {db_path}")
                connection_path = Path(db_path).resolve().as_uri() + "?mode=ro"
                connection_uri = True
            else:
                root_path.mkdir(parents=True, exist_ok=True)
                connection_path = db_path
                connection_uri = False
        self._conn = sqlite3.connect(
            connection_path, uri=connection_uri, timeout=30,
            isolation_level=None, check_same_thread=False
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.execute("PRAGMA busy_timeout = 30000")
        # Queue/snapshot ORDER BY operations must not depend on a separately
        # writable OS temp directory in restricted Windows environments.
        self._conn.execute("PRAGMA temp_store = MEMORY")
        if self.read_only:
            self._conn.execute("PRAGMA query_only = ON")
        elif db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode = WAL")
            self._conn.execute("PRAGMA synchronous = FULL")
        if not self.read_only:
            self._create_schema()

    def _create_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS creators (
                douyin_id TEXT PRIMARY KEY,
                source_rank INTEGER,
                nickname TEXT,
                profile_url TEXT,
                history_url TEXT,
                search_result_id TEXT,
                profile_page_id TEXT,
                identity_verified INTEGER NOT NULL DEFAULT 0 CHECK(identity_verified IN (0,1)),
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS tasks (
                task_id INTEGER PRIMARY KEY AUTOINCREMENT,
                douyin_id TEXT NOT NULL REFERENCES creators(douyin_id) ON DELETE CASCADE,
                source_rank INTEGER,
                lane TEXT NOT NULL CHECK(lane IN ('profile','history')),
                status TEXT NOT NULL DEFAULT 'pending' CHECK(status IN
                    ('pending','running','waiting_verification','waiting_login','cooldown','complete','empty','error')),
                last_url TEXT,
                last_error TEXT,
                next_retry_at TEXT,
                lease_owner TEXT,
                lease_expires_at TEXT,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                list_end_reached INTEGER NOT NULL DEFAULT 0 CHECK(list_end_reached IN (0,1)),
                explicit_empty INTEGER NOT NULL DEFAULT 0 CHECK(explicit_empty IN (0,1)),
                result_json TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                UNIQUE(douyin_id, lane)
            );

            CREATE INDEX IF NOT EXISTS tasks_ready_order
                ON tasks(status, source_rank, lane, task_id);
            CREATE INDEX IF NOT EXISTS tasks_lease_expiry
                ON tasks(status, lease_expires_at);
            CREATE UNIQUE INDEX IF NOT EXISTS one_live_task_per_creator
                ON tasks(douyin_id) WHERE status='running';
            CREATE UNIQUE INDEX IF NOT EXISTS one_live_task_per_worker
                ON tasks(lease_owner) WHERE status='running' AND lease_owner IS NOT NULL;

            CREATE TABLE IF NOT EXISTS works (
                kind TEXT NOT NULL CHECK(kind IN ('video','note')),
                work_id TEXT NOT NULL,
                url TEXT NOT NULL,
                metadata_json TEXT NOT NULL DEFAULT '{}',
                first_seen_at TEXT NOT NULL,
                last_seen_at TEXT NOT NULL,
                PRIMARY KEY(kind, work_id)
            );

            CREATE TABLE IF NOT EXISTS work_creators (
                kind TEXT NOT NULL,
                work_id TEXT NOT NULL,
                douyin_id TEXT NOT NULL REFERENCES creators(douyin_id) ON DELETE CASCADE,
                relation TEXT NOT NULL CHECK(relation IN ('owner','coauthor')),
                observed_at TEXT NOT NULL,
                PRIMARY KEY(kind, work_id, douyin_id),
                FOREIGN KEY(kind, work_id) REFERENCES works(kind, work_id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS work_creators_by_creator
                ON work_creators(douyin_id, kind, work_id);
            """
        )

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        if self.read_only:
            raise StateError("StateStore is read-only")
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> "StateStore":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @staticmethod
    def _ensure_identity(douyin_id: str) -> str:
        value = str(douyin_id).strip()
        if not value:
            raise ValueError("douyin_id must not be empty")
        return value

    @staticmethod
    def _ensure_lane(lane: str) -> str:
        if lane not in LANES:
            raise ValueError(f"lane must be one of {sorted(LANES)}")
        return lane

    @staticmethod
    def _has_value(value: Any) -> bool:
        return value is not None and str(value).strip() != ""

    @classmethod
    def _profile_validation_errors(cls, douyin_id: str, result: Mapping[str, Any], profile_url: str) -> list[str]:
        """Validate imported/public profile evidence without inferring missing values."""
        errors: list[str] = []
        fields = result.get("fields")
        statuses = result.get("field_status")
        if not isinstance(fields, Mapping):
            return ["fields must be an object"]
        if not isinstance(statuses, Mapping):
            return ["field_status must be an object"]
        if result.get("identity_verified") is not True:
            errors.append("identity_verified must be true")
        if result.get("douyin_id") not in (None, douyin_id):
            errors.append("result douyin_id does not match the source creator")
        result_url = result.get("profile_url")
        if result_url is not None and result_url != profile_url:
            errors.append("result profile_url does not match the imported profile URL")
        parsed = urlparse(profile_url)
        if parsed.hostname != "www.douyin.com" or not parsed.path.startswith("/user/"):
            errors.append("profile_url must be an official www.douyin.com/user/ URL")
        raw = result.get("raw_header_text")
        if not isinstance(raw, str) or not raw.strip():
            errors.append("raw_header_text is required")
            raw = ""
        if f"抖音号：{douyin_id}" not in raw.splitlines():
            errors.append("raw header does not contain the exact profile ID")
        if fields.get("official_douyin_id_display") != douyin_id:
            errors.append("official_douyin_id_display must exactly match the source ID")
        for field in PROFILE_FIELDS:
            if field not in fields:
                errors.append(f"missing required field: {field}")
            status = statuses.get(field)
            if status not in PROFILE_STATUSES:
                errors.append(f"invalid or incomplete field status for {field}: {status!r}")
                continue
            value = fields.get(field)
            has_value = cls._has_value(value)
            expected_status = "observed" if has_value else "not_displayed"
            if status != expected_status:
                errors.append(f"field status/value mismatch for {field}")
            if has_value and field != "gender_display" and str(value) not in raw:
                # The importer may replace an evidenced bio emoji image with its
                # visible alt text; that exact override must still be in the raw
                # header captured by the importer.
                errors.append(f"field value lacks raw-header evidence: {field}")
        for field in REQUIRED_NONEMPTY_PROFILE_FIELDS:
            value = fields.get(field)
            if not cls._has_value(value):
                errors.append(f"required profile statistic is empty: {field}")
        for field in REQUIRED_NONEMPTY_PROFILE_FIELDS[:3]:
            if not any(char.isdigit() for char in str(fields.get(field, ""))):
                errors.append(f"required profile statistic lacks a visible number: {field}")
        gender = fields.get("gender_display")
        if cls._has_value(gender) and str(gender) not in {line.strip() for line in raw.splitlines()}:
            visual = result.get("gender_visual_evidence") or {}
            expected_symbol = "♂" if gender == "男" else "♀" if gender == "女" else None
            if not (
                isinstance(visual, Mapping)
                and visual.get("source") == "official_profile_screenshot"
                and visual.get("value") == gender
                and visual.get("symbol") == expected_symbol
            ):
                errors.append("gender requires matching visible text or screenshot evidence")
        if result.get("gender_pending") or result.get("gender_visual_review_pending"):
            errors.append("gender visual review is still pending")
        if result.get("visual_review_pending"):
            errors.append("visual review is still pending")
        if cls._has_value(gender) and gender not in {"男", "女"}:
            errors.append("gender_display must be 男, 女, or not displayed")
        tags = result.get("other_tags")
        if not isinstance(tags, list) or any(not isinstance(tag, str) or not tag.strip() for tag in tags):
            errors.append("other_tags must be a list of visible tag strings (empty when not displayed)")
        elif any(tag not in raw for tag in tags):
            errors.append("other_tags lack raw-header evidence")
        if any(button in str(fields.get("bio_display") or "") for button in ("加入TA的群聊", "精彩直播回放")):
            errors.append("bio_display contains a page action rather than biography")
        return errors

    def seed_creator(
        self,
        douyin_id: str,
        source_rank: int | None,
        nickname: str = "",
        profile_url: str | None = None,
        history_url: str | None = None,
    ) -> dict[str, Any]:
        """Insert/update one queue creator and ensure profile/history tasks exist."""
        creator_id = self._ensure_identity(douyin_id)
        if source_rank is not None and source_rank < 1:
            raise ValueError("source_rank must be positive or None")
        now = _stamp()
        with self._transaction() as conn:
            conn.execute(
                """INSERT INTO creators(douyin_id,source_rank,nickname,profile_url,history_url,created_at,updated_at)
                   VALUES(?,?,?,?,?,?,?)
                   ON CONFLICT(douyin_id) DO UPDATE SET
                     source_rank=COALESCE(excluded.source_rank,creators.source_rank),
                     nickname=CASE WHEN excluded.nickname!='' THEN excluded.nickname ELSE creators.nickname END,
                     profile_url=COALESCE(excluded.profile_url,creators.profile_url),
                     history_url=COALESCE(excluded.history_url,creators.history_url),
                     updated_at=excluded.updated_at""",
                (creator_id, source_rank, nickname or "", profile_url, history_url, now, now),
            )
            for lane in ("profile", "history"):
                conn.execute(
                    """INSERT OR IGNORE INTO tasks(douyin_id,source_rank,lane,created_at,updated_at)
                       VALUES(?,?,?,?,?)""",
                    (creator_id, source_rank, lane, now, now),
                )
                conn.execute(
                    "UPDATE tasks SET source_rank=COALESCE(?,source_rank),updated_at=? WHERE douyin_id=? AND lane=?",
                    (source_rank, now, creator_id, lane),
                )
            row = conn.execute("SELECT * FROM creators WHERE douyin_id=?", (creator_id,)).fetchone()
        return _row_dict(row) or {}

    def seed_queue(self, rows: Iterable[Mapping[str, Any]]) -> int:
        """Seed rows shaped like creator_queue.json; does not read files or scrape."""
        count = 0
        for row in rows:
            self.seed_creator(
                douyin_id=str(row["douyin_id"]),
                source_rank=int(row["source_rank"]) if row.get("source_rank") is not None else None,
                nickname=str(row.get("nickname") or ""),
                profile_url=row.get("profile_url"),
                history_url=row.get("profile_url"),
            )
            count += 1
        return count

    def confirm_identity(
        self,
        douyin_id: str,
        worker_id: str,
        search_result_id: str,
        profile_page_id: str,
        last_url: str | None = None,
    ) -> bool:
        """Store exact search/profile IDs while holding the profile task lease.

        A mismatch is persisted as failed evidence, releases the lease into
        ``error``, and returns False. It never marks the creator verified.
        """
        creator_id = self._ensure_identity(douyin_id)
        search_id, page_id = str(search_result_id).strip(), str(profile_page_id).strip()
        now = _stamp()
        with self._transaction() as conn:
            task = self._owned_running_task(conn, creator_id, "profile", worker_id)
            verified = search_id == creator_id and page_id == creator_id
            if verified and last_url and not self._official_profile_url(last_url):
                raise StateError("verified identity URL must be an official HTTPS www.douyin.com/user/ URL")
            evidenced_url = last_url if verified else None
            conn.execute(
                """UPDATE creators SET search_result_id=?,profile_page_id=?,identity_verified=?,
                   profile_url=COALESCE(?,profile_url),history_url=COALESCE(?,history_url),updated_at=?
                   WHERE douyin_id=?""",
                (search_id, page_id, int(verified), evidenced_url, evidenced_url, now, creator_id),
            )
            if not verified:
                conn.execute(
                    """UPDATE tasks SET status='error',last_url=COALESCE(?,last_url),
                       last_error=?,lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE task_id=?""",
                    (last_url, f"exact identity mismatch: search={search_id!r}, profile={page_id!r}", now, task["task_id"]),
                )
            elif last_url:
                conn.execute("UPDATE tasks SET last_url=?,updated_at=? WHERE task_id=?", (last_url, now, task["task_id"]))
        return verified

    def claim_next(
        self,
        worker_id: str,
        lease_seconds: int = 180,
        now: datetime | str | None = None,
        lane_order: Sequence[str] = ("profile", "history"),
        prefer_creator: str | None = None,
    ) -> dict[str, Any] | None:
        """Lease the next ready task, requeue expired leases, and honor worker cap."""
        worker = str(worker_id).strip()
        if not worker:
            raise ValueError("worker_id must not be empty")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if not lane_order or any(lane not in LANES for lane in lane_order):
            raise ValueError("lane_order must contain profile/history lane names")
        preferred = self._ensure_identity(prefer_creator) if prefer_creator is not None else None
        stamp = _stamp(now)
        expiry = _stamp(_utc(now) + timedelta(seconds=lease_seconds))
        with self._transaction() as conn:
            conn.execute(
                """UPDATE tasks SET status='pending',lease_owner=NULL,lease_expires_at=NULL,
                   last_error=COALESCE(last_error,'lease expired; task returned to queue'),updated_at=?
                   WHERE status='running' AND lease_expires_at<=?""",
                (stamp, stamp),
            )
            conn.execute(
                """UPDATE tasks SET status='pending',next_retry_at=NULL,updated_at=?
                   WHERE status='cooldown' AND next_retry_at IS NOT NULL AND next_retry_at<=?""",
                (stamp, stamp),
            )
            owned = conn.execute(
                "SELECT 1 FROM tasks WHERE status='running' AND lease_owner=? LIMIT 1", (worker,)
            ).fetchone()
            if owned:
                return None
            active = conn.execute("SELECT COUNT(*) AS n FROM tasks WHERE status='running'").fetchone()["n"]
            if active >= self.max_workers:
                return None
            order = {lane: i for i, lane in enumerate(lane_order)}
            placeholders = ",".join("?" for _ in order)
            row = conn.execute(
                f"""SELECT t.task_id FROM tasks t
                    WHERE t.status='pending' AND t.lane IN ({placeholders})
                      AND (? IS NULL OR t.douyin_id=?)
                      AND (t.lane='profile' OR EXISTS
                           (SELECT 1 FROM creators ready WHERE ready.douyin_id=t.douyin_id
                            AND ready.identity_verified=1))
                      AND NOT EXISTS (SELECT 1 FROM tasks blocked
                                      WHERE blocked.douyin_id=t.douyin_id
                                        AND blocked.status IN ('waiting_verification','waiting_login'))
                      AND NOT EXISTS (SELECT 1 FROM tasks live
                                      WHERE live.douyin_id=t.douyin_id AND live.status='running')
                    ORDER BY t.source_rank IS NULL, t.source_rank,
                      CASE t.lane {''.join(f' WHEN ? THEN {order[lane]}' for lane in order)} ELSE 99 END,
                      t.task_id LIMIT 1""",
                tuple(order) + (preferred, preferred) + tuple(order),
            ).fetchone()
            if row is None:
                return None
            task_id = row["task_id"]
            updated = conn.execute(
                """UPDATE tasks SET status='running',lease_owner=?,lease_expires_at=?,
                   attempt_count=attempt_count+1,next_retry_at=NULL,updated_at=?
                   WHERE task_id=? AND status='pending'""",
                (worker, expiry, stamp, task_id),
            ).rowcount
            if updated != 1:
                return None
            result = conn.execute(
                """SELECT t.*,c.nickname,c.profile_url,c.history_url,c.identity_verified
                   FROM tasks t JOIN creators c USING(douyin_id) WHERE task_id=?""",
                (task_id,),
            ).fetchone()
        return _row_dict(result)

    def renew_lease(
        self,
        task_id: int,
        worker_id: str,
        lease_seconds: int = 180,
        now: datetime | str | None = None,
    ) -> bool:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        stamp = _stamp(now)
        expiry = _stamp(_utc(now) + timedelta(seconds=lease_seconds))
        with self._transaction() as conn:
            changed = conn.execute(
                """UPDATE tasks SET lease_expires_at=?,updated_at=?
                   WHERE task_id=? AND status='running' AND lease_owner=? AND lease_expires_at>?""",
                (expiry, stamp, task_id, worker_id, stamp),
            ).rowcount
        return changed == 1

    def _owned_running_task(
        self, conn: sqlite3.Connection, douyin_id: str, lane: str, worker_id: str
    ) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM tasks WHERE douyin_id=? AND lane=? AND status='running' AND lease_owner=?",
            (douyin_id, lane, worker_id),
        ).fetchone()
        if row is None:
            raise StateError("worker does not own a running lease for this task")
        if row["lease_expires_at"] <= _stamp():
            raise StateError("lease has expired; reclaim the task before writing")
        return row

    def set_last_url(self, task_id: int, worker_id: str, url: str) -> None:
        now = _stamp()
        with self._transaction() as conn:
            task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if task is None:
                raise KeyError(task_id)
            self._owned_running_task(conn, task["douyin_id"], task["lane"], worker_id)
            conn.execute("UPDATE tasks SET last_url=?,updated_at=? WHERE task_id=?", (url, now, task_id))

    @staticmethod
    def work_identity(url: str) -> tuple[str, str]:
        parsed = urlparse(url)
        if parsed.netloc:
            host = (parsed.hostname or "").lower()
            if host != "douyin.com" and not host.endswith(".douyin.com"):
                raise ValueError("work URL host must be an official douyin.com host")
        path = parsed.path if parsed.scheme or parsed.netloc else url.split("?", 1)[0]
        match = _WORK_PATH.fullmatch(path)
        if not match:
            raise ValueError("work URL must contain an exact /video/<numeric-id> or /note/<numeric-id> path")
        return ("video" if match.group(1) == "video" else "note", match.group(2))

    def save_work(
        self,
        task_id: int,
        worker_id: str,
        url: str,
        metadata: Mapping[str, Any] | None = None,
        coauthor_ids: Iterable[str] = (),
    ) -> dict[str, Any]:
        """Upsert one visible work and its author relationships by strict URL ID."""
        kind, work_id = self.work_identity(url)
        now = _stamp()
        meta_json = _json(dict(metadata or {}))
        coauthors = {self._ensure_identity(cid) for cid in coauthor_ids}
        with self._transaction() as conn:
            task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if task is None:
                raise KeyError(task_id)
            if task["lane"] != "history":
                raise StateError("works can only be saved under a history task")
            self._owned_running_task(conn, task["douyin_id"], "history", worker_id)
            creator = conn.execute(
                "SELECT identity_verified FROM creators WHERE douyin_id=?", (task["douyin_id"],)
            ).fetchone()
            if not creator["identity_verified"]:
                raise StateError("exact identity must be verified before saving history")
            conn.execute(
                """INSERT INTO works(kind,work_id,url,metadata_json,first_seen_at,last_seen_at)
                   VALUES(?,?,?,?,?,?)
                   ON CONFLICT(kind,work_id) DO UPDATE SET
                     url=excluded.url,metadata_json=excluded.metadata_json,last_seen_at=excluded.last_seen_at""",
                (kind, work_id, url, meta_json, now, now),
            )
            all_authors = {task["douyin_id"]: "owner"}
            for coauthor in coauthors - {task["douyin_id"]}:
                all_authors[coauthor] = "coauthor"
                conn.execute(
                    """INSERT OR IGNORE INTO creators(douyin_id,created_at,updated_at) VALUES(?,?,?)""",
                    (coauthor, now, now),
                )
            for author, relation in all_authors.items():
                conn.execute(
                    """INSERT INTO work_creators(kind,work_id,douyin_id,relation,observed_at)
                       VALUES(?,?,?,?,?) ON CONFLICT(kind,work_id,douyin_id)
                       DO UPDATE SET relation=CASE WHEN work_creators.relation='owner' THEN 'owner' ELSE excluded.relation END,
                                     observed_at=excluded.observed_at""",
                    (kind, work_id, author, relation, now),
                )
            conn.execute("UPDATE tasks SET last_url=?,updated_at=? WHERE task_id=?", (url, now, task_id))
            author_rows = conn.execute(
                "SELECT douyin_id,relation FROM work_creators WHERE kind=? AND work_id=? ORDER BY douyin_id",
                (kind, work_id),
            ).fetchall()
        return {"kind": kind, "work_id": work_id, "authors": [dict(r) for r in author_rows]}

    def complete_profile(
        self,
        task_id: int,
        worker_id: str,
        result: Mapping[str, Any],
        last_url: str | None = None,
    ) -> None:
        now = _stamp()
        validation_errors: list[str] = []
        with self._transaction() as conn:
            task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if task is None:
                raise KeyError(task_id)
            if task["lane"] != "profile":
                raise StateError("complete_profile requires a profile lane")
            self._owned_running_task(conn, task["douyin_id"], "profile", worker_id)
            creator = conn.execute(
                "SELECT identity_verified,profile_url FROM creators WHERE douyin_id=?", (task["douyin_id"],)
            ).fetchone()
            if not creator["identity_verified"]:
                raise StateError("exact search and profile identity must be confirmed before profile completion")
            profile_url = str(result.get("profile_url") or last_url or creator["profile_url"] or "")
            validation_errors = self._profile_validation_errors(task["douyin_id"], result, profile_url)
            if validation_errors:
                conn.execute(
                    """UPDATE tasks SET status='error',result_json=?,last_url=COALESCE(?,last_url),
                       last_error=?,lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE task_id=?""",
                    (_json(dict(result)), last_url, "partial_profile: " + "; ".join(validation_errors), now, task_id),
                )
            else:
                conn.execute(
                    """UPDATE tasks SET status='complete',result_json=?,last_url=COALESCE(?,last_url),
                       last_error=NULL,lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE task_id=?""",
                    (_json(dict(result)), last_url or profile_url, now, task_id),
                )
        if validation_errors:
            raise StateError("profile evidence recorded as partial/error: " + "; ".join(validation_errors))

    @staticmethod
    def _official_profile_url(profile_url: str) -> bool:
        parsed = urlparse(profile_url)
        return (
            parsed.scheme == "https"
            and parsed.netloc == "www.douyin.com"
            and bool(re.fullmatch(r"/user/[^/]+/?", parsed.path))
        )

    @classmethod
    def _history_end_evidence_valid(cls, result: Mapping[str, Any]) -> bool:
        evidence = result.get("history_end_evidence")
        return (
            isinstance(evidence, Mapping)
            and evidence.get("visible") is True
            and evidence.get("marker_text") == "暂时没有更多了"
            and cls._official_profile_url(str(evidence.get("url") or ""))
            and cls._has_value(evidence.get("observed_at"))
        )

    @classmethod
    def _history_empty_evidence_valid(cls, result: Mapping[str, Any]) -> bool:
        evidence = result.get("history_empty_evidence")
        return (
            isinstance(evidence, Mapping)
            and evidence.get("marker_text") in NO_WORK_MARKERS
            and evidence.get("observed_work_count") == 0
            and cls._official_profile_url(str(evidence.get("url") or ""))
            and cls._has_value(evidence.get("observed_at"))
        )

    def import_verified_profile(
        self,
        douyin_id: str,
        result: Mapping[str, Any],
        profile_url: str,
        search_result_id: str,
        profile_page_id: str,
        history_end: bool = False,
        explicit_empty: bool = False,
    ) -> dict[str, Any]:
        """Import already-observed profile evidence without taking a worker lease.

        The creator must already be in the seeded queue. Exact search and profile
        IDs, a raw visible header, all required field values/statuses, and three
        visible numeric statistics are checked before the profile lane is marked
        complete. By default history remains pending. ``history_end=True`` is
        accepted only when ``result`` also contains a structured, visible
        ``history_end_evidence`` object; ``explicit_empty=True`` similarly needs
        ``history_empty_evidence``. Previously completed/empty history is kept.
        """
        creator_id = self._ensure_identity(douyin_id)
        if history_end and explicit_empty:
            raise ValueError("history_end and explicit_empty are mutually exclusive")
        if str(search_result_id).strip() != creator_id or str(profile_page_id).strip() != creator_id:
            raise StateError("search result and profile page IDs must both exactly match the source ID")
        if not self._official_profile_url(profile_url):
            raise StateError("profile_url must be an official www.douyin.com/user/ URL")
        validation_errors = self._profile_validation_errors(creator_id, result, profile_url)
        if validation_errors:
            raise StateError("profile evidence is incomplete: " + "; ".join(validation_errors))
        if history_end and not self._history_end_evidence_valid(result):
            raise StateError("history_end requires structured evidence of the actual visible end marker")
        if history_end and result["history_end_evidence"]["url"] != profile_url:
            raise StateError("history end evidence must belong to this exact profile URL")
        if explicit_empty and not self._history_empty_evidence_valid(result):
            raise StateError("explicit_empty requires structured evidence of a visible empty works page")
        if explicit_empty and result["history_empty_evidence"]["url"] != profile_url:
            raise StateError("empty-page evidence must belong to this exact profile URL")

        now = _stamp()
        with self._transaction() as conn:
            creator = conn.execute("SELECT * FROM creators WHERE douyin_id=?", (creator_id,)).fetchone()
            if creator is None:
                raise StateError("creator must be seeded before verified profile import")
            profile_task = conn.execute(
                "SELECT * FROM tasks WHERE douyin_id=? AND lane='profile'", (creator_id,)
            ).fetchone()
            history_task = conn.execute(
                "SELECT * FROM tasks WHERE douyin_id=? AND lane='history'", (creator_id,)
            ).fetchone()
            if profile_task is None or history_task is None:
                raise StateError("profile/history tasks are missing; seed the creator first")
            if profile_task["status"] == "running":
                raise StateError("cannot import over an actively leased profile task")

            conn.execute(
                """UPDATE creators SET search_result_id=?,profile_page_id=?,identity_verified=1,
                   profile_url=?,updated_at=? WHERE douyin_id=?""",
                (creator_id, creator_id, profile_url, now, creator_id),
            )
            observed_at = str(result.get("observed_at") or now)
            conn.execute(
                """UPDATE tasks SET status='complete',result_json=?,last_url=?,last_error=NULL,
                   next_retry_at=NULL,lease_owner=NULL,lease_expires_at=NULL,updated_at=?
                   WHERE douyin_id=? AND lane='profile'""",
                (_json(dict(result)), profile_url, now, creator_id),
            )

            history_status = history_task["status"]
            history_end_reached = bool(history_task["list_end_reached"])
            if history_status == "complete" and history_end_reached:
                pass  # Never downgrade previously verified end-of-list work.
            elif history_status == "empty" and history_task["explicit_empty"]:
                pass  # Preserve a prior explicit empty observation.
            elif history_status == "running":
                pass  # An unrelated active history lease remains owned by its worker.
            elif history_status in {"waiting_verification", "waiting_login"}:
                pass  # Imported profile data does not claim the history route is usable.
            elif history_end:
                evidence = dict(result["history_end_evidence"])
                conn.execute(
                    """UPDATE tasks SET status='complete',list_end_reached=1,explicit_empty=0,
                       result_json=?,last_url=?,last_error=NULL,next_retry_at=NULL,
                       lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE douyin_id=? AND lane='history'""",
                    (_json({"history_end_evidence": evidence}), evidence["url"], now, creator_id),
                )
                history_status, history_end_reached = "complete", True
            elif explicit_empty:
                evidence = dict(result["history_empty_evidence"])
                conn.execute(
                    """UPDATE tasks SET status='empty',list_end_reached=0,explicit_empty=1,
                       result_json=?,last_url=?,last_error=NULL,next_retry_at=NULL,
                       lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE douyin_id=? AND lane='history'""",
                    (_json({"history_empty_evidence": evidence}), evidence["url"], now, creator_id),
                )
                history_status, history_end_reached = "empty", False
            else:
                # Imported profile evidence creates no history claim. A released
                # transient error/cooldown returns to the normal history queue.
                conn.execute(
                    """UPDATE tasks SET status='pending',list_end_reached=0,explicit_empty=0,
                       next_retry_at=NULL,last_error=NULL,updated_at=?
                       WHERE douyin_id=? AND lane='history' AND status IN ('error','cooldown')""",
                    (now, creator_id),
                )
                history_status = conn.execute(
                    "SELECT status FROM tasks WHERE douyin_id=? AND lane='history'", (creator_id,)
                ).fetchone()["status"]
        return {
            "douyin_id": creator_id,
            "profile_status": "complete",
            "identity_verified": True,
            "history_status": history_status,
            "history_end_reached": history_end_reached,
        }

    def complete_history(
        self,
        task_id: int,
        worker_id: str,
        end_marker_visible: bool,
        marker_text: str,
        last_url: str | None = None,
        result: Mapping[str, Any] | None = None,
    ) -> None:
        """Complete a non-empty directory only with the literal visible end marker."""
        if not end_marker_visible or marker_text != "暂时没有更多了":
            raise StateError("history completion requires the visible ‘暂时没有更多了’ marker")
        now = _stamp()
        with self._transaction() as conn:
            task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if task is None:
                raise KeyError(task_id)
            if task["lane"] != "history":
                raise StateError("complete_history requires a history lane")
            self._owned_running_task(conn, task["douyin_id"], "history", worker_id)
            creator = conn.execute(
                "SELECT identity_verified FROM creators WHERE douyin_id=?", (task["douyin_id"],)
            ).fetchone()
            if not creator["identity_verified"]:
                raise StateError("exact identity must be confirmed before history completion")
            conn.execute(
                """UPDATE tasks SET status='complete',list_end_reached=1,explicit_empty=0,
                   result_json=?,last_url=COALESCE(?,last_url),last_error=NULL,
                   lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE task_id=?""",
                (_json(dict(result or {})), last_url, now, task_id),
            )

    def mark_history_empty(
        self,
        task_id: int,
        worker_id: str,
        marker_text: str,
        observed_work_count: int,
        last_url: str | None = None,
        result: Mapping[str, Any] | None = None,
    ) -> None:
        """Record a visibly empty works page as ``empty``, never as list-end."""
        if marker_text not in NO_WORK_MARKERS:
            raise StateError("explicit empty status requires a recognized visible no-work marker")
        if observed_work_count != 0:
            raise StateError("explicit empty status requires zero works in the current visible observation")
        now = _stamp()
        with self._transaction() as conn:
            task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if task is None:
                raise KeyError(task_id)
            if task["lane"] != "history":
                raise StateError("mark_history_empty requires a history lane")
            self._owned_running_task(conn, task["douyin_id"], "history", worker_id)
            creator = conn.execute(
                "SELECT identity_verified FROM creators WHERE douyin_id=?", (task["douyin_id"],)
            ).fetchone()
            if not creator["identity_verified"]:
                raise StateError("exact identity must be confirmed before history status is recorded")
            conn.execute(
                """UPDATE tasks SET status='empty',list_end_reached=0,explicit_empty=1,
                   result_json=?,last_url=COALESCE(?,last_url),last_error=NULL,
                   lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE task_id=?""",
                (_json({"empty_marker": marker_text, **dict(result or {})}), last_url, now, task_id),
            )

    def release(
        self,
        task_id: int,
        worker_id: str,
        status: str,
        last_url: str | None = None,
        last_error: str | None = None,
        next_retry_at: datetime | str | None = None,
    ) -> None:
        """Release a lease into pending, an access wait, cooldown, or error."""
        if status not in {"pending", "waiting_verification", "waiting_login", "cooldown", "error"}:
            raise ValueError("release status must be pending/waiting_verification/waiting_login/cooldown/error")
        if status == "cooldown" and next_retry_at is None:
            raise ValueError("cooldown requires next_retry_at")
        now = _stamp()
        retry = _stamp(next_retry_at) if next_retry_at is not None else None
        with self._transaction() as conn:
            task = conn.execute("SELECT * FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if task is None:
                raise KeyError(task_id)
            self._owned_running_task(conn, task["douyin_id"], task["lane"], worker_id)
            if status in {"waiting_verification", "waiting_login"}:
                # An access challenge applies to this creator's route, so both
                # uncompleted lanes are parked. Completed and explicit-empty
                # observations remain historical facts.
                conn.execute(
                    """UPDATE tasks SET status=?,
                       last_url=CASE WHEN task_id=? THEN COALESCE(?,last_url) ELSE last_url END,
                       last_error=?,next_retry_at=NULL,lease_owner=NULL,lease_expires_at=NULL,updated_at=?
                       WHERE douyin_id=? AND status NOT IN ('complete','empty')""",
                    (status, task_id, last_url, last_error, now, task["douyin_id"]),
                )
            else:
                conn.execute(
                    """UPDATE tasks SET status=?,last_url=COALESCE(?,last_url),last_error=?,next_retry_at=?,
                       lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE task_id=?""",
                    (status, last_url, last_error, retry, now, task_id),
                )

    def requeue_task(self, task_id: int, resolution_confirmed: bool = False) -> None:
        """Requeue a released blocked/error task after its local blocker changes.

        This changes only SQLite state; it does not act on the browser or bypass
        an access check. Verification and login waits require an explicit caller
        assertion that the page is now usable.
        """
        now = _stamp()
        with self._transaction() as conn:
            row = conn.execute("SELECT status,douyin_id FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if row is None:
                raise KeyError(task_id)
            status = row["status"]
            if status == "running":
                raise StateError("cannot requeue a task while a worker holds its lease")
            if status in {"waiting_verification", "waiting_login", "error"} and not resolution_confirmed:
                raise StateError("blocked/error tasks require resolution_confirmed=True before requeue")
            if status not in {"pending", "waiting_verification", "waiting_login", "error", "cooldown"}:
                raise StateError(f"task with status {status!r} is not requeueable")
            if status in {"waiting_verification", "waiting_login"}:
                conn.execute(
                    """UPDATE tasks SET status='pending',next_retry_at=NULL,last_error=NULL,
                       lease_owner=NULL,lease_expires_at=NULL,updated_at=?
                       WHERE douyin_id=? AND status IN ('waiting_verification','waiting_login')""",
                    (now, row["douyin_id"]),
                )
            else:
                conn.execute(
                    """UPDATE tasks SET status='pending',next_retry_at=NULL,last_error=NULL,
                       lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE task_id=?""",
                    (now, task_id),
                )

    def pause_access(self, identifier: str, status: str, reason: str) -> int:
        """Bootstrap an existing access blocker without stealing a live lease.

        Only this creator's unfinished lanes are parked. This method records an
        observation; it does not operate on or resolve a browser challenge.
        """
        creator_id = self._ensure_identity(identifier)
        if status not in {"waiting_verification", "waiting_login"}:
            raise ValueError("access status must be waiting_verification or waiting_login")
        now = _stamp()
        with self._transaction() as conn:
            tasks = conn.execute("SELECT status FROM tasks WHERE douyin_id=?", (creator_id,)).fetchall()
            if not tasks:
                raise KeyError(creator_id)
            if any(row["status"] == "running" for row in tasks):
                raise StateError("cannot bootstrap an access blocker while this creator has a live lease")
            changed = conn.execute(
                """UPDATE tasks SET status=?,last_error=?,next_retry_at=NULL,
                   lease_owner=NULL,lease_expires_at=NULL,updated_at=?
                   WHERE douyin_id=? AND status NOT IN ('complete','empty')""",
                (status, str(reason), now, creator_id),
            ).rowcount
        return changed

    def defer_pending(self, task_id: int, retry_after: datetime | str, reason: str) -> None:
        """Apply an existing retry deadline only to a pending/cooldown task."""
        retry = _stamp(retry_after)
        now = _stamp()
        with self._transaction() as conn:
            row = conn.execute("SELECT status FROM tasks WHERE task_id=?", (task_id,)).fetchone()
            if row is None:
                raise KeyError(task_id)
            if row["status"] not in {"pending", "cooldown"}:
                raise StateError("only pending/cooldown tasks may be deferred without a lease")
            conn.execute(
                """UPDATE tasks SET status='cooldown',next_retry_at=?,last_error=?,
                   lease_owner=NULL,lease_expires_at=NULL,updated_at=? WHERE task_id=?""",
                (retry, str(reason), now, task_id),
            )

    def get_task(self, task_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """SELECT t.*,c.nickname,c.identity_verified,c.search_result_id,c.profile_page_id
                   FROM tasks t JOIN creators c USING(douyin_id) WHERE task_id=?""",
                (task_id,),
            ).fetchone()
        result = _row_dict(row)
        if result and result.get("result_json"):
            result["result"] = json.loads(result.pop("result_json"))
        return result

    def list_tasks(self, douyin_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if douyin_id is None:
                rows = self._conn.execute(
                    """SELECT t.*,c.nickname,c.identity_verified FROM tasks t JOIN creators c USING(douyin_id)
                       ORDER BY t.source_rank IS NULL,t.source_rank,t.douyin_id,t.lane"""
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """SELECT t.*,c.nickname,c.identity_verified FROM tasks t JOIN creators c USING(douyin_id)
                       WHERE t.douyin_id=? ORDER BY t.lane""",
                    (self._ensure_identity(douyin_id),),
                ).fetchall()
        return [dict(row) for row in rows]

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            creators = [dict(r) for r in self._conn.execute("SELECT * FROM creators ORDER BY source_rank,douyin_id")]
            tasks = [dict(r) for r in self._conn.execute("SELECT * FROM tasks ORDER BY source_rank,douyin_id,lane")]
            works = [dict(r) for r in self._conn.execute("SELECT * FROM works ORDER BY kind,work_id")]
            authors = [dict(r) for r in self._conn.execute("SELECT * FROM work_creators ORDER BY kind,work_id,douyin_id")]
        for task in tasks:
            if task.get("result_json"):
                task["result"] = json.loads(task.pop("result_json"))
        for work in works:
            work["metadata"] = json.loads(work.pop("metadata_json"))
        return {
            "schema_version": 1,
            "exported_at": _stamp(),
            "max_workers": self.max_workers,
            "creators": creators,
            "tasks": tasks,
            "works": works,
            "work_creators": authors,
        }

    def export_json(self, path: str | os.PathLike[str] | None = None) -> Path:
        """Atomically export ordinary JSON, defaulting to ``root/state.json``."""
        if self.read_only:
            raise StateError("StateStore is read-only")
        target = Path(path) if path is not None else self.export_path
        if target is None:
            raise ValueError("path is required for an in-memory StateStore")
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix(target.suffix + ".tmp")
        temporary.write_text(json.dumps(self.snapshot(), ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(temporary, target)
        return target
