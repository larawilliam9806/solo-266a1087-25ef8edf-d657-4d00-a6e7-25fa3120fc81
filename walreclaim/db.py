"""SQLite access and read-snapshot migration for the WAL reclamation app.

Two kinds of connections are used:

* Short-lived write connections (one per request) for inserting or correcting
  equipment readings.  They commit and close immediately.
* Read connections held open by an open report page.  A report page starts a
  read transaction and pins it.  The transaction / connection stays open
  until the report is migrated (or abandoned), so SQLite cannot checkpoint
  the WAL past it.  This is exactly the situation the on-call operator wants
  to clear.

Migrating a report copies every row visible to that pinned transaction into
a standalone snapshot database (``<exports>/<token>.sqlite``), checks the
copy, and only then commits/releases the original read transaction.  The
report URL keeps working afterwards: pages are read from the snapshot file.
If anything fails before finalisation, the temporary file is removed and the
original read transaction is left untouched.
"""

from __future__ import annotations

import os
import re
import sqlite3
import tempfile
import threading
import time
import urllib.parse
import uuid
from pathlib import Path

TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")

# Rows per report page.  Deliberately small so paging is exercised.
PAGE_SIZE = 20

# Default number of rows copied per batch during export.  The report lock is
# only held for the duration of one batch, so page views keep being served
# while a migration is in progress.
BATCH_SIZE = 200

SCHEMA = """
CREATE TABLE IF NOT EXISTS equipment (
    id          INTEGER PRIMARY KEY,
    code        TEXT    NOT NULL UNIQUE,
    name        TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS readings (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    equipment_id  INTEGER NOT NULL REFERENCES equipment(id),
    value         REAL    NOT NULL,
    unit          TEXT    NOT NULL DEFAULT '',
    taken_at      TEXT    NOT NULL,
    note          TEXT    NOT NULL DEFAULT '',
    recorded_by   TEXT    NOT NULL DEFAULT '',
    created_at    TEXT    NOT NULL,
    corrected_at  TEXT
);

CREATE INDEX IF NOT EXISTS idx_readings_equipment_taken
    ON readings (equipment_id, taken_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_readings_taken
    ON readings (taken_at DESC, id DESC);
"""

SNAPSHOT_SCHEMA = """
CREATE TABLE IF NOT EXISTS snapshot_meta (
    key    TEXT PRIMARY KEY,
    value  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS snapshot_rows (
    position      INTEGER PRIMARY KEY,
    id            INTEGER NOT NULL,
    code          TEXT    NOT NULL,
    name          TEXT    NOT NULL,
    value         REAL    NOT NULL,
    unit          TEXT    NOT NULL,
    taken_at      TEXT    NOT NULL,
    note          TEXT    NOT NULL,
    recorded_by   TEXT    NOT NULL,
    corrected_at  TEXT
);
"""

REPORT_ROW_COLUMNS = (
    "id",
    "code",
    "name",
    "value",
    "unit",
    "taken_at",
    "note",
    "recorded_by",
    "corrected_at",
)


class MigrationError(RuntimeError):
    """Raised when a read snapshot could not be migrated out."""


class SessionGone(LookupError):
    """Raised when a report token no longer refers to a live session."""


def utcnow() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def utcnow_from_epoch(epoch: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


def snapshot_uri(path: Path, *, mode: str = "ro") -> str:
    """Build a SQLite URI for a snapshot file, safe for odd directory names."""
    quoted = urllib.parse.quote(path.as_posix(), safe="/")
    return f"file:{quoted}?mode={mode}"


def normalise_timestamp(raw: str) -> str:
    """Accept ``YYYY-MM-DDTHH:MM`` (datetime-local) or ISO text; store UTC."""
    text = (raw or "").strip()
    if not text:
        raise ValueError("时间不能为空")
    text = text.replace(" ", "T")
    if text.endswith("Z"):
        return text
    if len(text) == 16:  # 2026-11-29T14:30
        return text + ":00Z"
    if len(text) == 19:  # 2026-11-29T14:30:00
        return text + "Z"
    return text


class Store:
    """Owns the database, the export directory and pinned report sessions."""

    def __init__(
        self,
        db_path: str | Path,
        export_dir: str | Path | None = None,
        *,
        batch_size: int = BATCH_SIZE,
        batch_delay: float = 0.0,
        simulate_export_failure: bool = False,
    ):
        self.db_path = Path(db_path).resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        if export_dir is None:
            export_dir = self.db_path.parent / "exports"
        self.export_dir = Path(export_dir).resolve()
        self.export_dir.mkdir(parents=True, exist_ok=True)
        self.batch_size = max(1, int(batch_size))
        self.batch_delay = max(0.0, float(batch_delay))
        self.simulate_export_failure = bool(simulate_export_failure)
        self._lock = threading.RLock()
        self._sessions: dict[str, ReportSession] = {}
        # A long-lived idle connection mirrors a server process that keeps the
        # database open.  Without it SQLite would delete the WAL file as soon
        # as the last short-lived connection closes, making WAL growth
        # invisible; the truncate action is still the only thing that
        # reclaims space while readers are around.
        self._holder: sqlite3.Connection | None = None

    # -- connections -------------------------------------------------------

    def connect(self, *, timeout: float = 5.0) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=timeout,
            isolation_level=None,  # explicit BEGIN/COMMIT only
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        # Checkpointing is the operator's explicit action on the maintenance
        # page; leaving it off lets WAL growth be observed and reclaimed.
        conn.execute("PRAGMA wal_autocheckpoint = 0")
        return conn

    # -- schema / bootstrap ------------------------------------------------

    def initialise(self) -> None:
        conn = self.connect()
        try:
            mode = conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]
            if str(mode).lower() != "wal":
                raise RuntimeError(f"could not enable WAL journal mode (got {mode!r})")
            conn.executescript(SCHEMA)
        finally:
            conn.close()
        with self._lock:
            if self._holder is None:
                holder = self.connect()
                # Touch the file so this connection is genuinely open; WAL
                # files are only removed when the last connection closes.
                holder.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()
                self._holder = holder

    def close(self) -> None:
        self.close_all()
        with self._lock:
            holder, self._holder = self._holder, None
        if holder is not None:
            holder.close()

    def seed_demo_data(self, reading_count: int = 800) -> None:
        """Populate demo equipment/readings once, so the page is usable."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT COUNT(*) FROM equipment").fetchone()[0]:
                conn.execute("COMMIT")
                return
            equipment = [
                ("P-101", "进料泵"),
                ("P-102", "循环泵"),
                ("V-201", "储罐"),
                ("HX-301", "换热器"),
                ("C-401", "压缩机"),
            ]
            conn.executemany(
                "INSERT INTO equipment (code, name) VALUES (?, ?)", equipment
            )
            ids = [r[0] for r in conn.execute("SELECT id FROM equipment ORDER BY id")]
            base = time.mktime(
                time.strptime("2026-11-01 00:00:00", "%Y-%m-%d %H:%M:%S")
            )
            rows = []
            for i in range(reading_count):
                ts = time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime(base + i * 137)
                )
                rows.append(
                    (
                        ids[i % len(ids)],
                        round(20 + (i * 37 % 1000) / 10.0, 2),
                        "bar" if i % 2 else "°C",
                        ts,
                        "",
                        "seed",
                        utcnow(),
                    )
                )
            conn.executemany(
                "INSERT INTO readings "
                "(equipment_id, value, unit, taken_at, note, recorded_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            conn.execute("COMMIT")
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # -- short-lived read / write operations -------------------------------

    def list_equipment(self) -> list[dict]:
        conn = self.connect()
        try:
            return [
                dict(r)
                for r in conn.execute(
                    "SELECT id, code, name FROM equipment ORDER BY id"
                )
            ]
        finally:
            conn.close()

    def get_equipment(self, equipment_id: int) -> dict | None:
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT id, code, name FROM equipment WHERE id = ?",
                (equipment_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def get_reading(self, reading_id: int) -> dict | None:
        conn = self.connect()
        try:
            row = conn.execute(
                "SELECT r.id, r.equipment_id, e.code, e.name, r.value, r.unit, "
                "r.taken_at, r.note, r.recorded_by, r.created_at, r.corrected_at "
                "FROM readings r JOIN equipment e ON e.id = r.equipment_id "
                "WHERE r.id = ?",
                (reading_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def add_reading(
        self,
        *,
        equipment_id: int,
        value: float,
        unit: str,
        taken_at: str,
        note: str,
        recorded_by: str,
    ) -> int:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "INSERT INTO readings "
                "(equipment_id, value, unit, taken_at, note, recorded_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (equipment_id, value, unit, taken_at, note, recorded_by, utcnow()),
            )
            new_id = int(cur.lastrowid)
            conn.execute("COMMIT")
            return new_id
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def correct_reading(
        self,
        *,
        reading_id: int,
        value: float | None,
        unit: str | None,
        taken_at: str | None,
        note: str | None,
    ) -> bool:
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            current = conn.execute(
                "SELECT value, unit, taken_at, note FROM readings WHERE id = ?",
                (reading_id,),
            ).fetchone()
            if current is None:
                conn.execute("ROLLBACK")
                return False
            new = (
                current[0] if value is None else value,
                current[1] if unit is None else unit,
                current[2] if taken_at is None else taken_at,
                current[3] if note is None else note,
            )
            conn.execute(
                "UPDATE readings SET value = ?, unit = ?, taken_at = ?, note = ?, "
                "corrected_at = ? WHERE id = ?",
                (*new, utcnow(), reading_id),
            )
            conn.execute("COMMIT")
            return True
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # -- WAL maintenance ---------------------------------------------------

    def wal_state(self) -> dict:
        db = str(self.db_path)
        wal = db + "-wal"
        shm = db + "-shm"

        def size(path: str) -> int:
            try:
                return os.path.getsize(path)
            except OSError:
                return 0

        return {
            "db_bytes": size(db),
            "wal_bytes": size(wal),
            "shm_bytes": size(shm),
        }

    def checkpoint_truncate(self) -> dict:
        """Run a TRUNCATE checkpoint; never blocks waiting for readers.

        SQLite reports ``(busy, log_frames, checkpointed_frames)``.  A busy
        result means some reader still pins frames, so the WAL cannot be
        truncated yet.
        """
        conn = self.connect()
        try:
            busy, log_frames, checkpointed = conn.execute(
                "PRAGMA wal_checkpoint(TRUNCATE)"
            ).fetchone()
        finally:
            conn.close()
        busy = bool(busy)
        wal_bytes = self.wal_state()["wal_bytes"]
        return {
            "busy": busy,
            "log_frames": int(log_frames),
            "checkpointed_frames": int(checkpointed),
            "wal_bytes": wal_bytes,
            "truncated": (not busy) and int(log_frames) == 0 and wal_bytes == 0,
        }

    # -- pinned report sessions --------------------------------------------

    def open_report(self, scope: str) -> "ReportSession":
        equipment_id = None
        if scope not in ("", "all"):
            m = re.fullmatch(r"eq:(\d+)", scope)
            if not m:
                raise ValueError("未知的报表范围")
            equipment_id = int(m.group(1))
            equipment = self.get_equipment(equipment_id)
            if equipment is None:
                raise ValueError("设备不存在")
            title = f"{equipment['code']} {equipment['name']} · 设备读数"
        else:
            title = "全部读数"
        session = ReportSession(self, equipment_id=equipment_id, title=title)
        session.begin()
        with self._lock:
            self._sessions[session.token] = session
        return session

    def get_session(self, token: str) -> "ReportSession | None":
        """Look up a live session, restoring a migrated one from disk."""
        if not TOKEN_RE.fullmatch(token or ""):
            return None
        with self._lock:
            session = self._sessions.get(token)
            if session is not None:
                return session
        restored = ReportSession.restore(self, token)
        if restored is None:
            return None
        with self._lock:
            # Another request may have restored it concurrently.
            return self._sessions.setdefault(token, restored)

    def require_session(self, token: str) -> "ReportSession":
        session = self.get_session(token)
        if session is None:
            raise SessionGone(token)
        return session

    def drop_session(self, token: str) -> "ReportSession | None":
        with self._lock:
            session = self._sessions.pop(token, None)
        if session is not None:
            session.close()
        return session

    def live_sessions(self) -> list[dict]:
        with self._lock:
            sessions = list(self._sessions.values())
        return [s.describe() for s in sessions]

    def open_pin_count(self) -> int:
        with self._lock:
            sessions = list(self._sessions.values())
        return sum(1 for s in sessions if s.in_tx)

    def close_all(self) -> None:
        with self._lock:
            sessions = list(self._sessions.values())
            self._sessions.clear()
        for session in sessions:
            session.close()


class ReportSession:
    """A pinned SQLite read transaction backing one open report page.

    The connection and its transaction stay open for the lifetime of the
    session.  ``page()`` runs inside that same transaction, so every page
    shows the same snapshot that existed when the report was opened.

    One ``ReportSession`` may be used from several request threads; all
    connection/file access is serialised by ``_lock``.
    """

    def __init__(
        self,
        store: Store,
        *,
        equipment_id: int | None,
        title: str,
        token: str | None = None,
        opened_at: str | None = None,
    ):
        self.store = store
        self.equipment_id = equipment_id
        self.title = title
        self.token = token or uuid.uuid4().hex
        self.opened_at = opened_at or utcnow()
        self.conn: sqlite3.Connection | None = None
        self.in_tx = False
        self.total_rows = 0
        self.snapshot_path: Path | None = None
        self.exported_at: str | None = None
        self.migrating = False
        self.last_error: str | None = None
        self._closed = False
        self._lock = threading.RLock()

    # -- lifecycle ---------------------------------------------------------

    def begin(self) -> None:
        with self._lock:
            if self.conn is not None or self.snapshot_path is not None:
                return
            conn = self.store.connect()
            try:
                conn.execute("BEGIN")
                # The first read establishes the snapshot; SQLite then pins
                # the WAL frames this transaction needs.
                self.total_rows = self._count(conn)
                conn.execute("SELECT COUNT(*) FROM equipment").fetchone()
            except BaseException:
                conn.close()
                raise
            self.conn = conn
            self.in_tx = True
            self._closed = False

    def describe(self) -> dict:
        return {
            "token": self.token,
            "title": self.title,
            "opened_at": self.opened_at,
            "total_rows": self.total_rows,
            "in_tx": self.in_tx,
            "migrated": self.snapshot_path is not None,
            "snapshot_path": str(self.snapshot_path) if self.snapshot_path else None,
            "exported_at": self.exported_at,
            "migrating": self.migrating,
        }

    def close(self) -> None:
        """Release the read transaction (if any).  Idempotent."""
        with self._lock:
            self._closed = True
            self._release_tx_locked()

    def _release_tx_locked(self) -> None:
        conn, self.conn = self.conn, None
        if conn is None:
            return
        try:
            if self.in_tx:
                conn.execute("COMMIT")
        except sqlite3.Error:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
        finally:
            self.in_tx = False
            try:
                conn.close()
            except sqlite3.Error:
                pass

    @property
    def available(self) -> bool:
        return self.in_tx or self.snapshot_path is not None

    # -- reads -------------------------------------------------------------

    def _count(self, conn: sqlite3.Connection) -> int:
        if self.equipment_id is None:
            return int(conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0])
        return int(
            conn.execute(
                "SELECT COUNT(*) FROM readings WHERE equipment_id = ?",
                (self.equipment_id,),
            ).fetchone()[0]
        )

    def _select(self, conn: sqlite3.Connection, offset: int, limit: int) -> list[dict]:
        if self.equipment_id is None:
            sql = (
                "SELECT r.id AS id, e.code AS code, e.name AS name, "
                "r.value AS value, r.unit AS unit, r.taken_at AS taken_at, "
                "r.note AS note, r.recorded_by AS recorded_by, "
                "r.corrected_at AS corrected_at "
                "FROM readings r JOIN equipment e ON e.id = r.equipment_id "
                "ORDER BY r.taken_at DESC, r.id DESC LIMIT ? OFFSET ?"
            )
            params: tuple = (limit, offset)
        else:
            sql = (
                "SELECT r.id AS id, e.code AS code, e.name AS name, "
                "r.value AS value, r.unit AS unit, r.taken_at AS taken_at, "
                "r.note AS note, r.recorded_by AS recorded_by, "
                "r.corrected_at AS corrected_at "
                "FROM readings r JOIN equipment e ON e.id = r.equipment_id "
                "WHERE r.equipment_id = ? "
                "ORDER BY r.taken_at DESC, r.id DESC LIMIT ? OFFSET ?"
            )
            params = (self.equipment_id, limit, offset)
        rows = conn.execute(sql, params).fetchall()
        return [{key: row[key] for key in REPORT_ROW_COLUMNS} for row in rows]

    def page(self, page_no: int) -> dict:
        """Return one page from the pinned snapshot.

        Before migration rows come from the pinned transaction (so pages that
        were never fetched still show data as of page open).  Afterwards they
        come from the exported snapshot file.  The lock is held for the read
        only, so paging and migration can interleave.
        """
        pages = max(1, (self.total_rows + PAGE_SIZE - 1) // PAGE_SIZE)
        page_no = min(max(1, int(page_no)), pages)
        offset = (page_no - 1) * PAGE_SIZE
        with self._lock:
            if self.in_tx and self.conn is not None:
                rows = self._select(self.conn, offset, PAGE_SIZE)
            elif self.snapshot_path is not None:
                rows = self._read_snapshot(offset, PAGE_SIZE)
            else:
                raise SessionGone(self.token)
            total = self.total_rows
        return {
            "rows": rows,
            "total_rows": total,
            "page": page_no,
            "pages": pages,
            "has_prev": page_no > 1,
            "has_next": page_no < pages,
        }

    def _read_snapshot(self, offset: int, limit: int) -> list[dict]:
        path = self.snapshot_path
        if path is None:
            return []
        conn = sqlite3.connect(snapshot_uri(path), uri=True)
        try:
            rows = conn.execute(
                "SELECT id, code, name, value, unit, taken_at, note, "
                "recorded_by, corrected_at FROM snapshot_rows "
                "ORDER BY position LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        finally:
            conn.close()
        return [dict(zip(REPORT_ROW_COLUMNS, row)) for row in rows]

    # -- migration ---------------------------------------------------------

    def migrate(self) -> Path:
        """Copy this report's snapshot out and release the read transaction.

        Raises ``MigrationError`` on any failure; in that case the original
        read transaction and every page of the report stay usable.
        """
        with self._lock:
            if self.snapshot_path is not None:
                raise MigrationError("该报表的快照已经迁出")
            if self.conn is None:
                raise MigrationError("报表会话已关闭，无法迁出")
            if self.migrating:
                raise MigrationError("该报表正在迁出，请稍候")
            self.migrating = True
            self.last_error = None

        final_path = self.store.export_dir / f"{self.token}.sqlite"
        tmp_path: Path | None = None
        try:
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".migrating-{self.token}-", suffix=".sqlite",
                dir=str(self.store.export_dir),
            )
            os.close(fd)
            tmp_path = Path(tmp_name)

            exported = self._export_to(tmp_path)
            if exported != self.total_rows:
                raise MigrationError(
                    f"快照行数校验失败：导出 {exported} 行，预期 {self.total_rows} 行"
                )
            os.replace(tmp_path, final_path)
            tmp_path = None
        except MigrationError:
            self._discard(tmp_path)
            with self._lock:
                self.migrating = False
                self.last_error = "快照迁出失败，报表继续使用原读事务"
            raise
        except BaseException as exc:
            self._discard(tmp_path)
            with self._lock:
                self.migrating = False
                self.last_error = f"快照迁出失败，报表继续使用原读事务：{exc}"
            raise MigrationError(str(exc)) from exc

        # Finalisation: switch to the snapshot, then release the pin.  Both
        # happen under the lock so no page can observe a half-open state.
        with self._lock:
            self.snapshot_path = final_path
            self.exported_at = utcnow()
            self._release_tx_locked()
            self.migrating = False
        return final_path

    def _export_to(self, path: Path) -> int:
        dst = sqlite3.connect(str(path), isolation_level=None)
        try:
            dst.executescript(SNAPSHOT_SCHEMA)
            dst.execute("BEGIN")
            position = 0
            while True:
                with self._lock:
                    if self.conn is None:
                        raise MigrationError("原读事务已释放，无法完成迁出")
                    rows = self._select(self.conn, position, self.store.batch_size)
                if not rows:
                    break
                dst.executemany(
                    "INSERT INTO snapshot_rows "
                    "(position, id, code, name, value, unit, taken_at, note, "
                    "recorded_by, corrected_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        (
                            position + i,
                            r["id"],
                            r["code"],
                            r["name"],
                            r["value"],
                            r["unit"],
                            r["taken_at"],
                            r["note"],
                            r["recorded_by"],
                            r["corrected_at"],
                        )
                        for i, r in enumerate(rows)
                    ],
                )
                dst.execute("COMMIT")
                dst.execute("BEGIN")
                position += len(rows)
                if self.store.simulate_export_failure:
                    # Drill switch: fail after the first batch has landed.
                    raise MigrationError("模拟的导出故障（演练开关）")
                if self.store.batch_delay:
                    # Yield time so page views/writes can interleave, and so
                    # the in-progress state is visible in a local demo.
                    time.sleep(self.store.batch_delay)
            dst.execute("COMMIT")
            meta = {
                "token": self.token,
                "title": self.title,
                "equipment_id": "" if self.equipment_id is None else str(self.equipment_id),
                "opened_at": self.opened_at,
                "exported_at": utcnow(),
                "total_rows": str(position),
                "source_db": str(self.store.db_path),
                "app": "walreclaim",
                "schema_version": "1",
            }
            dst.execute("BEGIN")
            dst.executemany(
                "INSERT OR REPLACE INTO snapshot_meta (key, value) VALUES (?, ?)",
                list(meta.items()),
            )
            dst.execute("COMMIT")
            return position
        except sqlite3.Error as exc:
            raise MigrationError(f"写入快照文件失败：{exc}") from exc
        finally:
            dst.close()

    @staticmethod
    def _discard(path: Path | None) -> None:
        if path is None:
            return
        try:
            path.unlink()
        except OSError:
            pass

    # -- restore -----------------------------------------------------------

    @classmethod
    def restore(cls, store: Store, token: str) -> "ReportSession | None":
        """Re-create a session for an already-migrated report from disk."""
        path = store.export_dir / f"{token}.sqlite"
        if not path.is_file():
            return None
        try:
            conn = sqlite3.connect(snapshot_uri(path), uri=True)
            try:
                meta = dict(
                    conn.execute("SELECT key, value FROM snapshot_meta").fetchall()
                )
                row_count = int(
                    conn.execute("SELECT COUNT(*) FROM snapshot_rows").fetchone()[0]
                )
            finally:
                conn.close()
        except (sqlite3.Error, ValueError):
            return None
        if meta.get("token") != token:
            return None
        equipment_id = meta.get("equipment_id") or None
        session = cls(
            store,
            equipment_id=int(equipment_id) if equipment_id else None,
            title=meta.get("title") or "已迁出报表",
            token=token,
            opened_at=meta.get("opened_at") or utcnow(),
        )
        session.total_rows = int(meta.get("total_rows", row_count))
        session.snapshot_path = path
        session.exported_at = meta.get("exported_at")
        session._closed = True
        return session
