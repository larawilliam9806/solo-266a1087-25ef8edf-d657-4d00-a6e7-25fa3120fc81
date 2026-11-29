"""Isolated WAL recovery drills.

A drill is created from two files taken after the sampling database was
stopped: the main database file and its ``-wal`` file.  The copies live in a
per-drill directory under ``<db dir>/drills/``; the live database and the
on-call desk are never touched.

The WAL is scanned once and every complete commit in the contiguous, valid
run of frames becomes a selectable commit point.  Selecting one replays the
frames up to that commit on a copy of the uploaded main database, trims the
image to the commit's recorded size, writes a standalone SQLite file (no
``-wal`` needed to open it) and runs ``PRAGMA integrity_check``.  The page
preview reads that exact file, so the preview and the download agree.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import sqlite3
import struct
import tempfile
import threading
import time
import urllib.parse
import uuid
from dataclasses import dataclass
from pathlib import Path

from . import walformat
from .walformat import MIN_PAGE_SIZE, ScanResult, WalError

DRILL_ID_RE = re.compile(r"^[0-9a-f]{32}$")
MAIN_NAME = "main.sqlite"
WAL_NAME = "main.wal"
META_NAME = "meta.json"
SQLITE_HEADER = b"SQLite format 3\x00"
MAX_UPLOAD_BYTES = 512 * 1024 * 1024


class DrillError(ValueError):
    """Raised when a drill upload or recovery cannot be completed."""


@dataclass
class Drill:
    id: str
    root: Path
    meta: dict

    @property
    def main_path(self) -> Path:
        return self.root / MAIN_NAME

    @property
    def wal_path(self) -> Path:
        return self.root / WAL_NAME

    @property
    def recovered_path(self) -> Path:
        # One recovery at a time: a new selection replaces the previous file,
        # so a download always belongs to the most recent drill attempt.
        return self.root / "recovered.sqlite"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _wal_mtime_ns(path: Path) -> int:
    try:
        return path.stat().st_mtime_ns
    except OSError:
        return 0


def _sqlite_page_size(main: bytes) -> int:
    if len(main) < 100 or not main.startswith(SQLITE_HEADER):
        raise DrillError("上传的主库不是 SQLite 数据库（缺少 SQLite 头）")
    raw = struct.unpack(">H", main[16:18])[0]
    page_size = 65536 if raw == 1 else raw
    if (
        page_size < MIN_PAGE_SIZE
        or page_size > 65536
        or page_size & (page_size - 1)
    ):
        raise DrillError(f"主库头中的页大小无效：{page_size}")
    return page_size


def upload_bytes(file_storage, label: str) -> bytes:
    if file_storage is None:
        raise DrillError(f"请上传{label}")
    data = file_storage.read(MAX_UPLOAD_BYTES + 1)
    if not data:
        raise DrillError(f"{label}为空")
    if len(data) > MAX_UPLOAD_BYTES:
        raise DrillError(f"{label}超过 {MAX_UPLOAD_BYTES} 字节上限")
    return data


class DrillStore:
    """Creates and serves recovery drills from immutable uploaded copies."""

    def __init__(self, root: str | Path):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._scan_cache: dict[str, tuple[int, int, ScanResult]] = {}
        self._drill_locks: dict[str, threading.Lock] = {}

    def _drill_lock(self, drill_id: str) -> threading.Lock:
        with self._lock:
            lock = self._drill_locks.get(drill_id)
            if lock is None:
                lock = threading.Lock()
                self._drill_locks[drill_id] = lock
            return lock

    # -- upload ------------------------------------------------------------

    def create(self, main: bytes, wal: bytes) -> Drill:
        page_size = _sqlite_page_size(main)
        if len(main) % page_size:
            raise DrillError(
                f"主库大小 {len(main)} 字节不是页大小 {page_size} 的整数倍"
            )
        # If the WAL was already checkpointed back into the main file there is
        # nothing to replay; say so instead of showing an empty commit list.
        try:
            result = walformat.scan(wal)
        except WalError as exc:
            raise DrillError(str(exc)) from exc
        header = result.header
        if not result.commits:
            raise DrillError(
                "WAL 中没有可恢复的完整提交；这一轮 WAL 可能已写回主库，"
                "或上传的不是停机时的配对文件"
                + (f"（扫描停止原因：{walformat.stop_message(result)}）"
                   if result.stop_reason else "")
            )
        if header.page_size != page_size:
            raise DrillError(
                f"主库页大小 {page_size} 与 WAL 页大小 {header.page_size} 不一致，"
                "这两份文件不是同一次停机取回的"
            )

        drill_id = uuid.uuid4().hex
        tmp = Path(tempfile.mkdtemp(prefix=".incoming-", dir=str(self.root)))
        try:
            (tmp / MAIN_NAME).write_bytes(main)
            (tmp / WAL_NAME).write_bytes(wal)
            meta = {
                "id": drill_id,
                "created_at": time.strftime(
                    "%Y-%m-%dT%H:%M:%SZ", time.gmtime()
                ),
                "main_sha256": _sha256(main),
                "wal_sha256": _sha256(wal),
                "main_bytes": len(main),
                "wal_bytes": len(wal),
                "page_size": header.page_size,
                "wal_magic": f"0x{header.magic:08X}",
                "wal_checkpoint_seq": header.checkpoint_seq,
                "total_frames": len(result.frames),
                "commits": [
                    {
                        "frame": frame.index,
                        "db_pages": frame.db_size,
                        "bytes": frame.db_size * header.page_size,
                    }
                    for frame in result.commits
                ],
                "stop_reason": result.stop_reason,
                "stop_frame": result.stop_frame,
                "stop_message": walformat.stop_message(result),
                "scan_signature": [len(wal), _wal_mtime_ns(tmp / WAL_NAME)],
                "recoveries": {},
            }
            (tmp / META_NAME).write_text(
                json.dumps(meta, ensure_ascii=False, indent=2)
            )
            final = self.root / drill_id
            os.rename(tmp, final)
        except BaseException:
            shutil.rmtree(tmp, ignore_errors=True)
            raise
        return Drill(id=drill_id, root=final, meta=meta)

    # -- lookup ------------------------------------------------------------

    def _root_for(self, drill_id: str) -> Path:
        if not DRILL_ID_RE.fullmatch(drill_id or ""):
            raise DrillError("演练编号无效")
        root = self.root / drill_id
        if not root.is_dir():
            raise DrillError("演练不存在或已清理")
        return root

    def get(self, drill_id: str) -> Drill:
        """Load a drill, rescanning its WAL if the upload changed underneath."""
        root = self._root_for(drill_id)
        try:
            meta = json.loads((root / META_NAME).read_text())
        except (OSError, ValueError) as exc:
            raise DrillError(f"演练数据无法读取：{exc}") from exc
        if meta.get("id") != drill_id:
            raise DrillError("演练数据与编号不匹配")
        if not (root / MAIN_NAME).is_file() or not (root / WAL_NAME).is_file():
            raise DrillError("演练的上传文件已丢失")
        drill = Drill(id=drill_id, root=root, meta=meta)
        if self._scan_signature(drill) != meta.get("scan_signature"):
            # The stored WAL is no longer the one that was scanned (for
            # example, it was replaced on disk).  Re-scan so the listed and
            # selectable commit points always describe the current file.
            result = self._scan(drill, force=True)
            self._store_scan(drill, result)
        return drill

    def _scan_signature(self, drill: Drill) -> list:
        try:
            size = drill.wal_path.stat().st_size
        except OSError:
            return []
        return [size, _wal_mtime_ns(drill.wal_path)]

    def _store_scan(self, drill: Drill, result: ScanResult) -> None:
        meta = drill.meta
        meta["total_frames"] = len(result.frames)
        meta["commits"] = [
            {
                "frame": frame.index,
                "db_pages": frame.db_size,
                "bytes": frame.db_size * result.header.page_size,
            }
            for frame in result.commits
        ]
        meta["stop_reason"] = result.stop_reason
        meta["stop_frame"] = result.stop_frame
        meta["stop_message"] = walformat.stop_message(result)
        meta["scan_signature"] = self._scan_signature(drill)
        meta_path = drill.root / META_NAME
        tmp = meta_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(meta, ensure_ascii=False, indent=2))
        os.replace(tmp, meta_path)

    def list(self, limit: int = 20) -> list[dict]:
        drills = []
        try:
            entries = list(self.root.iterdir())
        except OSError:
            return []
        for entry in entries:
            if not entry.is_dir() or not DRILL_ID_RE.fullmatch(entry.name):
                continue
            try:
                meta = json.loads((entry / META_NAME).read_text())
            except (OSError, ValueError):
                continue
            if meta.get("id") != entry.name:
                continue
            commits = meta.get("commits") or []
            drills.append(
                {
                    "id": entry.name,
                    "created_at": meta.get("created_at") or "—",
                    "wal_bytes": meta.get("wal_bytes"),
                    "commit_count": len(commits),
                    "stop_reason": meta.get("stop_reason"),
                    "mtime": entry.stat().st_mtime,
                }
            )
        drills.sort(key=lambda d: d["mtime"], reverse=True)
        return drills[:limit]

    # -- scan --------------------------------------------------------------

    def _scan(self, drill: Drill, *, force: bool = False) -> ScanResult:
        wal_path = drill.wal_path
        stat = wal_path.stat()
        key = (stat.st_mtime_ns, stat.st_size)
        with self._lock:
            cached = self._scan_cache.get(drill.id)
            if not force and cached and cached[0] == key[0] and cached[1] == key[1]:
                return cached[2]
        wal = wal_path.read_bytes()
        result = walformat.scan(wal)
        with self._lock:
            self._scan_cache[drill.id] = (key[0], key[1], result)
        return result

    # -- recovery ----------------------------------------------------------

    def recover(self, drill_id: str, frame: int) -> dict:
        """Replay to ``frame`` and return the recovered file + preview.

        Raises ``DrillError`` when the position is not a commit in the valid
        run, when the upload no longer matches the scan, or when the
        recovered database fails ``PRAGMA integrity_check``.  In every error
        case no download file is left for this attempt.
        """
        drill = self.get(drill_id)
        commits = {int(c["frame"]): c for c in drill.meta.get("commits") or []}
        if frame not in commits:
            raise DrillError(
                f"帧 {frame} 不是可恢复的提交点；请从列表中的提交帧选择"
            )

        result = self._scan(drill)
        selected = next((f for f in result.commits if f.index == frame), None)
        if selected is None:
            raise DrillError(
                f"帧 {frame} 在当前 WAL 中已不是完整提交，无法恢复"
            )

        main = drill.main_path.read_bytes()
        # Serialise recoveries per drill so two concurrent selections cannot
        # race on the single recovered file.
        with self._drill_lock(drill_id):
            return self._recover_locked(drill, frame, selected, result, main)

    def _recover_locked(
        self, drill: Drill, frame: int, selected, result: ScanResult, main: bytes
    ) -> dict:
        target = drill.recovered_path
        tmp: Path | None = None
        try:
            image = walformat.apply_frames(main, result, selected)
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".recovering-{frame}-", suffix=".sqlite", dir=str(drill.root)
            )
            os.close(fd)
            tmp = Path(tmp_name)
            walformat.write_standalone(tmp, image)
            walformat.integrity_check(tmp)
            preview = _preview(tmp)
            os.replace(tmp, target)
            tmp = None
        except (WalError, DrillError) as exc:
            _discard(tmp)
            self._record_failure(drill, frame, str(exc))
            raise DrillError(str(exc)) from exc
        except BaseException as exc:
            _discard(tmp)
            message = f"恢复库生成失败：{exc}"
            self._record_failure(drill, frame, message)
            raise DrillError(message) from exc

        stat = target.stat()
        digest = _sha256(target.read_bytes())
        record = {
            "ok": True,
            "error": None,
            "frame": frame,
            "file": target.name,
            "bytes": stat.st_size,
            "sha256": digest,
            "db_pages": selected.db_size,
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        self._record(drill, frame, record, make_current=True)
        return {
            "frame": frame,
            "db_pages": selected.db_size,
            "path": target,
            "bytes": stat.st_size,
            "sha256": digest,
            "preview": preview,
        }

    def download(self, drill_id: str, frame: int) -> Path:
        """Path to the current recovered file, only if it is for ``frame``.

        A different selection means the file on disk belongs to another
        commit point, so the download is refused rather than serving a file
        that no longer matches the requested frame.
        """
        drill = self.get(drill_id)
        current = drill.meta.get("current_frame")
        if current != frame:
            if current is None:
                raise DrillError("当前没有可下载的恢复库，请先回放到该提交点")
            raise DrillError(
                f"当前恢复库对应帧 {current}，不是帧 {frame}；"
                "请重新回放到该提交点后再下载"
            )
        record = (drill.meta.get("recoveries") or {}).get(str(frame))
        if not record or not record.get("ok"):
            raise DrillError("该提交点没有通过完整性检查，本次不提供下载")
        if not drill.recovered_path.is_file():
            raise DrillError("恢复库文件已不存在，请重新回放到该提交点")
        return drill.recovered_path

    def _record_failure(self, drill: Drill, frame: int, message: str) -> None:
        # Only the current file is ever on disk, so a failed attempt also
        # invalidates any download from a previous selection.
        _discard(drill.recovered_path)
        self._record(
            drill,
            frame,
            {
                "ok": False,
                "error": message,
                "file": None,
                "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            },
            make_current=True,
        )

    def _record(
        self, drill: Drill, frame: int, record: dict, *, make_current: bool = False
    ) -> None:
        with self._lock:
            meta_path = drill.root / META_NAME
            try:
                meta = json.loads(meta_path.read_text())
            except (OSError, ValueError):
                meta = drill.meta
            meta.setdefault("recoveries", {})[str(frame)] = record
            if make_current:
                meta["current_frame"] = frame
            tmp = meta_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(meta, ensure_ascii=False, indent=2))
            os.replace(tmp, meta_path)
            drill.meta = meta


def _read_only_uri(path: Path) -> str:
    quoted = urllib.parse.quote(path.as_posix(), safe="/")
    return f"file:{quoted}?mode=ro"


def _preview(path: Path, limit: int = 50) -> dict:
    """Read the device readings back from the recovered file itself."""
    try:
        conn = sqlite3.connect(_read_only_uri(path), uri=True)
    except sqlite3.Error as exc:
        raise DrillError(f"恢复库无法打开：{exc}") from exc
    try:
        conn.row_factory = sqlite3.Row
        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            )
        }
        if not {"equipment", "readings"} <= tables:
            raise DrillError("恢复库中缺少 equipment / readings 表，不能作为采样库预览")
        columns = {
            row[1] for row in conn.execute("PRAGMA table_info(readings)")
        }
        if not {"equipment_id", "value", "taken_at"} <= columns:
            raise DrillError(
                "恢复库的 readings 表结构与采样库不符，不能作为设备读数预览"
            )
        readings = conn.execute(
            "SELECT COUNT(*) FROM readings"
        ).fetchone()[0]
        equipment = conn.execute("SELECT COUNT(*) FROM equipment").fetchone()[0]
        rows = conn.execute(
            "SELECT r.id, e.code, e.name, r.value, "
            "COALESCE(r.unit, '') AS unit, r.taken_at, "
            "COALESCE(r.note, '') AS note, "
            "COALESCE(r.recorded_by, '') AS recorded_by, "
            "r.corrected_at FROM readings r "
            "JOIN equipment e ON e.id = r.equipment_id "
            "ORDER BY r.taken_at DESC, r.id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    except sqlite3.Error as exc:
        raise DrillError(f"恢复库读取失败：{exc}") from exc
    finally:
        conn.close()
    return {
        "readings": readings,
        "equipment": equipment,
        "rows": [dict(row) for row in rows],
        "limit": limit,
    }


def _discard(path: Path | None) -> None:
    if path is None:
        return
    try:
        path.unlink()
    except OSError:
        pass
