"""Checks for the offline WAL recovery drill.

Run with:  python -m unittest discover -s tests -v
"""

from __future__ import annotations

import io
import os
import re
import shutil
import sqlite3
import struct
import tempfile
import unittest
from pathlib import Path

from walreclaim.app import create_app
from walreclaim.db import Store
from walreclaim.recovery import DrillError, DrillStore
from walreclaim.walformat import (
    FRAME_HEADER_SIZE,
    WAL_HEADER_SIZE,
    parse_header,
    scan,
)

SCHEMA = """
CREATE TABLE equipment (
    id   INTEGER PRIMARY KEY,
    code TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL
);
CREATE TABLE readings (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    equipment_id INTEGER NOT NULL REFERENCES equipment(id),
    value        REAL NOT NULL,
    unit         TEXT NOT NULL DEFAULT '',
    taken_at     TEXT NOT NULL,
    note         TEXT NOT NULL DEFAULT '',
    recorded_by  TEXT NOT NULL DEFAULT '',
    created_at   TEXT NOT NULL,
    corrected_at TEXT
);
"""


class StoppedDatabase:
    """A stopped sampling database plus the WAL copied from the same moment.

    The WAL is checkpointed before the test writes, so the main file does not
    contain any of the frames being drilled (``require_unmerged_wal``).
    """

    def __init__(self, root: Path, page_size: int = 4096):
        self.root = root
        self.path = root / "source.sqlite"
        self.conn = sqlite3.connect(self.path)
        self.conn.execute(f"PRAGMA page_size={page_size}")
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA wal_autocheckpoint=0")
        self.conn.executescript(SCHEMA)
        self.conn.execute(
            "INSERT INTO equipment (id, code, name) VALUES (1, 'P-101', '进料泵')"
        )
        self.conn.commit()
        # Push everything written so far into the main file, so the frames we
        # add below exist only in the WAL.
        self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def add(self, value: float, taken_at: str, note: str = "") -> None:
        self.conn.execute(
            "INSERT INTO readings "
            "(equipment_id, value, unit, taken_at, note, recorded_by, created_at) "
            "VALUES (1, ?, 'bar', ?, ?, 'op', '2026-11-29T00:00:00Z')",
            (value, taken_at, note),
        )
        self.conn.commit()

    def snapshot(self) -> tuple[bytes, bytes]:
        """Return (main, wal) bytes as they would be collected after stopping.

        A second connection stays open while the writer is closed, so SQLite
        does not checkpoint and delete the WAL on the last close — the same
        situation as files copied from a stopped host.
        """
        holder = sqlite3.connect(self.path)
        holder.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()
        self.conn.close()
        self.conn = None
        try:
            main = self.path.read_bytes()
            wal_path = Path(str(self.path) + "-wal")
            if not wal_path.is_file():
                raise AssertionError("source WAL was removed; nothing to drill")
            return main, wal_path.read_bytes()
        finally:
            holder.close()


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.live_db = self.dir / "live.sqlite"
        self.export_dir = self.dir / "exports"
        self.drill_dir = self.dir / "drills"

    def make_store(self) -> Store:
        store = Store(self.live_db, self.export_dir)
        self.addCleanup(store.close)
        store.initialise()
        store.seed_demo_data(40)
        return store

    def make_app(self, store: Store | None = None):
        store = store or self.make_store()
        drills = DrillStore(self.drill_dir)
        app = create_app(store, drills)
        app.config.update(TESTING=True)
        return app, store, drills

    def source(self, *, records: int = 4, page_size: int = 4096) -> StoppedDatabase:
        src = StoppedDatabase(self.dir, page_size=page_size)
        for i in range(records):
            src.add(10 + i, f"2026-11-29T0{i}:00:00Z", note=f"读数 {i}")
        return src

    def upload(self, client, main: bytes, wal: bytes):
        return client.post(
            "/maintenance/drill",
            data={
                "main_db": (io.BytesIO(main), "source.sqlite"),
                "wal_file": (io.BytesIO(wal), "source.sqlite-wal"),
            },
            content_type="multipart/form-data",
        )

    def drill_id(self, response) -> str:
        self.assertEqual(response.status_code, 302)
        m = re.fullmatch(r"/maintenance/drill/([0-9a-f]{32})", response.headers["Location"])
        self.assertIsNotNone(m, response.headers["Location"])
        return m.group(1)


class TestWalParsing(Base):
    def test_scan_lists_only_complete_commits(self):
        main, wal = (s := self.source(records=4)).snapshot()
        result = scan(wal)
        self.assertTrue(result.complete)
        # One commit per insert; every commit frame is listed.
        self.assertEqual(len(result.commits), 4)
        self.assertEqual(
            [c.index for c in result.commits], sorted(c.index for c in result.commits)
        )
        self.assertGreater(result.header.page_size, 0)
        # A commit's db size never shrinks over the valid run.
        sizes = [c.db_size for c in result.commits]
        self.assertEqual(sizes, sorted(sizes))
        del main, s

    def test_page_size_mismatch_is_rejected(self):
        main, wal = self.source().snapshot()
        drills = DrillStore(self.drill_dir)
        with self.assertRaises(DrillError) as ctx:
            bad = bytearray(main)
            # Claim a different page size in the main DB header.
            struct.pack_into(">H", bad, 16, 1024)
            drills.create(bytes(bad), wal)
        self.assertIn("页大小", str(ctx.exception))

    def test_invalid_wal_header_is_rejected(self):
        main, wal = self.source().snapshot()
        drills = DrillStore(self.drill_dir)
        bad = bytearray(wal)
        bad[0:4] = b"\x00\x00\x00\x00"
        with self.assertRaises(DrillError) as ctx:
            drills.create(main, bytes(bad))
        self.assertIn("WAL 头无效", str(ctx.exception))

    def test_checksum_failure_stops_scan_and_keeps_prior_commits(self):
        main, wal = self.source(records=4).snapshot()
        expected = scan(wal)
        bad = bytearray(wal)
        bad[-1] ^= 0xFF  # damage the last frame's page data
        result = scan(bytes(bad))
        self.assertFalse(result.complete)
        self.assertEqual(result.stop_reason, "checksum")
        self.assertEqual(len(result.commits), len(expected.commits) - 1)
        # An upload with a damaged tail is still accepted, and records why
        # scanning stopped instead of dropping the whole file.
        drill = DrillStore(self.drill_dir).create(main, bytes(bad))
        self.assertEqual(drill.meta["stop_reason"], "checksum")
        self.assertEqual(len(drill.meta["commits"]), len(expected.commits) - 1)

    def test_truncated_frame_stops_scan(self):
        main, wal = self.source(records=4).snapshot()
        page_size = parse_header(wal).page_size
        cut = len(wal) - page_size // 2  # cut inside the last frame's page
        result = scan(wal[:cut])
        self.assertEqual(result.stop_reason, "truncated")
        self.assertEqual(len(result.commits), 3)
        del main

    def test_old_generation_frames_stop_scan(self):
        main, wal = self.source(records=2).snapshot()
        header = parse_header(wal)
        page_size = header.page_size
        # A frame from a previous WAL generation: valid checksum chain but a
        # salt that does not match the header.
        frame_start = WAL_HEADER_SIZE
        page_no = struct.unpack(">I", wal[frame_start : frame_start + 4])[0]
        fake = bytearray(wal[frame_start : frame_start + FRAME_HEADER_SIZE + page_size])
        struct.pack_into(">I", fake, 8, header.salt1 ^ 0xFFFFFFFF)
        struct.pack_into(">I", fake, 12, header.salt2 ^ 0xFFFFFFFF)
        result = scan(wal + bytes(fake))
        self.assertEqual(result.stop_reason, "old_generation")
        self.assertEqual(len(result.commits), 2)
        del main, page_no


class TestDrillFlow(Base):
    def test_upload_lists_commits_and_preview_matches_download(self):
        app, _, drills = self.make_app()
        client = app.test_client()
        main, wal = self.source(records=4).snapshot()

        response = self.upload(client, main, wal)
        drill_id = self.drill_id(response)
        page = client.get(response.headers["Location"]).get_data(as_text=True)
        frames = [int(f) for f in re.findall(r"frame=(\d+)", page)]
        self.assertEqual(frames, [2, 4, 6, 8])
        self.assertIn("按帧号", page)

        # Replay to the third commit only.
        body = client.get(
            f"/maintenance/drill/{drill_id}?frame=6"
        ).get_data(as_text=True)
        self.assertIn("设备读数预览", body)
        # 3 WAL readings are visible after replaying through the third commit.
        preview = re.findall(r"读数 \d", body)
        self.assertEqual(len(preview), 3)

        download = client.get(f"/maintenance/drill/{drill_id}/download/6")
        self.assertEqual(download.status_code, 200)
        self.assertIn("attachment", download.headers["Content-Disposition"])

        # The downloaded file opens on its own, with the same readings.
        standalone = self.dir / "download" / "recovered.sqlite"
        standalone.parent.mkdir()
        standalone.write_bytes(download.data)
        conn = sqlite3.connect(standalone)
        try:
            self.assertEqual(
                conn.execute("PRAGMA integrity_check").fetchone()[0], "ok"
            )
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0], 3
            )
            values = [r[0] for r in conn.execute("SELECT value FROM readings ORDER BY id")]
        finally:
            conn.close()
        self.assertEqual(values, [10.0, 11.0, 12.0])
        self.assertEqual(
            sorted(p.name for p in standalone.parent.iterdir()),
            ["recovered.sqlite"],
            "no -wal sidecar should be needed",
        )

    def test_same_upload_can_be_replayed_to_different_commits(self):
        app, _, _ = self.make_app()
        client = app.test_client()
        main, wal = self.source(records=3).snapshot()
        drill_id = self.drill_id(self.upload(client, main, wal))

        first = client.get(f"/maintenance/drill/{drill_id}?frame=2")
        self.assertIn("1 条读数", first.get_data(as_text=True))
        second = client.get(f"/maintenance/drill/{drill_id}?frame=6")
        self.assertIn("3 条读数", second.get_data(as_text=True))

        # The preview is always from the latest selection; an older commit
        # point has no download until it is replayed again.
        stale = client.get(
            f"/maintenance/drill/{drill_id}/download/2", follow_redirects=True
        )
        self.assertIn("下载失败", stale.get_data(as_text=True))
        fresh = client.get(f"/maintenance/drill/{drill_id}/download/6")
        self.assertEqual(fresh.status_code, 200)

        # Replaying again does not require another upload.
        again = client.get(f"/maintenance/drill/{drill_id}?frame=2")
        self.assertIn("1 条读数", again.get_data(as_text=True))
        download = client.get(f"/maintenance/drill/{drill_id}/download/2")
        self.assertEqual(download.status_code, 200)
        check = self.dir / "again.sqlite"
        check.write_bytes(download.data)
        conn = sqlite3.connect(check)
        try:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0], 1
            )
        finally:
            conn.close()

    def test_non_commit_frame_is_refused(self):
        app, _, _ = self.make_app()
        client = app.test_client()
        main, wal = self.source(records=3).snapshot()
        drill_id = self.drill_id(self.upload(client, main, wal))
        # Frame 1 is not a commit in this WAL (frames 2/4/6 are).
        response = client.get(f"/maintenance/drill/{drill_id}?frame=1")
        self.assertEqual(response.status_code, 400)
        body = response.get_data(as_text=True)
        self.assertIn("不是可恢复的提交点", body)
        self.assertNotIn("/download/1", body)
        self.assertNotIn("设备读数预览", body)

    def test_unknown_frame_is_refused(self):
        app, _, _ = self.make_app()
        client = app.test_client()
        main, wal = self.source(records=2).snapshot()
        drill_id = self.drill_id(self.upload(client, main, wal))
        response = client.get(f"/maintenance/drill/{drill_id}?frame=9999")
        self.assertEqual(response.status_code, 400)
        self.assertIn("不是可恢复的提交点", response.get_data(as_text=True))

    def test_damaged_wal_keeps_prior_commits_and_explains_stop(self):
        app, _, _ = self.make_app()
        client = app.test_client()
        main, wal = self.source(records=4).snapshot()
        broken = bytearray(wal)
        broken[-1] ^= 0xFF
        drill_id = self.drill_id(self.upload(client, main, bytes(broken)))
        body = client.get(f"/maintenance/drill/{drill_id}").get_data(as_text=True)
        self.assertIn("校验失败", body)
        self.assertIn("此前的提交点保留", body)
        frames = [int(f) for f in re.findall(r"frame=(\d+)", body)]
        self.assertEqual(frames, [2, 4, 6])
        # The surviving commit points still recover.
        self.assertEqual(
            client.get(f"/maintenance/drill/{drill_id}?frame=6").status_code, 200
        )

    def test_integrity_failure_reports_error_and_withholds_download(self):
        app, _, drills = self.make_app()
        client = app.test_client()
        main, wal = self.source(records=2).snapshot()
        header = parse_header(wal)
        page_size = header.page_size
        # Accept every real frame, then append one valid frame that overwrites
        # page 1 with a corrupt b-tree header.  Its checksum is correct, so
        # only PRAGMA integrity_check can catch it.
        prev = scan(wal)
        prev_ck = None
        # Recompute the running checksum by replaying scan's own steps.
        from walreclaim.walformat import _checksum

        s1, s2 = header.checksum1, header.checksum2
        offset = WAL_HEADER_SIZE
        while offset < len(wal):
            s1, s2 = _checksum(
                wal[offset : offset + 8]
                + wal[offset + FRAME_HEADER_SIZE : offset + FRAME_HEADER_SIZE + page_size],
                s1,
                s2,
                header.checksum_order,
            )
            offset += FRAME_HEADER_SIZE + page_size
        db_pages = prev.commits[-1].db_size
        corrupt_page = bytearray(wal[WAL_HEADER_SIZE + FRAME_HEADER_SIZE :][:page_size])
        corrupt_page[0] = 0x00
        frame_header = struct.pack(
            ">IIII", 1, db_pages, header.salt1, header.salt2
        )
        ck = _checksum(frame_header[:8] + bytes(corrupt_page), s1, s2, header.checksum_order)
        appended = frame_header + struct.pack(">II", *ck) + bytes(corrupt_page)
        drill_id = self.drill_id(self.upload(client, main, wal + appended))

        # The appended commit is listed as a commit point (frames are valid),
        # but recovery must fail integrity_check and offer no download.
        page = client.get(f"/maintenance/drill/{drill_id}").get_data(as_text=True)
        frames = [int(f) for f in re.findall(r"frame=(\d+)", page)]
        last = frames[-1]
        response = client.get(f"/maintenance/drill/{drill_id}?frame={last}")
        self.assertEqual(response.status_code, 400)
        body = response.get_data(as_text=True)
        self.assertIn("完整性检查失败", body)
        self.assertNotIn("设备读数预览", body)
        self.assertNotIn(f"/download/{last}", body)
        self.assertFalse((drills.root / drill_id / "recovered.sqlite").exists())
        refused = client.get(
            f"/maintenance/drill/{drill_id}/download/{last}", follow_redirects=True
        )
        self.assertIn("下载失败", refused.get_data(as_text=True))

        # An earlier commit point of the same upload still works.
        self.assertEqual(
            client.get(f"/maintenance/drill/{drill_id}?frame={frames[0]}").status_code,
            200,
        )

    def test_recovered_file_has_no_wal_dependency(self):
        app, _, drills = self.make_app()
        client = app.test_client()
        main, wal = self.source(records=3).snapshot()
        drill_id = self.drill_id(self.upload(client, main, wal))
        client.get(f"/maintenance/drill/{drill_id}?frame=4")

        path = drills.root / drill_id / "recovered.sqlite"
        isolated = self.dir / "isolated"
        isolated.mkdir()
        shutil.copy(path, isolated / "check.sqlite")
        conn = sqlite3.connect(isolated / "check.sqlite")
        try:
            self.assertEqual(conn.execute("PRAGMA journal_mode").fetchone()[0], "delete")
            self.assertEqual(conn.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM readings").fetchone()[0], 2
            )
        finally:
            conn.close()
        self.assertEqual(
            sorted(p.name for p in isolated.iterdir()), ["check.sqlite"]
        )


class TestIsolation(Base):
    def test_drill_does_not_touch_live_database(self):
        store = self.make_store()
        app, _, _ = self.make_app(store)
        client = app.test_client()
        main, wal = self.source(records=3).snapshot()

        before = self.live_db.read_bytes()
        before_rows = sqlite3.connect(self.live_db).execute(
            "SELECT COUNT(*) FROM readings"
        ).fetchone()[0]
        # A report open on the live database is a pinned reader; the drill
        # must not migrate, close or checkpoint it.
        token = re.search(
            r"/report/([0-9a-f]{32})",
            client.post("/reports", data={"scope": "all"}).headers["Location"],
        ).group(1)

        drill_id = self.drill_id(self.upload(client, main, wal))
        client.get(f"/maintenance/drill/{drill_id}?frame=6")

        self.assertEqual(self.live_db.read_bytes(), before)
        self.assertEqual(
            sqlite3.connect(self.live_db)
            .execute("SELECT COUNT(*) FROM readings")
            .fetchone()[0],
            before_rows,
        )
        session = store.get_session(token)
        self.assertIsNotNone(session)
        self.assertTrue(session.in_tx)

        # The on-call desk keeps recording and correcting while the drill runs.
        added = client.post(
            "/readings",
            data={
                "equipment_id": "1",
                "value": "55.5",
                "unit": "bar",
                "taken_at": "2026-11-29T11:00",
            },
            follow_redirects=True,
        )
        self.assertIn("读数已录入", added.get_data(as_text=True))
        corrected = client.post(
            "/readings/1/correct",
            data={"value": "66.6", "unit": "bar"},
            follow_redirects=True,
        )
        self.assertIn("已补正", corrected.get_data(as_text=True))
        # Drill files live in their own directory, not next to live exports.
        self.assertTrue((self.drill_dir / drill_id / "main.sqlite").is_file())
        self.assertEqual(
            [p.name for p in self.export_dir.glob("*.sqlite")], []
        )

    def test_upload_rejects_main_that_is_not_sqlite(self):
        app, _, _ = self.make_app()
        client = app.test_client()
        _, wal = self.source().snapshot()
        response = self.upload(client, b"not a database", wal)
        self.assertEqual(response.status_code, 302)
        # Flash survives the redirect.
        followed = client.get(response.headers["Location"]).get_data(as_text=True)
        self.assertIn("演练上传失败", followed)
        self.assertIn("SQLite", followed)

    def test_upload_rejects_unmerged_wal_mismatch(self):
        """A WAL with no valid header must not be accepted."""
        app, _, _ = self.make_app()
        client = app.test_client()
        main, wal = self.source().snapshot()
        response = self.upload(client, main, b"\x00" * 64)
        followed = client.get(response.headers["Location"]).get_data(as_text=True)
        self.assertIn("WAL 头无效", followed)


if __name__ == "__main__":
    unittest.main()
