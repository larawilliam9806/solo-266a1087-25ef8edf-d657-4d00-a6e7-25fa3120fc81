"""Flask UI for reclaiming SQLite WAL space pinned by open report pages."""

from __future__ import annotations

import os
import sqlite3
from pathlib import Path

from flask import (
    Flask,
    abort,
    flash,
    redirect,
    render_template,
    request,
    send_file,
    url_for,
)

from .db import (
    PAGE_SIZE,
    TOKEN_RE,
    MigrationError,
    ReportSession,
    SessionGone,
    Store,
    normalise_timestamp,
    utcnow,
    utcnow_from_epoch,
)
from .recovery import DrillError, DrillStore, upload_bytes


def _env_flag(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _safe_next(target: str | None, fallback: str) -> str:
    """Only allow same-origin absolute paths for post-action redirects."""
    if not target:
        return fallback
    if not target.startswith("/") or target.startswith("//"):
        return fallback
    return target


def _parse_float(raw: str, label: str) -> float:
    try:
        return float(raw)
    except (TypeError, ValueError):
        raise ValueError(f"{label}必须是数字") from None


def _parse_int(raw: str, label: str) -> int:
    try:
        return int(raw)
    except (TypeError, ValueError):
        raise ValueError(f"{label}必须是整数") from None


def create_app(store: Store | None = None, drills: DrillStore | None = None) -> Flask:
    if store is None:
        db_path = os.environ.get("WALRECLAIM_DB", "/data/walreclaim.sqlite")
        export_dir = os.environ.get("WALRECLAIM_EXPORTS") or str(
            Path(db_path).parent / "exports"
        )
        store = Store(
            db_path,
            export_dir,
            batch_size=int(os.environ.get("WALRECLAIM_BATCH_SIZE", "200")),
            batch_delay=float(os.environ.get("WALRECLAIM_BATCH_DELAY", "0")),
            simulate_export_failure=_env_flag("WALRECLAIM_SIMULATE_EXPORT_FAILURE"),
        )
    if drills is None:
        drill_dir = os.environ.get("WALRECLAIM_DRILLS") or str(
            store.db_path.parent / "drills"
        )
        drills = DrillStore(drill_dir)

    store.initialise()
    if _env_flag("WALRECLAIM_SEED_DEMO", default=True):
        store.seed_demo_data()

    app = Flask(__name__)
    app.config["SECRET_KEY"] = os.environ.get(
        "WALRECLAIM_SECRET", "walreclaim-dev-secret"
    )
    app.config["STORE"] = store
    app.config["DRILLS"] = drills
    app.config["MAX_CONTENT_LENGTH"] = 1024 * 1024 * 1024
    app.config["WALRECLAIM_BATCH_DELAY"] = store.batch_delay
    app.config["WALRECLAIM_SIMULATE_EXPORT_FAILURE"] = store.simulate_export_failure

    # -- template helpers --------------------------------------------------

    @app.context_processor
    def inject_globals() -> dict:
        return {
            "wal_state": store.wal_state(),
            "live_pins": store.live_sessions(),
            "open_pins": store.open_pin_count(),
            "page_size": PAGE_SIZE,
            "now_local": utcnow(),
        }

    def render_report(
        session: ReportSession,
        *,
        page_no: int | None = None,
        checkpoint: dict | None = None,
        status: int = 200,
    ):
        try:
            page = session.page(page_no or 1)
        except SessionGone:
            return (
                render_template(
                    "report_gone.html",
                    title=session.title,
                    token=session.token,
                    wal_state=store.wal_state(),
                ),
                410,
            )
        equipment = (
            store.get_equipment(session.equipment_id)
            if session.equipment_id is not None
            else None
        )
        return (
            render_template(
                "report.html",
                session=session.describe(),
                title=session.title,
                equipment=equipment,
                page=page,
                checkpoint=checkpoint,
                page_size=PAGE_SIZE,
            ),
            status,
        )

    # -- dashboard ---------------------------------------------------------

    @app.get("/")
    def index():
        recent = []
        conn = store.connect()
        try:
            rows = conn.execute(
                "SELECT r.id, e.code, e.name, r.value, r.unit, r.taken_at, "
                "r.note, r.corrected_at FROM readings r "
                "JOIN equipment e ON e.id = r.equipment_id "
                "ORDER BY r.taken_at DESC, r.id DESC LIMIT 15"
            ).fetchall()
            recent = [{k: row[k] for k in row.keys()} for row in rows]
        finally:
            conn.close()
        equipment = store.list_equipment()
        snapshot_files = sorted(
            store.export_dir.glob("*.sqlite"),
            key=lambda p: p.stat().st_mtime,
            reverse=True,
        )[:10]
        snapshots = []
        for path in snapshot_files:
            stat = path.stat()
            snapshots.append(
                {
                    "token": path.stem,
                    "name": path.name,
                    "bytes": stat.st_size,
                    "mtime": utcnow_from_epoch(stat.st_mtime),
                    "downloadable": TOKEN_RE.fullmatch(path.stem) is not None,
                }
            )
        return render_template(
            "index.html",
            equipment=equipment,
            recent=recent,
            snapshots=snapshots,
        )

    # -- readings ----------------------------------------------------------

    @app.post("/readings")
    def add_reading():
        form = request.form
        equipment_id_raw = (form.get("equipment_id") or "").strip()
        try:
            equipment_id = _parse_int(equipment_id_raw, "设备")
            value = _parse_float(form.get("value", ""), "读数")
            taken_at = normalise_timestamp(form.get("taken_at", ""))
            unit = (form.get("unit") or "").strip()[:16]
            note = (form.get("note") or "").strip()[:500]
            recorded_by = (form.get("recorded_by") or "").strip()[:80]
            if store.get_equipment(equipment_id) is None:
                raise ValueError("设备不存在")
            if store.add_reading(
                equipment_id=equipment_id,
                value=value,
                unit=unit,
                taken_at=taken_at,
                note=note,
                recorded_by=recorded_by,
            ):
                flash(f"读数已录入：{value:g} {unit} @ {taken_at}", "success")
        except ValueError as exc:
            flash(f"录入失败：{exc}", "error")
            return redirect(url_for("index") + "#entry")
        except sqlite3.OperationalError as exc:
            flash(f"录入失败（数据库繁忙）：{exc}", "error")
            return redirect(url_for("index") + "#entry")
        return redirect(url_for("index") + "#recent")

    @app.get("/readings/<int:reading_id>/correct")
    def correct_form(reading_id: int):
        reading = store.get_reading(reading_id)
        if reading is None:
            abort(404)
        return render_template("correct.html", reading=reading)

    @app.post("/readings/<int:reading_id>/correct")
    def correct_submit(reading_id: int):
        reading = store.get_reading(reading_id)
        if reading is None:
            abort(404)
        form = request.form
        try:
            value_raw = (form.get("value") or "").strip()
            unit_raw = (form.get("unit") or "").strip()
            taken_raw = (form.get("taken_at") or "").strip()
            note_raw = (form.get("note") or "").strip()
            value = _parse_float(value_raw, "读数") if value_raw else None
            unit = unit_raw[:16] if unit_raw else None
            taken_at = normalise_timestamp(taken_raw) if taken_raw else None
            note = note_raw[:500] if note_raw else None
            if store.correct_reading(
                reading_id=reading_id,
                value=value,
                unit=unit,
                taken_at=taken_at,
                note=note,
            ):
                flash(f"读数 #{reading_id} 已补正", "success")
            else:
                flash(f"读数 #{reading_id} 不存在", "error")
        except ValueError as exc:
            flash(f"补正失败：{exc}", "error")
            return render_template("correct.html", reading=reading), 400
        return redirect(url_for("index") + "#recent")

    # -- report sessions ---------------------------------------------------

    @app.post("/reports")
    def open_report():
        scope = (request.form.get("scope") or "all").strip()
        try:
            session = store.open_report(scope)
        except ValueError as exc:
            flash(f"无法打开报表：{exc}", "error")
            return redirect(url_for("index") + "#reports")
        flash(
            f"报表已打开：{session.title}（{session.total_rows} 行）。"
            "读事务已固定，报表打开期间 WAL 无法截断。",
            "info",
        )
        return redirect(url_for("report", token=session.token, page=1))

    @app.get("/report/<token>")
    def report(token: str):
        session = store.get_session(token)
        if session is None:
            return (
                render_template("report_gone.html", title="报表", token=token),
                404,
            )
        try:
            page_no = int(request.args.get("page", "1"))
        except ValueError:
            page_no = 1
        checkpoint = request.args.get("checkpoint")
        cp = None
        if checkpoint == "ok":
            cp = {"truncated": True, "busy": False, "retry_url": None}
        elif checkpoint == "busy":
            cp = {
                "truncated": False,
                "busy": True,
                "retry_url": url_for("checkpoint", next=request.path),
            }
        return render_report(session, page_no=page_no, checkpoint=cp)

    @app.post("/report/<token>/migrate")
    def migrate(token: str):
        session = store.get_session(token)
        if session is None:
            flash("报表不存在或已关闭", "error")
            return redirect(url_for("index"))
        try:
            path = session.migrate()
        except MigrationError as exc:
            flash(
                f"迁出失败：{exc}。报表继续使用原读事务，翻页与录入不受影响。",
                "error",
            )
            return redirect(url_for("report", token=token, page=1))

        # Migration succeeded.  The read transaction is already released;
        # try to truncate the WAL and report the outcome on the page.
        wal = store.checkpoint_truncate()
        flash(
            f"快照已迁出：{path.name}（{session.total_rows} 行），原读事务已释放。",
            "success",
        )
        return redirect(
            url_for(
                "report",
                token=token,
                page=1,
                checkpoint="ok" if wal["truncated"] else "busy",
            )
        )

    @app.post("/report/<token>/close")
    def close_report(token: str):
        session = store.drop_session(token)
        if session is None:
            flash("报表不存在或已关闭", "error")
        elif session.snapshot_path is not None:
            flash(
                f"报表“{session.title}”已从值班列表移除；"
                "它的迁出快照仍在原链接可访问。",
                "info",
            )
        else:
            flash(f"已释放报表“{session.title}”的读事务。", "info")
        return redirect(url_for("index"))

    @app.get("/report/<token>/snapshot")
    def download_snapshot(token: str):
        session = store.get_session(token)
        if session is None or session.snapshot_path is None:
            abort(404)
        return send_file(
            session.snapshot_path,
            as_attachment=True,
            download_name=f"report-{token[:8]}.sqlite",
            mimetype="application/vnd.sqlite3",
        )

    # -- WAL maintenance ---------------------------------------------------

    @app.get("/maintenance")
    def maintenance():
        state = request.args.get("checkpoint")
        checkpoint_state = None
        if state == "ok":
            checkpoint_state = {"truncated": True, "busy": False}
        elif state == "busy":
            checkpoint_state = {
                "truncated": False,
                "busy": True,
                "open_pins": store.open_pin_count(),
                "wal_bytes": store.wal_state()["wal_bytes"],
            }
        return render_template(
            "maintenance.html",
            checkpoint_state=checkpoint_state,
            drills=drills.list(limit=5),
        )

    @app.post("/maintenance/checkpoint")
    def checkpoint():
        result = store.checkpoint_truncate()
        target = _safe_next(
            request.form.get("next") or request.args.get("next"),
            url_for("maintenance"),
        )
        if result["truncated"]:
            flash("WAL 截断成功，当前 0 字节。", "success")
        elif result["busy"]:
            flash(
                "WAL 截断受阻：仍有其他读事务（"
                f"{store.open_pin_count()} 个）固定着 WAL 帧，"
                f"当前 {result['wal_bytes']} 字节。关闭其他报表后可重试截断。",
                "warning",
            )
        else:
            flash(
                f"WAL 截断未完成：已检查点 {result['checkpointed_frames']} 帧，"
                f"当前 {result['wal_bytes']} 字节。可重试。",
                "warning",
            )
        sep = "&" if "?" in target else "?"
        state = "ok" if result["truncated"] else "busy"
        return redirect(target + sep + "checkpoint=" + state)

    @app.post("/maintenance/grow")
    def grow_wal():
        """Demo helper: append readings without checking the WAL down."""
        try:
            count = min(2000, max(1, _parse_int(request.form.get("count", "50"), "数量")))
        except ValueError as exc:
            flash(str(exc), "error")
            return redirect(url_for("maintenance"))
        equipment = store.list_equipment()
        if not equipment:
            flash("没有设备，无法生成读数", "error")
            return redirect(url_for("maintenance"))
        conn = store.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            now = utcnow()
            rows = []
            for i in range(count):
                eq = equipment[i % len(equipment)]
                rows.append(
                    (
                        eq["id"],
                        round(20 + (i * 13 % 997) / 7.0, 2),
                        "bar",
                        now,
                        "WAL 压测",
                        "demo",
                        now,
                    )
                )
            conn.executemany(
                "INSERT INTO readings "
                "(equipment_id, value, unit, taken_at, note, recorded_by, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            conn.execute("COMMIT")
            wal_bytes = os.path.getsize(str(store.db_path) + "-wal")
        finally:
            conn.close()
        flash(
            f"已写入 {count} 条读数（未自动检查点），WAL 现在 "
            f"{wal_bytes} 字节。",
            "info",
        )
        return redirect(url_for("maintenance"))

    @app.get("/healthz")
    def healthz():
        return {"ok": True, "wal_bytes": store.wal_state()["wal_bytes"]}

    # -- recovery drill ----------------------------------------------------

    @app.get("/maintenance/drill")
    def drill_index():
        return render_template("drill_index.html", drills=drills.list())

    @app.post("/maintenance/drill")
    def drill_upload():
        try:
            main = upload_bytes(request.files.get("main_db"), "主库文件")
            wal = upload_bytes(request.files.get("wal_file"), "WAL 文件")
            drill = drills.create(main, wal)
        except DrillError as exc:
            flash(f"演练上传失败：{exc}", "error")
            return redirect(url_for("drill_index"))
        return redirect(url_for("drill_detail", drill_id=drill.id))

    @app.get("/maintenance/drill/<drill_id>")
    def drill_detail(drill_id: str):
        frame_raw = (request.args.get("frame") or "").strip()
        outcome = None
        error = None
        try:
            drill = drills.get(drill_id)
        except DrillError as exc:
            return (
                render_template(
                    "drill_gone.html", drill_id=drill_id, error=str(exc)
                ),
                404,
            )

        if frame_raw:
            try:
                frame = _parse_int(frame_raw, "帧号")
            except ValueError as exc:
                error = str(exc)
            else:
                try:
                    outcome = drills.recover(drill_id, frame)
                except DrillError as exc:
                    error = str(exc)
                drill = drills.get(drill_id)
        return (
            render_template(
                "drill.html",
                drill=drill,
                drill_id=drill_id,
                commits=drill.meta.get("commits") or [],
                outcome=outcome,
                error=error,
                selected_frame=frame_raw,
            ),
            400 if error else 200,
        )

    @app.get("/maintenance/drill/<drill_id>/download/<int:frame>")
    def drill_download(drill_id: str, frame: int):
        try:
            path = drills.download(drill_id, frame)
        except DrillError as exc:
            flash(f"下载失败：{exc}", "error")
            return redirect(url_for("drill_detail", drill_id=drill_id))
        return send_file(
            path,
            as_attachment=True,
            download_name=f"recovered-frame-{frame}.sqlite",
            mimetype="application/vnd.sqlite3",
        )

    @app.get("/maintenance/drill/<drill_id>/upload/<kind>")
    def drill_uploaded_file(drill_id: str, kind: str):
        try:
            drill = drills.get(drill_id)
        except DrillError:
            abort(404)
        if kind == "main":
            path, name = drill.main_path, "main.sqlite"
        elif kind == "wal":
            path, name = drill.wal_path, "main.sqlite-wal"
        else:
            abort(404)
        if not path.is_file():
            abort(404)
        return send_file(
            path, as_attachment=True, download_name=name,
            mimetype="application/octet-stream",
        )

    @app.errorhandler(404)
    def not_found(_exc):
        return render_template("not_found.html"), 404

    return app


