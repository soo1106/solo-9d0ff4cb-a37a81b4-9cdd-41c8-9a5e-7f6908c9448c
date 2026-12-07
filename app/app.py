"""Flask maintenance page for detaching the sealed patrol-log month.

Only one long read transaction is tracked at a time, which is why the app is
meant to run as a single Gunicorn worker with several threads (see compose).
"""
from __future__ import annotations

import datetime as dt
import os
import threading
import time

from flask import Flask, abort, flash, jsonify, redirect, render_template, request, url_for
from psycopg import sql

import db

DETACH_APP_NAME = "patrol_detach_worker"
READER_APP_NAME = "patrol_reader"
ROLLOVER_APP_NAME = "patrol_rollover"

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "patrol-maintenance-dev")

STATE_LOCK = threading.RLock()
READER = {"conn": None, "pid": None, "started": None}
DETACH = {
    "thread": None,
    "mode": None,
    "started": None,
    "finished": None,
    "error": None,
    "result": None,
}
# Last month-rollover attempt, surfaced by the page and /api/status so a
# failed switch can be retried without losing the previous registration.
ROLLOVER = {
    "running": False,
    "started": None,
    "finished": None,
    "result": None,  # "ok" | "error"
    "error": None,
    "report": None,
}
_rollover_state_lock = threading.Lock()
_init_lock = threading.Lock()
_initialized = False


def ensure_initialized() -> None:
    global _initialized
    if _initialized:
        return
    with _init_lock:
        if not _initialized:
            db.initialize()
            _initialized = True


def _rollover_status() -> dict:
    with _rollover_state_lock:
        return dict(ROLLOVER)


def execute_rollover() -> dict:
    """Run the atomic month switch and record the outcome for the UI.

    Raises on failure; db.rollover_to_calendar has already rolled the
    transaction back, so the previous current-month registration is intact.
    """
    with _rollover_state_lock:
        ROLLOVER.update(
            running=True,
            started=time.time(),
            finished=None,
            result=None,
            error=None,
        )
    try:
        report = db.rollover_to_calendar()
    except Exception as exc:  # noqa: BLE001 - surface any failure for retry
        message = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
        with _rollover_state_lock:
            ROLLOVER.update(
                running=False, finished=time.time(),
                result="error", error=message, report=None,
            )
        raise
    with _rollover_state_lock:
        ROLLOVER.update(
            running=False, finished=time.time(),
            result="ok", error=None, report=report,
        )
    return report


def ensure_rollover() -> dict:
    """Converge the registered current month onto the calendar month.

    Cheap read-only fast path when already aligned; otherwise perform the
    locked atomic switch.  Raises when the switch fails (callers decide how
    to present the retry prompt).
    """
    with db.connect() as conn:
        cal_month = db.calendar_month(conn)
        reg = db.get_current_registration(conn)
    if reg is not None and reg["month"] >= cal_month:
        return {
            "switched": False,
            "current_month": reg["month_iso"],
            "calendar_month": cal_month.isoformat(),
            "steps": [],
        }
    return execute_rollover()


def auto_rollover_capture() -> dict | None:
    """Best-effort convergence for read/status pages; never raises."""
    try:
        return ensure_rollover()
    except Exception:  # noqa: BLE001 - error is tracked in ROLLOVER state
        return None


@app.before_request
def _before_request():
    ensure_initialized()


def _month_bounds(month: dt.date) -> tuple[dt.date, dt.date]:
    nxt = (month.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return month, nxt


def _reader_alive_locked() -> bool:
    conn = READER["conn"]
    return conn is not None and not conn.closed and not conn.broken


def _drop_reader_locked(reason: str | None = None) -> None:
    """Commit/close the held transaction. Called with STATE_LOCK held."""
    conn = READER["conn"]
    if conn is not None:
        try:
            if not conn.closed and not conn.broken:
                conn.commit()
        except Exception:
            pass
        try:
            conn.close()
        except Exception:
            pass
    READER.update({"conn": None, "pid": None, "started": None})


def _cleanup_reader() -> None:
    with STATE_LOCK:
        if READER["conn"] is not None and not _reader_alive_locked():
            _drop_reader_locked("connection lost")


def _detach_thread_alive() -> bool:
    t = DETACH["thread"]
    return t is not None and t.is_alive()


def _run_detach(mode: str, partition_name: str) -> None:  # runs in a worker thread
    conn = None
    try:
        conn = db.connect(application_name=DETACH_APP_NAME)
        if mode == "finalize":
            # FINALIZE will wait for an AccessExclusiveLock; keep the wait short
            # so the page and old-month reads do not stall indefinitely.
            conn.execute("SET lock_timeout = '3s'")
        verb = "CONCURRENTLY" if mode == "concurrently" else "FINALIZE"
        conn.execute(
            sql.SQL("ALTER TABLE patrol_log DETACH PARTITION {} " + verb).format(
                sql.Identifier(partition_name)
            )
        )
        DETACH["result"] = "ok"
    except Exception as exc:  # noqa: BLE001 - surface any driver/server error in UI
        DETACH["error"] = f"{type(exc).__name__}: {str(exc).splitlines()[0]}"
        DETACH["result"] = "error"
    finally:
        DETACH["finished"] = time.time()
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _start_detach(mode: str, partition_name: str) -> None:
    with STATE_LOCK:
        if _detach_thread_alive():
            raise RuntimeError("a detach session is already running")
        DETACH.update(
            {
                "thread": None,
                "mode": mode,
                "started": time.time(),
                "finished": None,
                "error": None,
                "result": None,
            }
        )
        t = threading.Thread(
            target=_run_detach, args=(mode, partition_name),
            name=f"detach-{mode}", daemon=True,
        )
        DETACH["thread"] = t
        t.start()


def _lookup_month(conn, month_str: str) -> dict | None:
    return conn.execute(
        """
        SELECT month, partition_name, role, sealed, expected_rows
        FROM archive_months WHERE to_char(month, 'YYYY-MM') = %s
        """,
        (month_str,),
    ).fetchone()


def _fetch_month_rows(conn, month_str: str, partition_name: str, state: str) -> list[dict]:
    month = (
        dt.date.fromisoformat(month_str + "-01")
        if len(month_str) == 7
        else dt.date.fromisoformat(month_str)
    )
    start, end = _month_bounds(month)
    if state in ("pending", "detached"):
        # While a concurrent detach is pending, the parent no longer returns the
        # old partition's rows; the rows remain readable directly from the
        # partition, which is the "left in place for reference" requirement.
        cur = conn.execute(
            sql.SQL(
                "SELECT id, log_month, duty, shift, note, created_at "
                "FROM {} ORDER BY log_month, id"
            ).format(sql.Identifier(partition_name))
        )
    else:
        cur = conn.execute(
            """
            SELECT id, log_month, duty, shift, note, created_at
            FROM patrol_log
            WHERE log_month >= %s AND log_month < %s
            ORDER BY log_month, id
            """,
            (start, end),
        )
    rows = cur.fetchall()
    return [
        {
            "id": r[0],
            "log_month": r[1].isoformat(),
            "duty": r[2],
            "shift": r[3],
            "note": r[4],
            "created_at": r[5].isoformat(),
        }
        for r in rows
    ]


def _months_view(conn) -> dict:
    """All registered months with live catalog/row state.

    ``current`` is the single role='current' registration (the switched
    month/partition every request must use).  ``old`` is the most recent
    sealed month -- the detach/reconciliation target for the just-passed
    month.  ``history`` holds earlier sealed months (e.g. a partition that
    was detached in a previous month), still reachable via /archive.
    """
    items = []
    for info in db.list_months(conn):
        status = db.partition_status(conn, info["partition_name"])
        count = None
        if status["exists"]:
            count = conn.execute(
                sql.SQL("SELECT count(*) FROM {}").format(
                    sql.Identifier(info["partition_name"])
                )
            ).fetchone()[0]
        items.append({**info, **status, "row_count": count})

    current = next((m for m in items if m["role"] == "current"), None)
    sealed = [m for m in items if m["role"] == "old"]
    old = max(sealed, key=lambda m: m["month"]) if sealed else None
    history = [m for m in sealed if old is None or m["month"] != old["month"]]
    return {"items": items, "current": current, "old": old, "history": history}


def _status_payload(conn) -> dict:
    # Converge a stale legacy volume onto the calendar month before reporting,
    # so the page and polling API always expose the switched registration.
    auto_rollover_capture()
    _cleanup_reader()
    months = _months_view(conn)
    old = months.get("old")
    calendar_month = db.calendar_month(conn)
    with STATE_LOCK:
        reader_active = _reader_alive_locked()
        reader = {
            "active": reader_active,
            "pid": READER["pid"] if reader_active else None,
            "started": READER["started"] if reader_active else None,
            "held_seconds": round(time.time() - READER["started"], 1)
            if reader_active and READER["started"]
            else 0,
        }
        thread_alive = _detach_thread_alive()
        detach = {
            "thread_alive": thread_alive,
            "mode": DETACH["mode"],
            "started": DETACH["started"],
            "finished": DETACH["finished"],
            "error": DETACH["error"],
            "result": DETACH["result"],
        }

    session = conn.execute(
        """
        SELECT pid, state, wait_event_type, wait_event, left(query, 90),
               pg_blocking_pids(pid)
        FROM pg_stat_activity
        WHERE application_name = %s AND pid <> pg_backend_pid()
        ORDER BY pid
        """,
        (DETACH_APP_NAME,),
    ).fetchall()
    sessions = [
        {
            "pid": r[0], "state": r[1], "wait_event_type": r[2],
            "wait_event": r[3], "query": r[4], "blocked_by": r[5],
        }
        for r in session
    ]

    completed = bool(
        old
        and old["exists"]
        and not old["attached"]
        and old["row_count"] == old["expected_rows"]
    )
    return {
        "months": months,
        "rollover": _rollover_status(),
        "calendar_month": calendar_month.isoformat(),
        "reader": reader,
        "detach": detach,
        "detach_sessions": sessions,
        "completed": completed,
        "server_time": dt.datetime.now(dt.timezone.utc).isoformat(),
    }


@app.get("/")
def index():
    with db.connect() as conn:
        payload = _status_payload(conn)
        months = payload["months"]
        current = months["current"]
        if current is not None and current["exists"]:
            cur_rows = _fetch_month_rows(
                conn, current["month_str"], current["partition_name"], "online"
            )
        else:
            cur_rows = []
    return render_template(
        "index.html", payload=payload, months=months, current_rows=cur_rows
    )


@app.get("/api/status")
def api_status():
    with db.connect() as conn:
        return jsonify(_status_payload(conn))


def _rollover_form():
    """Shared handler for the HTML form button and its aliases."""
    try:
        report = execute_rollover()
    except Exception as exc:  # noqa: BLE001 - keep the page usable for retry
        flash(
            f"换月失败：{exc}。上一次生效的月份登记已保留，可修正后再次点击“重试换月”。",
            "error",
        )
        return redirect(url_for("index"))
    if report.get("switched"):
        details = "；".join(
            f"{s['sealed_month'][:7]} 封账（核对 {s['sealed_rows']} 行），"
            f"登记 {s['new_current_month'][:7]} 分区 {s['new_partition_name']}"
            for s in report["steps"]
        )
        flash(f"换月完成：{details}。", "ok")
    else:
        flash(
            f"当前月份登记已是 {str(report.get('current_month'))[:7]}，"
            "与数据库日历月一致，无需换月。",
            "ok",
        )
    return redirect(url_for("index"))


@app.post("/month/rollover")
def month_rollover():
    return _rollover_form()


@app.post("/rollover")
def rollover_alias():
    return _rollover_form()


@app.post("/api/rollover")
def api_rollover():
    try:
        report = execute_rollover()
    except Exception as exc:  # noqa: BLE001
        return jsonify(
            {
                "ok": False,
                "error": f"{type(exc).__name__}: {str(exc).splitlines()[0]}",
                "retryable": True,
                "rollover": _rollover_status(),
            }
        ), 503
    return jsonify({"ok": True, "report": report, "rollover": _rollover_status()})


@app.post("/api/month/rollover")
def api_month_rollover():
    return api_rollover()


@app.post("/reader/start")
def reader_start():
    with STATE_LOCK:
        _cleanup_reader()
        if _reader_alive_locked():
            flash("已有一笔长读事务正在进行，请先结束它。", "error")
            return redirect(url_for("index"))
        conn = db.connect(autocommit=False, application_name=READER_APP_NAME)
        try:
            # Touch the online partitioned table so the transaction holds
            # AccessShareLocks on the parent and its live partitions.
            conn.execute("SELECT count(*) FROM patrol_log").fetchone()
            pid = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
        except Exception as exc:  # noqa: BLE001
            try:
                conn.close()
            except Exception:
                pass
            flash(f"无法开启长读事务：{exc}", "error")
            return redirect(url_for("index"))
        READER.update({"conn": conn, "pid": pid, "started": time.time()})
    flash(f"长读事务已开启（后端 PID {pid}），在结束前不会提交。", "ok")
    return redirect(url_for("index"))


@app.post("/reader/end")
def reader_end():
    with STATE_LOCK:
        if READER["conn"] is None:
            flash("当前没有长读事务。", "error")
            return redirect(url_for("index"))
        pid = READER["pid"]
        _drop_reader_locked("operator ended")
    flash(f"长读事务已结束（后端 PID {pid}），锁已释放。", "ok")
    return redirect(url_for("index"))


@app.post("/detach/start")
def detach_start():
    try:
        ensure_rollover()
    except Exception as exc:  # noqa: BLE001
        flash(f"换月尚未完成，无法定位刚封账的月份：{exc}。请先在“月份换月”卡片重试。", "error")
        return redirect(url_for("index"))
    with db.connect() as conn:
        old = _months_view(conn)["old"]
    if old is None:
        flash("没有可摘除的已封账月份登记。", "error")
        return redirect(url_for("index"))
    if not old["exists"]:
        flash("旧月分区不存在或已不可用。", "error")
        return redirect(url_for("index"))
    if not old["attached"]:
        flash("旧月分区已经摘除，无需再次发起。", "error")
        return redirect(url_for("index"))
    if old["pending_detach"]:
        flash("旧月分区正处于待摘除状态，请使用“重试摘除”。", "error")
        return redirect(url_for("index"))
    _detach_partition_name = old["partition_name"]
    try:
        _start_detach("concurrently", _detach_partition_name)
    except RuntimeError as exc:
        flash(str(exc), "error")
        return redirect(url_for("index"))
    flash("已开启摘除会话：ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY。", "ok")
    return redirect(url_for("index"))


@app.post("/detach/disconnect")
def detach_disconnect():
    with db.connect() as conn:
        pids = [
            r[0]
            for r in conn.execute(
                "SELECT pid FROM pg_stat_activity "
                "WHERE application_name = %s AND pid <> pg_backend_pid()",
                (DETACH_APP_NAME,),
            ).fetchall()
        ]
        if not pids:
            flash("当前没有可断开的摘除会话。", "error")
            return redirect(url_for("index"))
        terminated = [pid for pid in pids if db.disconnect_backend(conn, pid)]
    flash(f"已断开摘除会话：{', '.join('PID ' + str(p) for p in terminated or pids)}。", "ok")
    return redirect(url_for("index"))


@app.post("/detach/retry")
def detach_retry():
    try:
        ensure_rollover()
    except Exception as exc:  # noqa: BLE001
        flash(f"换月尚未完成，无法定位刚封账的月份：{exc}。请先在“月份换月”卡片重试。", "error")
        return redirect(url_for("index"))
    with db.connect() as conn:
        old = _months_view(conn)["old"]
    if old is None:
        flash("没有可重试的已封账月份登记。", "error")
        return redirect(url_for("index"))
    if not old["exists"]:
        flash("旧月分区不存在，无法重试。", "error")
        return redirect(url_for("index"))
    if not old["attached"]:
        flash("旧月分区已经摘除完成，无需重试。", "error")
        return redirect(url_for("index"))
    with STATE_LOCK:
        _cleanup_reader()
        reader_active = _reader_alive_locked()
    if old["pending_detach"]:
        if reader_active:
            flash(
                "长读事务仍在进行。若此时 FINALIZE 会等待旧月分区的 "
                "AccessExclusiveLock，期间旧月直查会被阻塞；请先结束长读事务再重试。",
                "error",
            )
            return redirect(url_for("index"))
        mode = "finalize"
    else:
        # A plain CONCURRENTLY retry is safe while the long read runs: it waits
        # on the transaction instead of blocking current-month traffic.
        mode = "concurrently"
    _detach_partition_name = old["partition_name"]
    try:
        _start_detach(mode, _detach_partition_name)
    except RuntimeError as exc:
        flash(str(exc), "error")
        return redirect(url_for("index"))
    flash(
        "已重试摘除：" + ("FINALIZE（完成先前被中断的摘除）" if mode == "finalize" else "CONCURRENTLY"),
        "ok",
    )
    return redirect(url_for("index"))


@app.post("/log/insert")
def log_insert():
    duty = (request.form.get("duty") or "").strip()
    shift = (request.form.get("shift") or "").strip()
    note = (request.form.get("note") or "").strip()
    if not duty or not shift:
        flash("值班班组和班次不能为空。", "error")
        return redirect(url_for("index"))
    # Month-start concurrency: every registration resolves the SAME switched
    # current registration/partition.  The atomic rollover runs first (and is
    # lock-safe even with an open long read); on failure the previous
    # registration stays effective and the operator is told to retry.
    try:
        ensure_rollover()
    except Exception as exc:  # noqa: BLE001
        flash(
            f"换月尚未成功，本条记录未写入：{exc}。请在“月份换月”卡片点击重试后再提交。",
            "error",
        )
        return redirect(url_for("index"))
    with db.connect() as conn:
        current = db.get_current_registration(conn)
        if current is None:
            flash("缺少当前月登记，无法写入；请先重试换月。", "error")
            return redirect(url_for("index"))
        target_month = current["month"]
        conn.execute(
            "INSERT INTO patrol_log (log_month, duty, shift, note) "
            "VALUES (%s, %s, %s, %s)",
            (target_month, duty, shift, note),
        )
    flash(f"已写入 {target_month.strftime('%Y-%m')} 当前月巡检记录。", "ok")
    return redirect(url_for("index"))


@app.get("/archive")
def archive():
    month_str = request.args.get("month", "")
    with db.connect() as conn:
        row = _lookup_month(conn, month_str)
        if row is None:
            available = ", ".join(m["month_str"] for m in db.list_months(conn)) or "无"
            abort(404, description=f"没有月份 {month_str!r} 的登记；可查阅月份：{available}")
        month, pname, role, sealed, expected = row
        status = db.partition_status(conn, pname)
        if not status["exists"]:
            abort(410, description="该月分区不存在")
        rows = _fetch_month_rows(conn, month.isoformat(), pname, status["state"])
        source = "独立分区" if status["state"] in ("pending", "detached") else "在线表"
        months_nav = []
        for m in db.list_months(conn):
            st = db.partition_status(conn, m["partition_name"])
            months_nav.append(
                {
                    "month_str": m["month_str"],
                    "role": m["role"],
                    "state": st["state"],
                    "attached": st["attached"],
                }
            )
    return render_template(
        "archive.html",
        month=month_str,
        role=role,
        sealed=sealed,
        expected=expected,
        state=status["state"],
        pending=status["pending_detach"],
        rows=rows,
        source=source,
        months_nav=months_nav,
    )


@app.get("/api/archive")
def api_archive():
    month_str = request.args.get("month", "")
    with db.connect() as conn:
        row = _lookup_month(conn, month_str)
        if row is None:
            return jsonify({"error": "unknown month"}), 404
        month, pname, role, sealed, expected = row
        status = db.partition_status(conn, pname)
        if not status["exists"]:
            return jsonify({"error": "partition missing"}), 410
        rows = _fetch_month_rows(conn, month.isoformat(), pname, status["state"])
        source = "detached-partition" if status["state"] in ("pending", "detached") else "online-table"
        return jsonify(
            {
                "month": month_str,
                "role": role,
                "state": status["state"],
                "pending_detach": status["pending_detach"],
                "source": source,
                "count": len(rows),
                "expected": expected,
                "rows": rows,
            }
        )


@app.get("/api/current")
def api_current():
    try:
        ensure_rollover()
    except Exception as exc:  # noqa: BLE001
        return jsonify(
            {"error": f"month rollover failed: {exc}", "retryable": True}
        ), 503
    with db.connect() as conn:
        months = _months_view(conn)
        current = months["current"]
        if current is None:
            return jsonify({"error": "current month registration missing"}), 500
        if not current["exists"]:
            return jsonify({"error": "current partition missing"}), 500
        rows = _fetch_month_rows(conn, current["month_str"], current["partition_name"], "online")
        return jsonify(
            {
                "month": current["month_str"],
                "state": current["state"],
                "count": len(rows),
                "rows": rows,
            }
        )


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), threaded=True)
