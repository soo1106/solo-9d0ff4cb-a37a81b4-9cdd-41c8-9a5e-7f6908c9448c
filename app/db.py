"""Database access and idempotent schema/bootstrap for the patrol log archive page."""
from __future__ import annotations

import datetime as dt
import os
import time

import psycopg
from psycopg import sql

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://patrol:patrol_pw@db:5432/patrol"
)


class RolloverError(RuntimeError):
    """The month switch could not be completed; the previous registration stays."""


def connect(autocommit: bool = True, application_name: str | None = None):
    kwargs = {"autocommit": autocommit}
    if application_name:
        kwargs["application_name"] = application_name
    return psycopg.connect(DATABASE_URL, **kwargs)


def next_month(month: dt.date) -> dt.date:
    """First day of the calendar month following ``month``."""
    return (month.replace(day=28) + dt.timedelta(days=4)).replace(day=1)


def month_bounds(month: dt.date) -> tuple[dt.date, dt.date]:
    return month, next_month(month)


def wait_for_db(timeout: float = 45.0) -> None:
    deadline = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            with connect() as conn:
                conn.execute("SELECT 1")
            return
        except psycopg.Error as exc:  # pragma: no cover - startup retry path
            last_err = exc
            time.sleep(1.5)
    raise RuntimeError(f"database not reachable within {timeout}s: {last_err}")


def _partition_name(month: dt.date) -> str:
    return f"patrol_log_{month.strftime('%Y_%m')}"


def _seed_rows(month: dt.date) -> list[tuple[str, str, str, dt.date]]:
    """Duty / shift / note / log date for the built-in sample rows."""
    duties = [
        ("甲班", "早班", "设备巡检正常，无告警。"),
        ("乙班", "中班", "冷却水压力略低，已调整。"),
        ("丙班", "夜班", "夜间巡检完成，记录完整。"),
        ("丁班", "早班", "例行盘点完成，账实一致。"),
        ("戊班", "中班", "发现一处阀门渗漏，已挂牌。"),
        ("己班", "夜班", "交班记录已核对并签字。"),
    ]
    return [
        (duty, shift, note, month + dt.timedelta(days=i))
        for i, (duty, shift, note) in enumerate(duties)
    ]


def initialize() -> None:
    """Create the partitioned table, the two built-in months, and metadata.

    Safe to call repeatedly: everything is guarded by existence checks and a
    transaction-scoped advisory lock.
    """
    wait_for_db()
    # autocommit=False so the advisory lock and DDL share one transaction.
    with connect(autocommit=False) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('patrol_log_init'))")
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS patrol_log (
                id         bigserial,
                log_month  date NOT NULL,
                duty       text NOT NULL,
                shift      text NOT NULL,
                note       text NOT NULL DEFAULT '',
                created_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (id, log_month)
            ) PARTITION BY RANGE (log_month)
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS archive_months (
                month          date PRIMARY KEY,
                partition_name text NOT NULL UNIQUE,
                role           text NOT NULL CHECK (role IN ('old', 'current')),
                sealed         boolean NOT NULL,
                expected_rows  integer NOT NULL DEFAULT 0,
                created_at     timestamptz NOT NULL DEFAULT now()
            )
            """
        )

        cur.execute(
            "SELECT date_trunc('month', current_date)::date, "
            "(date_trunc('month', current_date) - interval '1 month')::date"
        )
        current_month, old_month = cur.fetchone()

        cur.execute("SELECT count(*) FROM archive_months")
        seeded = cur.fetchone()[0] > 0

        if not seeded:
            for month, role, sealed in (
                (old_month, "old", True),
                (current_month, "current", False),
            ):
                pname = _partition_name(month)
                next_month = (month.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
                cur.execute(
                    sql.SQL(
                        "CREATE TABLE IF NOT EXISTS {} PARTITION OF patrol_log "
                        "FOR VALUES FROM ({}) TO ({})"
                    ).format(
                        sql.Identifier(pname),
                        sql.Literal(month),
                        sql.Literal(next_month),
                    )
                )
                cur.executemany(
                    """
                    INSERT INTO patrol_log (log_month, duty, shift, note, created_at)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            d,
                            duty,
                            shift,
                            note,
                            dt.datetime.combine(
                                d, dt.time(8, 0), tzinfo=dt.timezone.utc
                            ),
                        )
                        for (duty, shift, note, d) in _seed_rows(month)
                    ],
                )
                cur.execute(
                    """
                    INSERT INTO archive_months (month, partition_name, role, sealed, expected_rows)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (month, pname, role, sealed, len(_seed_rows(month))),
                )

        # Reject writes to sealed (non-current) months. Created after seeding.
        cur.execute(
            """
            CREATE OR REPLACE FUNCTION patrol_log_sealed_guard() RETURNS trigger
            LANGUAGE plpgsql AS $fn$
            BEGIN
                IF NEW.log_month < date_trunc('month', current_date)::date
                   OR NEW.log_month >= (date_trunc('month', current_date) + interval '1 month')::date THEN
                    RAISE EXCEPTION 'month % is sealed; only the current month accepts writes',
                        NEW.log_month USING ERRCODE = '23514';
                END IF;
                RETURN NEW;
            END
            $fn$
            """
        )
        cur.execute(
            """
            SELECT 1 FROM pg_trigger
            WHERE tgname = 'patrol_log_sealed_guard_trg'
              AND tgrelid = 'patrol_log'::regclass
            """
        )
        if cur.fetchone() is None:
            cur.execute(
                """
                CREATE TRIGGER patrol_log_sealed_guard_trg
                BEFORE INSERT OR UPDATE ON patrol_log
                FOR EACH ROW EXECUTE FUNCTION patrol_log_sealed_guard()
                """
            )
        conn.commit()


def get_months(conn) -> dict[str, dict]:
    rows = conn.execute(
        """
        SELECT month, partition_name, role, sealed, expected_rows
        FROM archive_months ORDER BY month
        """
    ).fetchall()
    return {
        role: {
            "month": month.isoformat(),
            "month_str": month.strftime("%Y-%m"),
            "partition_name": pname,
            "sealed": sealed,
            "expected_rows": expected_rows,
        }
        for month, pname, role, sealed, expected_rows in rows
    }


def list_months(conn) -> list[dict]:
    """All registered months, oldest first (several sealed months can coexist)."""
    rows = conn.execute(
        """
        SELECT month, partition_name, role, sealed, expected_rows
        FROM archive_months ORDER BY month
        """
    ).fetchall()
    return [
        {
            "month": month.isoformat(),
            "month_str": month.strftime("%Y-%m"),
            "partition_name": pname,
            "role": role,
            "sealed": sealed,
            "expected_rows": expected_rows,
        }
        for month, pname, role, sealed, expected_rows in rows
    ]


def get_current_registration(conn) -> dict | None:
    row = conn.execute(
        """
        SELECT month, partition_name, role, sealed, expected_rows
        FROM archive_months WHERE role = 'current'
        ORDER BY month DESC LIMIT 1
        """
    ).fetchone()
    if row is None:
        return None
    month, pname, role, sealed, expected_rows = row
    return {
        "month": month,
        "month_iso": month.isoformat(),
        "month_str": month.strftime("%Y-%m"),
        "partition_name": pname,
        "role": role,
        "sealed": sealed,
        "expected_rows": expected_rows,
    }


def calendar_month(conn) -> dt.date:
    return conn.execute(
        "SELECT date_trunc('month', current_date)::date"
    ).fetchone()[0]


def create_month_partition_online(conn, month: dt.date, pname: str) -> None:
    """Create and attach the partition for ``month`` without blocking on a
    long read of the online table.

    ``CREATE TABLE ... PARTITION OF`` takes an AccessExclusiveLock on the
    partitioned parent and therefore queues behind an open long-read
    transaction that holds AccessShareLock on the parent.  We instead create
    a standalone table with the same shape and attach it with
    ``ALTER TABLE ... ATTACH PARTITION``, which only needs
    ShareUpdateExclusiveLock on the parent and is compatible with the long
    read (verified on PostgreSQL 16).  Runs inside the caller's transaction.
    """
    existing = conn.execute(
        "SELECT to_regclass(%s)", (f"public.{pname}",)
    ).fetchone()[0]
    if existing is not None:
        attached_to_parent = conn.execute(
            """
            SELECT 1 FROM pg_inherits
            WHERE inhrelid = to_regclass(%s)
              AND inhparent = 'patrol_log'::regclass
            """,
            (f"public.{pname}",),
        ).fetchone()
        if attached_to_parent is not None:
            return  # already attached as this month's partition: idempotent
        raise RolloverError(
            f"分区名 {pname} 已被其他关系占用，无法挂接为 {month.strftime('%Y-%m')} "
            "月分区；请移除或改名该表后重试换月"
        )

    conn.execute(
        sql.SQL(
            """
            CREATE TABLE {} (
                id         bigserial,
                log_month  date NOT NULL,
                duty       text NOT NULL,
                shift      text NOT NULL,
                note       text NOT NULL DEFAULT '',
                created_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (id, log_month)
            )
            """
        ).format(sql.Identifier(pname))
    )
    conn.execute(
        sql.SQL(
            "ALTER TABLE patrol_log ATTACH PARTITION {} "
            "FOR VALUES FROM ({}) TO ({})"
        ).format(
            sql.Identifier(pname),
            sql.Literal(month),
            sql.Literal(next_month(month)),
        )
    )


def rollover_to_calendar() -> dict:
    """Switch the registered current month to the database calendar month.

    The switch is one transaction guarded by a transaction-scoped advisory
    lock: seal the outgoing (just-passed) month and freeze its reconciliation
    baseline to the count of ALL rows already stored in its partition, create
    and attach the new month partition (lock-safe under a long read), then
    update/insert the month registrations.  On any error the transaction is
    rolled back, so the last effective ``current`` registration remains in
    place and the operator can retry.
    """
    conn = connect(autocommit=False, application_name="patrol_rollover")
    try:
        report = _rollover_in_transaction(conn)
        conn.commit()
        return report
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _rollover_in_transaction(conn) -> dict:
    conn.execute("SELECT pg_advisory_xact_lock(hashtext('patrol_month_rollover'))")
    cal_month = calendar_month(conn)
    rows = conn.execute(
        """
        SELECT month, partition_name, role, sealed, expected_rows
        FROM archive_months ORDER BY month
        """
    ).fetchall()
    current_row = next((r for r in rows if r[2] == "current"), None)
    if current_row is None:
        raise RolloverError(
            "archive_months 中没有 role='current' 的月份登记，无法完成换月"
        )

    reg_month, reg_pname = current_row[0], current_row[1]
    if reg_month == cal_month:
        status = partition_status(conn, reg_pname)
        if not status["exists"]:
            raise RolloverError(f"当前月分区 {reg_pname} 不存在，无法继续")
        if not status["attached"]:
            raise RolloverError(f"当前月分区 {reg_pname} 未挂接在线表")
        return {
            "switched": False,
            "current_month": reg_month.isoformat(),
            "calendar_month": cal_month.isoformat(),
            "steps": [],
        }
    if reg_month > cal_month:
        # The registration is ahead of the database clock; never fabricate a
        # rollback.  Surface the state instead of mutating anything.
        return {
            "switched": False,
            "current_month": reg_month.isoformat(),
            "calendar_month": cal_month.isoformat(),
            "steps": [],
            "note": "登记月份晚于数据库日历月，不自动回退",
        }

    steps: list[dict] = []
    month = reg_month
    while month < cal_month:
        outgoing_pname = _partition_name(month)
        outgoing_exists = conn.execute(
            "SELECT to_regclass(%s)", (f"public.{outgoing_pname}",)
        ).fetchone()[0]
        if outgoing_exists is None:
            raise RolloverError(
                f"待封账月份 {month.isoformat()} 的分区 {outgoing_pname} 不存在；"
                "已保留上一次生效的月份登记"
            )

        # Reconciliation baseline = every record already入库 in this month's
        # partition (built-in seeds plus records submitted during the month),
        # counted straight from the partition regardless of attach state.
        outgoing_count = conn.execute(
            sql.SQL("SELECT count(*) FROM {}").format(
                sql.Identifier(outgoing_pname)
            )
        ).fetchone()[0]

        nxt = next_month(month)
        new_pname = _partition_name(nxt)
        create_month_partition_online(conn, nxt, new_pname)

        # Seal the just-passed month and remember the full stored count.
        conn.execute(
            """
            UPDATE archive_months
               SET role = 'old', sealed = true, expected_rows = %s
             WHERE month = %s AND role = 'current'
            """,
            (int(outgoing_count), month),
        )
        conn.execute(
            """
            INSERT INTO archive_months (month, partition_name, role, sealed, expected_rows)
            VALUES (%s, %s, 'current', false, 0)
            ON CONFLICT (month) DO UPDATE SET
                partition_name = EXCLUDED.partition_name,
                role = 'current',
                sealed = false,
                expected_rows = 0
            """,
            (nxt, new_pname),
        )
        steps.append(
            {
                "sealed_month": month.isoformat(),
                "partition_name": outgoing_pname,
                "sealed_rows": int(outgoing_count),
                "new_current_month": nxt.isoformat(),
                "new_partition_name": new_pname,
            }
        )
        month = nxt

    return {
        "switched": True,
        "current_month": cal_month.isoformat(),
        "calendar_month": cal_month.isoformat(),
        "steps": steps,
    }


def partition_status(conn, partition_name: str) -> dict:
    """Derive the real lineage state from the catalog, not from in-memory flags."""
    reg = conn.execute(
        "SELECT to_regclass(%s)", (f"public.{partition_name}",)
    ).fetchone()[0]
    if reg is None:
        return {"exists": False, "attached": False, "pending_detach": False, "state": "missing"}
    row = conn.execute(
        "SELECT inhdetachpending FROM pg_inherits WHERE inhrelid = to_regclass(%s)",
        (f"public.{partition_name}",),
    ).fetchone()
    if row is None:
        return {"exists": True, "attached": False, "pending_detach": False, "state": "detached"}
    return {
        "exists": True,
        "attached": True,
        "pending_detach": bool(row[0]),
        "state": "pending" if row[0] else "online",
    }


def disconnect_backend(conn, pid: int) -> bool:
    return bool(
        conn.execute("SELECT pg_terminate_backend(%s)", (pid,)).fetchone()[0]
    )
