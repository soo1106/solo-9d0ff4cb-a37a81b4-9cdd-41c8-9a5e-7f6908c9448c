"""Build / fault-inject the "old data volume" state for month-rollover tests.

Reproduces the state a volume left by the baseline app has at 2026-12-07:

  * archive_months registers 2026-10 as role='old'/sealed and its partition
    ``patrol_log_2026_10`` has ALREADY been detached (standalone table);
  * 2026-11 is still registered role='current'/not sealed, with the seeded
    6 rows plus 2 records submitted during November (8 rows total, while
    expected_rows was frozen at the seed count 6 -- exactly the
    "detach check must count every stored row" situation);
  * there is NO 2026-12 partition yet, so the baseline page still shows
    2026-11 as current and inserting a December record fails routing.

Usage:
    python legacy_fixture.py setup   [--dsn DSN]
    python legacy_fixture.py collide [--dsn DSN]   # rogue table named new partition
    python legacy_fixture.py clear-collision [--dsn DSN]

The default DSN matches docker-compose.yml (``db:5432``); override for a
local PostgreSQL, e.g. --dsn postgresql://patrol:patrol_pw@127.0.0.1:5439/patrol_roll.
Run with the project's Python environment (psycopg) and the app dir on
PYTHONPATH so the seed data matches app/db.py.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys

import psycopg

DEFAULT_DSN = os.environ.get(
    "DATABASE_URL", "postgresql://patrol:patrol_pw@db:5432/patrol"
)
SCENARIO_TODAY = dt.date(2026, 12, 7)
OLD_OLD_MONTH = dt.date(2026, 10, 1)   # 上上月：已摘除
LAST_MONTH = dt.date(2026, 11, 1)       # 刚过去、仍登记为 current
NEW_MONTH = dt.date(2026, 12, 1)        # 换月目标（日历月）
COLLISION_TABLE = "patrol_log_2026_12"

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
import db  # noqa: E402  (project seed data / naming helpers)


def _bounds(month: dt.date) -> tuple[dt.date, dt.date]:
    return month, db.next_month(month)


def setup(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS patrol_log CASCADE")
        conn.execute("DROP TABLE IF EXISTS archive_months CASCADE")
        # Detached partitions are standalone tables and are NOT removed by
        # dropping the parent; clear any leftover month tables for a rebuild.
        leftover = [
            r[0] for r in conn.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                "AND tablename LIKE 'patrol_log_20%'"
            ).fetchall()
        ]
        for name in leftover:
            conn.execute(
                psycopg.sql.SQL("DROP TABLE IF EXISTS {} CASCADE").format(
                    psycopg.sql.Identifier(name)
                )
            )

        # Same schema as app/db.py:initialize().
        conn.execute(
            """
            CREATE TABLE patrol_log (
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
        conn.execute(
            """
            CREATE TABLE archive_months (
                month          date PRIMARY KEY,
                partition_name text NOT NULL UNIQUE,
                role           text NOT NULL CHECK (role IN ('old', 'current')),
                sealed         boolean NOT NULL,
                expected_rows  integer NOT NULL DEFAULT 0,
                created_at     timestamptz NOT NULL DEFAULT now()
            )
            """
        )

        # 2026-10 and 2026-11 partitions with the built-in seed rows.
        for month in (OLD_OLD_MONTH, LAST_MONTH):
            pname = db._partition_name(month)
            start, end = _bounds(month)
            conn.execute(
                psycopg.sql.SQL(
                    "CREATE TABLE {} PARTITION OF patrol_log "
                    "FOR VALUES FROM ({}) TO ({})"
                ).format(
                    psycopg.sql.Identifier(pname),
                    psycopg.sql.Literal(start),
                    psycopg.sql.Literal(end),
                )
            )
            seeds = db._seed_rows(month)
            with conn.cursor() as cur:
                cur.executemany(
                    """
                    INSERT INTO patrol_log (log_month, duty, shift, note, created_at)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            d, duty, shift, note,
                            dt.datetime.combine(d, dt.time(8, 0), tzinfo=dt.timezone.utc),
                        )
                        for (duty, shift, note, d) in seeds
                    ],
                )
            conn.execute(
                """
                INSERT INTO archive_months (month, partition_name, role, sealed, expected_rows)
                VALUES (%s, %s, %s, %s, %s)
                """,
                (month, pname, "old" if month == OLD_OLD_MONTH else "current",
                 month == OLD_OLD_MONTH, len(seeds)),
            )

        # Two extra operator submissions inside November (the month kept
        # accepting writes while it was still registered as current).
        p11 = db._partition_name(LAST_MONTH)
        conn.execute(
            psycopg.sql.SQL(
                "INSERT INTO {} (log_month, duty, shift, note, created_at) VALUES "
                "('2026-11-15', '测试班', '早班', '十一月手工补录记录一', '2026-11-15 09:00+00'),"
                "('2026-11-20', '测试班', '中班', '十一月手工补录记录二', '2026-11-20 14:30+00')"
            ).format(psycopg.sql.Identifier(p11))
        )

        # The month-before-last partition was detached in an earlier cycle.
        conn.execute(
            psycopg.sql.SQL("ALTER TABLE patrol_log DETACH PARTITION {}").format(
                psycopg.sql.Identifier(db._partition_name(OLD_OLD_MONTH))
            )
        )

        # Baseline sealed-guard trigger (the fixed app recreates it identically).
        conn.execute(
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
        conn.execute(
            """
            CREATE TRIGGER patrol_log_sealed_guard_trg
            BEFORE INSERT OR UPDATE ON patrol_log
            FOR EACH ROW EXECUTE FUNCTION patrol_log_sealed_guard()
            """
        )

        counts = {
            m: conn.execute(
                psycopg.sql.SQL("SELECT count(*) FROM {}").format(
                    psycopg.sql.Identifier(db._partition_name(m))
                )
            ).fetchone()[0]
            for m in (OLD_OLD_MONTH, LAST_MONTH)
        }
        attached = conn.execute(
            "SELECT inhrelid::regclass::text FROM pg_inherits "
            "WHERE inhparent = 'patrol_log'::regclass ORDER BY 1"
        ).fetchall()
        print(f"legacy fixture ready at {dsn}")
        print(f"  2026-10 detached rows={counts[OLD_OLD_MONTH]}; "
              f"2026-11 registered-current rows={counts[LAST_MONTH]} (expected_rows=6)")
        print(f"  attached partitions now: {[r[0] for r in attached]}")


def collide(dsn: str) -> None:
    """Create an unrelated table occupying the new month's partition name."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(
            f"CREATE TABLE IF NOT EXISTS {COLLISION_TABLE} (id integer PRIMARY KEY, blocker text)"
        )
        conn.execute(
            f"INSERT INTO {COLLISION_TABLE}(id, blocker) VALUES (1, 'name collision') "
            "ON CONFLICT (id) DO NOTHING"
        )
    print(f"collision table {COLLISION_TABLE} created at {dsn}")


def clear_collision(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {COLLISION_TABLE}")
    print(f"collision table {COLLISION_TABLE} dropped at {dsn}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("action", choices=["setup", "collide", "clear-collision"])
    ap.add_argument("--dsn", default=DEFAULT_DSN)
    args = ap.parse_args()
    {"setup": setup, "collide": collide, "clear-collision": clear_collision}[args.action](args.dsn)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
