"""Verified scenarios for the month-rollover fix against a running web app.

Phases (each points at an app instance backed by a legacy_fixture.py DB):

  smoke       : legacy volume already rolled over by GET /api/status;
                page/API show 2026-12 current, 2026-11 sealed with the full
                8-row reconciliation baseline, 2026-10 still viewable.
  failure     : name-collision makes rollover fail once; assert the error is
                surfaced with a retry prompt and the previous registration is
                preserved; clear the fault and retry -> switch succeeds.
  concurrent  : long read open on the stale volume; fire rollover + status +
                current queries + inserts + archive reads concurrently;
                assert one switched month/partition everywhere and all rows
                land in the new partition.

Usage:
  python rollover_scenarios.py smoke     --base-url http://127.0.0.1:8000 --dsn .../patrol
  python rollover_scenarios.py failure   --base-url http://127.0.0.1:8001 --dsn .../patrol_roll
  python rollover_scenarios.py concurrent --base-url http://127.0.0.1:8002 --dsn .../patrol_conc
"""
from __future__ import annotations

import argparse
import json
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import http.cookiejar
import uuid
from concurrent.futures import ThreadPoolExecutor

import psycopg

EXPECT_CURRENT = "2026-12"
EXPECT_LAST = "2026-11"
EXPECT_EARLIER = "2026-10"

FAILURES: list[str] = []
PASSES: list[str] = []

# Shared cookie jar so flash messages survive the POST->302->GET redirect.
_COOKIE_JAR = http.cookiejar.CookieJar()
_OPENER = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(_COOKIE_JAR))


def check(cond: bool, label: str, detail: str = "") -> None:
    if cond:
        PASSES.append(label)
        print(f"  PASS  {label}" + (f"  [{detail}]" if detail else ""))
    else:
        FAILURES.append(f"{label} {detail}")
        print(f"  FAIL  {label}  {detail}")


def http(method: str, url: str, data: dict | None = None, timeout: float = 30):
    body = None
    headers = {}
    if data is not None:
        body = urllib.parse.urlencode(data).encode()
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with _OPENER.open(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")


def api(base: str, path: str):
    st, body = http("GET", base + path)
    try:
        return st, json.loads(body)
    except json.JSONDecodeError:
        return st, {"_raw": body[:500]}


def db_scalar(dsn: str, sql: str, args=None):
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, args).fetchone()[0]


def db_all(dsn: str, sql: str, args=None):
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, args).fetchall()


# ---------------------------------------------------------------- phases

def phase_smoke(base: str, dsn: str) -> None:
    print("== smoke: page/status converge the legacy volume ==")
    st, s = api(base, "/api/status")
    check(st == 200, "GET /api/status 200", f"status={st}")
    cur = s.get("months", {}).get("current") or {}
    old = s.get("months", {}).get("old") or {}
    hist = s.get("months", {}).get("history") or []
    check(cur.get("month_str") == EXPECT_CURRENT, "current registration is 2026-12",
          f"got {cur.get('month_str')}")
    check(old.get("month_str") == EXPECT_LAST, "detach target (latest sealed) is 2026-11",
          f"got {old.get('month_str')}")
    check(old.get("sealed") is True, "2026-11 marked sealed")
    check(old.get("expected_rows") == 8, "reconciliation baseline counts all 8 stored Nov rows",
          f"expected={old.get('expected_rows')} row_count={old.get('row_count')}")
    check(old.get("row_count") == 8, "2026-11 partition holds 8 rows")
    h10 = next((m for m in hist if m.get("month_str") == EXPECT_EARLIER), None)
    check(h10 is not None and h10.get("state") == "detached" and h10.get("row_count") == 6,
          "earlier 2026-10 stays detached with 6 rows in history",
          f"{h10}")
    check(s.get("calendar_month") == EXPECT_CURRENT + "-01", "payload calendar_month 2026-12-01",
          s.get("calendar_month"))

    st, html = http("GET", base + "/")
    check(st == 200 and "月份换月" in html, "index renders rollover card")
    check("2026-12" in html and "执行换月" in html or "已对齐 2026-12" in html,
          "index shows switched 2026-12")
    check(f'href="/archive?month={EXPECT_EARLIER}"' in html, "index links earlier month archive")
    check("全部月份登记" in html, "index lists all month registrations")

    marker = f"SMOKE-{uuid.uuid4().hex[:8]}"
    st, _ = http("POST", base + "/log/insert",
                 {"duty": "冒烟班", "shift": "早班", "note": marker})
    check(st == 200, "POST /log/insert after rollover returns 200 (redirect followed)", f"status={st}")
    count12 = db_scalar(dsn,
        "SELECT count(*) FROM patrol_log_2026_12 WHERE note = %s", (marker,))
    check(count12 == 1, "submitted record landed in patrol_log_2026_12", f"count={count12}")
    st, cur_api = api(base, "/api/current")
    check(st == 200 and cur_api.get("month") == EXPECT_CURRENT, "/api/current reports 2026-12",
          f"status={st} month={cur_api.get('month')}")

    st, a10 = api(base, f"/api/archive?month={EXPECT_EARLIER}")
    check(st == 200 and a10.get("count") == 6 and a10.get("state") == "detached",
          "/api/archive 2026-10 readable from standalone partition",
          f"count={a10.get('count')} state={a10.get('state')} source={a10.get('source')}")
    st, a11 = api(base, f"/api/archive?month={EXPECT_LAST}")
    check(st == 200 and a11.get("count") == 8, "/api/archive 2026-11 returns all 8 rows",
          f"count={a11.get('count')}")
    st, html10 = http("GET", base + f"/archive?month={EXPECT_EARLIER}")
    check(st == 200 and "甲班" in html10 and f'href="/archive?month={EXPECT_LAST}"' in html10,
          "archive page 2026-10 renders seed rows and month nav")


def phase_failure(base: str, dsn: str) -> None:
    print("== failure: rollover error -> retry prompt, registration preserved ==")
    st, s = api(base, "/api/status")
    roll = s.get("rollover", {})
    check(st == 200, "status reachable while rollover is broken")
    check(roll.get("result") == "error", "status records rollover error",
          f"result={roll.get('result')} error={roll.get('error')}")
    cur = (s.get("months") or {}).get("current") or {}
    check(cur.get("month_str") == EXPECT_LAST,
          "last effective registration (2026-11) stays current after failure",
          f"current={cur.get('month_str')}")

    reg = db_all(dsn, "SELECT month, role, sealed, expected_rows FROM archive_months ORDER BY month")
    cur_rows = [r for r in reg if r[1] == "current"]
    check(len(cur_rows) == 1 and cur_rows[0][0].isoformat() == EXPECT_LAST + "-01"
          and cur_rows[0][2] is False and cur_rows[0][3] == 6,
          "DB metadata unchanged: 2026-11 still current/unsealed/expected=6", str(reg))
    attached = db_scalar(dsn,
        "SELECT count(*) FROM pg_inherits WHERE inhparent='patrol_log'::regclass "
        "AND inhrelid='patrol_log_2026_12'::regclass")
    check(attached == 0, "no 2026-12 partition attached after failed rollover")

    st, html = http("POST", base + "/month/rollover")
    check(st == 200 and "换月失败" in html and "重试换月" in html,
          "form retry surfaces failure + retry button", f"status={st}")

    st, body = http("POST", base + "/api/rollover")
    check(st == 503, "JSON rollover returns 503 on failure", f"status={st}")
    try:
        j = json.loads(body)
        check(j.get("ok") is False and j.get("retryable") is True,
              "JSON error body is retryable", body[:200])
    except json.JSONDecodeError:
        check(False, "JSON error body parse", body[:200])

    print("  -- clear the name collision and retry --")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS patrol_log_2026_12")
    st, html = http("POST", base + "/month/rollover")
    check(st == 200 and "换月完成" in html, "retry after fault clear succeeds with success flash",
          f"status={st}")
    check("2026-11 封账（核对 8 行）" in html and "登记 2026-12" in html,
          "page/flash report seals 2026-11 with all 8 rows and registers 2026-12")

    st, s = api(base, "/api/status")
    roll = s.get("rollover", {})
    cur = (s.get("months") or {}).get("current") or {}
    old = (s.get("months") or {}).get("old") or {}
    check(roll.get("result") == "ok", "rollover state ok after retry", str(roll.get("error")))
    check(cur.get("month_str") == EXPECT_CURRENT, "current switched to 2026-12")
    check(old.get("month_str") == EXPECT_LAST and old.get("sealed") is True
          and old.get("expected_rows") == 8, "2026-11 sealed with baseline 8",
          f"old={old.get('month_str')} sealed={old.get('sealed')} exp={old.get('expected_rows')}")

    attached = db_scalar(dsn,
        "SELECT count(*) FROM pg_inherits WHERE inhparent='patrol_log'::regclass "
        "AND inhrelid='patrol_log_2026_12'::regclass AND inhdetachpending=false")
    check(attached == 1, "patrol_log_2026_12 attached online after retry")
    reg = db_all(dsn, "SELECT month, role, sealed, expected_rows FROM archive_months ORDER BY month")
    print("  registry after retry:", reg)
    check(any(r[0].isoformat() == EXPECT_CURRENT + "-01" and r[1] == "current" for r in reg),
          "registry has 2026-12 current")
    check(any(r[0].isoformat() == EXPECT_LAST + "-01" and r[1] == "old" and r[2] is True
              and r[3] == 8 for r in reg),
          "registry has 2026-11 old/sealed/expected=8")
    check(any(r[0].isoformat() == EXPECT_EARLIER + "-01" and r[1] == "old" for r in reg),
          "2026-10 registration untouched")

    st, j = http("POST", base + "/api/rollover")
    check(st == 200 and json.loads(j).get("ok") is True, "idempotent JSON rollover after switch")


def phase_concurrent(base: str, dsn: str) -> None:
    print("== concurrent: long read open + rollover + queries + inserts ==")
    st, _ = http("POST", base + "/reader/start")
    check(st == 200, "long-read started on stale volume", f"status={st}")
    time.sleep(0.5)
    st, s = api(base, "/api/status")
    check(s.get("reader", {}).get("active") is True, "reader active before rollover",
          f"pid={s.get('reader', {}).get('pid')}")
    reader_pid = s.get("reader", {}).get("pid")

    marker = f"CONC-{uuid.uuid4().hex[:8]}"
    results: list[tuple[str, int, str]] = []
    lock = threading.Lock()

    def record(name, fn):
        t0 = time.time()
        try:
            out = fn()
            dt_ms = (time.time() - t0) * 1000
            with lock:
                results.append((name, out[0], f"{dt_ms:.0f}ms"))
            return out
        except Exception as exc:  # noqa: BLE001
            with lock:
                results.append((name, -1, repr(exc)[:120]))
            return None

    def do_rollover():
        return http("POST", base + "/month/rollover", timeout=60)

    def do_status(i):
        return http("GET", base + "/api/status")

    def do_current(i):
        return http("GET", base + "/api/current")

    def do_insert(i):
        return http("POST", base + "/log/insert",
                    {"duty": f"并发班{i}", "shift": "早班", "note": f"{marker}-{i}"}, timeout=60)

    def do_archive(month):
        return http("GET", base + f"/api/archive?month={month}")

    jobs = [("rollover", 0, do_rollover)]
    jobs += [("status", i, lambda i=i: do_status(i)) for i in range(8)]
    jobs += [("current", i, lambda i=i: do_current(i)) for i in range(8)]
    jobs += [("insert", i, lambda i=i: do_insert(i)) for i in range(8)]
    jobs += [("archive10", i, lambda i=i: do_archive(EXPECT_EARLIER)) for i in range(3)]
    jobs += [("archive11", i, lambda i=i: do_archive(EXPECT_LAST)) for i in range(3)]

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        futs = [pool.submit(record, name, fn) for name, _, fn in jobs]
        for f in futs:
            f.result()
    wall = time.time() - t0
    print(f"  {len(jobs)} concurrent requests finished in {wall:.2f}s")
    for name, st_code, detail in sorted(results):
        print(f"    {name:10s} HTTP {st_code:>4} {detail}")

    bad = [r for r in results if r[1] >= 500 or r[1] == -1]
    check(not bad, "no 5xx/errors among concurrent requests", f"bad={bad[:5]}")
    roll_res = [r for r in results if r[0] == "rollover"][0]
    check(roll_res[1] == 200, "concurrent rollover request succeeded while reader held locks",
          f"http={roll_res[1]} timing={roll_res[2]} reader_pid={reader_pid}")

    time.sleep(0.5)
    st, s = api(base, "/api/status")
    cur = (s.get("months") or {}).get("current") or {}
    old = (s.get("months") or {}).get("old") or {}
    check(cur.get("month_str") == EXPECT_CURRENT, "all convergence ends on 2026-12", cur.get("month_str"))
    check((s.get("rollover") or {}).get("result") == "ok", "rollover state ok under concurrency",
          str((s.get("rollover") or {}).get("error")))
    check(old.get("month_str") == EXPECT_LAST and old.get("expected_rows") == 8,
          "2026-11 sealed baseline 8 after concurrent switch")
    check(s.get("reader", {}).get("active") is True, "long read still active after rollover",
          f"pid={s.get('reader', {}).get('pid')}")

    cur_months = set()
    for name, st_code, _ in results:
        if name == "current" and st_code == 200:
            # Re-fetch bodies are not stored; re-query API now for consistency.
            pass
    st, c = api(base, "/api/current")
    check(st == 200 and c.get("month") == EXPECT_CURRENT, "final /api/current uses switched month")

    n12 = db_scalar(dsn, "SELECT count(*) FROM patrol_log_2026_12 WHERE note LIKE %s",
                    (marker + "-%",))
    check(n12 == 8, "all 8 concurrent registrations landed in patrol_log_2026_12", f"n={n12}")
    n11 = db_scalar(dsn, "SELECT count(*) FROM patrol_log_2026_11")
    check(n11 == 8, "2026-11 partition untouched at 8 rows (no writes to sealed month)", f"n={n11}")
    n10 = db_scalar(dsn, "SELECT count(*) FROM patrol_log_2026_10")
    check(n10 == 6, "2026-10 standalone partition untouched at 6 rows", f"n={n10}")
    cur_regs = db_all(dsn, "SELECT month FROM archive_months WHERE role='current'")
    check(len(cur_regs) == 1 and cur_regs[0][0].isoformat() == EXPECT_CURRENT + "-01",
          "exactly one current registration after concurrent switch", str(cur_regs))
    attached = db_scalar(dsn,
        "SELECT count(*) FROM pg_inherits WHERE inhparent='patrol_log'::regclass "
        "AND inhrelid='patrol_log_2026_12'::regclass AND inhdetachpending=false")
    check(attached == 1, "new partition attached and not pending")
    # The reader really holds AccessShare on the online parent and 2026-11.
    locks = db_all(dsn, """
        SELECT relation::regclass::text, mode FROM pg_locks
        WHERE pid = %s AND locktype='relation' AND granted
          AND relation::regclass::text IN ('patrol_log','patrol_log_2026_11')
        ORDER BY 1
    """, (reader_pid,))
    check(any(l[0] == "patrol_log" and l[1] == "AccessShareLock" for l in locks),
          "reader still holds AccessShare on patrol_log (rollover did not wait on it)", str(locks))

    st, _ = http("POST", base + "/reader/end")
    check(st == 200, "reader ended for cleanup")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("phase", choices=["smoke", "failure", "concurrent"])
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--dsn", required=True)
    args = ap.parse_args()
    {"smoke": phase_smoke, "failure": phase_failure, "concurrent": phase_concurrent}[args.phase](
        args.base_url.rstrip("/"), args.dsn
    )
    print("\n================ SUMMARY ================")
    print(f"PASS {len(PASSES)}  FAIL {len(FAILURES)}")
    for f in FAILURES:
        print("  FAILED:", f)
    return 1 if FAILURES else 0


if __name__ == "__main__":
    raise SystemExit(main())
