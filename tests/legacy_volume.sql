-- Legacy data volume snapshot for the 2026-12 month-rollover scenario.
-- Simulates a pgdata volume left by the baseline app after the 2026-10
-- partition was detached and November was still registered as current
-- (6 seed rows + 2 records submitted during November = 8 rows).
-- Load into the compose database AFTER 'docker compose up' with:
--   docker compose exec -T db psql -U patrol -d patrol -v ON_ERROR_STOP=1 \
--     < tests/legacy_volume.sql
-- Then open http://localhost:8000 (GET / or /api/status auto-converges,
-- or click '执行换月' / POST /month/rollover).
BEGIN;
DROP TABLE IF EXISTS patrol_log CASCADE;
DROP TABLE IF EXISTS archive_months CASCADE;
DROP TABLE IF EXISTS patrol_log_2026_10 CASCADE;
DROP TABLE IF EXISTS patrol_log_2026_11 CASCADE;
DROP TABLE IF EXISTS patrol_log_2026_12 CASCADE;
CREATE TABLE patrol_log (
    id         bigserial,
    log_month  date NOT NULL,
    duty       text NOT NULL,
    shift      text NOT NULL,
    note       text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, log_month)
) PARTITION BY RANGE (log_month);
CREATE TABLE archive_months (
    month          date PRIMARY KEY,
    partition_name text NOT NULL UNIQUE,
    role           text NOT NULL CHECK (role IN ('old', 'current')),
    sealed         boolean NOT NULL,
    expected_rows  integer NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE patrol_log_2026_10 PARTITION OF patrol_log FOR VALUES FROM ('2026-10-01'::date) TO ('2026-11-01'::date);
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-10-01'::date, '甲班', '早班', '设备巡检正常，无告警。', '2026-10-01T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-10-02'::date, '乙班', '中班', '冷却水压力略低，已调整。', '2026-10-02T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-10-03'::date, '丙班', '夜班', '夜间巡检完成，记录完整。', '2026-10-03T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-10-04'::date, '丁班', '早班', '例行盘点完成，账实一致。', '2026-10-04T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-10-05'::date, '戊班', '中班', '发现一处阀门渗漏，已挂牌。', '2026-10-05T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-10-06'::date, '己班', '夜班', '交班记录已核对并签字。', '2026-10-06T08:00:00+00:00');
INSERT INTO archive_months (month, partition_name, role, sealed, expected_rows) VALUES ('2026-10-01'::date, 'patrol_log_2026_10', 'old', true, 6);
CREATE TABLE patrol_log_2026_11 PARTITION OF patrol_log FOR VALUES FROM ('2026-11-01'::date) TO ('2026-12-01'::date);
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-11-01'::date, '甲班', '早班', '设备巡检正常，无告警。', '2026-11-01T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-11-02'::date, '乙班', '中班', '冷却水压力略低，已调整。', '2026-11-02T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-11-03'::date, '丙班', '夜班', '夜间巡检完成，记录完整。', '2026-11-03T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-11-04'::date, '丁班', '早班', '例行盘点完成，账实一致。', '2026-11-04T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-11-05'::date, '戊班', '中班', '发现一处阀门渗漏，已挂牌。', '2026-11-05T08:00:00+00:00');
INSERT INTO patrol_log (log_month, duty, shift, note, created_at) VALUES ('2026-11-06'::date, '己班', '夜班', '交班记录已核对并签字。', '2026-11-06T08:00:00+00:00');
INSERT INTO archive_months (month, partition_name, role, sealed, expected_rows) VALUES ('2026-11-01'::date, 'patrol_log_2026_11', 'current', false, 6);
INSERT INTO patrol_log_2026_11 (log_month, duty, shift, note, created_at) VALUES ('2026-11-15'::date, '测试班', '早班', '十一月手工补录记录一', '2026-11-15 09:00+00'),('2026-11-20'::date, '测试班', '中班', '十一月手工补录记录二', '2026-11-20 14:30+00');
ALTER TABLE patrol_log DETACH PARTITION patrol_log_2026_10;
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
$fn$;
CREATE TRIGGER patrol_log_sealed_guard_trg
    BEFORE INSERT OR UPDATE ON patrol_log
    FOR EACH ROW EXECUTE FUNCTION patrol_log_sealed_guard();
COMMIT;
