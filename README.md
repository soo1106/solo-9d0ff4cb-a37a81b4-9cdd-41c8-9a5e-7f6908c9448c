# 巡检日志 · 旧月分区维护与跨月换月

Flask + PostgreSQL 16 的维护页：旧月（已封账）分区从在线分区表摘出，
数据留在原库，可按月查阅；跨月时把旧数据卷的月份登记原子切换到新日历月，
创建并登记新月分区，当前月继续可查可写。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

首次启动自动建表并灌入内置的最近两个月数据（旧月 6 条、当前月 6 条；
月份以数据库 `current_date` 所在月为“当前月”，上一个月为“旧月”）。

## 旧数据卷跨月场景（本次修复的核心场景）

假设 `pgdata` 卷是在上一个月（如 2026-11）初始化的：登记里
`2026-10`（上上月）分区已经摘除为独立表，`2026-11` 仍登记为
`role='current'`，且当月还手工提交过若干记录。进入 2026-12 后，旧版页面
仍把 2026-11 显示为当月，提交记录会报
`no partition of relation "patrol_log" found for row ... (log_month) = (2026-12-01)`。

复现旧卷状态（栈已启动后，二选一）：

```bash
# 方式 A：直接灌入与旧卷一致的 SQL 快照（tests/legacy_volume.sql）
docker compose exec -T db psql -U patrol -d patrol -v ON_ERROR_STOP=1 \
  < tests/legacy_volume.sql

# 方式 B：用 Python 夹具（可额外注入换月故障）
pip install -r app/requirements.txt psycopg[binary]   # 或复用镜像环境
PYTHONPATH=app python tests/legacy_fixture.py setup \
  --dsn postgresql://patrol:patrol_pw@localhost:5432/patrol
```

随后打开页面：换月卡片会提示“待换月 2026-11 → 2026-12”。
`GET /` 与 `GET /api/status` 会先做一次幂等的自动收敛；也可以直接点
**“执行换月”** 或调用 `POST /month/rollover`（脚本用 `POST /api/rollover`）。
换月完成后：

- `2026-11` 置为 `role='old' / sealed=true`，`expected_rows` 固化为该分区
  **全部已入库记录数**（内置 6 条 + 当月手工 2 条 = 8），作为后续摘除核对基数；
- 新建并挂接 `patrol_log_2026_12`，写入 `role='current'` 登记；
- `2026-10` 的独立分区与登记原样保留，`/archive?month=2026-10` 仍可查阅。

### 换月失败与重试

换月是单事务 + 事务级咨询锁（`pg_advisory_xact_lock('patrol_month_rollover')`）：
封账、行数快照、建新分区、元数据切换要么全部提交，要么全部回滚。
失败时页面显示错误并提供 **“重试换月”**，`/api/rollover` 返回 503 与
`retryable:true`；上一次生效的 `current` 登记始终保留，可反复重试。

可这样实测失败重试（以名称冲突为例）：

```sql
-- 制造一个占用新月分区名的无关表
CREATE TABLE patrol_log_2026_12 (id integer PRIMARY KEY, blocker text);
```

此时点换月会得到明确错误（`分区名 patrol_log_2026_12 已被其他关系占用…`），
登记仍停在 2026-11；执行 `DROP TABLE patrol_log_2026_12;` 后重试即成功。
Python 夹具提供 `legacy_fixture.py collide / clear-collision`。

## 页面能力

- **月份换月卡片**：登记当前月 vs 数据库日历月、最近一次换月结果/错误、
  封账行数与新月分区；一键执行/重试换月。
- 开启 / 结束一笔在线表的长读事务（`SELECT count(*) FROM patrol_log` 后不提交）。
- 发起摘除：`ALTER TABLE patrol_log DETACH PARTITION <旧月分区> CONCURRENTLY`。
- 断开摘除会话：`pg_terminate_backend` 结束当前 `ALTER TABLE` 会话。
- 重试摘除：被中断的分区处于待摘除状态时改用 `... FINALIZE`；普通重试仍用 `CONCURRENTLY`。
- 全部月份登记表：列出所有月份的角色、封账、分区状态、实际/核对行数与查阅链接；
  更早摘除的月份可通过 `/archive?month=YYYY-MM` 直接从独立分区读取。
- 完成判定：以 `pg_inherits` 为准（分区存在、已不挂接、实际行数等于换月封账时
  固化的核对基数），不依赖线程或进程内标志，重启后依然正确。

## 关键设计

- **长读未结束也能换月**：`CREATE TABLE ... PARTITION OF` 需要父表
  AccessExclusiveLock，会排在长读事务的 AccessShareLock 后面（PG16 实测 2s
  `lock_timeout` 即超时）。换月改用“建同构独立表 +
  `ALTER TABLE ... ATTACH PARTITION`”，ATTACH 只需父表
  ShareUpdateExclusiveLock，与长读的 AccessShare 兼容；实测长读持有锁期间
  换月约 0.4s 完成，31 个并发请求（换月/状态/当前月查询/登记/归档查阅）全部 200。
- **同一套切换后的月份与分区**：`archive_months` 中唯一的 `role='current'`
  登记是月份的唯一事实来源；查询页、`/api/current`、`/log/insert`、摘除入口在
  执行前都先 `ensure_rollover()` 收敛，再读取登记。并发换月由咨询锁串行化，
  后来者在锁内重读并幂等跳过，因此月初并发查询与登记不会落到旧月或找不到分区。
- **封账核对计入全部已入库记录**：换月封账时直接 `count(*)` 该月分区
  （含样例与当月所有手工提交）并写入 `expected_rows`；摘除完成判定比较
  摘除后独立分区行数与该基数，因此当月有追加记录也能正确判定完成。
- `DETACH ... CONCURRENTLY` 一旦进入等待即置 `inhdetachpending=true`：
  在线表不再扫描旧月，但旧月分区本身仍可直查。
- 当前月的查询与写入只涉及当前月分区，不会被长读、挂起摘除或换月阻塞。
- 摘除被中断后留下 `inhdetachpending=true`；再执行 `CONCURRENTLY` 会报
  “already pending detach”，必须 `FINALIZE`。`FINALIZE` 需要旧月分区
  AccessExclusiveLock，若长读仍持锁会阻塞旧月直查，故页面要求先结束长读再重试。
- 旧月写入由 `BEFORE INSERT/UPDATE` 触发器按数据库日历月拒绝（实测
  `month 2026-11-15 is sealed ...`，SQLSTATE 23514），体现“已封账”。

## 为什么单 worker

长读事务的连接与摘除会话的线程句柄保存在进程内，因此 gunicorn 用
`--workers 1 --threads 8`（见 Dockerfile）；多 worker 会让两个进程各自看到
不同的长读/摘除状态。换月本身基于数据库事务与咨询锁，多进程也安全。

## 接口

| 路径 | 方法 | 说明 |
| --- | --- | --- |
| `GET /` | | 维护页（含换月卡片、全部月份、长读、摘除、当前月记录） |
| `GET /api/status` | | 月份状态（items/current/old/history）、换月状态、长读、摘除会话、完成判定 |
| `POST /month/rollover` | 表单 | 执行/重试换月，完成后重定向回首页并 flash |
| `POST /rollover` | 表单 | 同上别名 |
| `POST /api/rollover` / `POST /api/month/rollover` | JSON | 换月；失败返回 503 `{ok:false,retryable:true}` |
| `POST /reader/start` / `/reader/end` | 表单 | 开启/结束长读事务 |
| `POST /detach/start` / `/detach/disconnect` / `/detach/retry` | 表单 | 摘除、断开、重试 |
| `POST /log/insert` | 表单 | 按换月后的 current 登记写入当月记录 |
| `GET /archive?month=YYYY-MM` | | 按月原记录（页面，含月份导航） |
| `GET /api/archive?month=YYYY-MM` | | 按月原记录 JSON |
| `GET /api/current` | | 当前月记录 JSON（先收敛换月） |

## 实测脚本

- `tests/e2e_scenarios.py`：原有摘除全流程（长读→CONCURRENTLY 等待→断开→
  长读中拒绝 FINALIZE→结束长读→FINALIZE 完成）。
- `tests/legacy_fixture.py`：构造/故障注入旧数据卷状态（setup/collide/clear-collision）。
- `tests/rollover_scenarios.py`：`smoke` / `failure` / `concurrent` 三阶段
  断言（18 + 18 + 16 项全部通过）。
- `tests/legacy_volume.sql`：可直接灌入 Compose 数据库的旧卷快照。
- `tests/ROLLOVER_REPORT.md`：本次修复内容、实测结果与余项。
