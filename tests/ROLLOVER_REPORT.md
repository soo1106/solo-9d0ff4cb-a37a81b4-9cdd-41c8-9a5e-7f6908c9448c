# 跨月换月修复 · 实测报告（ROLLOVER_REPORT）

日期：2026-12-07（沙箱系统时钟与任务场景一致：`current_date = 2026-12-07`）
范围：沿用旧 `pgdata` 卷进入 2026-12 后的换月；上上月（2026-10）分区已摘除；
长读未结束时换月；月初并发查询/登记一致性；刚过去月份封账与全量行数核对；
更早月份按月查阅；换月失败提示与重试、保留上次登记。

---

## 1. 修复前问题复现（基线代码，HEAD `be08aca`）

用与生产同构的旧卷夹具（见 `legacy_fixture.py` / `legacy_volume.sql`）构造：

- `archive_months`：`2026-10 = old/sealed/expected 6`，其分区
  `patrol_log_2026_10` **已 DETACH**（独立表，6 行）；
- `2026-11 = current/未封账/expected 6`，分区挂接在线表，内含内置 6 条 +
  当月手工补录 2 条 = **8 行**；
- 不存在 `2026-12` 分区。

在真实 PostgreSQL 16.2 + 基线 gunicorn（同 Dockerfile 参数）上实测：

| 现象 | 实测 |
| --- | --- |
| `GET /api/status` | `months.old = 2026-10 detached 6/6 completed=true`；`months.current = 2026-11 online rows=8 expected=6`（字典按 role 折叠，多个 old 互相覆盖） |
| `GET /` | 页面标题卡仍渲染 **“当前月 · 2026-11”**、“当前月记录 · 2026-11” |
| `POST /log/insert` | **HTTP 500**；gunicorn 日志：`psycopg.errors.CheckViolation: no partition of relation "patrol_log" found for row`，`DETAIL: Partition key of the failing row contains (log_month) = (2026-12-01).` |

根因：基线只有“初始化时按当时 `current_date` 播种两个月”和“摘除旧月”两条路径，
**没有任何换月/月份登记推进逻辑**；`get_months()` 以 `role` 为字典键，
无法表达多个历史月；写入月份直接取数据库 `current_date`，而新月分区不存在。

## 2. 修复内容

### `app/db.py`（纯新增，+254 行）

- `next_month()` / `month_bounds()`：统一月份边界。
- `RolloverError`：换月不可完成时抛出（事务回滚，登记不变）。
- `list_months()` / `get_current_registration()` / `calendar_month()`：
  月份登记的唯一读取入口；`role='current'` 是当前月的事实来源。
- `create_month_partition_online()`：**锁安全的建分区路径**。
  先查 `to_regclass` 与 `pg_inherits`：同名关系若已是本父表分区则幂等返回；
  若被无关表占用则抛清晰错误。否则 `CREATE TABLE <p> (同构结构+主键)` 后
  `ALTER TABLE patrol_log ATTACH PARTITION <p> FOR VALUES ...`。
- `rollover_to_calendar()` / `_rollover_in_transaction()`：
  独立连接、`autocommit=False`，先取
  `pg_advisory_xact_lock(hashtext('patrol_month_rollover'))`，重读登记后：
  1. 登记 current 已等于日历月 → 校验分区存在且挂接，幂等返回；
  2. 登记晚于日历月 → 不回退、不改数据；
  3. 否则逐月推进（支持跨多月缺口）：对刚过去月份**直接 `count(*)` 其分区**
     得到全部已入库行数 → 锁安全建立新月分区并 ATTACH →
     `UPDATE archive_months SET role='old', sealed=true, expected_rows=<全量行数>`
     （`WHERE month=? AND role='current'`）→ upsert 新月 `role='current'` 登记。
  任何异常 `rollback()` 并关闭连接后抛出——**上一次生效的 current 登记原样保留**。

### `app/app.py`（+221/-13）

- 新增进程内 `ROLLOVER` 状态（running/result/error/report/时间戳）与
  `execute_rollover()` / `ensure_rollover()`（只读快路径 + 锁定切换）/
  `auto_rollover_capture()`（只读页面 best-effort，不抛 500）。
- `_months_view()` 改为返回 `{items, current, old(最近封账月=摘除目标), history(更早封账月)}`；
  JSON 仍保留 `months.old` / `months.current` 键，**原 `e2e_scenarios.py` 无需改动即可运行**。
- `_status_payload()` 先做一次自动收敛，并输出 `rollover` 与 `calendar_month`。
- 新路由：`POST /month/rollover`（表单，flash + 重定向）、别名 `POST /rollover`、
  `POST /api/rollover` 与 `POST /api/month/rollover`（JSON；失败 503
  `{ok:false,retryable:true}`）。
- `/log/insert`：先 `ensure_rollover()`，失败则 flash 提示重试且不写入；
  成功后**用登记的 current 月份**作为 `log_month` 插入（不再直接用 `current_date`）。
- `/api/current` 先收敛；失败返回 503 retryable。
- `/detach/start`、`/detach/retry` 入口先收敛换月，确保摘除目标是“刚过去的月份”
  而不是更早的已摘除月。
- `/archive` 注入全部月份导航；404 提示可用月份。

### 模板

- `templates/index.html`：新增顶部**“月份换月”卡片**（登记月 vs 日历月、
  待换月/成功/失败状态标签、最近换月步骤与封账行数、错误框、
  “执行换月 / 重试换月”按钮、机制说明）；主双卡片改为 `old`(最近封账目标)
  与 `current`，行数展示“实际/核对基数 + 核对一致”；新增**“全部月份登记”表**
  （含 2026-10 等更早历史月的状态、行数、查阅链接）；摘除卡片文案改为
  “与换月封账时固化的核对基数一致”。
- `templates/archive.html`：新增按月导航条（所有登记月份，带状态标签）。
- `README.md`：重写，补充旧卷复现、换月设计/接口/脚本说明。

### 测试与夹具（新增 `tests/`）

- `legacy_fixture.py`：`setup / collide / clear-collision`，用与 `app/db.py`
  相同的种子数据构造/清理旧卷与换月故障；DSN 可用 `--dsn` 或 `DATABASE_URL`，
  默认指向 Compose 的 `postgresql://patrol:patrol_pw@db:5432/patrol`。
- `legacy_volume.sql`：可直接
  `docker compose exec -T db psql -U patrol -d patrol < tests/legacy_volume.sql`
  灌入的旧卷快照（已用 psql 以 patrol 角色实测加载成功）。
- `rollover_scenarios.py`：`smoke`（18 断言）、`failure`（18）、
  `concurrent`（16）三阶段 HTTP+DB 断言。
- 原 `e2e_scenarios.py` 保持不变并回归通过。

## 3. 关键锁行为实测（决定实现方式）

在 PG 16.2 上复现应用长读（事务内 `SELECT count(*) FROM patrol_log` 不提交，
持有父表与各分区 AccessShareLock）：

| DDL（长读持有期间） | 结果 |
| --- | --- |
| `CREATE TABLE x_2026_12 PARTITION OF patrol_log FOR VALUES ...` + `lock_timeout=2s` | **2.00s 后失败** `LockNotAvailable: canceling statement due to lock timeout`（需父表 AccessExclusiveLock，排队在长读之后） |
| `CREATE TABLE x_2026_12b (同构, PK)` 然后 `ALTER TABLE patrol_log ATTACH PARTITION x_2026_12b FOR VALUES ...` | CREATE 0.01s、ATTACH 0.00s 均成功（ATTACH 仅需父表 ShareUpdateExclusiveLock，与 AccessShare 兼容），`pg_inherits` 显示已挂接 |

因此换月采用 CREATE+ATTACH 路径，满足“长读未结束也能完成换月和新月登记”。

## 4. 实测结果（真实 PostgreSQL 16.2 + 锁定版本依赖 + gunicorn 单 worker/8 线程）

> 本沙箱**没有 Docker 命令/守护进程/socket，也无 root 与可用的用户命名空间**
> （`unshare -U` Operation not permitted），无法在容器内执行 `docker compose up`；
> 上一版 `tests/RESULTS.md` 也记录了同样限制。本次在 `/tmp/rolltest` 用
> pgserver 0.1.4 自带的 **PostgreSQL 16.2** 二进制起真实集群（127.0.0.1:5439），
> 以与 `app/requirements.txt` 完全相同的 Flask 3.1.3 / gunicorn 23.0.0 /
> psycopg 3.3.9 启动 gunicorn，参数与 Dockerfile CMD 一致
> （`--workers 1 --threads 8 --timeout 60 --graceful-timeout 20 app:app`），
> 对四份独立旧卷数据库分别验证。Compose YAML 与 Dockerfile 已做解析/逐项核对。

### 4.1 `smoke`（:8003 / `patrol_final`，最终交付代码）—— 18/18 PASS

- `GET /api/status`：`current=2026-12`、`old=2026-11 sealed=true expected=8 row_count=8`；
  `history` 含 `2026-10 state=detached row_count=6`；`calendar_month=2026-12-01`。
- `GET /` 200：含“月份换月”卡片、切换后 2026-12、`/archive?month=2026-10` 链接、
  “全部月份登记”；重启实例后标签正确显示 **“已对齐 2026-12”**（从目录/登记恢复，
  不依赖进程内换月状态）。
- `POST /log/insert`（唯一标记）→ 200，DB 中该记录落在
  `patrol_log_2026_12`；`/api/current` 返回 `month=2026-12`。
- `/api/archive?month=2026-10`：count=6、state=detached、source=detached-partition；
  `?month=2026-11`：count=8；`/archive?month=2026-10` 页面含甲乙丙丁戊己班与月份导航。

### 4.2 `failure`（:8001 / `patrol_roll`，预置 `patrol_log_2026_12` 冲突表）—— 18/18 PASS

- 故障期 `GET /api/status` 200 且 `rollover.result=error`，错误为
  `RolloverError: 分区名 patrol_log_2026_12 已被其他关系占用，无法挂接为 2026-12 月分区；…请移除或改名该表后重试换月`；
  `months.current` 仍为 **2026-11**。
- DB 元数据未变：`[(2026-10,'old',True,6), (2026-11,'current',False,6)]`；
  `pg_inherits` 中无 2026-12 挂接。
- 表单 `POST /month/rollover` 返回页面含“换月失败”和“重试换月”按钮；
  `POST /api/rollover` → **HTTP 503** 且 body `ok=false,retryable=true`。
- `DROP TABLE patrol_log_2026_12` 后再次表单重试 → 页面含
  **“换月完成：2026-11 封账（核对 8 行），登记 2026-12 分区 patrol_log_2026_12”**。
- 切换后登记：
  `[(2026-10,'old',True,6), (2026-11,'old',True,8), (2026-12,'current',False,0)]`；
  `patrol_log_2026_12` 已挂接且 `inhdetachpending=false`；2026-10 登记未受影响；
  再次 `POST /api/rollover` 幂等返回 `ok=true, switched=false`。

### 4.3 `concurrent`（:8002 / `patrol_conc`，先开长读再并发）—— 16/16 PASS

- 先 `POST /reader/start`（后端 PID 832），状态确认 reader 持有事务；
  随后用线程池同时发出 **31 个请求**：1×`POST /month/rollover`、8×`/api/status`、
  8×`/api/current`、8×`POST /log/insert`（不同班组+唯一标记）、
  3×`/api/archive?month=2026-10`、3×`?month=2026-11`。
- 结果：**全部 HTTP 200，无 5xx**，总耗时 0.51s；换月请求 441ms 成功。
- 换月后最终状态：`current=2026-12`、`rollover.result=ok`、`old=2026-11 expected=8`；
  **长读仍 active（PID 832）**；`pg_locks` 实测该 PID 仍持有
  `patrol_log` 与 `patrol_log_2026_11` 的 `AccessShareLock`——证明换月没有等待长读。
- 一致性核对：8 条并发登记全部在 `patrol_log_2026_12`（`note LIKE 'CONC-<uuid>-%'` = 8）；
  `patrol_log_2026_11` 仍为 8 行、`patrol_log_2026_10` 仍为 6 行；
  `archive_months` 中恰好一个 current = 2026-12-01；新分区已挂接。
- 结束长读，清理完成。

### 4.4 原摘除全流程回归（`tests/e2e_scenarios.py` 对 :8000 / `patrol`）—— 符合预期

换月后的旧月目标即 2026-11（8 行 = 封账基数 8）。原脚本完整跑通：

1. 初始 `old=online rows=8 expected=8 completed=false`；归档 2026-11 含甲班。
2. 开长读（PID 969）；`/api/current` 正常；长读期间写入当前月 0→1。
3. `POST /detach/start` CONCURRENTLY：2s 后 `old=pending`、摘除会话 PID 985
   `wait_event=virtualxid`、`blocked_by=[969]`；归档 2026-11 直查 8 行
   （source=detached-partition）；等待期间再写当前月 1→2。
4. `POST /detach/disconnect`：会话被终止（线程记录
   `AdminShutdown: terminating connection due to administrator command`），
   分区仍 `pending`；归档仍 8 行 state=pending。
5. 长读未结束时 `POST /detach/retry`：被页面规则拒绝（提示先结束长读），未发起 FINALIZE。
6. `POST /reader/end` → `POST /detach/retry` 自动走 FINALIZE，约 1s 成功：
   `old=detached rows=8`、**`completed=true`**；`/api/archive?month=2026-11`
   count=8 state=detached；首页含“已完成”标签；当前月 2026-12 共 2 行。

### 4.5 封账触发器与 SQL 夹具

- 在 `patrol_conc`（2026-11 仍挂接）经父表尝试写入 2026-11：
  `psycopg.errors.CheckViolation: month 2026-11-15 is sealed; only the current month accepts writes`
  （SQLSTATE 23514）。
- 换月用 ATTACH 新建的 `patrol_log_2026_12` 自动继承了父表的
  `patrol_log_sealed_guard_trg`（`pg_trigger` 可见），为下一轮封账做好准备。
- `tests/legacy_volume.sql` 以 `patrol` 角色经 psql `-v ON_ERROR_STOP=1` 加载成功，
  登记/行数/摘除状态与 Python 夹具一致。
- 三个固定实例日志中 `Traceback/ERROR` 计数均为 0（故障路径的异常均被路由/状态机
  捕获并转化为页面提示与 503 响应）。

## 5. Docker Compose 交付方式（在有 Docker 的机器上复跑）

```bash
cd /workspace
docker compose up --build -d          # 构建镜像并启动 db(postgres:16)+web(:8000)
# 等 web 健康后，灌入“旧数据卷”状态（模拟沿用旧 pgdata 进入 2026-12）：
docker compose exec -T db psql -U patrol -d patrol -v ON_ERROR_STOP=1 \
  < tests/legacy_volume.sql
# 浏览器打开 http://localhost:8000 ：
#   1) 看到“待换月 2026-11 → 2026-12”卡片；
#   2) （可选）先点“开启长读事务”，再点“执行换月”——长读不阻塞换月；
#   3) 换月后页面显示“已对齐 2026-12”，2026-11 卡片为已封账/核对 8/8；
#   4) 在“当前月”表单提交巡检记录，应成功进入 patrol_log_2026_12；
#   5) 在“全部月份登记”点 2026-10/2026-11 查阅原记录；
#   6) 可继续用原摘除按钮验证 CONCURRENTLY→断开→结束长读→重试 FINALIZE。
# 失败重试演示：
docker compose exec -T db psql -U patrol -d patrol -c \
  "CREATE TABLE patrol_log_2026_12 (id int PRIMARY KEY, blocker text);"
# 点“重试换月”看到明确报错且登记仍为 2026-11；然后：
docker compose exec -T db psql -U patrol -d patrol -c "DROP TABLE patrol_log_2026_12;"
# 再点“重试换月”即成功。
# 脚本化回归（宿主机有 Python+psycopg 时）：
BASE_URL=http://localhost:8000 python tests/e2e_scenarios.py
```

Compose 配置已用 YAML 解析核对（services=db/web，`postgres:16`，
`8000:8000`，命名卷 `pgdata`），Dockerfile 关键指令
（`python:3.12-slim`、`COPY requirements.txt`、`COPY app/ .`、
gunicorn 单 worker/8 线程 `app:app`）逐项核对无误；本次改动只涉及
`app/` 内 Python/模板与 `tests/`、`README.md`，未新增依赖。

## 6. 交付前核对

- `python3 -m py_compile` 覆盖 `app/db.py`、`app/app.py`、两个新测试脚本：全部通过；
  应用在 gunicorn 下实际导入、路由注册（`/month/rollover`、`/rollover`、
  `/api/rollover`、`/api/month/rollover`）与 Jinja 渲染均经 HTTP 实测。
- 与基线（`git show HEAD:app/...` 解出的 `/tmp/rolltest/baseline/app`）逐文件 diff：
  `app.py +221/-13`、`db.py +254/-0`、`index.html +120/-17`、
  `archive.html +11/-1`；未改动 `docker-compose.yml`、`Dockerfile`、
  `requirements.txt`（无需新依赖）。
- 三阶段断言合计 **52 项全部 PASS**（18+18+16），原 e2e 场景回归通过，
  修复前 500 已复现并在修复后消除。
- 测试产生的 `__pycache__` 已清理（`.gitignore`/`.dockerignore` 本就忽略）。
- 未执行 git commit（用户未要求）；工作区文件即为交付内容。

## 7. 余项 / 未验证

1. **本沙箱无 Docker 守护进程且无 root/用户命名空间**，`docker compose up --build`
   未在本机实际执行；已用同版本真实 PostgreSQL 16.2 + 同版本 Python 依赖 +
   与 Dockerfile 相同的 gunicorn 参数完成等价实测，并静态核对 Compose/Dockerfile。
   需在具备 Docker 的环境按第 5 节命令复跑一次（预期与本地实测一致）。
2. 长读连接与摘除线程句柄仍在单 gunicorn worker 进程内（沿用原架构与 README
   “为什么单 worker”说明）；换月本身基于数据库事务+咨询锁，多进程安全，
   但长读/摘除的进程内状态若要多副本部署，仍需改为数据库侧会话跟踪
   （原 `tests/RESULTS.md` 已列此余项）。
3. 夹具/SQL 快照固定在任务时钟 2026-12 场景（月份常量 2026-10/11/12，
   与环境日期及 `e2e_scenarios.py` 硬编码的 2026-11 一致）；应用逻辑全部由
   数据库 `current_date` 驱动，换其他日期时用 `legacy_fixture.py` 调整常量即可。
4. 沙箱无浏览器/截图工具，页面以 HTTP 状态码、HTML 关键文案断言和真实渲染
   （gunicorn + Jinja）验证，未做视觉截图；CSS 仅新增少量复用样式，未改动原有布局。
5. 换月当前实现一次推进一个月、支持多月缺口循环；若未来允许一次跨很多月，
   每个缺失月都会创建空分区并登记（本任务场景仅跨一个月，已充分覆盖）。
