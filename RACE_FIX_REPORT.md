# 退役分片漏计修复报告（迟到上报 / 查询撞移库 / 切流失败）

- 日期：2026-12-04
- 范围：`drill/retirement.py`、`drill/web.py`、`drill/templates/index.html`、新增 `scripts/race_test.py`、`README.md`
- 基线：仓库初始提交 `e3137ad`（工作区代码与该提交中的交付文件逐字节一致，73 项原自测在修复前即可全绿——缺陷是原确定性用例未覆盖的竞态窗口）

## 一、任务要求与结论

任务要求修好两种漏计：

1. **退役库移走时，总量查询读完一片后可能漏掉另一片**；
2. **上报可能在切流前选中旧库，等合并完才落账，回执成功却查不到这笔增量**。

并保证：查询时“发起查询前已入账的字节算全、每笔只算一次、移库重启后仍可查”；
旧库请求未结束时保留入口仍能完成新上报；切流失败后恢复双分片读写、已确认字节可查；
用现有 Docker Compose 方式启动并在原演练页完成上报/查询/移库；自测三类交错并写清结果与未完成项。

**结论：两类漏计的协调缺口已修复，新增 86 项竞态断言全部通过，原有 73 项断言无回归；
原演练页在真实服务上完成全流程点击/API 验证（jsdom 13/13、0 页面错误，在线冒烟 9/9）。**
本沙箱无 Docker（无 CLI/daemon/socket、非 root），未能实际 `docker compose up --build`，
已用与 Dockerfile `CMD` 完全相同的 `python -m drill.server` + Compose 同款环境变量与
`./data` 绑定目录等价验证（详见第六节）。

## 二、缺陷根因与复现

### 缺陷 2（迟到上报）：路由决策与写入、合并之间没有在途协调

原流程中 `POST /api/report` 先调用 `RetirementManager.route_report()` 决定物理分片，
**之后**才在 `web.py` 里执行 `ShardDB.insert()`；而切换线程在固定的 drain 睡眠结束后
立即 `merge_from(target → retained)`。两者之间没有任何“旧库上还有已路由未提交写入”的
同步点。于是存在如下确定交错：

1. 上报 R（入口 A，policy=normal）在退役仍处 paused/dual 时调用 `route_report`，
   看到 `mode=dual` → 决定写旧库 `shard_a` 并返回（HTTP 处理线程随后才开始 INSERT）；
2. 值班员/测试立即 `resume`，切换线程 drain（可配 0ms）→ 合并 A→B 并提交 →
   模式置 `retired` → 操作 completed；
3. R 的 INSERT 此时才把行提交进 `shard_a.db`（被线程调度/SQLite 锁排队延迟），
   不在合并的 `SELECT` 快照内；
4. 切流后 `/api/totals` 经 `readable_shard_names()` 只读保留库 B → R 的字节永久缺失；
   R 的 HTTP 响应却是 201 `committed:true`（“回执成功却查不到”）；
5. 随后 detach 把含 R 的 `shard_a.db` 移入 `retired/`，重启后仍只读 B → 永久漏计。

**确定性复现（修复前）**：`/tmp/drill-race/inproc.py` 以真实 `create_app` 驱动，
在 `route_report` 后用事件卡住写入、先跑完切换再放行：

```
[report thread] routed to a via home; simulating slow handler before INSERT ...
switch terminal: completed merge= {'source_events': 1, 'inserted': 1}
[report thread] insert outcome=inserted
readable names: ('b',)
authoritative bucket: {'total_bytes': 100, 'unique_events': 1, ...}   # 应为 877/2
physical A rows: ['base', 'late-after-merge']
physical B rows: ['base']
INPROC-A BUG REPRODUCED (late write missing from authority)
```

HTTP 级确定性复现见 `scripts/race_test.py` 的 `race_late_report`：测试在
`shard_a.db` 上持有 `BEGIN IMMEDIATE` 写锁，把已路由到 A 的真实 HTTP 上报卡在
INSERT 上。修复前用同一脚本对 pristine HEAD 运行，late-report 场景 **5 项失败**：

```
FAIL  排空 A 在途写入期间，保留入口 B 的切换中上报 333 照常写 B（9449ms）
FAIL  释放锁前切换停在排空/合并阶段（phase=failed）
FAIL  迟到上报在锁释放后提交并收到成功回执（status=500 ...）
FAIL  排空迟到写入后切换完成（phase=failed, error=切换过程发生未预期错误：OperationalError: database is locked）
[late-report] 通过 3 项，失败 5 项
```

即旧代码在该交错下要么让合并撞上未排空的写锁而整体回滚、迟到请求 500，
要么（无外部锁的自然调度）静默漏并——两种表现都是“已确认增量查不到”。

### 缺陷 1（查询撞移库）：跨片读取与文件移走之间没有读/移库协调

原实现里 `/api/totals` 不经过任何协调锁：`readable_shard_names()` 读一次控制面后，
`federated_totals()` 顺序对各片执行 `ShardDB.all_rows()`，而 `detach()` 在状态校验后
直接 `shutil.move` 目标库文件。已有的“合并提交后才切 retired、retired 只读保留库”
设计在**常规时序**下能挡住大部分碰撞（我用 10+ 轮、每轮数百~数千次查询的压力测试，
修复前也未观测到自然短少；Linux 下同文件系统 `rename` 与已打开 fd 使读者继续读旧 inode）。
但协调缺口客观存在：

- 一条在 switching/dual 窗口发起、拿到 `(a,b)` 两片名单的慢查询，其读取可能与
  稍后手动触发的 detach 重叠；`all_rows()` 的 `if not self.path.exists(): return []`
  会把“正在被移走/已移走”的目标片静默当作空片；`exists()` 与 `sqlite3.connect()`
  之间还存在 TOCTOU 窗口（connect 可能在原路径新建空库）；
- `/api/state` 每 1.5s 轮询 `shard.stats()`，同样可能在移库瞬间对旧路径
  `exists()→connect()`，造成“A 已移走却又出现 0 事件空库”的状态抖动；
- 该缺口与缺陷 2 叠加时，被漏并的旧库迟到行正是移库后永远查不到的那部分。

强制交错实验（`/tmp/drill-race/inproc_q.py`，在 `all_rows` 的 exists→connect 间隙
停车再 detach）证实：陈旧的两片读取在 A 被移走后拿到 0 行；本次因合并副本已在 B
而总量侥幸完整，但这依赖“合并是完整超集”——而缺陷 2 恰好破坏这个前提。

### 附带发现：原演练页表单的原生校验陷阱

用 jsdom 31 加载真实页面做点击冒烟时发现：上报表单内的 `#wait-timeout` 为
`min="50" max="30000" step="100" value="4000"`。按 HTML 步长基准规则（指定 min 时
步长基准为 min），合法值网格是 `50 + n·100`，4000 不在网格上
（jsdom 实测 `checkValidity()=false`，`step="50"` 或 `step="1"` 时合法）。
这会让真实浏览器在提交**整个上报表单**（无论选哪种策略）时被原生校验拦截、
根本发不出 `/api/report`。已把 `step` 改为 `50`（4000 = 50 + 79×50，合法；
后端本就把 `wait_timeout_ms` 夹在 [50,30000]）。

## 三、修复内容

### 1. 在途写令牌 + 合并前排空（只排目标片）—— `drill/retirement.py`

- 新增 `WriteTicket`（`drill/retirement.py:87`）：一次上报对某物理分片的在途写令牌；
  `release()` 在 `manager.cond` 临界区内递减该分片计数并 `notify_all()`，幂等。
- `RetirementManager._inflight_writes`（`drill/retirement.py:131`）按分片计数；
  `route_report()` 现在返回 `(shard_name, route_meta, ticket)`，并且**令牌登记与路由
  决策在同一把 `cond` 临界区内**（`drill/retirement.py:194` 起的所有返回分支）：
  - dual/paused → 登记到入口本库；
  - switching 下非目标入口（保留入口）→ 登记到本库；
  - redirect / 短等成功 → 登记到保留库；短等失败回滚 → 登记回目标本库；
  - 短等超时抛 `SwitchBusy`（503）时不发令牌、不计数（维持“未入账不计”）。
  这保证“resume 把模式翻成 switching”之前通过 dual 分支决定写旧库的请求一定已被计数，
  排空屏障不可能漏掉它们。
- 新增 `_drain_target_writes(target, op_id, timeout_s=30)`（`drill/retirement.py:497`）：
  切换 worker 在 drain 窗口与故障点检查之后、**置 merging / 执行 merge 之前**调用
  （`drill/retirement.py:540`），等待目标分片令牌归零；每 100ms 醒来并检查中止事件
  （窗口/排空期间手动中止仍能及时回滚），30s 兜底超时则抛 `RetirementFault` 走既有
  回滚路径（双分片恢复，不会带漏计合并）。**只等待退役目标分片**：保留入口 B 的令牌
  不参与等待，因此旧库请求卡住时 B 的新上报照常秒级完成（实测 8~9ms）。
- `web.py` 的 `/api/report` 用 `try/finally: ticket.release()` 覆盖“幂等预检 →
  INSERT/重复命中 → 返回”整段（`drill/web.py:132-196`），提交成功、重复、409/500
  等任何出口都释放令牌。
- `/api/seed` 的直接写入也用 `manager.write_ticket(entry)` 登记
  （`drill/web.py:302`），覆盖绕过 `route_report` 的写入路径；`reset()` 清零计数。

### 2. 查询读租约 / 移库写租约屏障 —— `drill/retirement.py`、`drill/web.py`

- 新增可重入的 `ReadWriteBarrier`（`drill/retirement.py:38`，共享读 / 独占写 +
  Condition 唤醒）。
- `/api/totals`（`drill/web.py:206`）与 `/api/increments`（`drill/web.py:231`）
  在 `read_lease()` 内完成“读路由模式 → 逐片读完”全程；`detach()` 的文件移动在
  `rw.write()` 内（`drill/retirement.py:439`，仍持有原 `cond` 做状态机校验）；
  `reset()` 删文件同样在写租约内（`drill/retirement.py:464`）；`snapshot()` 的
  分片 stats 循环在读租约内（`drill/retirement.py` snapshot 段），消除移库瞬间
  旧路径被新建空库的抖动。
- 锁序无环：屏障有独立 Condition；查询/快照持读租约期间只访问 SQLite 与控制面 KV，
  不获取 `manager.cond`；令牌释放只取 `manager.cond`、不取屏障。已由并发测试与
  数千次查询碰撞验证无死锁。

### 3. 前端表单校验修复 —— `drill/templates/index.html:87`

`#wait-timeout` 的 `step="100"` → `step="50"`，使默认值 4000 在 `min=50` 网格上合法，
真实浏览器不再拦截原演练页的上报提交。

### 4. 新增竞态专项自测 —— `scripts/race_test.py`（86 项断言）

纯标准库 + 被测 Flask，自托管拉起真实 `python -m drill.server` 子进程（与
`self_test.py` 同款 Server/Checker），三个场景：

| 场景 | 断言数 | 关键手段与不变量 |
| --- | --- | --- |
| `late-report` 迟到上报 | 17 | 外部 SQLite `BEGIN IMMEDIATE` 卡住 A 写；断言切换停在排空阶段、B 上报 8~10ms 完成、锁释放后迟到事件 201 且被合并（merge source=2/inserted=2）；总量 1432/4 → 重放去重 → detach → 真实重启 → 1442/6；归档 A = 877/2 |
| `query-detach` 查询撞移库 | 51 | 每轮 9 个金丝雀事件全部先提交；4 查询线程在 resume→merge→detach 全程循环（单轮 2724/7936/8335 次），每次必须精确 1316/9、0 异常；3 轮各 detach + 真实重启 + reset |
| `cutover-failure` 切流失败 | 18 | `fail_stage=cutover` + 并发 redirect/wait/normal；断言 failed、mode=dual、三条上报路由正确、总量 3170/5、A/B 物理分布与合并副本去重折叠=1；恢复后写入 3219/7；再次退役（二次合并 source=4/inserted=3 幂等）→ detach → 重启后 3219/7 |

### 5. 文档

- `README.md`：新增“竞态漏计专项回归”小节、一致性语义中的在途协调/屏障说明、
  本轮修复与复测记录；本报告 `RACE_FIX_REPORT.md`。

## 四、实测结果（本交付环境内实际执行）

运行环境：Python 3.11.2；系统无 Flask/pip，已用 `get-pip.py --target /tmp/drillpylibs`
安装 `Flask==3.1.3`（与 `requirements.txt` 一致），测试以
`PYTHONPATH=/tmp/drillpylibs` 运行；子进程继承该路径。Node v22.23.4 + jsdom 31.0.1。

| 验证 | 命令 | 结果 |
| --- | --- | --- |
| 原有全流程 E2E（修复后最终树） | `PYTHONPATH=/tmp/drillpylibs python3 scripts/self_test.py` | **73/73 通过，退出 0**（basic 17 / switch-success 26 / failure-rollback 23 / abort-window 7；含真实子进程重启、移库持久化、530/8→540/10 等） |
| 新增竞态专项（修复后最终树，连跑两次） | `python3 scripts/race_test.py` | **86/86 通过，退出 0**（17/51/18） |
| 测试敏感性对照 | 把 `scripts/race_test.py` 放入 `git archive HEAD` 的 pristine 副本运行 | 旧代码 late-report **5 失败**（其余 2 场景 69 项通过），退出 1 |
| 查询撞移库高压 | `/tmp/drill-race/stress.py 12`（12 轮、每轮数百~数千查询 + 重启 + reset） | `STRESS DONE cycles=12 bad_cycles=0`，`nfindings` 全 0，12/12 reset 200 |
| 语法/导入 | `python3 -m py_compile drill/*.py`；`node --check drill/static/app.js` | 全部 OK |
| 在线冒烟（对 :8000 常驻服务） | `python3 scripts/self_test.py --base-url http://localhost:8000` | **9/9 通过**（合并故障回滚后 465/4） |
| 原演练页 API 全流程（:8000，`./data` 卷） | `/tmp/drill-live/page_flow.py` | 全部 PASS：seed 6 条；页面制品 20500/3→暂停期 21200/4→窗口交错后 **22800/7**（merge A 6 条全量）；重放 duplicate；台账/全制品；detach 归档 `shard_a.retired-20261204-221848-3046c9.db`；移库后 22800/7 |
| 模拟 `docker compose restart drill`（杀进程→同环境同数据目录重启） | `/tmp/drill-live/post_restart.py` | 11/11 PASS：mode=retired、A 不被重建（retired_detached）、B events=13、页面制品 **22800/7**、seed 制品可查、重启后 A/B 新上报均路由 B → **23100/9**、页面 200 |
| 真实页面 DOM 点击冒烟 | jsdom 加载 `http://127.0.0.1:8000/` + 真实 `app.js`，`/tmp/drill-race/jsdom/clickthrough.cjs` | **13/13 PASS，页面脚本错误 0**：seed 按钮（6 行）、表单上报 1234→结果 shard_a/home、查询 1,234/1、退役 PAUSED 卡片、resume 后窗口内 redirect 567→shard_b、完成卡片、切换后查询 **1,801/2**、点 detach→归档信息、A 卡“库文件已移走”、移库后查询仍 1801 |
| 服务端日志 | `server-final.log` | jsdom 全流程请求序列全部 200/201，`500/Traceback/ERROR` 计数 0 |

关键不变量在所有测试中均成立：**每个 2xx 成功的 `event_id` 在权威总量中恰好出现一次；
查询返回值不小于其发起前已提交集合；移库+重启后总量不变；失败回滚后 dual 去重总量完整。**

## 五、复现步骤（在有 Docker 或普通 Python 3.11+ 的机器上）

```bash
# 方式 A：Docker Compose（任务指定方式；本沙箱缺 Docker，未实际执行）
docker compose up --build -d          # http://localhost:8000
docker compose ps
# 在原演练页操作：生成示例流量 / 选入口上报 / 查询总量 / 开始退役 A /
#   继续切换（可勾选注入故障、选 cutover）/ 移走退役库 / docker compose restart drill
python scripts/self_test.py --base-url http://localhost:8000   # 在线 9 项冒烟
docker compose down                    # 数据保留在 ./data

# 方式 B：本地直接运行（与容器 CMD 相同）
python3 -m pip install -r requirements.txt
DRILL_DATA_DIR=./data DRILL_HOST=0.0.0.0 DRILL_PORT=8000 \
  DRILL_SWITCH_DELAY_MS=1200 DRILL_WAIT_TIMEOUT_MS=4000 \
  python3 -m drill.server

# 全量自动化（自托管，自动拉起子进程、临时数据目录、真实重启）
python scripts/self_test.py    # 73 项
python scripts/race_test.py    # 86 项竞态专项
```

## 六、未完成 / 受限项（如实说明）

1. **未在本沙箱实际运行 Docker Compose**：环境中没有 `docker`/`docker-compose`
   可执行文件、没有 `/var/run/docker.sock`、Docker daemon 不可用，且当前 uid=1001
   无 root（`apt`/venv 系统目录不可写）。已用与 `Dockerfile` 的 `CMD ["python","-m","drill.server"]`
   完全相同的入口、`docker-compose.yml` 中的环境变量（`DRILL_DATA_DIR=/data` 对应宿主机
   `./data` → 本地 `/workspace/data`、端口 8000、窗口 1200ms、等待 4000ms）和
   `requirements.txt` 安装的 Flask 3.1.3 做了等价实跑，覆盖了页面、API、移库与进程重启。
   在有 Docker 的机器上应按第五节方式 A 复验一次；`race_test.py` 是自托管的（自己起
   临时端口子进程），不依赖常驻 Compose 服务。
2. **未做真机浏览器视觉/交互回归**：用 jsdom 31 加载真实页面与 `app.js` 完成了
   点击级冒烟（含真实表单提交与原生校验），但未在 Chrome/Firefox 中做视觉回归；
   `styles.css` 未改动。
3. **演练服务器仍是 Flask 内置 threaded 开发服务器**（仓库原有定位）；未引入
   gunicorn/uWSGI 或鉴权。新增的协调锁均为进程内线程同步 + SQLite 文件锁，
   与该部署形态匹配；若未来多进程部署，需要把令牌/屏障升级为跨进程协调
   （当前 Compose 也是单容器单进程）。
4. 验证期间在 `/workspace/data` 留下了演练数据库与归档（最后一次 jsdom 流程处于
   retired 演示态）；收尾时已停止自测用常驻服务并把 `data/` 运行期文件清理回交付状态
   （仅保留 `.gitkeep`）。所有自动化测试本身使用 `/tmp` 临时目录，不污染仓库数据。
5. 按要求未执行 git commit/push；改动均在工作区（`scripts/race_test.py` 为新增文件）。
   仓库 git 索引在任务开始时即为“HEAD 中文件被暂存删除、工作区文件未跟踪”的归档状态，
   本次未改动 git 索引或历史。

## 七、改动文件核对清单

| 文件 | 改动性质 | 核对方式 |
| --- | --- | --- |
| `drill/retirement.py` | 新增 `ReadWriteBarrier`、`WriteTicket`、在途计数、`_drain_target_writes`；`route_report` 返回令牌；worker 合并前排空；detach/reset/snapshot 接入租约 | `diff /tmp/oldproj/drill/retirement.py drill/retirement.py`（338 行补丁）；73+86 测试 |
| `drill/web.py` | 上报 try/finally 释放令牌；totals/increments 读租约；seed 令牌 | `diff /tmp/oldproj/drill/web.py drill/web.py`（213 行补丁）；全流程实测 |
| `drill/templates/index.html` | `#wait-timeout` step 100→50 | 单行改动；jsdom 表单提交通过；线上 HTML 已确认 `step="50"` |
| `scripts/race_test.py` | 新增 86 项竞态专项 | 直接运行 86/86；对旧代码 5 项失败证明有效性 |
| `README.md` | 新增 race_test 说明、协调语义、本轮记录 | 文档 |
| `RACE_FIX_REPORT.md` | 本报告 | — |

`drill/storage.py`、`drill/config.py`、`drill/errors.py`、`drill/server.py`、
`drill/static/app.js`、`drill/static/styles.css`、`docker-compose.yml`、`Dockerfile`、
`requirements.txt` 均**未修改**。
