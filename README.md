# CI 制品字节计量 · 双 SQLite 分片退役演练台

两个下载进程把 CI 制品的传输字节数分别写入两份 SQLite 库（`shard_a.db` / `shard_b.db`，
对应页面上的「入口 A / 入口 B」）。准备缩减下载进程时，值班员需要撤下其中一份库，
同时**继续查询每个制品的累计下载量、继续接收上报**。

本仓库用一个 Flask 本地演练页把整条退役流程做成可操作、可交错、可故障注入的演练：

- 从 **两个入口**上报字节增量（带 `event_id` 幂等键）；
- 按制品查询 **跨两份库去重后的累计字节**；
- 启动对指定分片的退役，操作先停在 **生效前暂停检查点**——此时仍可查询、上报；
- 在检查点选择 **继续切换** 或 **模拟失败**；切换窗口内上报可选
  **短等（wait，超时 503 可同 ID 重试）** 或 **立即转到保留库（redirect）**；
- 切换流程：`draining（切换窗口）→ merging（目标库幂等合并进保留库，单事务）→ completed（路由切 retired）`；
- 任一环节故障/中止 → **回滚为双分片读写**，已确认的上报（含已 redirect 到保留库的）全部保留并计入总量；
- 退役成功后一键 **把退役库文件移到 `data/retired/` 归档**，然后 **重启服务/容器**，
  仍能查到完整总量、两个入口的新上报仍写入保留库。

## 用 Docker Compose 启动（推荐）

```bash
docker compose up --build -d        # 构建并后台启动
docker compose ps                   # 健康状态
# 打开 http://localhost:8000
docker compose logs -f drill        # 看日志
docker compose restart drill       # 验证“移库后重启”的持久化
docker compose down                 # 停止；数据保留在宿主机 ./data
```

- 端口：`8000:8000`
- 数据卷：`./data:/data`（两份分片库、`coordinator.db` 控制面状态、`retired/` 归档库都在宿主机）
- 健康检查：`GET /api/health`（容器内用 Python 标准库探测，无需 curl）
- 切换窗口默认 1200ms（`DRILL_SWITCH_DELAY_MS` 可调），方便在页面/自测中制造交错。

> 没有 Docker 时也可以本地直接跑（需要 Python 3.11+）：
>
> ```bash
> python3 -m venv .venv && . .venv/bin/activate
> pip install -r requirements.txt
> DRILL_DATA_DIR=./data python -m drill.server     # http://127.0.0.1:8000
> ```

## 页面操作导览

1. **分片状态卡**：A/B 两库的事件数、库内字节合计、文件大小与当前状态
   （正常 / 切换目标 / 待移库 / 已移走）。
2. **① 上报字节增量**：选入口、填制品名与字节数；`event_id` 预填（可换、可留空自动生成）。
   策略三选一：
   - `默认短等`：切换中请求短暂等待切流结果；
   - `显式短等 wait`：自定义等待毫秒数，超时返回 `503 SWITCH_IN_PROGRESS`，**本次未入账**，
     结果框提供「用同一 event_id 重试」；
   - `转到保留库 redirect`：切换窗口内立即写入保留分片。
   成功结果会显示实际写入的物理库与路由（`home` / `redirect_to_retained` /
   `waited_then_retained` / `waited_then_restored_home` / `all_to_retained`）。
   成功后可点「用同一 event_id 重放一次」验证幂等去重。
   另有「生成示例流量」（6 条固定事件、交错落在两入口）与「重置演练数据」。
3. **② 查询总量**：输入/选择制品名查询；留空看全部制品表。
   大数字为**跨片按 `event_id` 全局去重**后的权威累计，并给出按原始入口的贡献条、
   被折叠的跨片重复数与载荷冲突（正常为 0）。
4. **③ 退役编排**：选要撤下的分片 →「开始退役」→ 出现带步骤条的检查点卡片：
   - 暂停态：「▶ 继续切换」（可勾选注入故障，故障点可选切换窗口/合并事务/切流提交，
     可设窗口延迟）或「⛔ 模拟失败（回滚双分片）」；
   - 切换中：可「🛑 注入中止并回滚」；
   - 成功：显示合并条数与「📦 移走退役库」按钮；移库后显示归档路径与重启指引；
   - 失败：红色卡片展示原因与「双分片已恢复」，可关闭后开始新一轮。
   下方「退役操作记录」表保留全部操作、错误与合并/移库明细。
5. **④ 台账 + 操作日志**：最近 40 条已入账增量（含物理库与原始入口标记）与浏览器端操作日志。
   页面每 1.5s 轮询状态、每 3s 刷新总量与台账。

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/health` | 健康检查 |
| GET | `/` | 演练页 |
| GET | `/api/state` | 路由模式、活动/最近操作、分片状态、配置、数据目录 |
| POST | `/api/report` | 上报增量。body：`entry(a/b)`、`artifact`、`bytes`、可选 `event_id`、`note`、`switch_policy(normal/wait/redirect)`、`wait_timeout_ms` |
| GET | `/api/totals?artifact=…` | 去重后总量；不带 artifact 返回全部制品与跨片重复统计 |
| GET | `/api/increments?artifact=…&limit=40` | 已入账台账（原始行，带 `physical_shard`） |
| POST | `/api/retire/start` | `{target:"a"|"b"}`，创建停在 paused 的退役操作 |
| POST | `/api/retire/<id>/resume` | `{switch_delay_ms?, inject_failure?, fail_stage:"drain\|merge\|cutover"}`，后台执行切换 |
| POST | `/api/retire/<id>/fail` | 暂停态立即回滚；切换中置中止信号，线程在检查点回滚 |
| POST | `/api/retire/<id>/detach` | 把退役库文件（含 -wal/-shm/-journal 若有）移到 `data/retired/` |
| GET | `/api/ops` | 退役操作历史 |
| POST | `/api/seed` | 生成示例流量（固定 event_id，重复调用幂等） |
| POST | `/api/admin/reset` | 清空 `data/` 运行期数据并恢复双分片初始态（有活动退役时拒绝） |

错误约定：`400 VALIDATION_ERROR`、`409 CONFLICT/RETIREMENT_STATE`（同 event_id 不同载荷、
活动操作冲突、终态再操作、retired 后再开退役）、`404 NOT_FOUND`、
`503 SWITCH_IN_PROGRESS`（短等超时且**未入账**，带 `retry_after_ms`）。

## 一致性与故障语义（实现要点）

- **只计一次**：每条增量的 `event_id` 是幂等键，分片表内 `PRIMARY KEY`；
  上报前还会跨两片做一次同 ID/同载荷检查；总量查询对两片（退役后只读保留库）的行
  按 `event_id` 去重（稳定取首见行），并报告 `duplicates_collapsed` 与载荷冲突。
  因此重放、切换期 redirect 与合并副本都不会重复计数。
- **未入账不计**：只有 SQLite 事务提交后接口才返回成功；短等超时返回 503 时不写任何行；
  合并在单事务内 `INSERT OR IGNORE … SELECT`，故障即回滚。
- **失败恢复**：任何切换故障/中止都把 `coordinator.db` 中的路由模式置回 `dual`、
  清空活动操作；目标库全程不被修改/删除；保留库中已提交的 redirect 等写入继续存在，
  总量（跨片去重）完整。短等中被唤醒的上报在回滚后改投恢复的本入口库。
- **成功与重启**：合并提交后才把模式置为 `retired` 并通知等待中的上报；
  detach 只移动目标库文件；重启时 `bootstrap()` 读取控制面状态——retired 模式只初始化
  保留库、**不会把已移走的退役库重建为空库**；切换中崩溃的残留操作会被判定失败并回滚 dual。
- **持久化布局**（`DRILL_DATA_DIR`，容器内 `/data`）：
  ```
  data/
    shard_a.db            # 入口 A / 下载进程 1 的库（退役后被移走）
    shard_b.db            # 入口 B / 下载进程 2 的库（最终保留库，含合并历史）
    coordinator.db        # kv 路由模式 + ops 退役状态机（独立于分片）
    retired/
      shard_a.retired-<时间戳>-<随机>.db   # 移走的退役库归档，仍可独立打开核对
  ```

## 自测

```bash
# 全流程 E2E：脚本自行在临时目录拉起真实 python -m drill.server 子进程，
# 含并发交错、四种场景与一次真实进程重启（仅依赖标准库 + 被测环境的 Flask）
python scripts/self_test.py

# 对已用 Docker Compose（或任意方式）启动的服务做在线交错/失败冒烟
python scripts/self_test.py --base-url http://localhost:8000
```

覆盖的场景（最近一次运行：**73 项断言全部通过**）：

1. 基础双入口上报、指定制品总量、同 ID 重放去重、异载荷 409、参数校验、页面与静态资源；
2. 成功切换 × 上报交错：暂停期上报、`wait` 成功落保留库、`redirect` 立即转保留库、
   保留入口正常、`wait` 150ms 超时 503 且不计、并发查询单调；合并 A→B 2 条；
   超时事件同 ID 重试入账；权威总量 530/8，并对照朴素 `UNION ALL`=680 vs 去重=530；
   detach 移库；**杀掉并重启服务进程**后总量仍 530/8、两入口新上报后 540/10、归档库可打开且 A 历史=150；
3. 退役失败：暂停点模拟失败回滚；合并事务注入故障回滚（物理断言 A 的 5 条在 A、
   B 仅 `b1/redir`，合并副本未进入 B）；短等上报回滚后改投 A；已确认上报总量 3770/7；
   随后再次退役成功（合并 5 条）→ 3783/8 → 移库后不变；
4. 切换窗口中手动中止：等待中的上报被唤醒改投 A（109/2）、操作 failed、活动操作互斥 409。

另用 jsdom 加载真实页面与 `app.js` 做了 16 项页面交互冒烟（种子/上报/查询/失败卡片/
关闭/继续/完成/移库/retired 徽标与控件禁用/移库后查询与上报路由），**16/16 通过、0 个页面脚本错误**；
对常驻服务的 `--base-url` 在线冒烟 **9/9 通过**。

## 已实现 / 已验证 / 未完成项

**已实现**

- Flask 应用（`drill/` 包：配置、SQLite 存储与跨片去重、退役状态机与路由、API、中文单页）；
- 两份独立 SQLite 分片 + 独立 coordinator 状态库；Dockerfile 与 docker-compose.yml（含健康检查、`./data` 卷、可调切换窗口）；
- 幂等上报、跨片 event_id 去重总量、503 未入账语义、wait/redirect 两种切换策略；
- paused 检查点、继续、三类故障注入、窗口中止、失败回滚双分片、成功合并、detach 移库、
  重启恢复（含崩溃残留恢复与不重建已移走库）；
- 示例流量、重置、操作历史、台账、轮询与操作日志；
- `scripts/self_test.py`（自托管全流程 + `--base-url` 冒烟）。

**已验证（在本交付环境内实际执行）**

- `python -m drill.server` 真实入口启动、`/api/health` 与页面/静态资源 200；
- 自测脚本 4 场景 73/73 断言通过（含真实子进程重启与文件移走后的持久化核对）；
- jsdom 页面交互冒烟 16/16、在线 `--base-url` 冒烟 9/9；
- `node --check` 通过；docker-compose.yml 通过 YAML 解析与引用路径核对。

**未完成 / 受限项（如实说明）**

- 本沙箱**没有安装 Docker/containerd，也无 root**，因此未能在此环境实际执行
  `docker compose up --build`；Compose 配置已做静态核对，应用本身用与容器 `CMD`
  完全相同的 `python -m drill.server` 方式验证。在有 Docker 的机器上应先跑
  `docker compose up --build -d` 并可执行 `python scripts/self_test.py --base-url http://localhost:8000`
  （注意：在线冒烟只覆盖 API 交错/失败；移库+重启的完整断言用默认自托管模式）。
- 演练页使用 Flask 内置多线程服务器（定位为本地演练）；未引入 gunicorn/uWSGI 与鉴权，
  如需长期运行可在 compose 中覆盖 `command` 并自行加反向代理/认证。
- 未做浏览器真机（Chrome/Firefox）视觉回归；页面逻辑由 jsdom 交互冒烟覆盖。
