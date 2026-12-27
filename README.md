# 数据拉取

## 分时数据（1 分钟，腾讯为主、同花顺回退）

### 查询：`GET /api/intraday`

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `symbol` | 是 | 股票代码（`600519.SH`）或同花顺板块代码（`ths_881155`） |
| `trade_date` | 否 | 指定交易日（`YYYY-MM-DD`） |
| `start` / `end` | 否 | 日期区间（`YYYY-MM-DD`），含端点 |
| `limit` | 否 | 返回条数上限，默认 2000，最大 20000 |
| `refresh` | 否 | 默认 `false`。设为 `true` 时先从上游拉取最新分时并落盘，再查询 |
| `provider` | 否 | 指定数据源；支持 `tencent`（默认，个股分时）与 `ths`（回退，含板块分时） |

返回字段：`symbol`、`trade_date`（实际对应的交易日）、`count`，以及 `items` 中的分时明细
（`trade_time`、`price`、`avg_price`、`prev_close`、`volume`、`amount`、`pct_change`、`source`）。

错误码：
- `400`：`symbol` 非法。
- `502`：`refresh=true` 时同步未完成（上游或存储失败）。`detail` 为 `{"job_id", "status"}`，
  或同步直接抛出异常时的错误信息。此时不会返回旧的缓存数据。

手动触发同步：`POST /api/sync/trigger`，`{"action": "intraday"}`。
不传 `symbols`/`board_codes` 时同步全部股票与同花顺板块，可用 `include_stocks`、`include_boards`、`board_type` 缩小范围。

### 盘后自动同步

- 盘后任务的第 6 步会同步全部股票与同花顺板块的分时数据。
- 开关：`ASHARE_POST_MARKET_INTRADAY_ENABLED`，**默认 `true`**。设为 `false` 并重启即可关闭，其他盘后步骤不受影响。
- 落盘位置：`data/parquet/intraday/date=YYYY-MM-DD/data.parquet`，按 `(symbol, trade_date, trade_time)` 幂等覆盖；DuckDB 中可通过视图 `v_intraday` 查询。
- 注意：全量运行会向上游发起约 7000 次请求。个股分时走腾讯接口（无需 cookie）；同花顺仅承担板块分时，其限流压力较此前大幅下降。

### 监控与回滚

- 监控信号：
  - `GET /api/jobs`：`intraday` 类型任务的状态（`completed` / `partial` / `failed`）与 `failed_items`。
    任务消息形如 `bars=…, ok=…, failed=…, skipped=…`；`skipped` 是因上游不可用而未发起请求的标的数，
    不计入失败。出现 `aborted early` 表示所有数据源均已熔断，运行提前终止；出现 `storage error` 表示落盘失败。
  - `GET /api/providers/status`：`tencent` 与 `ths` 的 `open_cooldown`、`consecutive_failures`、`last_error`。
  - `GET /api/health`：`storage.intraday_bar_count`，每次运行后应增长。
- 回滚：将 `ASHARE_POST_MARKET_INTRADAY_ENABLED` 设为 `false` 并重启。
  已落盘的分时数据可保留；如需彻底清除，删除 `data/parquet/intraday/` 目录（`v_intraday` 视图随后为空）。

## 集合竞价（09:15–09:25，eltdx 为主、eastmoney 回退）

### 查询：`GET /api/auction`

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `symbol` | 是 | 股票代码（`600519.SH`）；不支持板块代码 |
| `trade_date` | 否 | 指定交易日（`YYYY-MM-DD`），省略时为当日 |
| `limit` | 否 | 返回条数上限，默认 200，最大 2000 |
| `refresh` | 否 | 默认 `false`。设为 `true` 时先从上游拉取该标的在 `trade_date` 的竞价数据并落盘，再查询 |

返回字段：`symbol`、`trade_date`、`count`，以及 `items` 中的竞价明细（`trade_time`、`price`、`prev_close`、`volume`、`amount`、`bs_flag`、`pct_change`、`source`），
覆盖 09:15:00–09:29:59，其中 09:25:00 为开盘撮合。

### 数据源与日期规则

- **当日**：默认优先 `eltdx`（通达信 7709 协议），失败时自动回退到 `eastmoney`。
- **历史交易日**：只有支持历史竞价的 provider（`eltdx`）会被调用；`eastmoney` 等仅支持当日的 provider 会被跳过。
  因此历史回填不会用当日数据冒充历史数据；当没有任何支持历史竞价的 provider 可用时，任务记为失败，不会写入数据。
- `eltdx` 仅用于个人学习与非商业研究（见其许可协议）。

### 同步与配置

- 盘后自动同步：`ASHARE_AUCTION_SYNC_ENABLED`（默认 `true`）与 `ASHARE_AUCTION_SYNC_CRON`（默认 `15 17 * * mon-fri`），同步当日全部股票。
- 手动触发：`POST /api/sync/trigger`，传 `{"action": "auction"}`；可选 `symbols`（省略时同步全部股票）、`provider`（指定数据源）、
  `start_date`（作为 `trade_date`，用于回填历史交易日）。

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ASHARE_ELTDX_RATE_LIMIT` | `10.0` | `eltdx` 的请求速率上限（次/秒），必须大于 0 |

### 监控与回滚

- 监控信号：
  - `GET /api/providers/status`：`eltdx` 的 `open_cooldown`、`consecutive_failures`、`failure_count`、`last_error`。
    日志中出现 `Provider eltdx failed (auction)` 或 `tripped circuit breaker`，说明请求正在回退到 `eastmoney`。
  - `GET /api/jobs`：`auction` 类型任务的状态与 `failed_items`；任务消息形如 `ticks=…, ok=…, failed=…`。
  - `GET /api/sync/failures`：竞价同步失败的标的及其 `last_error`。
- 降级：当日同步可在触发时传 `"provider": "eastmoney"` 指定仅用 `eastmoney`（不支持历史交易日）。
- 回滚：没有单独的运行时开关，回退镜像即可恢复 `eastmoney` 单一数据源。已落盘的竞价数据可继续查询。

## 实时行情同步与当日日K

盘中定时任务 `realtime_sync`（`*/5 9-11,13-15 * * mon-fri`）每 5 分钟拉取一次实时行情。除写入实时行情表外，**还会把有成交的标的的当日行情直接写入日K**，因此盘中即可在日K及 MA/BOLL/MACD/KDJ/RSI 中看到当天的数据。

- 当日日K的来源：实时行情的 `open`、`price`（收盘）、`high`、`low`、`volume`、`amount`，交易日取行情时间所在的日期。它不是上游的官方日K，数值会随行情变化，直至被盘后同步覆盖。
- 只写入 `qfq` 与 `none` 两种复权；`hfq` **不写入**，因为未复权的实时价格直接写入后复权序列会破坏历史连续性。`hfq` 的当日数据要等盘后同步。
- 停牌或尚未开盘的标的（成交量或 OHLC 非正）不写入，避免产生零成交量的合成日K。
- 指标（MACD/KDJ/RSI/BOLL）的当日值由本地 K 线序列增量计算后写入指标 Parquet，并刷新 DuckDB 视图。
- 盘后同步会重新拉取当日官方日K并覆盖盘中写入的行，指标随之重算。`sync_realtime` 不修改同步检查点，所以盘后同步不会跳过当日数据。
- 落盘位置：日K 在 `data/parquet/kline/`，指标在 `data/parquet/indicators/`，均按 `(symbol, trade_date)` 幂等覆盖；DuckDB 中可通过视图 `v_kline`、`v_indicators` 与表 `stock_latest_kline` 查询。
- 手动触发：`POST /api/sync/trigger`，`{"action": "realtime", "symbols": [...]}`，走与定时任务相同的路径，同样会写入当日日K；
  省略 `symbols` 时只同步默认的两只标的（`600519.SH`、`000001.SZ`），不会同步全市场。

### 监控与回滚

- 监控信号：
  - `GET /api/jobs`：`realtime` 类型任务的状态（`completed` / `failed`）与 `message`。消息形如
    `Updated 100 quotes, 200 daily kline bars, 200 indicators`，后两段仅在写入成功时出现。
  - 日志：`realtime daily kline persist failed`（`ERROR`）表示日K已写入 Parquet 但 DuckDB 未更新；
    `Post-realtime indicator calculation failed`（`WARNING`）表示当日指标计算失败，日K不受影响，当日指标缺失直至下一次成功。
- 回滚：设 `ASHARE_REALTIME_SYNC_ENABLED=false` 并重启，可关闭整个实时同步任务（实时行情表也不再更新）。
  回退代码后已写入的当日日K与指标无需清理：盘后同步会用官方数据覆盖当日日K并重算指标，
  其余交易日的数据不受影响（盘中只会写入当天）。

## 失败项自动重试

同步失败的目标（K 线、板块 K 线、板块成分股、分时）会记录到 DuckDB 表 `sync_failures`，成功后自动清除。

### 查询失败项：`GET /api/sync/failures`

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `job_type` | 否 | 按任务类型过滤：`kline`、`board_kline`、`board_members`、`intraday` |
| `max_retries` | 否 | 只返回 `retry_count < max_retries` 的记录，取值 1–100 |
| `limit` | 否 | 返回条数上限，默认 200，最大 2000 |

返回 `count` 与 `items`，每项包含 `job_type`、`target_key`、`period`、`adjust`、`last_error`、`retry_count`、`last_failed_at`。

手动触发重试：`POST /api/sync/trigger`，`{"action": "retry_failed"}`，可选传 `provider` 指定数据源。
每个失败项的重试次数达到上限后不再重试。

### 运维配置

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ASHARE_RETRY_FAILED_CRON` | `30 19 * * mon-fri` | 重试任务的 cron 表达式 |
| `ASHARE_RETRY_MAX_ATTEMPTS` | `3` | 单个失败项的最大重试次数，取值 1–10，超出范围时启动失败 |

关闭定时重试：重试任务随调度器一起启停，设置 `ASHARE_SCHEDULER_ENABLED=false` 并重启（会同时关闭盘后、每周、每月任务）。
如需保留其他任务、仅调整重试时间，修改 `ASHARE_RETRY_FAILED_CRON`；该值不能为空，为空会导致调度器启动失败。

### 监控与回滚

- 监控信号：
  - `GET /api/sync/failures`：失败台账。数量持续增长或大量记录的 `retry_count` 接近上限，说明对应标的长期不可用。
  - `GET /api/jobs`：`retry_failed` 类型任务的状态（`completed` / `partial` / `failed`），消息形如 `retried=…, ok=…, failed=…`，并列出各子任务 ID。
  - 日志：`retry_failed job started` / `retry_failed job finished` 记录每次重试的开始与结束；被跳过的分组记为 warning；子任务抛出异常时记录完整堆栈。
- 回滚：回退镜像即可移除定时重试任务。`sync_failures` 表会保留在 DuckDB 中，旧版本代码不读取该表，不影响运行。

## 个股筹码分布（本地计算与入库）

基于本地已落盘的日 K 线（`OHLC` + `turnover_rate`）按东方财富同款三角分布 + 换手率指数衰减模型计算，不发起外部网络请求。

- **自动计算入库**：个股日 K 同步（`sync_klines`）落盘后，会自动计算本次更新日期的筹码分布并幂等写入 DuckDB 表 `stock_cyq`（按 `(symbol, adjust, trade_date)` 覆盖）。
- **手动批量重算**：可通过 `POST /api/sync/trigger`，传 `{"action": "cyq"}`（可选 `symbols`、`adjust`、`start_date`、`end_date`）对已有本地日 K 批量回算入库。
- **查询优先读库**：`GET /api/cyq` 在默认参数下优先直接读取 DuckDB `stock_cyq`（返回 `source: "database"`）；若该标的无预存记录、传入非默认算法参数或设置 `recompute=true`，则自动回退为实时计算（`source: "computed"`）。

### 监控与回滚

- 计算路径：自动计算与手动批量重算默认走快速路径（直接读取 Parquet 日线、多进程 NumPy 计算、DuckDB 批量写入）。
  当存储不支持快速路径或本地没有日线文件时，自动回退为逐标的计算路径；两条路径写入同一张 `stock_cyq`，结果一致。
- 监控信号：
  - `GET /api/jobs`：`cyq` 类型任务。运行中 `completed_items` 为已处理目标数，消息形如
    `progress: <已处理>/<总数>, cyq_rows=<已写入行数>`；完成后消息形如 `cyq_rows=…, targets=…`；
    状态为 `failed` 时消息为失败原因。
  - 日志：`cyq fast chunk` 每处理 200 个标的输出一行，形如
    `adjust=… done=<已处理>/<总数> cyq_rows=<累计写入> deleted_dates=<本块清理的日期数> read_s=<Parquet 读取秒数> total_s=<本块耗时秒数>`。
    `cyq sync failed` 表示任务失败，并附带完整堆栈。
  - `GET /api/health`：`storage.cyq_row_count` 为 `stock_cyq` 总行数；数据不变时全量重算前后应基本一致，明显下降说明记录被异常清理。
- 失败后重跑：快速路径以 200 个标的为一块，同一块内的清理与写入在同一个事务中完成，失败的块不会留下部分数据，
  此前已完成的块会保留。用相同参数重新触发 `{"action": "cyq"}` 即可补齐，重复执行会覆盖同一 `(symbol, adjust, trade_date)` 的记录。
- 回滚：回退镜像即可恢复旧的逐标的计算路径，没有单独的运行时开关。`stock_cyq` 表结构不变，已写入的数据可继续使用。

### 查询：`GET /api/cyq`

| 参数 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `symbol` | 是 | - | 股票代码（如 `600519.SH` 或 `600519`），不支持板块代码 |
| `adjust` | 否 | `qfq` | 复权方式：`qfq`（推荐）、`hfq`、`none` |
| `start` / `end` | 否 | - | 输出日期区间（`YYYY-MM-DD`），含端点 |
| `limit` | 否 | `60` | 返回最近交易日数，取值 1–500 |
| `window` | 否 | `210` | 筹码回溯窗口交易日数，取值 30–1000 |
| `bins` | 否 | `150` | 价格分桶数量，取值 50–500 |
| `decay` | 否 | `1.0` | 历史筹码衰减系数，取值 0.1–2.0 |
| `include_distribution` | 否 | `true` | 是否返回最新交易日的分价位筹码峰分布 |
| `recompute` | 否 | `false` | 设为 `true` 时跳过数据库缓存，强制实时重算 |

返回字段：
- `source`：`database`（读取 DuckDB 预计算结果）或 `computed`（实时计算）。
- `items`：每日筹码指标（`trade_date`、`close`、`benefit_part` 获利比例、`avg_cost` 平均成本、`cost_90_low`/`cost_90_high`/`concentration_90`、`cost_70_low`/`cost_70_high`/`concentration_70`）。
- `distribution_date`、`distribution`：最新交易日的分价位筹码占比列表（`price`、`percent`），可用于直接绘制筹码峰。
- `data_quality`：输入日 K 的换手率覆盖统计（`total_input_bars`、`valid_turnover_bars`、`missing_turnover_bars`、`turnover_coverage`），便于识别换手率缺失导致的计算偏差。

## 多节点网络代理（Clash 订阅 / 代理池）

支持三种代理模式（按优先级生效）：
1. **Clash 订阅多节点并发（推荐）**：配置 `ASHARE_CLASH_SUB_URL` 后，通过内置 `mihomo` sidecar 拉取订阅并测速，自动为每个健康节点分配独立监听端口与独立连接池，异步并发抓取时不同请求同时从不同出口节点发出。
2. **静态多代理池**：配置 `ASHARE_PROXY_URLS`（逗号分隔，支持 `http://`、`https://`、`socks5://`），按请求轮询并发出口。
3. **单代理 / 隧道代理**：保留原有 `ASHARE_PROXY_URL`。

> 注意：`BaoStockProvider` 使用原生 TCP socket 直连，不经过 HTTP 代理池。

### 动态槽位扩展与故障隔离

- **自动动态扩展**：默认 `ASHARE_CLASH_SLOT_COUNT=0`（自动模式），会根据订阅内实际健康节点数自动扩展监听端口与槽位（上限由 `ASHARE_CLASH_MAX_SLOTS` 控制，默认 `128`，最高 `256`）。订阅扩容时自动增加监听槽位，缩容时原地停用多余槽位而不中断在途请求。
- **备用热替换**：当订阅可用节点数超过 `ASHARE_CLASH_MAX_SLOTS` 或手动设定固定 `ASHARE_CLASH_SLOT_COUNT > 0` 时，多余健康节点自动进入备用池；活跃槽位触发 `429` 或连续传输错误熔断时，会自动切换其他健康槽位重试并热替换备用节点。
- **`403` 区分鉴权与封禁**：遇到 `403` 时仅换另一个不同节点重试一次；若第二个节点仍返回 `403`，交还数据源处理（避免雪球/同花顺 Cookie 过期误拉黑整个代理池）。
- **按源分流与直连回退**：通过 `ASHARE_PROXY_PROVIDERS`（默认 `all`，也可设为如 `eastmoney,ths`）控制走代理的数据源；通过 `ASHARE_PROXY_FALLBACK_DIRECT`（默认 `true`）控制所有节点暂不可用时是否回退直连。

### 运维配置与接口

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `ASHARE_CLASH_SUB_URL` | 空 | Clash 订阅链接，配置后启用多节点模式 |
| `ASHARE_CLASH_SLOT_COUNT` | `0` | `0` 为按健康节点数自动动态扩展；`>0` 为固定槽位上限（0–256） |
| `ASHARE_CLASH_MAX_SLOTS` | `128` | 自动扩展上限（1–256），起始端口由 `ASHARE_CLASH_BASE_PORT`（默认 `10000`）指定 |
| `ASHARE_CLASH_NODE_FILTER` | 空 | 节点包含正则（例如 `香港\|台湾\|新加坡\|日本`） |
| `ASHARE_CLASH_NODE_EXCLUDE_FILTER` | 机场提示节点正则 | 剔除流量/到期/官网等非代理节点 |
| `ASHARE_PROXY_PROVIDERS` | `all` | 走代理的数据源：`all`、`none` 或逗号分隔子集（`eastmoney,tencent,xueqiu,ths,exchange`） |
| `ASHARE_PROXY_FALLBACK_DIRECT` | `true` | 所有代理不可用/冷却时是否回退直连 |

监控与操作接口：
- `GET /api/proxy/status`：查看代理模式、活跃/健康槽位数、备用节点数、回退次数及每个槽位绑定的节点名称与延迟（所有密钥与订阅链接均脱敏）。
- `POST /api/proxy/refresh`：手动刷新 Clash 订阅并重新分配节点（可选 `?force_reload=true` 强制重新下发 Mihomo 配置）。
- 回滚：清空 `ASHARE_CLASH_SUB_URL`（以及 `ASHARE_PROXY_URLS`/`ASHARE_PROXY_URL`）并重启容器即可恢复直连，`mihomo` sidecar 在无订阅时仅静默空闲且不暴露宿主机端口。

## 个人持仓（交易台账与估值）

在 DuckDB 表 `portfolio_trades` 中记录个人交易流水，按时间顺序重放并以 A 股常用的加权平均成本法计算持仓、已实现 / 未实现盈亏、收益率曲线与最大回撤。行情估值直接使用本地已有的日 K 线与实时快照，不发起额外的外部请求。

- **录入与维护**：页面顶部导航与移动端底部导航新增「个人持仓」标签页。通过「记一笔交易」录入，支持 `buy`（买入）、`sell`（卖出）、`cash_in`（入金）、`cash_out`（出金）、`dividend`（分红 / 送股）五种类型；「全部交易流水」抽屉支持按类型、时间范围、策略标签筛选，以及行内编辑和删除。
- **买卖不联动现金**：默认每笔买卖都会同步增减账户现金（`sync_cash=true`）。如果只想记录持仓而不想让该笔交易影响现金余额，可把 `sync_cash` 设为 `false`。
- **策略标签与备注**：每笔交易可填写策略标签（最多 64 字符）和备注（最多 256 字符），它们会原样显示在流水表中，其中的 HTML 会被转义后按纯文本展示。

### 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/portfolio/overview` | 持仓、汇总指标、行业 / 板块分布、权益曲线与风险提示；`curve_range` 可选 `1m` / `3m` / `ytd` / `1y`，默认 `ytd` |
| `GET` | `/api/portfolio/trades` | 分页查询流水，支持 `search`、`trade_type`（`buy` / `sell` / `cash_in` / `cash_out` / `dividend` / `other` / `all`）、`date_range`（`30d` / `90d` / `ytd` / `all`）、`strategy_tag`、`limit`（1–500）、`offset` |
| `POST` | `/api/portfolio/trades` | 新增一笔交易 |
| `PUT` | `/api/portfolio/trades/{id}` | 覆盖更新指定交易，不存在时返回 404 |
| `DELETE` | `/api/portfolio/trades/{id}` | 删除指定交易，不存在时返回 404 |
| `GET` | `/api/portfolio/trades/export` | 导出全部流水为 UTF-8 CSV |
| `POST` | `/api/portfolio/trades/import` | 导入 CSV，请求体为 `{"csv_text": "..."}`，返回 `imported`、`failed` 与最多 10 条行级错误 |

参数不合法时（例如 `trade_type` 取值不在允许范围内）接口返回 422，不会静默返回空结果。

### 监控与回滚

- 日志：CSV 导入完成后输出 `portfolio_trades_imported`，附带 `imported` 与 `failed` 条数；导入过程中存储层出错时输出 `portfolio_trades_import_rolled_back` 及完整堆栈。出于隐私考虑，日志不记录 `csv_text` 原文和行内取值，被拒绝的行只记录行号与异常类型，接口返回的行级错误也固定为 `line N: invalid trade row`。
- 监控信号：`GET /api/portfolio/overview` 的 `summary.total_equity` 应等于 `market_value` 加上 `cash`（`cash` 为负时按 0 计）；`GET /api/portfolio/trades` 不带筛选条件时，`total` 应与 `portfolio_trades` 表行数一致。
- 失败后重跑：无法解析或未通过校验的行会被跳过并在返回的 `errors` 中列出，其余行在同一事务中写入；存储出错时整批回滚，不会留下部分写入的流水。修正错误行后重新导入即可，导入不会去重，重跑前请先删除已成功导入的记录。
- 回滚：回退镜像即可移除「个人持仓」页面与接口。`portfolio_trades` 表会保留在 DuckDB 中，旧版本代码不读取该表，不影响运行。

## 数据源 Cookie 热更新（同花顺 / 雪球）

支持在不重启服务的情况下热更新 `ths`（同花顺）与 `xueqiu`（雪球）的 Cookie，并自动解除对应数据源的熔断冷却状态。

### 更新方式

1. **Web 控制台**：在「数据源健康与主备熔断状态」卡片中点击同花顺或雪球行的 **「更新 Cookie」**，粘贴浏览器请求头中的 Cookie（支持自动去除 `Cookie:` 前缀），提交后立即生效并默认持久化到磁盘。
2. **HTTP 接口**：
   - `GET /api/providers/{provider}/cookie`：查询脱敏后的 Cookie 状态（来源、键名、长度、更新时间、热加载文件路径）与数据源熔断状态，不返回 Cookie 明文。
   - `POST /api/providers/{provider}/cookie`：提交 `{"cookie": "v=...", "persist": true, "reset_breaker": true}` 热更新 Cookie（`provider` 支持 `ths`、`xueqiu`）。
   - `DELETE /api/providers/{provider}/cookie`：清除内存与磁盘中的 Cookie（可选 `?remove_file=false` 仅清除内存）。
3. **本地文件热加载**：直接更新持久化文件（默认 `${ASHARE_DATA_DIR}/ths_cookie.txt` / `${ASHARE_DATA_DIR}/xueqiu_cookie.txt`，可通过 `ASHARE_THS_COOKIE_FILE` / `ASHARE_XUEQIU_COOKIE_FILE` 覆盖），服务会在下一次请求或状态查询时自动感知文件变更、热加载新 Cookie 并重置熔断冷却。

### 优先级与安全

- 加载优先级：运行时更新 / 持久化文件 > 环境变量（`ASHARE_THS_COOKIE` / `ASHARE_XUEQIU_COOKIE`）。
- 磁盘文件以原子替换方式写入并设置权限为 `0600`；接口返回值与日志仅输出脱敏键名与长度，不打印 Cookie 明文。

## 大盘指标（宽基指数、市场宽度、资金流向、两融与估值）

新增独立「大盘指标」标签页，并在「K线与行情分析」侧边栏加入「大盘指数」分类（支持查看完整分时/日/周/月 K 线、MA 及 MACD/KDJ/RSI/BOLL，不复权展示）。

- **核心指数**：默认内置 10 只核心宽基指数（`000001.SH` 上证指数、`399001.SZ` 深证成指、`399006.SZ` 创业板指、`000688.SH` 科创50、`899050.BJ` 北证50、`000300.SH` 沪深300、`000016.SH` 上证50、`000905.SH` 中证500、`000852.SH` 中证1000、`000985.SH` 中证全指），独立存于 `market_indices` 表，不污染个股股票池。
- **市场宽度与成交额**：盘中基于本地全市场 `realtime_snapshots` 实时聚合，盘后及历史基于本地日 K Parquet 批量计算（含分板块涨跌停阈值、11 档涨跌幅分布、中位数涨跌幅、沪深京成交额及环比、站上 MA20/MA60 个股占比），持久化至 `market_breadth_daily`。
- **主力资金与两融**：大盘主力/超大单/大单/中单/小单净流入由东方财富沪深接口汇总（支持日度与当日分时），落盘 `market_capital_flow_daily`；沪深两融余额与融资净买入（T+1 披露）落盘 `market_margin_daily`。
- **指数估值分位**：拉取核心指数 PE-TTM / PB / 股息率 / ROE 历史落盘 `index_valuation_daily`，本地统一计算近 3 年 / 5 年 / 10 年 / 全部历史分位及低估/适中/偏高区间；外部不可用时回退本地全市场 PE/PB 中位数估算。

### 市场宽度与涨跌分布筛选跳转

- 点击「市场宽度」分组或「涨跌分布」区间可跳转至「K线与行情分析」，切换到个股列表并应用对应筛选；上涨类按涨跌幅降序、下跌类升序，自动选中首只匹配个股。筛选条支持一键清除，无匹配个股时图表区显示空态。
- 重复点击已固定的涨跌分布目标只取消预览高亮，不触发跳转。
- `GET /api/stocks` 支持可选参数 `pct_filter`：`up`（上涨）、`flat`（平盘）、`down`（下跌）、`limit_up`（涨停）、`limit_down`（跌停）、`up5`（涨幅 >5%）、`down5`（跌幅 <-5%），以及 `<-9%`、`-9~-7%`、`-7~-5%`、`-5~-3%`、`-3~0%`、`0%`、`0~3%`、`3~5%`、`5~7%`、`7~9%`、`>9%`。不支持的值返回 `400`。
- 示例：`GET /api/stocks?pct_filter=up5&sort_by=pct_change&sort_dir=desc&limit=50`；可与 `q`、`board`、分页参数组合使用，响应回传 `pct_filter`。
- 该功能仅查询本地最新行情，不触发新的同步任务；没有独立功能开关。回退部署镜像即可恢复原有交互与接口行为，无新增数据表或数据迁移，无需清理落盘数据。

### 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/market/overview` | 大盘看板聚合数据（`range=1m\|3m\|6m\|1y\|3y`，`valuation_window=3y\|5y\|10y\|all`） |
| `GET` | `/api/market/indices` | Tracked 宽基指数列表与最新点位/涨跌幅（支持 `q`、`category`） |
| `GET` | `/api/market/breadth` | 市场宽度与两市成交额历史序列及最新单日分布 |
| `GET` | `/api/market/capital-flow` | 大盘主力资金流向（`mode=daily\|intraday`） |
| `GET` | `/api/market/margin` | 沪深两融余额与融资净买入（标注 `is_t_plus_1`） |
| `GET` | `/api/market/valuation` | 指数估值汇总；传 `symbol`（如 `000300.SH`）时返回历史曲线与 20%/50%/80% 分位线 |
| `POST` | `/api/sync/trigger` | 新增 `action`：`market_overview`（一键全量）、`index_kline`、`market_breadth`、`market_capital_flow`、`market_margin`、`index_valuation` |

### 调度、监控与回滚

- **自动调度**：盘中每 5 分钟同步指数实时行情/当日日 K 及当日市场宽度；午盘/收盘同步指数分时；盘后（16:15）执行全量大盘同步；周末/月初同步指数周线与月线。
- **开关与自定义**：`ASHARE_MARKET_SYNC_ENABLED`（默认 `true`）控制大盘定时同步；`ASHARE_MARKET_INDICES` 可选覆盖跟踪指数列表。
- **监控与回滚**：`GET /api/health` 返回 `market_index_count`、`market_breadth_days`、`market_capital_flow_days`、`market_margin_days`、`index_valuation_rows`；将 `ASHARE_MARKET_SYNC_ENABLED=false` 重启即可关闭大盘定时同步，新增 DuckDB 表不影响旧版运行。

## 短线情绪、涨停梯队与题材强度（ELTDX）

市场页新增「短线情绪 · 涨停梯队 · 题材强度」面板，数据来自免 Cookie 的 ELTDX（通达信 7709 协议，仅限个人学习与非商业研究）。

- **短线情绪**：全市场上涨/下跌/平盘家数、涨停/跌停/炸板家数、连板家数、最高连板高度与成交额汇总。
- **涨停梯队**：已封板（以及可选触板）个股的连板高度、连板天数、开板/封单、换手与估值等明细。
- **题材强度**：涨停个股按题材聚合的涨停家数、最高连板、连板家数与封单额排名。
- 数据按交易日幂等落盘至 `shortline_market_stats`、`shortline_limit_ladder`、`shortline_theme_strength`；
  仅在数据源返回交易日时写入，无法确定交易日时同步失败且不落盘。

### 接口

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/api/shortline/overview` | 返回指定 `trade_date` 的短线快照；省略时取最新交易日，并返回 `available_dates` |
| `POST` | `/api/sync/trigger` | 传 `{"action": "shortline"}` 手动拉取最新快照并落盘 |

### 手动同步与回滚

- 在面板右上角点击「同步短线」，或调用 `POST /api/sync/trigger`（`{"action": "shortline"}`）触发同步；
  可通过 `GET /api/jobs` 查看 `shortline` 任务状态与失败信息。
- 该同步不随定时任务自动执行，也没有独立开关；ELTDX 请求速率由 `ASHARE_ELTDX_RATE_LIMIT` 控制。
- 回滚：回退代码即可，新增 DuckDB 表不影响旧版运行；已落盘数据可按需保留。

