# 数据拉取

## 分时数据（1 分钟，同花顺）

### 查询：`GET /api/intraday`

| 参数 | 必填 | 说明 |
| --- | --- | --- |
| `symbol` | 是 | 股票代码（`600519.SH`）或同花顺板块代码（`ths_881155`） |
| `trade_date` | 否 | 指定交易日（`YYYY-MM-DD`） |
| `start` / `end` | 否 | 日期区间（`YYYY-MM-DD`），含端点 |
| `limit` | 否 | 返回条数上限，默认 2000，最大 20000 |
| `refresh` | 否 | 默认 `false`。设为 `true` 时先从上游拉取最新分时并落盘，再查询 |
| `provider` | 否 | 指定数据源；目前仅 `ths` 支持分时 |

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
- 注意：全量运行会向上游发起约 7000 次请求，受限于同花顺限流，耗时较长。

### 监控与回滚

- 监控信号：
  - `GET /api/jobs`：`intraday` 类型任务的状态（`completed` / `partial` / `failed`）与 `failed_items`。
    任务消息形如 `bars=…, ok=…, failed=…, skipped=…`；`skipped` 是因上游不可用而未发起请求的标的数，
    不计入失败。出现 `aborted early` 表示所有数据源均已熔断，运行提前终止；出现 `storage error` 表示落盘失败。
  - `GET /api/providers/status`：`ths` 的 `open_cooldown`、`consecutive_failures`、`last_error`。
  - `GET /api/health`：`storage.intraday_bar_count`，每次运行后应增长。
- 回滚：将 `ASHARE_POST_MARKET_INTRADAY_ENABLED` 设为 `false` 并重启。
  已落盘的分时数据可保留；如需彻底清除，删除 `data/parquet/intraday/` 目录（`v_intraday` 视图随后为空）。
