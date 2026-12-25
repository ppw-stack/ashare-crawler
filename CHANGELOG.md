# Changelog

本文件记录面向用户/运维的变更，便于追溯数据口径与默认行为的调整。

## [Unreleased]

### Added

- **集合竞价新增 `eltdx` 数据源并支持历史交易日**：新增 `EltdxProvider`（通达信 7709 协议，仅限个人学习与非商业研究），
  提供当日与历史交易日的 09:15–09:25 竞价明细及 09:25 开盘撮合。
  `sync_auction`、`GET /api/auction?refresh=true` 与 `POST /api/sync`（`action=auction`，`trade_date` 取 `start_date`）
  支持传入 `trade_date` 回填历史交易日；历史日期只调用支持历史竞价的 provider，不会再回退到仅支持当日的 `eastmoney`。
  新增环境变量 `ASHARE_ELTDX_RATE_LIMIT`（默认 `10.0`）。

### Changed

- **集合竞价默认数据源切换为 `eltdx`**：`FailoverRouter` 的 `auction` 默认优先级调整为 `eltdx` → `eastmoney`，
  `eltdx` 失败时当日请求自动回退到 `eastmoney`。详见 README「集合竞价」的监控与回滚。

### Changed

- **分时数据默认数据源切换为腾讯（`tencent`）**：个股 1 分钟分时改由无 cookie 的腾讯分钟接口提供，
  `FailoverRouter` 的 `intraday` 默认优先级调整为 `tencent` → `ths`，负载均衡池仅使用 `tencent`。
  同花顺（`ths`）保留为回退来源，并继续承担板块（`ths_*`）分时。
  盘后分时同步中原先约 7000 次个股请求基本改走腾讯，THS 请求量下降超过 90%。

### Fixed

- **个股分时同步不再受同花顺 403 限流影响**：个股分时默认改走腾讯接口后，原每日 THS 403 导致的
  个股分时同步失败被消除；腾讯侧异常时路由仍会回退到 THS。
