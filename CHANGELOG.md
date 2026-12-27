# Changelog

本文件记录面向用户/运维的变更，便于追溯数据口径与默认行为的调整。

## [Unreleased]

### Added

- **市场宽度与涨跌分布分类可跳转至 K 线筛选**：点击大盘指标页的广度分组或分布区间后，进入「K线与行情分析」个股列表，
  应用对应筛选并按涨跌幅排序、自动选中首只匹配个股；可通过筛选条清除条件。`GET /api/stocks` 新增 `pct_filter` 参数，
  支持上涨/平盘/下跌、涨跌停、涨跌幅超过 5% 及 11 档分布区间。详见 README「大盘指标」。

- **新增短线情绪 · 涨停梯队 · 题材强度面板与 `GET /api/shortline/overview`**：基于免 Cookie 的 ELTDX（通达信 7709 协议）
  读取全市场涨跌停/连板统计、涨停梯队与题材强度排名，落盘 `shortline_market_stats`、`shortline_limit_ladder`、
  `shortline_theme_strength`；支持面板「同步短线」按钮与 `POST /api/sync/trigger`（`action=shortline`）手动同步。
- **新增免 Cookie 的 ELTDX 板块数据源**：`boards` / `board_members` / `board_kline` 优先使用 `eltdx`（`tdx_*` 板块），
  失败时回退到 `ths`；`boards` 不再在 `eltdx`/`ths` 间轮询，避免 `concept_boards` 重复写入两套板块。
- **新增大盘指标看板**：内置 10 只核心宽基指数（上证指数、深证成指、创业板指、科创50、北证50、沪深300、上证50、
  中证500、中证1000、中证全指），提供核心指数行情、市场宽度（涨跌家数、分板块涨跌停、11 档涨跌幅分布、
  沪深京成交额及环比、站上 MA20/MA60 占比）、主力资金流向（日度/分时）、两融余额与指数估值分位（3Y/5Y/10Y/ALL）。
- 新增 REST 接口 `/api/market/overview`、`/api/market/indices`、`/api/market/breadth`、
  `/api/market/capital-flow`、`/api/market/margin`、`/api/market/valuation`，以及 `/api/sync/trigger` 的大盘同步动作。
- 新增免 Cookie 的指数估值数据源（蛋卷为主，中证指数官网回退）。
- **集合竞价新增 `eltdx` 数据源并支持历史交易日**：新增 `EltdxProvider`（通达信 7709 协议，仅限个人学习与非商业研究），
  提供当日与历史交易日的 09:15–09:25 竞价明细及 09:25 开盘撮合。
  `sync_auction`、`GET /api/auction?refresh=true` 与 `POST /api/sync`（`action=auction`，`trade_date` 取 `start_date`）
  支持传入 `trade_date` 回填历史交易日；历史日期只调用支持历史竞价的 provider，不会再回退到仅支持当日的 `eastmoney`。
  新增环境变量 `ASHARE_ELTDX_RATE_LIMIT`（默认 `10.0`）。

### Changed

- **集合竞价默认数据源切换为 `eltdx`**：`FailoverRouter` 的 `auction` 默认优先级调整为 `eltdx` → `eastmoney`，
  `eltdx` 失败时当日请求自动回退到 `eastmoney`。详见 README「集合竞价」的监控与回滚。
- **大盘指标默认随定时任务自动同步**（盘中每 5 分钟、盘后全量）；可通过 `ASHARE_MARKET_SYNC_ENABLED=false` 关闭，
  追踪的指数清单可通过 `ASHARE_MARKET_INDICES` 调整。
- 指数 K 线与分时统一按不复权处理；东方财富实时行情按市场标识区分 `000001.SH`（上证指数）与 `000001.SZ`（平安银行）。
- **分时数据默认数据源切换为腾讯（`tencent`）**：个股 1 分钟分时改由无 cookie 的腾讯分钟接口提供，
  `FailoverRouter` 的 `intraday` 默认优先级调整为 `tencent` → `ths`，负载均衡池仅使用 `tencent`。
  同花顺（`ths`）保留为回退来源，并继续承担板块（`ths_*`）分时。
  盘后分时同步中原先约 7000 次个股请求基本改走腾讯，THS 请求量下降超过 90%。

### Fixed

- **个股分时同步不再受同花顺 403 限流影响**：个股分时默认改走腾讯接口后，原每日 THS 403 导致的
  个股分时同步失败被消除；腾讯侧异常时路由仍会回退到 THS。
