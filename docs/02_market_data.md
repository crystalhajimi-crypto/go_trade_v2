# M02 市场行情与数据引擎

2026-12-12 · V2 设计草案，未实现。依赖：M00。

职责：全市场WebSocket、共享订阅、有界内存、REST、按需历史、数据能力及缺口。

遵循 [架构](00_architecture.md)、[数据底座](00_data_foundation.md)、[契约](00_contracts.md)。本模块不得越权修改公共接口或其他模块。

## 市场能力清单
旧行情连接 wss://fstream.binance.com/market/stream?streams=!markPrice@arr@1s，原QuoteBook只存最新标记价。新项目不直接复用未经验证的路由。
| 流/接口 | 数据 | 默认策略 |
|---|---|---|
| !markPrice@arr@1s | p标记、i指数、r费率、T结算时间、ap/P/st等可用字段 | 全市场最新值 |
| !ticker@arr / !miniTicker@arr | 最新价、24h OHLC/涨跌/成交量额/笔数（简版字段较少） | 二选一 |
| !forceOrder@arr | 收到的强平事件 | 有界时间桶，非完整逐笔 |
| !bookTicker、!contractInfo（待验证） | 最优报价、合约状态 | 最新值、必要元数据历史 |
| symbol@kline_1m | OHLCV、报价成交额、笔数、主动买入量、收盘标志 | 滚动窗口 |
| symbol@aggTrade | 成交ID/价/量/时间/Maker方向 | 重点品种，增量统计 |
| symbol@depth | 订单簿快照+增量 | 重点品种，有序重建 |
| /fapi/v1/openInterest、/futures/data/openInterestHist | OI | 按需、窗口 |
| /futures/data/globalLongShortAccountRatio、topLongShortAccountRatio、topLongShortPositionRatio、takerlongshortRatio、basis | 多空/主动买卖/基差 | 重点品种按需 |
| /fapi/v1/fundingRate、exchangeInfo、klines、markPriceKlines、indexPriceKlines | 结算费率、元数据、历史K线 | 按需 |
| https://data.binance.vision/ | 历史文件 | 分块下载校验清理 |
官方参考 https://developers.binance.com/docs/derivatives/usds-margined-futures/general-info 。接口支持、路由、频率、权限、历史覆盖与限额待实测；不同 public/market/private 路径不得混用。
## 实时与历史
L1全市场最新值，L2主流和研究池活跃合约，L3策略专项高频；引用计数、同品种同数据共享订阅、重连、新鲜度、缺口、背压及有限窗口。订单簿用初始快照与序列，断线失效；CVD重启需预热/新基线。1m收盘K线按周期边界派生更高周期。主动买卖方向不代表开平仓或净资金流。
默认不持久化连续行情，512MB市场缓存、2GB历史临时文件建议预算（待实测）；含解压、队列与并发限额、任务完清理、孤儿恢复。历史按需获取，保存manifest和最小决策证据；不可补回的高频数据明确不可精确回测。REST、历史下载和跟单预算分离且遵守共享平台约束。
## 验收
- [ ] 全市场与指定品种订阅实测、接口字段及历史覆盖表。
- [ ] 断线、过期、乱序、序列缺口、共享释放、预热。
- [ ] 长期运行内存有界，默认无快照写盘，历史超限和清理测试。
- [ ] 历史/实时统一模型与无未来信息读取。

具体子版本、字段映射、实际测试证据、工时在模块开发时更新。
