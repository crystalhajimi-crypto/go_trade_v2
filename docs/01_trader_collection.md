# M01 交易员数据采集

2026-12-12 · V1 设计草案，未实现。依赖：M00。

职责：Binance、911Quant、永久研究资格、排行榜、订单、仓位、资金、分页及调度。

遵循 [架构](00_architecture.md)、[数据底座](00_data_foundation.md)、[契约](00_contracts.md)。本模块不得越权修改公共接口或其他模块。

## 原始范围
Binance 榜单 Top1000 按完整有效批次保存。历史研究资格仅历史Top100或911Quant；深采须同时满足 ADR-024 当前活跃授权；普通101–1000从未Top100禁止详情、订单、仓位、跟单者请求。手动授予例外默认关闭，收藏/自动跟随/旧任务恢复不绕过。榜单优先、当前Top100/911Quant/新入围和退榜调查次之、历史成员分级低频；历史资格不因退榜取消。
| 接口（旧项目证据） | 主要字段 |
|---|---|
| POST /home-page/query-list | leadPortfolioId,nickname,roi,pnl,mdd,winRate,copierPnl,copyAum,currentCopyCount |
| GET /lead-portfolio/detail | status,description,startTime,lastTradeTime,marginBalance,copyAum,copierPnl,currentCopyCount,totalCopyCount,positionShow |
| POST /lead-portfolio/order-history | symbol,baseAsset,quoteAsset,side,type,positionSide,executedQty,avgPrice,totalPnl,orderTime,orderUpdateTime,indexValue |
| POST /lead-portfolio/position-history | positionId,symbol,side,status,opened,closed,updateTime,avgCost,avgClosePrice,closingPnl,maxOpenInterest,closedVolume,leverage,roi |
| POST /lead-portfolio/copy-traders | copyPortfolioId,nickname,marginBalance,marginBalanceAsset,totalPnl,totalPnlAsset,totalRoi,createTime,referredByLead |
| 911Quant /traders,/events,/history,/traders/{id} | traderId,sourceType,symbol,side,action,pnlKind,quality,quantityUnit,pnlCurrency,sourceTime,detectedAt,updatedAt,closedAt,quantity,price,entryPrice,closedQuantity,exitPrice,beforeQuantity,afterQuantity,equity,marginBalance,notional,unrealizedPnl,realizedPnl,estimatedPnl,complete,equityStale,baselineReady,valuationComplete |
Binance 旧基础 /bapi/futures/v1/friendly/future/copy-trade；911Quant 旧基础 https://coin.911quant.com/api/public。Smart Money另作来源能力验证。以上是旧接口参考，不是新项目实测结果。原始响应、修订、分页、来源时间及首次发现时间保留。
## 调度与迁移
独立来源预算、榜单预留、失败退避、Retry-After、分页边界暂停/恢复；旧8秒/500次滚动小时为内部保护值而非官方额度，先核对真实配置再接管，不重置已用预算。无资格不得执行深采。完整批次才发布；原始提交后推进水位。旧库只读迁移并对账，禁止两采集器同时消耗未知共享预算。
## 验收
- [ ] 真实接口字段、分页、边界、缺失、重复与修订核验。
- [ ] 所有入口统一准入；普通Top1000零额外深采请求。
- [ ] 重启、暂停、限流、失败及榜单完整性；保留原始证据。
- [ ] 旧库迁移数量、来源、时间、金额、资格和样本对账。

具体子版本、字段映射、实际测试证据、工时在模块开发时更新。

## 已确认设计：历史成员动态归档（ADR-024）

永久历史资格不再直接等同永久深采。初始规则为当前 Top100 核心，退100仍在1000内30天观察，退1000后14天观察，超期归档；从未 Top100 不开放深采。归档只停主动详情/订单/仓位/跟单者请求，不删历史，不从榜单匹配排除。真实回归 Top1000 开启一次观察期、回归 Top100 恢复核心；连续在101–1000不能续期。记录每次入/退100和1000、首次/最近观察日期及批次，发持久幂等回归提醒；恢复时按原水位和预算补缺，缺失不可补则显式标记。排名缺口和无效批次不得触发离榜或归档计时；911Quant 独立规则。M01 需验证长期活跃池规模、来源预算、归档零深采、恢复幂等及跨进程重启。初始默认阈值已获用户确认，后续按实测调整；本节代码由 M01 实现，不在 M00 开发，不影响 M00 本机数据验收。
