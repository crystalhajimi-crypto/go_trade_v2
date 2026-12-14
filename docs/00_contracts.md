# 模块接口契约 V0

语义契约，非已实现接口。根据实际消费者定义窄接口，不预建万能 Provider。协议 DTO 留在来源适配器；领域规则只消费标准模型。

| 接口/消息 | 输入 | 输出与约束 |
|---|---|---|
| RankingProvider | scope, page/cursor, context | RankingBatch、覆盖、原始证据、下一游标；不完整不发布 |
| OrderProvider / PositionProvider / AccountProvider | source identity, time window, cursor | 标准化前证据批次；Unsupported显式 |
| EvidenceRepository | batch/id/revision | 幂等原始提交及水位；可回溯 |
| EligibilityPolicy | source identity, as_of, evidence | allow/deny/reason/version；所有执行入口共享 |
| MarketReader | instrument, dataset, as_of, window | 数据+freshness/coverage/gap；不返回未来 |
| MarketSubscription | instrument set, capability, interval | 共享订阅句柄、释放与状态；有界队列 |
| HistoricalReader | dependency, interval, time range, resource budget | 有序迭代数据块、manifest、缺口 |
| ResearchEngine | standardized evidence, as_of, version | ResultEnvelope、质量、证据、输入水位 |
| SignalProvider | feature/event stream, clock | Signal、来源、有效期、可用时间与证据 |
| Strategy | StrategyContext, event | TradeIntent/等待/拒绝/失效、状态；不联网 |
| PositionSizer / ExitPolicy / OrderPolicy | intent, account, market, state | 目标仓位、退出、订单计划 |
| RiskPolicy | order plan, limits, account | allow/reject/reason；最终拒绝权 |
| ExecutionEngine | OrderIntent, idempotency key | order/fill/cancel/reject事件；超时需核对 |
| Clock | 无 | Now；历史与实时可注入 |
| QueryService / CommandService | version, filters, cursor / command | 发布结果 / job ID；查询不触发联网或全量计算 |

Signal 核心：ID、source/type、instrument、direction（可中性/未知）、event/observed/available/expiry、evidence IDs、version。StrategyContext 含时钟、截至当前可用行情/因子/信号、账户/仓位及版本化配置；策略可有独立状态。TradeIntent 是机会及目标，OrderIntent 包含独立账户、幂等ID、订单类型、价格/数量、有效期、reduce-only、position side。ExecutionEvent 包含订单/成交ID、状态、数量、价格、费用、时间和错误。ResultEnvelope 包含 schema/analysis version、as_of、publication、watermark、coverage 和缺失/冲突原因。

公共数值、ID、时间和错误语义见 [数据字典](00_data_dictionary.md)。取消、超时、限流、不可用、无数据、重复、缺口等区分；重试不重置预算。接口更改需更新此文档、影响模块与契约测试，避免聊天间私自改定义。

## V0.3 已编写的公共 Go 契约

| 类型 / 方法 | 语义 |
|---|---|
| domain.SourceTraderKey / InstrumentKey | 来源与外部ID；场所、市场、合约类型、symbol 组成可比较键；适配器规范化并调用 Validate，未知/空不当作合法身份，真实内部ID分配、合约生命周期版本待后续 |
| domain.Decimal | 未知零值，Known/String，精确加减乘、Cmp，Quo 必须指定小数位，半值远离零；错误不返回伪造数值 |
| domain.DecimalObservation | 数值、质量、原因；known/estimated 需要已知值，unknown/missing/unsupported 禁止数值，stale/conflict 可保留证据但非已确认可用值；调用 Validate |
| domain.Side / PositionSide | BUY/SELL 与 LONG/SHORT/BOTH 分离；未验证输入不能用作业务方向 |
| domain.Timestamp / EvidenceTimes | UTC、JSON null、六类时间；AvailableBy(asOf) 要求 available_at 已知且不晚于 asOf，已知 observed_at 不晚于 available_at；持久化可用性及历史重放另行验证 |
| domain.Clock / RealClock / ManualClock | Now；测试时钟显式初始化、单调推进；回放按需建立新时钟，不倒退 |
| domain.ErrorKind | errors.Is 分类 canceled/timeout/rate_limited/unsupported/missing/unavailable/duplicate/gap/conflict/not_ready/other |
| config.Load / Config.Validate | 默认值→严格非敏感JSON→显式环境变量；不允许文件或最终配置启用真实交易/连续行情落盘 |

其余 RankingProvider、MarketReader、HistoricalReader、EligibilityPolicy、EvidenceRepository 等仍是语义目标。M01/M02 按实际消费者提交窄接口实现及测试，M00 协调公共语义变更；不预建空接口。此批不提供真实 API、SQLite、任务执行、风控或资源分配器。
