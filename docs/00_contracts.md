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
