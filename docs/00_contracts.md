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

## V0.5 实际公共存储与任务契约

| Go API | 契约 |
|---|---|
| storage.Create(ctx,path) / Open(ctx,path) | Create 仅新路径；Open 仅 V2 标识、兼容 schema；失败不覆盖旧库 |
| DB.Write(ctx,func(*sql.Tx)error) | 同库 IMMEDIATE 事务、回调失败/取消/panic 回滚；不得嵌套、联网、私自提交或回滚；提交异常先核对回执 |
| DB.Query(ctx,func(*sql.Conn)error) | 短查询，回调约束只读、释放 rows；非 SQL 沙箱 |
| DB.Check / Backup / storage.Restore | 完整性校验；一致快照；恢复到新文件，不覆盖；操作者停写、对账后切换 |
| scheduler.New(db,clock) / Create / Get | job_id 稳定，scope/budget 不同的重复 Create 拒绝；生产租约使用真实 UTC 时钟，ManualClock 仅测试 |
| Acquire / Renew / Release / Resume | pending 到 running；generation 递增；租约期限和 owner 核验；页边界暂停；终态不自动恢复 |
| Reserve | 每次外部请求前消耗任务级预算，不自动退款、不重置，非交易所全局额度 |
| CommitPage | operation_id+内容/进度摘要回执；expected_cursor 比较；证据+游标+水位同事务；回调不得有外部副作用；跨库需要另行对账 |
| RecoverExpired(ctx,limit) | 批次1–1000，只重置过期 running 为 pending；保留水位与预算；恢复后重新获取 lease |
| AppendAudit / AuditAfter | 状态事务内结构化审计，按ID有界分页；不写原始凭据/远程错误 |
| telemetry.Open / Logger / Close | 单进程单路径、当前+前一代各自 maxBytes；超限记录拒绝；slog best-effort 非持久审计 |

此批不提供完整 EvidenceRepository 或自动任务 worker；消费者须实现真实证据存储及请求前准入、共享来源限流、续租与优雅停止。系统时钟需正确同步，不用回测时钟调度生产任务。备用库恢复后禁止旧新实例同时执行。

## V0.7 离线迁移前置契约

legacy.Audit(ctx,path) -> Report：仅静止独立 SQLite 文件，拒绝 sidecar，前后 SHA256 一致性；完整性失败返回错误，外键违例计数显式。legacy.Backup(ctx,source,destination) -> Report：完整性/外键/字节校验，独占新路径发布，不覆盖。legacy.MappingPlan(ctx,path) -> Mapping：主库候选来源键、旧ID、证据数、可空 EvidenceRef、历史排名行数与源 SHA256；不提供授权或实际导入。CLI legacy verify 对两份离线副本做 SHA256/大小/完整性/外键核验。M01 按手册实现业务证据导入与共享准入。

## 已确认设计：历史资格与活动状态分离（ADR-024）

后续 EligibilityPolicy 需独立输出历史资格（证据、来源、首次确认时间）和当前活动采集授权（核心/观察/退榜观察/归档/未知、允许能力、下一到期时间、原因、规则版本）。每次远程请求前核验活动授权及共享预算；归档后页边界停止，不重置游标或预算。历史排名生命周期以完整可比发布驱动，持久化进出/恢复事件、观察批次与时间；重返榜单不能复用过期租约。回归后按接口能力补缺并显式记录无法恢复区间。默认参数已确认（30天/14天），实现与验收归 M01，非已实现契约。

## 产品 1.0 联调核对表 · 2026-12-29

下列约束用于核对已有分支，正式发布适配器和真实验收仍待完成。见[总控进度](00_progress.md)。

| 链路 | 已核对的调用边界 | 放行条件及反例 |
|---|---|---|
| M01 → M08 | CLI 的 status、latest、deep-status、deep-jobs、events 五个查询入口及位置参数与调用方相符 | 核对真实返回结构、发布版本、过期榜单和错误状态。使用兼容二进制及独立测试副本，查询不能触发采集 |
| M03/M04 → M06 | 分开传递行为和名单，保留来源、修订、单位、证据、当时有效区间 | event_at ≤ observed_at ≤ available_at ≤ 决策时刻，且名单已发布并有效。时间未知、回顾候选、冲突和未核验数量不可用于决策。历史资格不授予主动采集权 |
| M06 → M08 | Alert 与 TradeSignal 的 11 个 JSON 字段名及类型静态一致。Go 类型独立，需显式映射和受信调用 | 仅接受已通过、实时、未过期且证据齐全的事件。重送同一 ID 不得新增提醒。拒绝回放、过期和未来事件。载荷未含交易员展示标识，若要显示须核验授权映射，不能猜测身份 |
| M02/M06 → M07 | Run 调用 Load、Verify 后使用 Replay 日志的 Apply/Read。六类证据为 contract、actions、selection、route_a、market、funding | 校验区间、版本、连续序列、开盘与资金费覆盖。按可用时刻提交，严格下一分钟开盘撮合。缺证不补零，不能用客户端布尔值代替核验 |
| M08 → M09 | 仅 /healthz 表示存活。通过鉴权读 /api/v1/status、rankings、jobs、notifications 和 events | 按能力区分未就绪与空结果。历史分页后按 seq 恢复 SSE，按 seq/key 去重；断线间有新消息时验证不重不漏。只有真实通知和跨应用可感知性均实测后才签收提醒 |
