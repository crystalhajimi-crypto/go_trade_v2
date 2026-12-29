# M01 交易员数据采集

2026-12-17 · A V1.1–V1.2、B V1.3–V1.5 已合并；C V1.6–V1.7 真实小样本采集、独立预算、并行、增量、去重、门禁和动态调度验收达成（PR #16 已合并）；D V1.8 集成验收工具/后台整改已实现，待真实运行和最终对账。依赖：M00 已验收。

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
- [x] A 批真实旧库离线迁移数量、来源、时间、金额、资格及样本对账（未知字段继续标记、差异已解释；运行库最终对账仍归D批）。

具体子版本、字段映射、实际测试证据、工时在模块开发时更新。

## 已确认设计：历史成员动态归档（ADR-024）

永久历史资格不再直接等同永久深采。初始规则为当前 Top100 核心，退100仍在1000内30天观察，退1000后14天观察，超期归档；从未 Top100 不开放深采。归档只停主动详情/订单/仓位/跟单者请求，不删历史，不从榜单匹配排除。真实回归 Top1000 开启一次观察期、回归 Top100 恢复核心；连续在101–1000不能续期。记录每次入/退100和1000、首次/最近观察日期及批次，发持久幂等回归提醒；恢复时按原水位和预算补缺，缺失不可补则显式标记。排名缺口和无效批次不得触发离榜或归档计时；911Quant 独立规则。M01 需验证长期活跃池规模、来源预算、归档零深采、恢复幂等及跨进程重启。初始默认阈值已获用户确认，后续按实测调整；本节代码由 M01 实现，不在 M00 开发，不影响 M00 本机数据验收。

## 2026-12-14 · V1 正式启动与集中交付计划

基线 main e5c9ba839cb791ae0b290c77466a9c35bc6a870b，V0.7.0-dev，Issue #1 已关闭，main Actions 49284223905 completed/success。D1 用户本机实际主库 1078734848 bytes/schema 17、holdings 101085184 bytes/schema 0，两库 integrity/外键/独立恢复/SHA256 通过。1963 来源身份：177 Binance 历史 Top100 候选、14 911Quant 候选、1772 未确认（其中1有早期 Top100 行待专项复核）。这些均非运行授权，业务迁移尚未执行。M01 开发启动、计划已记录，尚无 V1 代码/测试/真实请求。旧 README、公共进度摘要的合并前表述交 00 总控协调。

### 输入、输出及边界

输入为已审计离线主库/holdings、旧配置及 guard 持久状态、来源原始响应、M00 domain/storage/scheduler/legacy、UTC 时钟和显式配置。输出为来源身份映射、原始证据/修订/采集批次、完整榜单发布、历史资格及独立活跃授权、进退/回归事件、持久通知、游标/任务回执/共享预算与质量对账。M03 消费可追溯证据并负责标准化、跨源身份治理、排名研究、仓位重建、资金盈亏加工；M01 不实现研究算法、前端或真实交易。实际 DDL 及字段字典随实现提交，schema 版本与 M00/M02 协调，不能改写已验收 migration 1 或私改公共语义。

### 子版本与四批交付

| 批次/版本 | 内容 | 退出门槛 |
|---|---|---|
| A V1.1 原始证据存储 | .1 旧 schema/字段分类盘点；.2 来源身份/稳定ID；.3 原始证据/修订/采集批次；.4 资格证据与待复核；.5 迁移回执/检查点；.6 schema/事务/幂等测试 | 可离线运行，独立新库，兼容 schema 1 |
| A V1.2 实际迁移 | .1 主/holdings只读；.2 榜单/详情/订单/仓位/资金/跟单者；.3 雷达；.4 191候选复核；.5 唯一待核验Top100专项；.6 数据逐项对账；.7 中断/重复/回退/真实库验收 | 两真实库业务导入及对账；专项复核结果或明确未决处置获确认；不联网 |
| B V1.3 动态准入 | .1 历史资格与活跃分离；.2 核心；.3 退100观察30天；.4 退1000观察14天；.5 归档；.6 回归/通知/补缺；.7 缺口与口径；.8 每请求准入 | ADR-024 状态机和固定时钟边界/重启测试 |
| B V1.4 共享限流 | .1 来源/共享范围预算；.2 旧guard接管；.3 榜单预留/优先级；.4 间隔/滚动窗/记账；.5 限流/退避；.6 暂停/续跑/租约；.7 跨进程/崩溃；.8 旧新排他 | 任何外部请求（含探测）前共享记账及安全接管；未知阻断 |
| B V1.5 Binance榜单 | .1 适配器/原始响应；.2 Top1000分页；.3 口径/排名/身份唯一；.4 原子发布；.5 Top100资格；.6 历史成员退榜/回归；.7 真实榜单验收 | 真实有效完整榜单、失败不发布、准入及预算正确 |
| C V1.6 Binance深采 | .1 详情；.2 订单/修订；.3 仓位/修订；.4 资金/权益；.5 跟单者；.6 增量/补采；.7 动态任务；.8 Smart Money 能力核验 | 真实样本逐字段验证、归档和未授权零深采、缺口明确 |
| C V1.7 911Quant | .1 名单；.2 事件；.3 历史/补缺；.4 详情/仓位/资金；.5 质量/新鲜度/修订；.6 独立活跃和预算；.7 双源并行 | 来源证据、历史资格、独立活动策略及限流真实验收 |
| D V1.8 集成验收 | .1 双平台CI；.2 Windows本机；.3 双源真实样本；.4 长期资源；.5 断网/限流/强退/重启；.6 最终迁移对账；.7 新库备份恢复/预算对账；.8 M03交接/Issue关闭 | D2 原始采集完整性与失败恢复、M01 范围内 D3 准入及原始排名证据通过；不替代 M03 的完整 D3–D6 |

每批集中 PR；A 分支 feature/m01-migration-v1.2；后续基于上一批已合并且验收的 main，避免碎片化。本文为计划，不预建小 Issue。每批记录文件数/增删行、commit、测试、真实结果和阻塞，Go test/vet/build/diff --check、双平台 CI 及真实数据分别验收。

### A 批迁移对账及唯一待核验身份

- 以 D1 离线稳定快照及 SHA256 为输入；必要时重新审计并记录变化，不硬编码历史统计作为预期当前行数。旧库 read-only/immutable/query_only、拒绝 sidecar，前后校验，不覆盖旧库。以快照摘要+逻辑库+表+旧键+修订追踪溯源；跨快照稳定业务键另行去重，不能因新 SHA 重复导入全部历史或覆盖不同修订。批次有界、原始证据与回执/水位同事务，失败可续跑。
- 对每表完整分类：原始及来源证据/关联溯源迁入，派生数据保留旧库作对照、重算；控制数据不作为可执行旧任务直接恢复，未知/孤立/异常保留清单，禁止静默丢弃。无原始 JSON 时保留实际存储值并标记证据等级，不把 canonical 或旧 REAL 当精确源数据。
- 逐表源行数=实际迁入/已存在同证据/隔离冲突/有依据不迁等互斥处置之和；集合键、修订和原始 payload 摘要双向核验，来源与时间覆盖、按币种/口径精确金额对账及抽样核验；不能只比较总数。零未解释差异；隔离项必须有证据和处置。
- 177 Binance 候选逐批复核正式 90D/PNL/DESC Top1000 发布、成功状态、范围、原始 JSON、排名和来源身份；14 雷达候选核验成功 record→observation→response 链、实际来源身份、历史时间及原始数据。授予资格须有可追溯证据及可用时间；不因旧收藏/手动池、别名、深采记录或跨源关联直接授权。
- 唯一待核验 Top100：从 MappingPlan 的 unverified 且 HistoricalRankRows>0 定位，追溯所有相关旧 run/榜单行、口径/分页/原始响应/排名计算/来源ID/发现时间、发布缺失原因；保存证据与复核报告，不能只凭未正式发布拒绝历史资格，亦不能凭单个 rank 数值直接授予。证据充分、历史规则符合时按可审计流程授予永久资格；否则保留 pending_review、禁深采，不删除、不强行判从未Top100。若确实无法补证，记录未决原因并取得用户确认才结束专项，不阻断其他无关离线导入。原始ID、报告、真实数据不提交Git。
- 初次激活依据有效可比榜单/来源状态与可靠历史时间；仅候选/资格/旧最后一次采集不自动开启新观察期。未知状态暂禁主动深采（保守实施选择），不得伪造退出时间、补零或回填 available_at。
- 备份恢复用新路径，旧库不覆盖；重复导入同证据不增加记录、不制造通知、不改变首次时间；中断后以已提交回执续跑，回退不回滚外部已用预算。

### B 批 ADR-024 状态机、调度与榜单

永久资格是历史事实；活跃授权另有状态、允许能力、证据、规则版本及到期。当前有效Top100核心；退100但仍Top1000观察30天；退1000观察14天，任一适用观察期限到期归档。有效回100恢复核心；已确认退出1000后真实回1000开启一次30天观察；持续101–1000不得续期。归档保留证据、资格、游标和历史榜单匹配，只禁止主动深采。无效/不完整/不可比/长期缺口不推断退榜或回归、不累计缺口时间；缺口阈值及有效观测累计口径在实测前以可配置保守策略明确，不擅自补时。重启/回放重复批次不生成新状态和通知，回归按旧水位补缺。只对曾Top100者追踪退100/退1000及回归调查，不对普通Top1000扩展深采或退出通知。911Quant 另用来源证据与可用性，具体降频/归档阈值待实测及确认；来源失败不等于退榜、空仓或不活跃。

请求门禁：源身份/活动授权/允许能力（榜单发现例外）+有效租约及代次+全局共享预算原子核验；在实际外部请求前持久记账，任务预算仍独立，失败/超时/崩溃的未知消耗不退款。所有手动、自动、补采、恢复、探测、重试均经同一门禁。归档后不得发新页，已发页按真实证据记录且不推进未经确认水位，回归不能复用失效租约。共享预算按实际共享限制范围定义，不能仅按任务/进程/不同端点拆额度；独立来源也不代表共享上游可重复使用额度。旧 guard 实际参数/请求时间/窗口/锁/未决消耗/时钟核对，保留旧记录；8秒和500次滚动小时为旧内部值，非官方额度。未知时停止联网，直到证据明确或经确认保守等待完整窗口并确保无其他请求者；不得清锁或重置预算。备份恢复后另核对备份后实际请求；旧新排他须操作员停旧及可验证接管，不能宣称 V2 锁能约束不兼容旧进程。排行预留按完整分页和失败重试评估，不假设请求额度无限；P0榜单，P1新/当前Top100、有效回归和退榜观察、活跃雷达（独立预算），P2其余活跃观察，P3历史补采；归档不在主动队列。预留不足宁可暂停深采，页边界让出，记录延迟和饥饿；周期、并发、退避上限依据真实预算和实测确认。

榜单发布需完整可比 scope、成功响应、唯一身份及排名、页边界、覆盖、原始JSON；重复或漂移导致无法证明完整则不发布、保留前一有效发布和缺口。不把 Top1000 规模不足、接口错误当离榜；若来源实际总人数少于1000，先定义明确口径及验证，不能擅自视为完整同口径。真实榜单及所有联网探测先通过 V1.4 安全接管门槛。

### C/D 批真实验收

- Binance 详情/订单/仓位/资金/跟单者，911Quant 名单/事件/历史/详情逐字段核对原始样本、时间、币种、数量单位、精度、null/零/不支持/缺失、重复、修订及分页。聚合订单不是逐笔成交，BUY/SELL 不等于 LONG/SHORT；来源失败不推断空仓。Smart Money 仅在核验能力后接入，不作为资格来源。
- 未授权、未核验及归档身份主动深采外部调用计数必须为0，覆盖所有入口和跨进程/租约过期竞态。记录榜单周期、完成率、预留及实际请求次数、限流及恢复、各状态池规模和归档后请求数。所有请求与持久消耗对账；固定时钟模拟滚动边界，跨任务/进程、断网、429、超时、强退、停/续及备份恢复实测，不以重试成功掩盖缺口。
- 计划建议连续72小时实测（至少覆盖实际多个榜单周期及共享窗口），记录 RSS/队列/SQLite/WAL/磁盘、延迟、任务积压/恢复、数据覆盖；持续30/14天的状态边界用注入时钟和真实证据回放验证，不冒充已实际观察30/14天。资源、周期、限额的具体门槛在真实基线测量后确认；无无界增长、无隐式丢失或超额请求。不以CI替代真实验收。
- 最终报告逐项记录自动测试/真实数据/未决/失败及恢复；D2 与 M01 范围内 D3 完成、旧库迁移和唯一待核验项按约定处置、真实预算接管及新库恢复核验后，更新模块文档并由总控同步公共进度，再关闭 Issue #2。M03 后续标准化及研究验收独立。

本轮仅启动计划：V1 尚无代码，未访问真实本机库或运行采集，未授予任何资格，未做测试。下一集中交付 A（V1.1–V1.2）。后续实现不能把以上设计视为已验收。

## 2026-12-14 · A 批阶段交付：离线暂存及专项证据复核工具

当前先实现独立 M01 暂存库，而非正式业务表：在新建 V2 schema 1 文件中使用独立 m01_archive_* 命名空间与本地 version=1、DDL SHA256，复用 M00 storage.Write、Check 和 legacy.inspect，不占用公共 migration 2，避免与 M02 并行冲突。公共 schema 版本分配和最终业务表仍待总控协调。禁止把暂存库直接用作运行采集数据库。未更改 M00 schema、其他模块及版本号。

- legacy archive 接受已审计的 schema17 主库和 schema0 holdings，绑定两份离线快照 SHA256，拒绝 sidecar/外键违例/不同快照/旧库目的地。目标必须为新路径或同一对快照的已标记暂存库；失败初始化保留现场，不能覆盖或清库。所有旧写者和暂存库其他写者必须停止。
- 按 M00 分类，原始证据与来源溯源逐行保存，未知表以 quarantine 保存；派生与系统控制只保留旧库及表级清单，不执行旧任务。holdings 已知研究缓存为派生数据，不当作原始交易。每行保存全部列及实际 SQLite 类型（整数文本、REAL IEEE 位、TEXT/BLOB base64、NULL），保留原始JSON字节和旧主键字段，不伪造十进制精度。无主键以同一不可变快照确定性行序定位，不当作跨快照业务ID。
- 128行/8MiB 编码页事务；超限单行显式拒绝；每页写后逐行比对 payload/digest，冲突拒绝覆盖；再次运行同一快照从头扫描、跳过并核验已保存证据，按页事务继续，不是直接从持久游标 seek。两库逐表计数、候选逐项核验及完整性通过后才标记 complete；独立 archive-verify 重新读取来源并逐行核验。complete 仅代表暂存阶段，不是最终迁移验收。
- 保存来源身份稳定哈希与 M00 候选原样、证据引用；未确认且有历史Top100行的身份输出 pending_review、相关 run/rank、口径、成功/发布状态、时间、原始JSON合法及 leadPortfolioId 匹配标记、请求证据。不存在真实库时不预设该身份结论；所有候选均非运行授权。真实资料及报告仅本机保存。
- 固定样本测试覆盖双库、NULL/REAL/TEXT/BLOB、重复无主键行、派生及未知分类、候选、未确认历史证据、重复运行、未完成恢复、冲突及篡改、快照绑定、sidecar/原库拒绝。尚未执行 Go 1.25/SQLite 测试；当前环境 Go 1.23.2 且无法访问 GitHub/依赖网络，正式 CI 待核验。

### 本机阶段验收（代码 CI 通过后执行）

以已完成 D1 的两个实际离线快照为输入，替换示例路径。新路径至少预留足够空间容纳暂存库及 WAL；旧库/恢复副本均保留。运行过程中禁止其他程序写源或目标。报告包含真实身份及请求信息，禁止提交 Git 或完整发到聊天。

```powershell
$main = "data/legacy-snapshot-20261214/go_trade.db"
$holdings = "$main.holdings.db"
$stage = "data/m01-stage-20261214.db"
New-Item -ItemType Directory -Force audit-output | Out-Null
go run ./cmd/gotrade legacy archive $main $holdings $stage | Out-File -Encoding utf8 audit-output/m01-stage-import.json
if ($LASTEXITCODE -ne 0) { throw "archive failed" }
go run ./cmd/gotrade legacy archive-verify $main $holdings $stage | Out-File -Encoding utf8 audit-output/m01-stage-verify.json
if ($LASTEXITCODE -ne 0) { throw "archive verify failed" }
$r = Get-Content audit-output/m01-stage-verify.json -Raw | ConvertFrom-Json
$r.Complete
$r.CandidateCount
$r.Tables | Select-Object Library,Disposition,Archived,@{n="Table";e={$_.Table.Name}},@{n="SourceRows";e={$_.Table.Rows}} | Format-Table
$r.PendingReview | ForEach-Object { $_.Ranks | Select-Object RunID,Rank,Scope,SortType,SortOrder,RunStatus,StopReason,Published,RawJSONValid,RawIDMatches }
```

阶段未完成：正式 M01 业务 schema、字段语义及跨快照业务键去重、正式原始证据/修订/批次映射、按来源/时间/币种及金额口径独立核验、孤立关联对账、191候选最终证据复核、唯一待复核身份裁决、真实用户库执行和正式恢复验收。暂存逐字节验证不能替代上述验收。A 批仍未完成，不进入 B 批，不启动任何联网请求。

## 2026-12-14 · A 批集中补齐：离线业务证据库、跨快照去重及历史资格核验

上次 df492c3 的 [Push CI 49296304404](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49296304404) 已 completed/success；Linux/Windows Go 1.25.0 自动检查通过，未执行真实旧库。本次继续同一 PR #14；未收到公共 schema 版本分配，不修改 M00 migration 1 或 M02。新实现为可独立验收的 M01 离线业务证据库（独立 V2 schema 1 文件内本地 version=1 + DDL hash），不是可直接接管采集的运行库；最终公共 migration 注册及运行消费者仍待 00 协调。默认禁止联网，不改变项目版本号。

### 实际表及映射

| 对象 | 约束/用途 |
|---|---|
| m01_business_meta / m01_business_import | 本地 schema 版本/DDL校验、显式旧库 lineage、两快照SHA256、独立导入完成标记 |
| m01_source_identity | (source,source_id)唯一；稳定ID与暂存候选同算法；旧跨源关联不传资格 |
| m01_raw_evidence | 来源身份、dataset、record_key、原始payload字节、SHA256；相同逻辑键+原始内容防重；原始修订保留 |
| m01_legacy_revision | lineage+逻辑库+表+旧PK的稳定row_key、全部类型化原始行的revision hash、来源、证据ID、字段及时间核验；available_at保持NULL |
| m01_import_table / m01_import_row | 原表清单、每快照每行定位及外键；逐行回读对比，保留多个快照的来源证据 |
| m01_historical_proof / m01_historical_eligibility | 每快照来源身份与复核证据；视图只读取完成导入中已核验历史事实的去重并集，不是运行授权 |

- positions/position_revisions 以来源身份+position_id归于 position；order_observations/order_boundary_additions/order_fingerprints 以来源身份+fingerprint归于 order；radar_records 以来源身份+kind+record_key归于雷达记录。其他表按旧表和稳定PK溯源；canonical_json仅旧衍生证据，不创建伪原始响应。批次/分页/响应/身份关联等全部旧键及字段保留于类型化行；全局响应和无独立交易员身份的记录留在旧行证据层。未知表、无稳定PK及不符合映射的行隔离，不假设跨快照等价。跨快照去重仅适用于同一旧库 lineage；不同旧安装不得复用相同 lineage。每次仍需各自独立完成 archive/verify；旧数据不覆盖。
- 榜单/详情/仓位/订单/跟单者/雷达指定数值字段，从原始 JSON 精确解析十进制（有限指数展开；不经过float64）；对照旧 TEXT/INTEGER 精确值、REAL 的 IEEE 位近似表示。结果标记 exact_match/mismatch/real_approx_match/real_mismatch/raw_only/legacy_only_unverified/derived_only_unverified/invalid_raw/invalid_legacy/missing；未确认原始值为NULL；原始 REAL 近似匹配不证明历史精度。币种/单位只取明确对应的原始字段，无证据不以USDT或quoteAsset默认补足。按来源/逻辑数据集/字段/单位/核验状态统计逐值对账；不把重复观察及修订加总成账户收益。
- 时间逐字段解析明确的旧RFC3339时间和毫秒字段，另核验订单原始 orderTime/orderUpdateTime；记录 reported/missing/invalid 和时间覆盖最早/最晚，保留不同时间语义。observed_at 仅取已记录观察或首次发现时刻；不将事件/来源/采集时刻冒充历史 available_at。原始时间字节仍完整保留。
- 历史资格：Binance 在旧已发布且满足90D/PNL/DESC、完整分页和成功状态基础上，逐批验证1000行唯一来源身份、连续排名、每行 raw leadPortfolioId 与来源键一致、请求JSON有效及UTC时间。911Quant 核验成功 run→response→observation→record、来源键、endpoint/scope、原始记录在实际响应中的直接字节证据和观察时间；没有直接来源ID的嵌套仓位不单独授权。复核结果 historical_verified / pending_review / not_confirmed；保留 M00 原候选原因/计数/引用及历史排名行数。historical_verified 还必须能关联本次导入的原始证据SHA256；完整导入后才纳入历史资格视图。尚未核验真实库，191候选不预设全部通过；唯一未核验Top100仍须使用 archive.PendingReview 的原批次证据专项审查，证据不足不授予、不丢弃。历史事实视图不包含当前活动状态或可执行任务，不能用于绕过 ADR-024。
- 测试新增：两套同一 lineage 快照、重复导入和旧修订保留、不同lineage拒绝、暂存路径拒绝、原始金额/零/缺失/指数/REAL核验、历史可用时间不伪造、整批单行身份冲突拒绝、错误雷达响应拒绝、字段检查篡改检测、历史资格并集。测试代码已编写，当前工具环境 Go 1.23.2，GitHub/依赖下载网络不可用，不能声称新批本地或CI已通过。正式Go 1.25双平台CI以新提交实际Actions为准。

### A 批本机联合验收

先运行上一节 archive、archive-verify（同一快照已通过可复用原stage）。以下命令以新独立业务库为目的地，lineage为本次人工明确的同一旧库来源标识；以后该旧库的更新快照复用同一个lineage，但使用各自独立stage。不要用同名lineage合并独立安装。源/暂存/业务文件及所有其他写入者必须停止；保留旧库备份，预留暂存、业务证据、WAL和备份所需磁盘空间。不提交本地数据库、原始报告、来源ID或原始请求。

```powershell
$business = "data/m01-business-20261214.db"
$lineage = "legacy-go-trade-main"
go run ./cmd/gotrade legacy evidence-import $main $holdings $stage $business $lineage | Out-File -Encoding utf8 audit-output/m01-business-import.json
if ($LASTEXITCODE -ne 0) { throw "evidence import failed" }
go run ./cmd/gotrade legacy evidence-verify $main $holdings $stage $business $lineage | Out-File -Encoding utf8 audit-output/m01-business-verify.json
if ($LASTEXITCODE -ne 0) { throw "evidence verify failed" }
$b = Get-Content audit-output/m01-business-verify.json -Raw | ConvertFrom-Json
$b | Select-Object Complete,TotalIdentities,TotalRawEvidence,TotalRevisions,TotalHistoricalEligible
$b.ProofCounts
$b.ProofReasons
$b.IssueCounts
$b.Tables | Format-Table
$b.FieldChecks.PSObject.Properties | Select-Object Name,Value
$b.TimeChecks.PSObject.Properties | Select-Object Name,Value
$b.TimeCoverage.PSObject.Properties | Select-Object Name,Value
# 再运行同样的 evidence-import 和 evidence-verify，核对总数不变。
# 备份到未存在的文件，恢复到另一新路径；以 evidence-verify 核验恢复库。
go run ./cmd/gotrade db backup $business data/m01-business-backup-20261214.db
if ($LASTEXITCODE -ne 0) { throw "backup failed" }
go run ./cmd/gotrade db restore data/m01-business-backup-20261214.db data/m01-business-restored-20261214.db
if ($LASTEXITCODE -ne 0) { throw "restore failed" }
go run ./cmd/gotrade legacy evidence-verify $main $holdings $stage data/m01-business-restored-20261214.db $lineage | Out-File -Encoding utf8 audit-output/m01-business-restored-verify.json
if ($LASTEXITCODE -ne 0) { throw "restored verify failed" }
```

剩余门槛：新批CI、真实两库全部表映射与隔离项处置、按字段金额/时间/身份和旧关联逐项核验及解释差异、业务证据库真实重复导入/备份恢复、唯一待复核身份裁决（无法补证需用户确认）、公共运行schema接入协调。暂存与业务证据库都不代表采集已实现；不生成深采授权、不启动请求、不进入V1.3、不关闭Issue #2。

## 2026-12-14 · A 批真实规模迁移性能整改（PR #14）

c08c7d8 双平台 CI 49302525381 / 49302542080 success；Windows 本机七包测试通过。实际 1.08GB 旧主库和 101MB holdings 的离线暂存迁移输出 Archive PASS，暂存库 2,561,744,896 bytes。业务导入 15:21:16 起，17:04 尚未返回报告；业务库 5,292,101,632 bytes，WAL 9,801,512 bytes，最后写入 16:40:27，CPU 仍增加；用户随后停止进程并保留 db/WAL/SHM。性能门槛未通过，不等同于数据损坏或业务导入通过。见 Issue #2。

本次兼容原有 archive/business DDL 与摘要（逐字核对未变），不删除数据，不修改 M00 公共 migration，不引入新的运行授权或网络请求：

- 固定历史资格存在性查询从选择性最高的 source/source_id/raw_hash 索引进入，经 evidence_id 和 (row_key,revision,import_id) 索引关联，LIMIT 1；不再对每个资格反复统计三表全部匹配。原证据哈希和本次导入关联条件保持不变。SQLite 3.46.1 独立内存样本 EXPLAIN 已显示三个 SEARCH，实际 Go 驱动及真实库性能仍须 CI/本机验收。新增 20,000 行固定合成样本查询计划、缺失/跨批证明拒绝测试。
- 暂存和业务行按原有受限页批量回读；回读仍逐行校验原始 bytes、digest、字段检查、时间检查、身份、修订、关联及 NULL；同页事务中先写后验，失败回滚。现有业务导入 receipt 的连续 ordinal 前缀视为已提交批次；不跳过内容核验，已有完整页只读核验，不再执行重复 INSERT/写事务；缺失后缀继续导入，断号/冲突拒绝。保留原先已通过的快照与候选核验，不凭库大小或行数宣布完成。新增部分 receipt 后缀恢复、gap 拒绝等测试。
- 复用本次 archive 已审计的主库报告与候选映射，减少两次重复全库 Audit；完整性、外键、源 SHA256 前后校验、原始内容与业务回读均保留。没有实现无扫描直接完成：旧版未保存独立完整阶段标记，续跑仍需读取旧快照和暂存/业务证据。
- CLI archive/evidence-import/evidence-verify 新增 stderr 阶段、表名、行数、百分比、速度及阶段耗时，每约15秒输出心跳；stdout 仍仅最终 JSON，心跳表示程序存活，不代表行数持续变化。完整性检查等无已知总数阶段显示耗时，不虚构百分比。Ctrl+C 通过原上下文取消，保留已有事务。
- 当前不改旧版大库的存储编码及重复载荷，不执行 VACUUM/清理、不做原地破坏性迁移。磁盘放大整改及更大真实规模性能评估仍待本机结果后统一设计，不能把本次兼容续跑视为磁盘已优化。新增代码尚需当前提交 CI 与真实库验证；PR #14 保持 draft，不进入 B 批。

### 原路径恢复（仅在最新 CI 通过、旧迁移进程停止后）

无需重复执行 archive 或删除任何数据文件。原 D1 旧快照保持不变；不要手动删除 SQLite WAL/SHM，不要并发访问写入。仅重新运行 evidence-import（识别现有 receipt），JSON 输出到原报告的新临时文件名；退出码成功后再执行 evidence-verify。下面仍使用原 lineage 和业务路径。

```powershell
cd D:\Projects\go_trade_v2
git switch feature/m01-migration-v1.2
git pull --ff-only
$main = "data/legacy-snapshot-20261214/go_trade.db"
$holdings = "$main.holdings.db"
$stage = "data/m01-stage-20261214.db"
$business = "data/m01-business-20261214.db"
$lineage = "legacy-go-trade-main"
go run ./cmd/gotrade legacy evidence-import $main $holdings $stage $business $lineage |
    Out-File -Encoding utf8 audit-output/m01-business-resume.json
if ($LASTEXITCODE -ne 0) { throw "evidence resume failed" }
$b = Get-Content audit-output/m01-business-resume.json -Raw | ConvertFrom-Json
$b | Select-Object Complete,TotalIdentities,TotalRawEvidence,TotalRevisions,TotalHistoricalEligible
$b.ProofCounts
$b.IssueCounts
```

独立 evidence-verify、资格待复核、差异处置、重复导入和恢复仍需继续验收，当前真实业务库未验收通过。

## 2026-12-15 · A 批真实库差异整改、紧凑证据库与最终验收工具

真实恢复证据（4905f44，Issue #2 记录）：00:01:33–00:39:05 共37m32s，191条资格关联同秒完成；Complete=true，来源1963，原始证据476640，行/修订1530237，历史资格191（Binance 177、911Quant 14），未确认1771、待复核1。旧主/holdings保持不变。唯一已见隔离原因 missing_original_payload=448332，全部为 radar_observations。旧仓库1205fb3的006_radar.sql证实该表只有response_id,row_number,record_id及两端外键，本来不含raw_json；此为 V2 分类错误，不是旧证据缺失。

本批在同一PR #14集中修复，保持公共schema 1及M00迁移不变，新增 M01 私有业务格式2（原DDL字符串不变，元数据版本区分编码及映射）。

- 原格式1可继续按历史语义打开、核验，不悄悄修改旧证据或旧隔离键；新建业务库使用格式2。新增 evidence-compact <existing-v1-db> <compact-v2-db> <lineage>，针对真实已完成、单一快照的格式1业务库，读取原receipt/manifest/身份/资格/原始记录，逐页重新计算旧映射、完整核验旧记录与证据，并生成格式2新路径。两库不能相同，源为无sidecar的只读不可变文件，前后SHA一致。支持同一转换目标中断后按连续receipt前缀核验续跑；其他import或格式拒绝，非单一快照拒绝。新库目标事务先写后验；核验失败不置complete。保留旧库回退，不覆盖或自动删除；不是再次从旧项目全量导入，但必须读取现有业务记录并重编码。转换完成只代表既有业务库转换通过，另行 evidence-verify 与真正旧源/暂存逐字节对账。
- 识别主库 radar_observations 的精确复合PK(response_id,row_number)、正数response/record ID及非负row_number；关系证据标记relation，无伪造JSON，不生成额外原始证据。恢复基于旧PK的稳定键并保留原typed row revision digest。两端ID、关系行、原始载荷有效性、缺失/坏父项及引用覆盖核验；关系异常阻断完成。报告 CorrectedRadarLinks、RadarLinks、原/新记录和证据总数；不能仅凭448332计数解除隔离。旧库与新库均完整保留，但新库中每条receipt/修订不重复计数。关联检查为引用存在与父载荷有效性；不宣称每条历史事件已证明原响应逐字成员资格，独立历史资格证据仍按原严格规则。
- 格式2采用有界DEFLATE无损编码，仅缩小时使用；原始证据SHA与typed row revision仍针对原始字节。对带evidence_id且含相同原始证据字节的typed row，可移除其中一个精确base64 token，保存偏移及剩余载荷，从原始证据恢复原字节后逐行比对；不改其它字段、NULL、REAL位、原始JSON。字段/时间检查也在缩小时压缩。保留旧文件供回滚，实际磁盘收益以 PreviousBytes/CompactBytes 实测，不声称压缩率；转换期间需预留新库及WAL空间，验收前不得清理原库/暂存。未实现跨不同逻辑证据ID的全局blob共享。
- 独立核验先完成旧两库审计、暂存manifest/候选/外键/完整性核验，再一次源行扫描同时对照暂存页与业务页，避免重复扫描源行；业务库完整性及FK检查仍完整执行。雷达历史证明查询每个响应只向Go传输一次raw payload，顺序及证据判定不变。进度不再为checked阶段重置起始时钟；小于1秒显示rate n/a。实际性能待复验。
- 新增 Reconciliation：互斥源行处置、未解释差异行数、全部指定数字字段状态/币种单位状态、UTC时间覆盖及同语义原始/旧时间比较、最多各200条金额/时间差异样本（旧REAL样本为IEEE位文本）。对详情、仓位、跟单者、雷达增加已知旧时间字段比较；未知时区或单位不推定。FieldChecks/TimeChecks/TimeCoverage 仍为全量分组统计，不把重复快照累计为资金收益。SourceAndStageChecked与TargetIntegrityChecked区分转换及独立验收。
- 新增 pending-review <main-db> <staging-db>，使用暂存候选定位专项身份、比对原始快照SHA及旧复核内容，再查询相关run/口径/分页/报告规模/实际行数/唯一排名/原始ID匹配/原始摘要。输出仅本机；保留 pending_review_no_authorization，人工评估是否能补足证据，不自动授予、不丢弃。旧版唯一未核验身份的最终结论仍未知。
- 新增合成测试：格式1错误隔离转换、源文件SHA不变、格式2独立源/暂存核验、重复转换记录数不变、孤儿关系拒绝、原始证据字节压缩及引用回读、专项证据查询、进度统计；旧跨快照及篡改回归保留。新提交CI与真实转换、独立核验、备份恢复待实际执行，不预设通过。真实数据报告不得提交Git。

### 本机验收（最新 CI 通过后）

必须停旧及新库写入者。现有完成的格式1库无需重跑archive或evidence-import。若SQLite sidecar仍存在，先正常关闭所有连接并使用受支持的数据库管理流程，严禁手删。新目标路径供非覆盖转换及安全回退；保留原5.29GB库。以下输出报告仅本机。

```powershell
$main = "data/legacy-snapshot-20261214/go_trade.db"
$holdings = "$main.holdings.db"
$stage = "data/m01-stage-20261214.db"
$old = "data/m01-business-20261214.db"
$compact = "data/m01-business-compact-20261215.db"
$lineage = "legacy-go-trade-main"
go run ./cmd/gotrade legacy evidence-compact $old $compact $lineage | Out-File -Encoding utf8 audit-output/m01-compact.json
if ($LASTEXITCODE -ne 0) { throw "compact failed" }
go run ./cmd/gotrade legacy pending-review $main $stage | Out-File -Encoding utf8 audit-output/m01-pending-review.json
if ($LASTEXITCODE -ne 0) { throw "pending review failed" }
go run ./cmd/gotrade legacy evidence-verify $main $holdings $stage $compact $lineage | Out-File -Encoding utf8 audit-output/m01-compact-verify.json
if ($LASTEXITCODE -ne 0) { throw "independent verify failed" }
$c = Get-Content audit-output/m01-compact.json -Raw | ConvertFrom-Json
$c | Select-Object Complete,FormatVersion,PreviousBytes,CompactBytes,CorrectedRadarLinks,TotalIdentities,TotalRawEvidence,TotalRevisions,TotalHistoricalEligible
$c.RadarLinks
$c.IssueCounts
$v = Get-Content audit-output/m01-compact-verify.json -Raw | ConvertFrom-Json
$v | Select-Object Complete,SourceAndStageChecked,TargetIntegrityChecked
$v.Reconciliation | Select-Object SourceRows,Mapped,Quarantined,RetainedOldOnly,Unaccounted,AmountStates,TimeStates,TimeComparisons,UnitComparisons,UnknownUnits
$v.ProofCounts
```

实际同一快照预期对账1963/476640/1530237/191不变，448332关系行全部核验、错误隔离0（若存在真实差异必须保留并解释，不能硬编码）。专项报告先保留pending，需用户确认处置；独立对账及备份恢复须实际通过；公共运行schema接入仍由00协调，未进入B批。

## 2026-12-16 · A 批 V1.1–V1.2 本机离线验收收尾（PR #14）

验收代码 f272dba26d4fbf0aa25440cb1ddefeaf976f3afe；[Push CI](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49552244545) 与 [PR CI](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49552253327) 均 completed/success。用户 Windows 本机在该代码版本完成 test/vet/build 后执行真实库验收，以下仅保存汇总；真实数据库、原始报告、来源ID及响应不得提交。

| 验收项 | 实际结果 |
|---|---|
| 紧凑格式2转换 | Complete=true；耗时1h16m16s；业务库 5,292,384,256 → 2,985,807,872 bytes，缩小43.58% |
| 旧源/暂存/业务独立对账 | 20m33s；Complete=true、SourceAndStageChecked=true、TargetIntegrityChecked=true |
| 源记录互斥处置 | 1,740,505 = 1,530,237 已映射 + 210,268 按设计留旧；隔离0、未交代0 |
| 来源身份 / 原始证据 / 修订 | 1,963 / 476,640 / 1,530,237 |
| 历史资格 | historical_verified 191（Binance 177、911Quant 14）；not_confirmed 1,771；pending_review 1 |
| 雷达关系 | 448,332/448,332 verified；无效观察、缺失/无效响应或记录均0；引用覆盖15,255个响应、289,662条记录 |
| 时间及单位 | 已知同语义可比较时间差异0；缺失/不可比不推定；625,505项应有单位而未知，继续标未知 |
| 金额差异 | 3项 estimatedPnl 的 real_mismatch，经针对准确修订的只读原始归档查询，均为 JSON -0.0（IEEE 754 8000000000000000）与旧 REAL +0.0（位0）；经济数值无差异，原始字节与位表示保留，机器报告仍保留3项位差异，不改历史证据 |
| 重复导入及离线恢复流程 | 2026-12-16 02:41:01 用户运行恢复副本重复导入脚本输出 Repeat Import PASS、Complete=true；四项总数及191资格与基准一致，雷达关系全量通过，脚本隔离/未交代计数检查没有失败 |

唯一待复核身份：两次历史90D PNL降序任务都成功并记录第54名，均只取2页共60条，60个唯一身份/排名且原始ID匹配，无完整发布；两次原始载荷摘要相同，不把重复证据当两个独立完整榜单。用户明确确认不纳入本轮永久资格认证，不再作为A批阻塞项。保留原始记录及 pending_review/no_authorization，不删、不伪造从未Top100状态；后续若出现满足规则的证据再认定。获准结束本轮专项，不视为人工授权或改变 ADR-006/024。

恢复流程使用停写无sidecar的独立文件 legacy backup、恢复新路径文件及源/备份/恢复 SHA256 比较，再在恢复副本运行 evidence-import；用户提供的是脚本尾部 Repeat Import PASS，前置 Backup PASS/Restore SHA256 PASS 两行未单独附出，按连续脚本的退出检查判断前置步骤完成，不声称直接看到各SHA值。原先已验收业务库未作为重复导入写入目的地。该流程不等同于公共 db backup/db restore 在线大库实测；实际存储预算和运行库备份/恢复仍需D批验证。保留旧源、暂存、格式1、格式2和备份；不自动删除、不切换运行库。

结论：A 批离线数据迁移、独立对账、差异解释、资格专项处置和恢复副本幂等本机验收达成；未启用远程请求或任何活跃深采授权。B 批 V1.3–V1.5 下一步为 ADR-024 动态准入、共享预算/旧guard接管、完整榜单；先完成本 PR 文档收尾CI/评审及合并，以合并后的 main 为基线。M01 私有格式2与公共运行schema、版本分配对接由 00 总控协调；不能把已验收离线证据库直接接管运行。Issue #2 为全模块 Epic，继续开放至D批正式验收。

## 2026-12-16 · B 批 V1.3–V1.5 集中交付

基于已合并 A 批的 main 56bdd3f；本轮新增独立 M01 runtime，复用 M00 schema 1/storage/clock，使用模块私有 m01_runtime_meta、m01_member、m01_rank_job/schedule/page/item、m01_source_status、m01_guard/request/payload、m01_lifecycle_event。未改公共 migration、未覆盖离线业务归档、未改其他模块，不把离线证据复制为可执行旧任务。因为公共 scheduler 尚无共享预算/租约原子钩子，本批私有任务/租约与请求记账在同一 storage.Write 事务；公共调度契约与正式统一 schema 后续由00协调，不另行改变已验收公共接口。

| 子版本 | 具体已实现 | 验收状态 |
|---|---|---|
| V1.3 | 只读紧凑格式2种子核验（单一完整导入、身份覆盖、证明关联、前后文件哈希）；永久资格与活动授权独立；ADR-024 Core/退100/退1000/归档状态、真实回归和幂等回归事件、补缺待办；unknown/pending_review/not_confirmed/归档禁深采 | 固定时钟、完整榜单合成数据、格式2样本通过；本机真实种子待验 |
| V1.4 | 读取并核对旧 guard/config，不删除锁、不重置消耗；排他标记及每次持久记账外部 seal；来源滚动窗口、排名端点额度、榜单预留、任务独立额度、间隔、失败退避/Retry-After、页边界暂停/续跑/取消、跨进程租约代次、过期恢复；持久榜单周期与优先任务占位 | 合成故障、固定时钟、两句柄及重复批次通过；Windows 锁行为与真实 guard 待验 |
| V1.5 | 固定 Binance 90D/PNL/DESC/PUBLIC POST 适配器，34页 Top1000，原始响应按 SHA256 去重、请求/响应回执、完整回读校验、原子发布与资格更新；前一完整榜单查询、持久事件游标、状态与进度 | 合成1000行/34次、重放及异常批次不发布通过；真实请求未执行 |

具体语义及安全边界：

- 种子从已独立对账的 format2/单快照业务库只读提取，初始化需要人工 `--verified` 明确确认；独立写入新 runtime。真实 A 批预期 1963/191/1771/1，初始活动全部 unknown，不因已履行离线迁移自动授权。保留原资格 proof 与种子摘要；后续满足完整实时 Top100 证据才可新增资格。现有 pending 不人为授权。种子上限100000身份，超过则明确拒绝，不截断；不会在初始化时读取并复写全部历史载荷。
- 策略默认 30/14 天、最大可比较间隔48h、单批最长30m（首个已记账请求起算）；初始化可显式配置，保存在 runtime 内。观察只累计两个连续有效、同口径榜单之间的可比较时间，失败/停顿/长期缺口不补时；仅有历史证明、首次有效榜单已在101–1000或未入榜时仍不得推断新的活跃期；实际进退、回归才触发。归档保留原证据及历史资格，重新进入1000可开启一次30天观察，回100恢复核心。旧普通身份离榜不产生深采/退出事件。911Quant 保留种子资格但活动一律 unknown，待 C 批独立适配器和授权策略。回归事件及 backfill_pending 持久存储，具体水位补采执行归 C 批。
- 所有 B 批真实 HTTP 只能由显式 `ranking --live` 或 `schedule-tick --live` 触发。仅 Binance 排名接口已接入外部发送门禁；深采/雷达/Smart Money/探测等外部适配器尚未实现，不存在绕行发送。授权查询不是发送许可；C 批新增实际发送入口必须在同一原子门禁内重新校验身份、活跃能力、租约、每端点预算及外部 seal。预留为 min(旧来源上限,40)，排名请求单批预算40（34页+6预留），并非自动重试40次；失败批次终止，下一批新ID、重新完整采集。P0榜单为唯一已实现的联网队列，P1–P3 深采队列和完整跨类别优先级/饥饿观测归 C/D 批。
- 接管只兼容核对过的旧项目 guard 文件/锁协议。必须由操作员确认所有旧采集及其他共享上游请求者停止，且旧锁目录不存在、历史与配置完整可读，不清除已有旧锁。旧数据/配置不被改写；在旧锁目录创建非旧 owner-v2 格式的持久排他标记，审阅的旧 guard 会拒绝未知内容。未审阅旧二进制或人为删锁无法保证排他。旧来源日志中未能可靠分类至端点的请求保守计入排名端点窗口；空历史等待整小时；未知字段、时钟回退、文件改动、锁/预算 seal 不一致停止联网。每次请求先提交不可退款的 debit，再更新外部 seal，最后重查租约、标记、额度和停止条件；崩溃后已消耗不退款，过期不可确定在途请求使批次失败并至少冷却一小时。429 尊重 Retry-After 且至少一小时，401/403/418 不自动解除；其他失败退避。旧 guard 不变、更换/移除锁或复制旧 runtime 都不能作为自动解除手段。接管中断/外部 seal 不匹配需人工对账，当前没有自动修复或回退解锁命令，运行库恢复后预算/阻断状态实际对账仍属D批。禁止随意清理标记或并行启动旧采集器。
- Top1000 固定34页(30/页)，完整响应成功、逐页报告总数和预期页长、身份/排名唯一、精确十进制 PNL 降序、逐页请求及原始哈希回读；末页超出1000的载荷只保留不索引。接口无原子 snapshot token，当前一致性校验不能证明所有页在同一瞬间形成。初始 fffee9d 把总数变化当作整批失败，实际第10页出现总数波动；下文整改后，总数变化本身只作为可审计指标，任何真实覆盖不足、重复身份、排序漂移或证据不一致仍拒绝发布。超限响应保留明确失败及有限响应片段，不把截取内容视为完整证据。候选字段原文保留，缺失不补零；不计算研究排名或收益。失败、暂停中途、过期及不新鲜覆盖使旧榜单仍可展示但活动授权保守 unknown。
- `schedule` 持久配置1h–168h周期（显式指定；默认未启用）；`schedule-tick` 到期才原子创建一份批次，跨进程复用同一ID，与手动互斥，停机不补发多周期积压；终态后从观察到终态时刻起安排下一周期，已暂停需手动 resume。B 批提供单次 tick 而非常驻服务，由外部 Windows 任务调度/后续 M08 显式触发；不自动安装任务、不后台开网。手动/自动都共享同一 guard。状态返回配置、剩余额度所需窗口用量、冷却及最近任务；排名查询上限1000、原始项合计16MiB（超限返回错误）；事件按 rowid 分页。
- 新增单元测试：合成有效完整榜单、原始字段null、重复批次不发请求，状态/资格/事件及查询，普通和待核验零授权，无接管零调用，锁拒绝，暂停续跑/跨句柄租约，过期在途扣费，429、滚动窗和旧端点计费、外部 seal 或旧文件变更阻断，固定时钟边界、错误/重复数据、精确 PNL、调度持久化/漏周期不追发，以及 compact fixture 的真实格式2种子读取。Linux Go 1.25.0 本轮 `go test -count=1 -cover ./...` 八包成功（collector 70.1%），`go vet ./...`、`go build ./...`、`go mod verify`、`git diff --check` 通过。合成数据不代表远程字段已真实核验；待本次 PR CI 和下面本机验收。

### B 批本机验收顺序（先离线）

```powershell
cd D:\Projects\go_trade_v2
git fetch origin
git switch feature/m01-collection-v1.5
git pull --ff-only
git log -1 --oneline
go test ./...
if ($LASTEXITCODE -ne 0) { throw "test failed" }
go vet ./...
if ($LASTEXITCODE -ne 0) { throw "vet failed" }
go build ./...
if ($LASTEXITCODE -ne 0) { throw "build failed" }
$compact = "data/m01-business-compact-20261215.db"
$runtime = "data/m01-runtime-20261216.db"
# 仅当 $compact 确实是 A 批通过独立对账的停写格式2文件。runtime 必须是新路径。
go run ./cmd/gotrade m01 init $runtime $compact --verified
if ($LASTEXITCODE -ne 0) { throw "runtime init failed" }
go run ./cmd/gotrade m01 status $runtime
go run ./cmd/gotrade m01 latest $runtime
# 替换成实际旧项目根目录，只读盘点，不接管、不联网。
$oldRoot = "D:\Projects\go_trade"
go run ./cmd/gotrade m01 inspect-guard $oldRoot
```

离线预期：1963/191/1771/1（相同 A 快照）、全部活动 unknown、没有有效发布、没有新请求、HandoffReady=false。将实际状态汇总和只读 guard 检查提供验收，不提供源身份/原始载荷或秘密。核对旧进程、guard 文件时间、限流、现有锁、其他共享请求者，再做实际接管，不急于执行下列命令。

接管后真实试运行（**仅在上述核对通过、停止全部旧及共享请求者的前提下**）：

```powershell
go run ./cmd/gotrade m01 takeover $runtime $oldRoot --old-stopped
go run ./cmd/gotrade m01 status $runtime
# HandoffReady=true 且预算、阻断状态正常才运行；不得通过删除锁解除阻断。
$batch = "rank-" + (Get-Date -Format "yyyyMMdd-HHmmss")
go run ./cmd/gotrade m01 ranking $runtime $batch --live
go run ./cmd/gotrade m01 job $runtime $batch
go run ./cmd/gotrade m01 status $runtime
# 复跑相同已完成ID验证 Used/共享窗口/事件不增加；暂停/续跑在另一终端。
# go run ./cmd/gotrade m01 pause $runtime $batch
# go run ./cmd/gotrade m01 resume $runtime $batch
# go run ./cmd/gotrade m01 ranking $runtime $batch --live
# 仅真实完整发布后查看本地样本；勿提交原始响应。
go run ./cmd/gotrade m01 latest $runtime 5
# 周期由用户确认后显式配置；外部调度调用 tick，无隐式请求。
# go run ./cmd/gotrade m01 schedule $runtime 24h
# go run ./cmd/gotrade m01 schedule-tick $runtime --live
```

B 批退出门槛：Windows 本机真实种子及只读 guard 核对，接管前后真实消耗/锁不重置、一个有效完整真实 Top1000、重复批次零新请求，以及失败和续跑可审计。保持 draft，未声明 B 批正式通过，不关闭 Issue #2。C/D 批实际采集、长期资源、调度优先级、恢复和数据对账仍需按计划验收。

## 2026-12-16 · B 批真实分页验收整改（PR #15）

初始代码 fffee9d [Push CI](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49754836381)、[PR CI](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49754843943) completed/success。Windows 用户本机 test/vet/build 无报错；真实格式2种子初始化、重新读取一致（1963身份，191已核验、1771未确认、1待核验，初始活动全部unknown，外部请求0）。旧 guard 只读盘点239历史请求、最近1h 0、8s/500/排名80；旧锁仅已过一个窗口的 write-pending，旧项目离线恢复命令在 OS 锁校验后归档原锁、保留原限流记录，无联网。真实接管 HandoffReady=true、GuardBlocked=false、RankingReserve=40，未清空消耗。用户核对紧凑原件/备份及旧快照/备份 SHA256 一致，执行删除4个冗余格式1/恢复演练副本；保留格式2及备份、旧快照及备份、Stage、旧项目主/holdings/WAL、guard配置状态和接管标记。不再要求使用已删除的格式1文件。

首次真实采集 2026-12-16 18:16:33–18:17:47 UTC：连续9页成功、270条索引；第10页返回成功JSON及30行，报告总人数由9239变为9238，跨页身份重复0（用户实际只读原始证据盘点前10页，每页30行）。失败原因 reported_total_changed；Used=10、NextPage=10、没有发布、资格及活动状态未变化；真实持久滚动扣费10、源冷却约60s，未自动重试。此为实测通过的请求间隔、失败拒绝发布与保留证据，不是真实完整 Top1000 通过。

整改：
- 逐页 total 代表该次返回的可见人口规模，不是原子快照 token，也不是已采集身份数量。仅总数发生变化不再作为整批失败条件；仍要求每页报告 total>=1000，实际页长等于 min(30,total-offset)，固定口径的34页及1000个唯一连续排名、每页/跨页准确PNL降序、全部原始请求/响应哈希和回执回读匹配。禁止通过截断、补零、忽略缺口或重复补齐1000。末页超出1000的原始身份也参加跨页重复检查，但不创建额外身份/排名记录。
- 所有报告总数逐页保持实际值（原始 JSON、m01_rank_page.total）。首值与第一提交页核验；新增 job/status 汇总 CommittedPages、IndexedRows、Min/Max/LastCommittedTotal、ChangedTotalPages（已提交且不同于首值的页数）。这些字段查询原有表，不引入 DDL 或改动现有库；失败的原始响应仍通过原请求回执保存，不算已提交页、不计入已提交总数汇总。缺少完整覆盖或检测到实际排序/身份漂移仍整体失败；没有证据能保证各页同一瞬间形成，不把该观察批次宣称为交易所原子时间快照。
- 无新增请求、无修改限流、无重置预算、无迁移/重新接管、无自动重试。先前失败批次仍为终态并保留10次请求。新增合成回归：第10页9239→9238、之后增加，34页1000行发布及重开幂等；变化伴随 total<1000、短页、重复身份、跨页排序异常或末页原始尾部重复仍拒绝发布；已提交总数元数据被修改但原始响应不一致时，最终回读仍失败。
- 验收：先确认本提交 Go test/vet/build 与双平台 CI；用户使用原 `data/m01-runtime-20261216.db`，不要重跑 init 或 takeover，不删锁、不恢复旧 runtime 备份、不重置时间/额度。待 guard 自然恢复（HandoffReady=true、GuardBlocked=false 且排名滚动额度充足），创建新批次ID执行一次 `m01 ranking ... --live`，然后查询 job/status。完成预期 State complete、CommittedPages=34、IndexedRows=1000、Used=34、RankingHealthy=true、核心100；检查实际 totals 汇总及资格计数。仍不成功时保留输出及证据，不盲目重试。不关闭 #2，不合并 draft，待 B 批完整真实验收。

本次代码的本地 Linux Go 1.25.0 验证：`go test -count=1 -cover ./...` 八包成功（collector 70.7%）；`go vet ./...`、`go build ./...`、`go mod verify`、`git diff --check` 均成功。真实用户数据库及网络未在开发环境访问；本次新提交的双平台CI和修复后的真实批次另行核验。

## 2026-12-16 · B 批 V1.3–V1.5 真实验收结论（PR #15）

验收代码 8c13084；[Push CI](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49871180326) 与 [PR CI](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49871192648) 均 completed/success。用户 Windows 本机真实采集与只读综合验收如下（只记录汇总，无原始载荷、数据库或来源身份）。

| 验收项 | 实际结果 |
|---|---|
| 成功批次 | 2026-12-16 18:29:17–18:33:44 UTC，约4m26s；State=complete，NextPage=35，CommittedPages=34，IndexedRows=1000，Used=34/Budget=40 |
| 发布及覆盖 | RankingHealthy=true，HandoffReady=true，GuardBlocked=false；首/最小/最大/末页报告总人数均9236；ChangedTotalPages=0；真实并未在本成功批次遇到人口波动，变化允许场景由合成测试覆盖 |
| 身份与资格 | 1963→2161（+198），historical_verified 191→204（+13），not_confirmed 1771→1956（+185），pending_review=1不变 |
| 当前活动 | 100 core，2061 unknown；永久资格不等同活跃授权 |
| 真实请求与旧预算 | 最近1h 44=首失败10+成功34；每8秒间隔、500来源小时额度、80排名小时额度、40榜单预留。原239次历史与44次新请求共283条持久记账 |
| 原始响应/页/排名 | m01_payload 44；m01_rank_page 43=9+34；m01_rank_item 1270=270失败批已提交索引+1000成功批发布索引。失败批不被发布、保留原始证据与扣费 |
| 同ID重复执行 | 用户实际 Repeat Ranking: PASS；已完成ID重复调用返回complete/Used=34，前后六表记录数完全一致（283/44/43/1270/2161/13），无新增请求、证据、页、排名、身份或生命周期事件 |
| 榜单读回 | Ranking Readback: PASS；最新发布一致、Fresh=true、1000项连续排名且1000个唯一来源身份 |
| 准入只读抽样 | Core Authorization: PASS（允许），Ordinary Authorization: PASS（拒绝），Pending Authorization: PASS（拒绝），Radar Authorization: PASS（尚未确认活动，拒绝） |
| 最终检查 | 用户输出 B Batch Final Check: PASS；真实持久 lifecycle_event 共13条，复跑不增 |

B 批退出：V1.3–V1.5 按此范围本机验收达成；PR #15 收尾为文档，不改变已验收代码或运行库。真实暂停/强退恢复、长时间运行及备份后预算对账不是上述本机脚本实测项；此前合成固定时钟及跨句柄故障测试覆盖状态边界，完整实地故障演练归D批。尚未实际联网深采或采集 911Quant，读取 authorize 不等同请求适配器已接入；不宣称所有深采入口已实际验证。后续 C 批 V1.6–V1.7 基于合并后的main，集中接入 Binance详情/订单/仓位/资金/跟单者、补采执行、实际跨类别优先级与911Quant独立适配器/活动/预算。所有新发送入口必须复用原子门禁，不能因已通过排行榜而绕过。运行库继续使用当前文件及已接管 guard，不重建、不清锁、不启用旧采集器；Stage 及源/格式2备份保留至 D 批最终对账，通过后再决定清理。用户未配置常驻调度，Schedule=null，不擅自启用。Issue #2 保持开放，D 批正式验收后关闭。公共进度同步交00总控协调。

## 2026-12-16 · C 批 V1.6–V1.7 集中实现（待真实验收）

基线 main d99ac4edbae175e2249f1d387c72374bc3eb9527（B/#15 已合并）；开发分支 `feature/m01-deep-collection-v1.7`。旧接口仅只读参考固定提交 1205fb3e3e822a6d0b0c5d9f78aea5745711a827 的 `internal/datasource/binance/{trader,order,position,copier}.go`、`internal/datasource/radar/{client,types}.go`、`internal/collector/{order,order_repair,trader,copier,radar}.go`、`internal/httpclient/guard.go` 和 `configs/collection.guard.json`。不修改旧项目、公共 schema 1 或其他模块。未向两个真实来源发送任何请求；代码能力、合成测试与真实验收分别记录。

### 落地范围及数据语义

| 范围 | 实现 | 不作出的保证 |
|---|---|---|
| Binance detail / funds | 固定 GET detail，验证返回 leadPortfolioId；保存余额、copyAum、copierPnl、positionShow 等全部原始字段。funds 为同一 capability 别名，不发第二份请求 | 未有证据证明单独资金流水或实时权益接口；不计算完整净值、不推断币种 |
| Binance orders | 固定 POST order-history；显式窗口与 indexValue、50/页、准确数字原文和内容指纹；核验 updateTime 降序、游标等于末条更新时间且递减、跨页重复及报告总数。相同时间的页边界保守留缺口 | 源未提供已确认稳定的订单ID，不把指纹称作唯一逐笔成交或可无歧义关联的订单修改；窗口覆盖受源报告语义限制 |
| Binance positions | 固定 POST position-history、50/页，positionId 对应多修订；保留 opened/closed/updateTime 等真实字段。检查总数、短页和重复 | 历史仓位不是实时仓位；失败不判断空仓；分页非原子快照 |
| Binance copiers | 固定 POST copy-traders、30/页，ALL_PNL DESC，copyPortfolioId 对应多修订；保留资产、金额和来源原文 | 不计算统一币种收益或把角色混同带单者 |
| 911Quant | GET /traders、/events、/history、/traders/{id}；数值型直接 trader ID、父子ID交叉验证；独立 profile/position/event/history 逻辑键及修订，保留 sourceTime、数量单位、权益/保证金、PnlKind 等原文 | 名单并无可证实完整性 token；历史 endpoint limited/status 不证明时间覆盖。事件、历史、含历史子集的详情响应可成功保存证据但任务标为 partial（范围未知/limited），不推进完整历史水位 |
| Smart Money | 本批没有联网能力探测或打开新来源授权；保留原有禁止未知能力门禁 | 不宣称该额外能力已经接入 |

JSON 数字按原文保存并使用精确十进制验证已知数值字段；缺失与 null 不补零，未知单位不推断。source_time 索引保留原 JSON 字面值（未知为空，M03 再做规范化），observed_ms 为实际持久观察时间。响应 SHA256 全局去重进入原有 m01_payload，实体修订以来源、交易员ID、类别、逻辑键和 canonical SHA 去重；m01_deep_observation 保留每次成功观察与原响应 JSON pointer；同一抓取响应不会重复保存原始行字节。重复内容仍可有新的观察时间/请求回执；已完成同ID enqueue 不重排、不再发送。4MiB响应上限，超限前缀保存为失败证据，不能视为完整响应。m01 deep-audit 命令从原始请求、响应、分页及索引独立读回，未对全部真实旧业务记录重做 M03 字段标准化。

### 兼容运行库与安全接管

- B 批原 private DDL v1 字面值完全不改。首次 C 版 Open（包括 status）在原 V2 runtime 上验证 v1 marker/hash 后，以单事务增量建立 private v2（`m01_deep_job/attempt/page/revision/observation/watermark/gap`、Radar status/activity/event，含索引）；旧 rank/identity/seed/guard/request/payload/事件、runtime instance、路径和 seal 原样保留。重开同版幂等；v1 正在 running 的排名任务拒绝升级，先用 v1 二进制正常停/恢复。旧程序打开升级库会拒绝版本，**升级前必须停所有写者，备份仍用于离线核验，不能把旧备份直接作为在线回退库**。公共 schema_migrations/user_version 不改。无需重新 init、迁移 compact、takeover Binance 或删旧锁。
- 新深采/发现和排名全部通过同一 `authorization`、`admitSource`、`budgetAdmission`，所有实际 HTTP 在 IMMEDIATE 事务内绑定租约/代次/页/游标、身份/活动、持久任务预算、来源/端点滚动预算和排他；提交共享 m01_request debit 与 deep attempt 后同步外部 seal，发送前再次核查准入、停止标志、租约、P0、旧标记和 seal。无直接可调用的独立 endpoint 网络入口；query/plan/enqueue/repair 不联网。失败、拒绝发送后已记账、不确定在途请求均不退费；过期在途保留并至少冷却一小时，迟到响应只保留失败证据；429尊重 Retry-After 至少一小时，401/403/418保留无限阻断。旧数据及已用额度不清零。
- Binance 保留原 v1 guard 和40排名预留；实际端点限额由接管时已保存且散列核验的配置读取，而非自行假定官方限额。已知旧配置 orders300/positions120/copiers60/detail60/ranking80，源8秒、500/小时；旧未分类历史保守计入每个端点。未知/缺失端点配置禁止发请求。
- 911Quant 独立只读检查、独立 takeover：旧 `data/collection_guard_911quant.json`、`data/collection_guard_911quant.lock`；配置列表 traders240/events180/history30/trader_detail60（旧证据，实机须核对），独立8秒/500滚动窗口、无Binance排名预留；两来源可独立进程运行，共用SQLite短事务且不共享来源额度。旧状态不存在、坏锁、不明配置、不确定历史一律拒绝，不自动初始化旧状态/删除锁；确认空历史时完整一小时等待。实际旧源 guard 核验与接管仍待本机。禁止启动旧程序；不存在旧雷达状态时先交总控核对，不能自行创建空文件。
- Radar 只依据成功验证名单中的直接当前身份暂时开放单交易员深采，独立保守初始新鲜期30分钟（10min名单规划周期，不是Binance排名规则）；仅事件/历史直接证据可建立永久历史资格，但不自动授权详情。名单缺席/失败/过期为 unknown，停止主动详情；保存 presence/not_observed/return_observed 事件，不把缺席解释为退榜、交易停用或空仓，不撤销资格。911Quant长期退榜/归档期限和源 coverage 判定未获确认，暂不发明规则。
- Binance普通Top1000、pending、归档、旧收藏、未知覆盖拒绝 enqueue，调度选择、实际 reserve 和发送前再次检查。回归后保留原水位，有真实 return/enter 事件时 planner 即时安排一次合格刷新；没有已验证运行期水位不拿迁移老时间代替完整覆盖。backfill_pending 不仅凭一次新响应清除，待历史缺口最终对账。

### 增量、补缺与动态任务

- 任务状态 pending/running/paused/complete/partial/failed；单页租约与代次，页成功时原始回执、索引、游标、任务进度及已证明水位同事务。单来源一个在途、单任务1–100请求、页链最大时间采用原 policy MaxBatchAge（初始30min）；跨进程页边界续跑，过期未知请求失败保留；暂停需显式 resume，取消未在途任务不删记录。
- Binance订单首次增量默认最近24h（没有可信运行水位；不声称旧迁移历史已连贯）；以后从最近确认覆盖水位回叠1h，单窗口不超过7d，用户可显式给出 UTC 毫秒 start/end。完成且报告数量匹配/游标/边界核验后才推进连续覆盖；不连续的历史窗口单独保留，不跳过缺口。失败、页预算耗尽、重复、风险边界、历史范围未知写 m01_deep_gap。订单补查可以针对 gap 创建小窗口，独立成功区间的并集实际覆盖原失败窗才允许 reconcile，旧失败记录保留。Planner 考虑已到期的未解决订单缺口，每批有空余槽最多安排一个 P3（上次补查至少1h，cancel 不自动重试），没有额度不强求。对没有时间游标的仓位/跟单者周期性从第一页刷新并去重，无法证明缺失历史时显式 partial，不承诺任意历史可恢复；911Quant历史全量范围未知不做伪时间补采。
- P0 到期/手动排名优先（含待续或已暂停批次），每页重新检查；P1核心/活跃雷达，P2历史观察，P3历史订单补查与Radar history。初始 planner 默认周期（待实测调整）：核心orders1h/detail+positions6h/copiers24h，观察池4倍；Radar traders/events10min/history4h/detail1h；无历史追发风暴。单次计划1–100任务、每源 active 上限1000、一个身份/能力只有一个在途/待执行/暂停任务；调度重查当前资格、到期时间和优先级、缺口及旧回归观察。默认无常驻服务、无隐式联网：`deep-plan`只入队，`deep-tick --live` 每次至多一页，`dispatch --live` P0优先并动态计划/执行，`worker ... <1m..24h> --live` 可显式运行单来源有界循环，Ctrl+C/期限取消，错误保留并停止（预算延迟会按到期时间等待）；另一终端可运行另一来源。未安装系统计划任务或更改原排行榜 Schedule，实际长时运行/故障演练归D。

### C 批本机验收顺序（先离线，等 CI）

以下命令必须在所有旧、新采集器和旧版 gotrade 进程停止的条件下进行。用现有 B 运行库和已接管的旧项目路径，**不要重跑 init 或 Binance takeover**；先备份，再首次 C 版 status（首次 Open 会迁移）。保留 Stage、compact、旧主/WAL 与 holdings 的现有备份。所有真实 ID/原始载荷/数据库不得提交 GitHub。

```powershell
cd D:\Projects\go_trade_v2
git fetch origin
git switch feature/m01-deep-collection-v1.7
git pull --ff-only
git log -1 --oneline
go test ./...
if ($LASTEXITCODE -ne 0) { throw "test failed" }
go vet ./...
if ($LASTEXITCODE -ne 0) { throw "vet failed" }
go build ./...
if ($LASTEXITCODE -ne 0) { throw "build failed" }
$runtime = "data/m01-runtime-20261216.db"
$old = "D:\Projects\go_trade"
$backup = "data/m01-runtime-pre-C-" + (Get-Date -Format "yyyyMMdd-HHmmss") + ".db"
go run ./cmd/gotrade db backup $runtime $backup
if ($LASTEXITCODE -ne 0) { throw "runtime backup failed" }
go run ./cmd/gotrade m01 status $runtime
go run ./cmd/gotrade m01 deep-status $runtime binance_copy
go run ./cmd/gotrade m01 deep-status $runtime 911quant
go run ./cmd/gotrade m01 inspect-guard $old 911quant
```

离线预期 RuntimeVersion=2，原 SeedHash/身份/资格/旧榜单与历史请求无减少（滚动小时自然衰减正常），原Binance guard/seal 正常；新深采请求/任务/修订为0，Radar 未接管时禁止实际请求。用户实际 guard 和状态贴汇总，不提供真实原始源身份；老数据保留。Radar 缺状态/已有锁/阻断，先报告，不执行 takeover。确认旧源写者全部停止且 Radar 独立状态可核验后才显式 `m01 takeover-source $runtime $old 911quant --old-stopped`，等待 guard 自然就绪。

真实验收分小样本：先确认 Binance榜单新鲜、当前核心授权和预算，若过期重新创建一个完整真实排名批次；再选有效核心身份，逐一 enqueue detail（含资金）、orders、positions、copiers，重复同 ID 验证无新增任务，逐页 `deep-tick ... binance_copy --live`（每次最多一页；遇 WaitError 按 due_ms 等待，不盲重试）；`deep-job`、`deep-audit` 对账，普通/pending/归档的所有能力 enqueue 必须拒绝且实际请求数不变。示例：

```powershell
$core = (go run ./cmd/gotrade m01 latest $runtime 1 | ConvertFrom-Json).Items[0].SourceID
$job = "detail-" + (Get-Date -Format "yyyyMMdd-HHmmss")
go run ./cmd/gotrade m01 deep-enqueue $runtime $job binance_copy $core detail 1
go run ./cmd/gotrade m01 deep-tick $runtime binance_copy --live
go run ./cmd/gotrade m01 deep-audit $runtime $job
# inspect deep-job/status, then enqueue orders/positions/copiers with small page budget
# Radar only after independent takeover and no blocker:
# go run ./cmd/gotrade m01 deep-enqueue $runtime radar-list-acceptance 911quant - traders 1
# go run ./cmd/gotrade m01 deep-tick $runtime 911quant --live
# go run ./cmd/gotrade m01 deep-audit $runtime radar-list-acceptance
```

依据真实列表确认 Radar 详情ID，单独采 events/history/detail（缺口区别部分覆盖与业务失败），确认各自记账及完整响应。再测试动态 planner/dispatch、页级暂停和补缺。默认不跑整池、不开始长时worker直到样本对账。真实数据、两个来源的字段兼容性、实际增长率、旧库与新运行库端到端去重范围、跨进程强退及备份后的 guard 对账尚未通过实机；后续 D 批 V1.8 完整验收。如真实接口字段/分页与旧协议不同，修复后重新验收，不放宽未授权或缺口策略。不关闭 #2，不擅自合并 draft；公共进度与契约由00总控同步。

本轮开发环境 Linux Go 1.25.0 实际 `go test -count=1 -cover ./...` 八包均通过（collector 68.6%、CLI 34.1%）；新增11个 collector 定向测试与一个CLI参数门禁测试，覆盖 v1→v2 真实SQLite fixture、完整榜单与旧 seal 保留、深采端点/资金别名、回执去重及读回篡改拒绝、订单分页/重开/水位及缺口/自动补采、所有授权/排名优先/暂停栅栏、独立Radar名单/事件/历史/详情/缺席回归、跨来源隔离及预算、429与不确定在途恢复、缺 guard 和 endpoint ceiling。Go vet/build、mod verify 和 git diff --check 已通过；最终 race 与双平台 Actions 以实际执行结果及 PR 记录为准。仅合成/本地SQLite验证；真实API及用户库仍未执行验证。

## 2026-12-17 · C 批 V1.6–V1.7 本机真实小样本验收结论（PR #16）

验收代码 `94240ef0bf3e033a69ac541d46f88030d1ebaefd`（14文件 +3653/-74），[Push CI](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49879254179)、[PR CI](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49879263491) 均 completed/success。Windows 本机八包 go test、vet/build 无报错，用户执行 runtime pre-C 在线备份成功后首次打开原运行库（private version 2），SeedHash、2161身份、204历史资格/1956未确认/1待复核、旧完整榜单、失败批与原 Binance guard 保留。未重新 init 或接管 Binance。

### 用户本机真实样本与独立回读（12月16–17日）

| 验收项 | 实际结果 |
|---|---|
| Binance详情（含资金原字段）、订单、仓位 | 首轮分别1、4、15条；各Used=1、complete，deep-audit 成功回读相同观察及版本；资金仅同详情接口原字段，未验证独立资金流水 |
| 跟单者分页 | 页预算1时30/600、partial/page_budget_exhausted 且证据保留；独立完整刷新20页/600条、Used=20/Budget=25、complete，deep-audit 600观察/600版本/无该批gap。两批非原子快照，旧partial不抹去 |
| 911Quant独立接管 | 旧141历史请求、最近1h=0、无中断锁；独立8s、500/h、traders240/events180/history30/trader_detail60/other30；接管后HandoffReady=true、GuardBlocked=false，Binance仍独立保留8s/500及排名预留40 |
| Radar三类源发现 | traders 34、events 30、history 12条；每类1次请求且已读回；events partial/radar_event_extent_unknown、history partial/radar_history_limited；当前13个授权雷达，原204个永久许可不因活跃状态而撤销 |
| 次日增量订单 | 真实新增窗口从先前末水位回叠3600000ms，首次24h及本次连续覆盖 from=1797374379037 through=1797541233462；6条、Used=1、complete，独立读回6/6、GapReason=null |
| Radar详情与双进程并行 | 次日刷新名单33条，仍13个授权；单交易员详情201条/201版本读回、1次请求，partial/radar_history_limited；Binance增量与Radar详情 Job.CreatedMS 相差16ms，两个采集任务执行区间重叠（非精确HTTP报文时间），两个来源独立记账 |
| 运行期重复内容 | 实时样本截至幂等验收前：Binance 656观察/626版本、Radar310观察/310版本，共966/936；差30为重复内容观察保留而唯一版本未重复新增。不等同旧档案与运行库跨库全量去重 |
| 同任务及实际入队门禁 | 同ID订单再入队返回原complete/Used=1；普通Top1000及pending样本尝试detail/funds/orders/positions/copiers，脚本最终 Idempotency and Authorization PASS（粘贴可见9条单项PASS，pending copiers未单列，最终脚本通过）。五张表计数前后一致：request454、payload73、deep_job11、observation966、revision936；无新增请求、载荷、任务、观察或版本。归档/未知/发送前撤权等边界由定向合成测试覆盖 |
| 真实动态调度 | Binance Plan.Eligible=400（100核心×4能力），SkippedNotDue=2；自动选P1 copiers、1页4条、complete。Radar Eligible=16（13当前授权详情+3源发现），SkippedDenied=1/SkippedNotDue=2；自动选P1 trader_detail、1页11条、partial/radar_history_extent_unknown。均来自真实dispatch，新增两次请求。该两批单独deep-audit未转贴；不声称新的总唯一版本数 |
| 专项自动化 | Windows `TestDeepOrderCursorWatermarkAndGapRepair`、`TestDeepActualGateAllEntryPathsAndPriority`、`TestDeepQueuePlanAndGuardFailure`、`TestDeepFenceAndAutomaticGapPlan` 均PASS，合计8.036s。分页游标重开、缺口并集修复、优先级、暂停/代次、门禁及独立限流由受控样本覆盖 |

截至两次真实dispatch前，454条总请求回执=原B 283+独立旧Radar141+C实际30；73个原始响应哈希（含B阶段44）；实际新深采请求30次。最终2次dispatch另有真实响应，未重复全局计数/回读，待D整体对账。所有数字源自用户本机输出，未在开发环境直接访问真实库；不提交真实身份或原始载荷。

### C 批退出与保留事项

C批以真实可验证能力的小样本采集、增量、独立来源限流、并行、去重、入队门禁及自动计划为范围达到退出门槛；最终全量数据底座验收仍归D。911Quant源返回历史范围未知或limited 的任务正确标partial，不推进完整历史水位；Binance预算不足的历史跟单者partial保留。没有真实未解决订单时间缺口，不为验收人为造生产缺口，分段修复及恢复由受控测试验证。资金流水/Smart Money无已证实的独立能力，未接入、未验收，不补造数据。逐字段金额/币种/时间口径的独立样本对照、旧库→档案→运行库端到端证据与去重范围、大规模长期调度及资源增长、真实强退/重启/限流恢复、备份恢复和备份后预算对账由D做最终集成验收；如有真实缺口须明确原因及处置，不能以CI代替实机。

下一批按正式四批路线 D V1.8 集成验收与必要整改、M03原始证据交接；不提前关闭Issue #2。用户未启用常驻worker及排名计划，保持显式运行；不重建runtime、不清空外部guard/seal、不再运行旧程序。旧快照/紧凑库及备份、Stage、旧主/holdings/WAL和pre-C备份保留到最终对账后再决定清理。本次仅更新模块验收文档，不改公共契约/其他模块；00总控负责同步README/公共进度。

## 2026-12-17 · D 批 V1.8 集中交付与最终验收（待本机）

基线 main 3415e687b3b118365b19a89e8b6b472536a2453d，PR #16 已合并，C 批本机小样本及 push/PR CI 已通过。分支 feature/m01-integration-v1.8。此批不改变公共 schema、private runtime v2 DDL、旧 guard、历史证据、来源预算或授权政策；不新增 HTTP 接口、不启用真实交易。不使用开发环境的合成数据冒充真实验收。

### 增量实现

- `m01 audit <runtime> [compact]`：以只读连接及同一 SQLite 读事务检查完整性、外键、原始 payload SHA256、全部已提交排名页/排名项（含失败批已提交前缀）、逐 deep job 的请求/游标/原始 JSON pointer/内容哈希及首次修订来源时间、观察时间、引用、永久资格及实际首次证明；指定 compact 时重新计算档案 SHA256、lineage、import 与全部种子资格证明并核验，即运行库未覆盖或丢掉旧资格。以现有 A 批独立源→紧凑库核验为前提，不重复保存旧载荷。
- 对每源持久记账逐项核对旧状态、旧请求 ID/时间及 live 请求顺序、滚动小时预算、端点上限、排名预留、实际间隔、最新数据库 seal，与旧项目外部持久 owner/seal 独立匹配。未知请求仍记账。报告 Issues、Gaps、每表行数/逻辑 SHA256、总逻辑 SHA256、Quiescent、SeedMatched、Guards。Complete 表示此次审计无发现错误且无 running/reserved，不代表已经采齐全部历史或当前允许联网；运行路径必须另验两源 HandoffVerified=true；非在线备份路径 HandoffVerified=false 属预期。禁止以此工具修改保护标记、重置预算或恢复资格。
- `m01 compare <runtime> <snapshot>`：两份都先独立审计，再比所有真实表、字段类型、NULL/原始 BLOB 字节、逻辑主键顺序及 SQL schema/index 定义的确定性逻辑摘要；VACUUM INTO/恢复可改变文件字节，不要求文件哈希一致。必须先停全部写者，禁止两个不同时点的 live 快照假称同一状态，禁止恢复库接管在线 owner。
- 自动 dispatch/worker：plan-limit 同时限制自动活动队列，人工 plan 保留单源1000上限；雷达名单在同 P1 优先，自动队列已满时保留一个名单刷新例外槽（总上限1000），避免名单过期导致所有详情失去准入。已暂停或不再授权的任务不发送；超出上限的人工队列不自动删除。P0 仍优先，观察和补采可能因核心预算不足而等待，不能解释为完成。
- worker 显式 `--live`、1m–72h；到期不再开始下一 tick，正在执行的有界 tick 正常收尾（可稍超时），用户主动取消仍按既有租约/未知回执规则处理。仅已经持久化且外部 seal 校验正常、存在有限冷却的 429/5xx/transport_error 或已识别榜单跨页漂移失败可以等待后继续调度其他到期工作；不重试同一终态任务；永久封禁、未知失效、所有权错误、存储错误停机，不做绕过。统计每源 Ticks、RequestsAtStart/End（含旧历史，差值才为本次新增）、RecoverableFailures、Samples、PeakActiveQueue、采样峰值 Go heap/Go Sys、共享数据库及 WAL 文件字节数，Go Sys 不等于进程 RSS；压力及实际RSS由本机测量，不宣称合成测试为72h成果。
- 不给未验证 Smart Money 或独立资金流水赋予授权；资金字段仍来自 detail/已有证据，历史源能力未知仍保留缺口。V1.8 不是 M03 标准化处理或策略开发。

### 真实验收顺序（Windows PowerShell）

先停旧采集器及所有 V2 写者，不重建数据库，不删除任何旧快照/Stage/compact/备份，不重复接管。使用完整路径及固定 ID，避免 PowerShell 换会话时变量为空。命令失败立即停止当前阶段。

```powershell
cd D:\Projects\go_trade_v2
git fetch origin
git switch feature/m01-integration-v1.8
git pull --ff-only
go test ./...
go vet ./...
go build ./...
$runtime = (Resolve-Path "data/m01-runtime-20261216.db").Path
$compact = (Resolve-Path "data/m01-business-compact-20261215.db").Path
New-Item -ItemType Directory -Force audit-output | Out-Null
go run ./cmd/gotrade m01 audit $runtime $compact |
    Tee-Object audit-output/m01-D-before.json
if ($LASTEXITCODE -ne 0) { throw "D baseline audit failed" }
$a = Get-Content audit-output/m01-D-before.json -Raw | ConvertFrom-Json
if (-not ($a.Complete -and $a.Quiescent -and $a.SeedMatched -and
    $a.Guards.binance_copy.HandoffVerified -and $a.Guards.'911quant'.HandoffVerified)) {
    throw "D evidence or ownership check failed"
}
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
$backup = "data/m01-D-backup-$stamp.db"
$restored = "data/m01-D-restored-$stamp.db"
go run ./cmd/gotrade db backup $runtime $backup
if ($LASTEXITCODE -ne 0) { throw "Backup failed" }
go run ./cmd/gotrade db restore $backup $restored
if ($LASTEXITCODE -ne 0) { throw "Restore failed" }
go run ./cmd/gotrade m01 compare $runtime $restored |
    Tee-Object audit-output/m01-D-restore.json
if ($LASTEXITCODE -ne 0) { throw "Restore mismatch" }
```

A 批独立迁移对账需要在最终报告复查：旧两库快照只读路径、Stage、compact、lineage legacy-go-trade-main；`legacy evidence-verify <main> <holdings> <stage> <compact> legacy-go-trade-main`。以已有 A 批真实精确分类、金额（-0.0 等价零语义明确）、时间、关联报告与 D 重新核验结果为依据，不以 D runtime audit 替代源到档案独立核验。若档案 SHA 不相符，停机核对，不用旧副本覆盖 runtime。实际完整报告可能耗时，应保留进度/结果，不中断 SQLite 检查。

基线/恢复及 CI 通过后，用户确认开启72小时采集。建议用同一编译产物、分别两个进程。显式配置 Binance 排名每24h，既有 P0/间隔/预算保持。plan-limit 取 Binance 4（预算25页）、Radar 2（预算1页）为观察起始值，非固定产品需求。分别在两个终端执行（如先做1h冒烟，可将72h改1h；仍需之后完整72h实际报告）：

```powershell
cd D:\Projects\go_trade_v2
$runtime = (Resolve-Path "data/m01-runtime-20261216.db").Path
go build -o "$env:TEMP\gotrade-m01-v18.exe" ./cmd/gotrade
& "$env:TEMP\gotrade-m01-v18.exe" m01 schedule $runtime 24h
# Terminal A (Binance)
& "$env:TEMP\gotrade-m01-v18.exe" m01 worker $runtime binance_copy 4 25 72h --live 2> audit-output/m01-D-binance-progress.log |
    Tee-Object audit-output/m01-D-binance-worker.json
# Terminal B (911Quant; repeat cd and resolve runtime, no second schedule)
& "$env:TEMP\gotrade-m01-v18.exe" m01 worker $runtime 911quant 2 1 72h --live 2> audit-output/m01-D-radar-progress.log |
    Tee-Object audit-output/m01-D-radar-worker.json
```

定时只读查看两个 deep-status、m01 status、进程 WorkingSet64/PrivateMemorySize64、CPU 与 DB/WAL/磁盘余量，避免高频全库 audit/备份干扰运行。必须保留 worker JSON 与日志、起止日期、实际请求增量、榜单发布数、资源曲线及 gaps。遇到访问限制立即停该源等合法恢复；不故意触发真实429、也不强行杀生产写者测试限流。自然断网、停机和重启以实际事件记录；受控故障/固定时钟回归单独记录，真实强退仅在确认安全并有独立验收要求时进行，seal不匹配不自动修复。72h结束后正常停所有写者，重跑 audit、备份、restore、compare 与旧档案独立核验；未发生的网络故障不能记为真实已验证。否则 D 未完成。

### M03 交接入口（只读，待真实最终报告）

| 证据 | M03 消费语义 |
|---|---|
| 格式2 compact m01_source_identity / m01_historical_proof、archive raw/revision/关联 | A 批已对账的旧历史；原始证据长期保存、稳定身份绑定；448332条 radar observation 由真实 response 与 record 链接核验，不再重复存原始响应 |
| runtime m01_member | source+source_id 同一 archive stable_id；永久历史资格不能推断活跃或交易质量，待复核记录默认禁深采 |
| m01_request / m01_payload | 实际预算与保存的原始响应；失败/unknown 不当成可用覆盖；相同响应按 SHA 去重 |
| m01_rank_job/page/item / m01_source_status / m01_lifecycle_event | 仅 complete 发布是榜单观察；失败批仅原始证据；普通Top1000仅榜单字段 |
| m01_deep_revision / m01_deep_observation | 稳定来源身份+类别+逻辑键+content_hash，首次指针和每次观察的 request/path，准确 JSON 字面值；source_time 与 observed_ms 区分 |
| m01_deep_job/page/attempt/watermark/gap / m01_radar_status/activity/event | 成功分页、有限历史、缺口及活跃信息；只以已证明连续区间描述覆盖，雷达 partial 保留 |

档案与 runtime 的原始证据不物理合并或相加作为唯一业务记录；跨库同一事件匹配、字段单位/币种/时间转换和资金口径，以及逐笔订单/仓位重建与数据质量归 M03。禁止用缺失金额补零、以观察时间代替未知来源时间、或把部分雷达历史当全量。M01 Issue #2 仅在实际报告、剩余差异的明确处置与 M03 交接达成后关闭，公共进度由总控协调。

## 2026-12-18 · D 批 30 分钟实机结果与跨页异常隔离修复（PR #17）

用户提供 12月17日终端完整输出：旧两库→Stage→compact 独立最终核验 Complete/SourceAndStageChecked/TargetIntegrityChecked=true，1963身份、476640原始证据、1530237修订、191历史资格、448332/448332雷达关联通过，无缺失/无效关联。无需重复 A–C 验收。D 双源30分钟冒烟从当地23:08:10开始；计划排名成功34页/1000行，来源报告总数9235–9237变化25页，排名健康。911Quant 按时结束30分钟、223 ticks/20新增请求、PeakActiveQueue=2；Binance 110 ticks/142新增请求、PeakActiveQueue=4，23:28:29因 cross_page_duplicate 退出（实际20分18.731秒，未通过30分钟）。采样进程内存峰值分别约24.16/23.22MB；未证明72h稳定。末次独立运行库审计 Complete/Quiescent/SeedMatched=true，3排名任务/79深采任务/2270排名项/5971观察核验；两源 HandoffVerified/LatestSealMatches=true、预算/间隔/未知请求均0。实际身份2285、历史资格220、核心113、观察100内24、观察1000外5、未知2143。缺口 cross_page_duplicate=1、page_budget_exhausted=2、radar_event_extent_unknown=4、radar_history_extent_unknown=12、radar_history_limited=5。以上均为用户本机日志，不是开发环境真实接口结果。

根因：deepOnce 已事务保存 HTTP 200 跨页重复响应、失败回执和 gap，保留已提交前缀并不推进水位；但 RunWorker 的有限冷却允许列表仅包含深采 HTTP429/5xx/transport_error，未识别该已持久化数据漂移，导致整个进程退出。修复不修改解析/分页判定、schema、历史资格或请求限流：deepOnce 仅在成功提交且读取终态后返回内部 typed deepJobFailure；workerCooldown 验证错误类型、任务ID、来源及原因匹配，检查当前外部 handoff/seal、未封禁、已有未到期冷却和同一失败请求。仅额外允许 Binance HTTP200/cross_page_duplicate 且确有原始响应及同任务缺口的失败进入原有有限冷却流程；终态仍 failed，不直接重试同一任务，不清理历史、不提前推进水位。冷却后通过原调度/准入/预算继续其他到期工作。未知或数据库/所有权错误继续停机；手工 deep-tick/dispatch 仍显示任务失败。现有自动订单缺口修复和刷新周期不变。

新增定向合成测试模拟跟单者31条两页、末页重复：核验保留30条已提交前缀、失败响应、扣费、gap、水位未推进、拒绝存储异常及跨来源/封禁错误、冷却期不发送、冷却后另一交易员正常完成、原任务不重试及最终审计。真实报错的具体 endpoint 需从运行库查证，不能仅凭日志断言是跟单者。此修复本轮 CI/本机回归待验证。下一步保留原 runtime、guard、schedule 和既有缺口，停旧版 worker 后拉取并重新编译，以同一运行库做双源30分钟针对性回归，结束独立 runtime audit；不重复旧库迁移、compact独立全量核验或已完成的备份恢复。72h 既定长时门槛若未实际执行则不能宣称通过，任何缩短由用户明确确认。PR #17/Issue #2 保持开放至最终验收。


## 2026-12-29 · M01 产品1.0 集中整改需求与验收门槛（待开发）

### 新实机证据与根因

基线 `a771f1f`（PR #17）。用户 12月29日使用原 runtime 手动启动双源2h：Binance 运行 612.790 秒、40 ticks、新增71次请求（571→642）、退出1；911Quant 7200.001 秒、894 ticks、新增47次（187→234）、退出0。Binance 订单增量任务 24h 窗口、预算25页，第9页失败，前8页400条已独立回读；原报告总数1784，第9页 HTTP200、total=1786、50条。用户以只读 SQLite 和原 parseDeep 复现 `page total/length drift`，不是网络异常或上一轮 cross_page_duplicate。原始失败响应、已提交前缀、扣费和未解决 gap 保留，CoverageFromMS/ThroughMS 为 null。1784条即使数量稳定也至少需36页（50/页），25页预算无法完整覆盖。不得把退出1称为稳定性通过，勿重新迁移、清空 guard、覆盖运行库或手工推进水位。真实身份及原始响应仅保存在用户本机。

### 集中交付范围（七项，一次代码/测试交付）

1. 单交易员/端点数据异常隔离：HTTP200 且已持久结算、已知可归为该任务的数据一致性异常，记录终态、原始证据和缺口；有限冷却后继续其他获准任务。原失败不原地循环；来源业务授权/封禁、身份篡改风险、未知在途、数据库、seal/lease/所有权异常继续按既有保护停机或阻断。手工命令仍能观察任务错误。不得只改退出码。
2. 解析诊断：持久保存稳定原因代码、解析阶段、端点、页码，以及安全的数值上下文（预期/实际 total、row count、窗口/游标），日志、状态与 audit 可追溯，旧 invalid_deep_response 保留可读。禁止日志/远程仓库泄漏原始响应、cookie、token 或真实身份。总数漂移和页长错误须分开，不因容忍漂移而伪造完整覆盖。
3. 高频订单短窗及分段补采：最新增量与历史补缺分开，采集最新订单不等待长历史补缺；建议焦点池初始每5分钟轮询，短重叠窗口，并以实际分页吞吐自适应缩小历史片段。原始 orderUpdateTime 游标、跨页去重、同毫秒边界和请求预算仍核验。预算不足/漂移时保留原失败窗，从已证明完整子区间的并集判定还缺哪些；有界切分、最小窗口/重试上限及冷却，无法证明的片段维持 gap，不用部分页最大时间跳水位。不得因历史水位落后停止新鲜订单观察；新鲜观察与连续完整覆盖为不同指标，补采数据不得提前其首次可见时刻。
4. 跟单者八排序首屏：跟单期限、保证金余额、总盈亏、总ROI，各 ASC/DESC，最多30条/页，每排序只取第1页。一个项目的同轮批次保留 sort/order、原始 request/response、起止、各页报告总数、预期/实际排序数、组合ID和修订；跨排序重复组合去重但保留各自观察，冲突不得静默覆盖。八页未齐显式 incomplete，采样不是全量，不推进完整跟单批水位，不用于总体盈利比例。可复用足够新鲜且已核验的完整批次（本地排序）而不重复请求；复筛候选按需抓取单种排序的完整分页，仍校验跨页一致性，预算耗尽明确 partial。旧接口固定提交1205fb3e（旧库只读）仅证实 DURATION / ALL_PNL / ALL_ROI 的 ASC/DESC，保证金余额的 sort 值待实际网页请求证据，禁止猜测或用其他排序伪造。
5. 分层调度：榜单Top1000默认24h一次，只采榜单返回字段；当前Top100初筛低频（日级详情/历史仓位、建议6h订单、日级八排序采样，依据预算调整）；M04候选池最多30名（目标20–30但不足不补），按需完整跟单数据，满足当前授权。精选Top10最多10名由M04正式且当时已可用的版本名单提供，M01不自行评分/凑数，建议5分钟订单轮询、日级历史仓位核对，优先保留新鲜信号预算。长期观察池只包含曾入选/用户明确关注且具有已验证历史资格的身份，授权内建议订单和历史仓位24h、详情72h、跟单采样按需/周级；普通历史观察与归档仍按ADR-024。若要求归档后长期主动采集，M00须批准明确的有界例外、到期/撤销/审核及权限范围，不能由收藏、名单或手动作业绕过当前门禁。公开 positions 是历史仓位，不请求私有当前持仓；M03负责估算，未知不补零。
6. 跨池单一调度队列/共享限流：来源+来源ID+规范能力为合并键，跟单排序批次附排序维度，订单子窗附时间范围；重叠池采用最高有效优先级/最快有效周期，无重复请求或另起守护器。保留已有 P0 榜单预留、单源排他、每页授权/租约/代次/预算/外部seal 检查；焦点实时订单先于普通深采，历史补缺低优先且有防饥饿约束，长分页每页可让出。现有 Binance 本地约束8秒、500/h、orders300/h、copiers60/h、ranking80/h、positions120/h、detail60/h 不上调（非官方限额）。8秒意味着理论最多450次/h，10人5分钟且每次1页需120 orders/h；100人每日八排序需800 copiers/day（平均33.3/h），copiers60/h 理论1440/day，剩余640页并非保证可用；候选完整批可能超过余额，按额度排队、跨日/过期标记，不承诺全员日更。911Quant保持独立已接管来源规则、不得拼进 Binance 排行或替代缺失事件。
7. 缺口、覆盖及信号新鲜度统计：按来源/池/身份/能力提供应采/到期/完成/成功/失败/部分/未授权/限流、样本八排序完成数、完整批覆盖与未覆盖原因、订单已证明时间区间及未解 gap、最近成功及数据年龄、请求数和排队等待。订单 source event/update 时间、首次原始观察持久化时间及后续处理/发送时间分开；M01可测来源时间到首次可见的延迟 p50/p95、最大值及有效样本/未知/迟到数；无可靠来源时间不计算延迟，负值隔离。M06/M08/M09分段记录策略、发送、客户端送达延迟；M01不声称已测弹窗端到端时延。历史补采/重复观察不能产生过时的实时首次信号。

上述周期是建议的初始测试配置，不是已测SLA。M01按当前授权实施；与M03 `feature/m03-governance-v3.1`、交接 `docs/m03-handoff-1-0`、M04 `feature/m04-product-1.0` 协调样本/全量/名单可用时间语义。M03目前冻结输入要求 runtime v2；若需新 private runtime 版本或额外稳定字段，先由M00协调兼容、审计及下游适配，原始证据/旧库/seed/guard不变，不擅自改其他模块。M04现有正式消费约束和最新批失效不回退规则继续保留；实际八排序证据和正式名单未就绪前不假称Top10已监控，不把合成数据变成真实选择。

### 验收与交付状态

- 受控测试必须复现 1784→1786、第9页、前8页400条的等价样本，证明失败记录/具体解析原因/原始证据/缺口/水位不变、冷却后其他交易员成功、隔离不放宽安全停机；验证高频短窗、预算耗尽、分段补缺、同毫秒边界、无重叠/遗漏证明、历史与实时并存、恢复幂等。
- 验证八排序请求真实参数和1页限制、同轮丢页/冲突/重复、样本与完整严格隔离；池重叠、移除/过期/撤权、旧任务、手工入口与跨进程预算；合成时钟/缺失源时间的延迟及覆盖率统计，旧 runtime 备份及只读审计兼容，Go tests/vet/build/双平台CI真实通过后才安排本机。
- 本机按同一个新版二进制和原runtime（先正常停止全部写者、在线备份并核对guard），先短时受控实际采集与 audit，再统一进行M01双源长时稳定性，M02如并行须遵循共享网络契约。先前 A–C 迁移与真实样本无需重跑；D最终稳定性报告尚未完成，不将30分钟或2小时冒烟视为72小时。若修改运行格式，备份/恢复与下游读取需额外验证。
- 本记录仅为集中需求、真实故障及拟验收方案；代码、测试、真实采集与功能交付均未完成。保证金排序参数证据和跨模块授权/兼容协调为本批显式待办。目前不应重复运行旧Binance worker尝试修复；保留原库与日志，独立Radar正常完成记录不抹去。Issue #2/PR #17保持开放，不修改main或其他模块。
