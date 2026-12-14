# M01 交易员数据采集

2026-12-14 · V1 正式启动，计划已记录，业务代码尚未实现。依赖：M00 已验收。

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
