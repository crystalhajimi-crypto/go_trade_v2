# M03 数据治理与加工

2026-12-12 · V3 设计草案，未实现。依赖：M00/M01；市场关联按需依赖M02。

职责：身份、排行生命周期、标准订单、聚合行为、持仓重建、资金盈亏与对账。

遵循 [架构](00_architecture.md)、[数据底座](00_data_foundation.md)、[契约](00_contracts.md)。本模块不得越权修改公共接口或其他模块。

## 处理流水线
来源证据→身份/合约标准化→稳定ID或指纹去重→订单聚合→行为→仓位生命周期→资金盈亏→研究输入。保留修订及证据映射，版本化重算，不覆盖原始。跨源关联需可靠身份依据；相似昵称和事件时间仅候选。
榜单比较同来源/周期/排序/过滤/范围的完整发布，首批未知，跨日缺口不伪装当天。仅统计历史Top100首次入围、退出Top100、跌出Top1000、重返；普通Top1000换榜非研究重点。进出镜像不重复，人数和次数不同，重叠事件不相加，退榜不证明爆仓。
BUY/SELL不等于LONG/SHORT；可靠基线及positionSide才推导开/加/减/平/反手。未知期初只算净变化；源报告与推导仓位分开；空仓/不可见/失败/过期不同。聚合订单不是逐笔成交。金额币种、权益、保证金、名义金额、资金流、费用、费率、已实现/浮动/估算盈亏分开。无权益或资金流不算真实ROI/回撤。精确十进制。
## 验收
- [ ] 标准记录和原始逐项数量/价格/方向/时间对账。
- [ ] 反手、多空独立、迟到/修订、未知期初、冲突与重算。
- [ ] 完整排名发布、准入/生命周期、跨源去重及映射历史。
- [ ] 盈亏单位和口径、跨库幂等消费与恢复。

具体子版本、字段映射、实际测试证据、工时在模块开发时更新。

## 2026-12-13 模块启动盘点与实施计划（建议，尚未实施）

基线：main 2ae3f1c88183231f64edbbcc5d878ba176b6cf6c；递归目录完整，只有最小 Go 入口、go.mod、文档及仓库配置，没有 M03 业务代码、数据库迁移或测试。Issue #4 Open / Backlog，无评论。M00/M01 尚未验收，M02 为市场关联按需依赖；未读取本机真实库、未执行构建或测试。仅建立计划，不宣布启动正式编码。

### 输入、输出及边界

| 输入 | 输出 |
|---|---|
| M00 数值/时间/品种/存储契约，M01 原始身份与完整榜单发布 | trader、trader_source、ranking_event、永久资格证据对账及映射历史 |
| 已提交且可追溯的订单证据、修订、来源字段与单位 | standard_order、trade_behavior、去重与冲突报告 |
| 订单、来源报告仓位及可靠期初基线 | position_lifecycle，来源报告与推导分开 |
| 账户与跟单者、资金及盈亏证据 | account_observation、copier_observation、分口径对账及未知原因 |
| 输入水位、修订、算法版本、as_of；按需 M02 合约元数据及行情 | 版本化、可重算的标准结果、覆盖、质量、证据映射及原子发布 |

上述为逻辑实体，不是现有 SQL 表。M01 负责采集及统一执行准入，M03 负责证据治理和资格对账，不创建额外准入规则。M02 负责行情事实；M03 不独立请求市场数据、不默认保存连续行情。M04 消费标准交易、仓位、资金及排名研究输入，M05 可按需关联；M03 不实现评分、因子、策略、撮合、UI。公共契约变化交 M00 协调。

### 建议子版本（净开发工时，未实测）

| 子版本 | 交付与退出条件 | 小时 |
|---|---|---:|
| V3.1 | 原始数据盘点、真实样本、字段/单位/时间映射、精确数值与质量分类；证据回溯及消费水位设计 | 8–12 |
| V3.2 | 身份映射历史、同口径完整榜单比较、Top100 资格对账及排名生命周期 | 10–16 |
| V3.3 | 标准订单、稳定 ID/指纹、重复与修订、聚合规则及逐项对账 | 12–18 |
| V3.4 | 开加减平反手候选、多空独立仓位重建、未知期初、来源报告冲突与生命周期 | 16–24 |
| V3.5 | 资金、账户/跟单者、币种、费用、盈亏分口径及数量金额对账 | 10–16 |
| V3.6 | 幂等消费、迟到修订、版本化重算、原子发布、跨库故障恢复及 D3–D6 真实验收 | 12–20 |

合计 68–106 小时，不含等待依赖、上游返工及长时间运行；据真实样本调整。按能力批次提交，不预建空包或为每个结构体拆文件。M00/M01 验收前仅进行盘点和设计，市场关联能力待 M02 对应能力验收。

### 实施约束与真实验收矩阵（全部待验证）

- D3 身份及排名：来源+来源ID唯一，跨来源同名不自动合并，保存证据及映射修订。同来源、周期、排序、过滤、范围的完整发布才比较；首批不能推断历史进出，跨日缺口保留观测区间。仅关注历史Top100首次入围、退出Top100、跌出Top1000、回归；普通Top1000换榜不作为研究重点。进出镜像不重复、独立人数与事件次数分开、重叠事件不能直接加总；退榜不是爆仓证明。核查永久资格不会因退出撤销，不向普通Top1000补造深采记录。
- D4 标准订单：对 Binance、911Quant 各字段逐样本验证原始ID、合约、方向、价格、数量、单位、币种和时间；优先稳定ID，缺失时才采用经验证的来源指纹；碰撞/歧义列为冲突，不误删真实订单。来源报告聚合订单不可冒充逐笔成交。重复消费结果不增加，修订不覆盖原始。不同来源时间相似不构成同一订单证明。
- D5 行为与仓位：BUY/SELL 是成交方向，不是持仓方向；多空独立，明确 positionSide 和账户模式，可靠基线才推导开/加/减/平/反手。例：已知单向净多3、卖5，可靠证据下为平多3、开空2；双向模式不得套用该规则。期初未知时仅报告可证实的相对变化，不伪造开仓、均价或完整持仓时长。空仓、不可见、采集失败、过期、冲突明确区分；来源报告与推导结果分别保留。
- D6 资金与盈亏：带单者与跟单者、权益与保证金、名义金额与资金流、已实现/浮动/估算盈亏、费用与资金费率分开；精确十进制，币种与数量单位明确，未知不补零，不用缺失费用计算完整净收益，不跨币种直接求和。无完整权益/资金流证据不得宣称真实账户 ROI 或回撤。与来源按相同口径、时间范围核对，容差须依据真实精度明确记录，不掩盖差异。
- 时间和重算：保留 event_time/source_time/observed_at/collected_at/available_at/processed_at 的不同语义及修订。迟到或修订按依赖范围重新加工，保留旧发布与历史可用时间；相同输入版本、配置、算法及 as_of 产生一致业务结果，回顾性重算不能用于伪造历史实时可用性。
- 恢复及质量：原始提交后推进水位；消费幂等，结果与发布指针原子切换；跨库不假设原子事务，失败后恢复与对账，不展示半成品为完整结果。报告覆盖、缺失、冲突、未支持、排除项及数量金额差异；真实样本保留定位或脱敏证据，不提交私有原始数据库。
- 自动检查：go test ./...、go vet ./...、go build ./...、git diff --check；适用时增加固定样本、边界、确定性、故障注入及集成测试。逐来源列出样本、范围、预期、实际、差异、结论；自动检查与真实数据验收分开记录。当前全部未执行。
- 退出：D3–D6 有真实证据且未解决差异不被隐藏；更新本模块及 Issue #4，公共进度、数据字典/契约变更由 M00 协调。D7 画像归 M04，D8 行情归 M02，不提前宣称完成。

## 2026-12-23 · 正式启动及 V3.1 集中候选交付

用户明确授权在 M01/M02 最终验收并行期间启动 M03；仅以实际已实现的只读数据契约开发，不以此替代上游验收。独立分支 `feature/m03-governance-v3.1`，基线 main `3415e687b3b118365b19a89e8b6b472536a2453d`（PR #16）。审阅 README、00 architecture/foundation/contracts/decisions/progress、M01/M02/M03 文档、Issue #1–#4 及以下实码：

- M00 已验收，Issue #1 Closed。
- M01 `feature/m01-integration-v1.8` / `a771f1f44b5d466db54a73ffff16577bcfa1bf0a`，PR #17 / Issue #2 Open。格式2 compact、runtime v2 schema 已合入 main；V1.8 的审计/比较、worker 修复在独立分支。A–C 有真实迁移/对账和采集证据；D 最终专项及72h仍待实际报告。历史资格、原始证据、来源时间、完整发布和已提交深采页均可作为有条件的只读输入，不假定所有历史已覆盖。
- M02 `feature/m02-probe-v2.1` / `dd85888b57e1981acc7359e546ac6baef6fc2bf5`，V2.7.1 / PR #18 Draft / Issue #3 Open。行情读接口、订阅及历史 reader 已实现；短测不等于 D8/24h验收。M03 本批不导入该分支、不联网、不关联行情；缺失交易单位/币种不依靠品种名称推断。
- 公共文档进度可能滞后；本批不变更公共契约、其他模块、采集/行情运行库或运行配置，交 M00 统一同步。

### 本批实现与交付范围

`internal/pipeline` 和 `cmd/m03audit` 新增独立回顾性加工/对账工具。**V3.1 为覆盖 V3.1–V3.5 部分核心能力及 V3.6 全量重算基线的集中开发候选，不是全部 D3–D6 验收完成。**

| 能力 | 当前实现 / 防错边界 |
|---|---|
| 输入与身份 | 精确固定 compact format 2、runtime v2 格式及原始 SHA；只读 immutable SQLite，无 WAL/SHM/journal，完整导入、quick_check、外键、前后文件 SHA；双输入要求 lineage、import 和 runtime seed SHA 一致。来源+来源ID+稳定ID，分别保留来源资格证明指针；不跨源合并、不创造深采资格。 |
| 证据 | compact 原始载荷解压、SHA、证据ID、导入关系检查；统计所有 legacy revision，包括 relation-only 雷达观察和缺失原始载荷，原始载荷或关联仍保存在档案。runtime 只取已提交 deep page，校验响应、指针、内容指纹、逻辑键、首次观测及行数。失败已提交前缀只保留证据，不等于完整覆盖。 |
| 标准记录 | Binance ranking/order/position/detail/copier；911Quant trader/position/event/history。精确十进制保存报告字段，缺失/冲突/过期/单位未知显式分类；原始时间、来源时间、观测时间分开，旧历史 available_at 未知，全部结果 decision_eligible=false。同来源、身份、类别、规范 JSON 内容一致时仅一标准记录，多证据链接保留；不同内容保留修订，不能依据时间相似认定同一笔订单。 |
| 排名 | 仅 runtime 同 90D/PNL/DESC/PUBLIC Top1000 的完整发布，逐页核验 scope、SHA、1000索引、数值及排名唯一性，首批不产生虚构生命周期；后续 enter/exit Top100、exit/return Top1000，超24小时显式 gap，事件语义是观测区间，不是精确发生时刻。旧榜单历史暂只保留证据，非完整重建。 |
| 交易行为/仓位 | Binance 聚合订单保留相对变化；无可核验期初不合成持仓。纯函数支持已锚定的 BUY/SELL 与 BOTH/LONG/SHORT 开加减平反手及冲突；911Quant 只有同单位、明确侧、来源声明 baselineReady/complete 和 before/after 才输出单步锚定候选。来源报告 position/history 与候选结果分开，不冒充连续生命周期。 |
| 资金 | 带单者与跟单者、margin_balance、copy_aum、equity、notional、各来源报告盈亏分别映射；无币种或费用/资金流水证据不推算净收益、真实 ROI、回撤或跨币种总和。 |
| 重算与质量 | 结果独立 SQLite，一事务生成，不覆盖任何原库或既有发布；同目录 staging 提交、完整性检查、非覆盖硬链接原子创建。确定性业务+schema SHA、输入 SHA、版本和 publication ID；inspect 检查本地一致性，audit 独立从相同输入全量重建核对业务摘要；非历史实时 as-of reader。显式保留 coverage watermark/gap 及排除、重复和质量统计。 |

私有输出表：`manifest`、`identity`、`record`（normalized JSON）、`evidence`（原始证据定位）、`ranking_publication/entry/event`、`coverage`、`input_count`；只读视图 `standard_order`、`trade_behavior`、`position_report`、`position_lifecycle_candidate`、`account_observation`、`copier_observation`、`source_record_versions`。旧记录的实际观察次数从 pinned compact 原始关联追溯，不把每个 observation 当独立交易。SHA 是一致性核验，不是外部签名。不同来源之间不合并身份、仓位、资金。

### 实机运行（不干扰 M01/M02）

在 Windows 的另一个工作目录建立 tracking branch；不要在 M01/M02 当前工作区切换、pull 或重新编译其运行进程。先使用已完成验收的独立静态 compact；若已有 M01 D 备份，且与该 compact seed SHA 匹配，可同时指定 `-Runtime`。**禁止直接将活跃 runtime 作为输入或使用 Copy-Item 复制活跃 WAL 库。** 没有备份就先做 archive-only；待 M01 正常完成现有测试并按 M01 文档生成独立备份，再联合加工，不为 M03 停止 M01/M02。预留临时重算及 SQLite 排序空间，避免与稳定性测试争抢磁盘/CPU；实机全量耗时与容量未测量。

```powershell
cd D:\Projects\go_trade_v2
git fetch origin
git worktree add --track -b feature/m03-governance-v3.1 D:\Projects\go_trade_v2_m03 origin/feature/m03-governance-v3.1
cd D:\Projects\go_trade_v2_m03
git branch --show-current
git log -1 --oneline
# M01 V1.8 文档所列 compact，仅在确认该文件为冻结档案时使用
$archive = "D:\Projects\go_trade_v2\data\m01-business-compact-20261215.db"
.\scripts\m03-acceptance.ps1 -Archive $archive -FrozenInputsConfirmed
# 联合审计时另加 -Runtime <实际静态 D 备份的绝对路径>，而非当前 runtime 文件
```

脚本独立输出 `audit-output/m03-<UTC>`（已忽略 Git）：commit、test、build/inspect/audit JSON 与 research.db。CLI 也可分别运行 `go run ./cmd/m03audit build -archive <snapshot> -out <new.db>`、`inspect -out <new.db>`、`audit -archive <same snapshot> -out <new.db>`；联合输入三次应一致。脚本需要新输出文件及支持硬链接的本地文件系统（Windows NTFS / Linux）；失败不自动覆盖或重新开始采集。complete=true 表示该次加工成功；rebuild_verified=true 表示独立重算一致；real_acceptance 固定 false，不是 D3–D6 判定。质量/覆盖报告必须人工审阅。

### 验收状态和下一批

- 固定样本采用与实际 main 相同的 M01 DDL；检查原始证据 SHA/指针、精确小数/零与缺失、两份1000条榜单比较、来源身份与不同观测合并、未知期初与反手、短仓开加减平、跨日 gap、失败榜单排除、无效 sidecar、坏载荷、旧输出保护、取消、schema/数据篡改及独立重算。
- D3–D6 真实数据对账全部待完成；尚无用户真实档案/运行库可读取。本批自动化检查不能替代 M01/M02 的真实专项和长时稳定性验收。
- 下一集中批次：根据实际字段/差异统计校核旧榜单 publication 与历史资格证据、完整修订选择/冲突和稳定ID口径；验证订单数量/币种/期初后再串联可证明的连续仓位、独立资金及盈亏对账；落地增量水位/发布指针与恢复演练，在真实样本通过后协调 M00/M04 消费契约。禁止把缺失覆盖、未确认逐笔或独立资金能力伪装成已实现。

开发环境已执行 Go 1.25.0 Linux 全仓 `go test ./... -count=1`，所有包通过；M03 固定样本专项通过。环境上层存在额外 Git 元数据，Go 默认 build VCS stamping 读到上级仓库并报 exit 128；采用 `go build -buildvcs=false`，脚本单独记录实际 commit，不改 Go 模块或公共配置。PowerShell 脚本尚未在用户 Windows 真机解释执行。
