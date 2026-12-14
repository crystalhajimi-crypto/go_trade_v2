# M00 V0.6–V0.7 旧库迁移与验收手册

2026-12-13 · 工具及方案交付，不代表真实数据验收。

## 1. 代码结构盘点

旧仓库只读核查基线：main 26b9db3829be9cd660a2ad01cadd437e351850c8；feature/34-desktop-monitor 1205fb3e3e822a6d0b0c5d9f78aea5745711a827。读取递归文件树、001–015 SQL 迁移、schema/realtime、SQLite db、ranking_lifecycle、radar、identity、pool、holding_checkpoint、researchworker 备份入口。旧桌面分支 schema 17 加附加控制表，主库与 <主库路径>.holdings.db 分离。此为仓库代码证据，不是本机实际 schema；未知表或版本不可忽略。

| 数据类 | 旧表/证据 | 处置 |
|---|---|---|
| 原始/来源证据 | trader_snapshots、trader_detail_snapshots、positions、position_revisions、copier_snapshots、order_observations、order_boundary_checks/additions、radar_responses/records/observations、smart_money_snapshots | 保留原 payload、来源、时间、修订、关联键；订单是聚合证据，不当逐笔成交 |
| 身份与采集溯源 | traders、trader_sources、identity_link_events、collection_runs、ranking_publications、order_fingerprints、order_pages、copier_pages、position_run_items、order_repair_attempts | 保留旧 ID、指纹、批次及关联；不要把 canonical_json 或 REAL 字段冒充原始精确值 |
| 派生 | ranking_events、exit_investigations、research_score_history、realtime_events、research_positions、research_trade_groups、research_reported_positions、research_lifecycles、research_metrics、research_profiles、monitor_position_checkpoints | 旧库永久保留作为对照；新系统按版本重算，不把旧结论当原始证据 |
| 系统 | scheduler_jobs/attempts、bootstrap_runs/tasks、collection_plan_tasks、pool_memberships、monitor_* 控制/偏好/通知、research_jobs | 保留证据；不直接启动旧任务，不继承手动深采资格；共享限流预算另行核对 |
| 未知 | 未识别表及版本 | 人工审查，禁止自动丢弃 |

## 2. 离线快照（D1）

1. 停止旧桌面软件、采集器、研究 worker、计划任务和任何 SQLite 写入进程。保存旧程序版本、数据库路径、配置、guard 持久状态及预算；禁止擅自清锁、重置预算、删除 sidecar。
2. 旧桌面分支已具有只读连接 VACUUM INTO 备份入口。在旧仓库根目录（实际已检出包含该入口的版本），执行：
   ```powershell
   go run ./cmd/researchworker -db data/go_trade.db -snapshot-dir D:/Projects/go_trade_v2/data/legacy-snapshot-20261213
   ```
   目标目录必须尚不存在；该旧命令按文件分别备份，不保证跨库事务一致，必须先停所有写者。任何错误停止并保留原库/部分副本，不手删 sidecar。若本机旧版本无该入口，先确认版本及采用安全 SQLite 一致快照方式。
3. 在新仓库对独立快照执行（若 sidecar 存在则拒绝；禁止直接审计活跃库）：
   ```powershell
   New-Item -ItemType Directory -Force audit-output
   $p = "data/legacy-snapshot-20261213/go_trade.db"
   go run ./cmd/gotrade legacy audit $p | Out-File -Encoding utf8 audit-output/main-audit.json
   go run ./cmd/gotrade legacy audit "$p.holdings.db" | Out-File -Encoding utf8 audit-output/holdings-audit.json
   go run ./cmd/gotrade legacy map $p | Out-File -Encoding utf8 audit-output/identity-candidates.json
   go run ./cmd/gotrade legacy backup $p data/legacy-main-backup.db
   go run ./cmd/gotrade legacy verify $p data/legacy-main-backup.db
   go run ./cmd/gotrade legacy backup "$p.holdings.db" data/legacy-holdings-backup.db
   go run ./cmd/gotrade legacy verify "$p.holdings.db" data/legacy-holdings-backup.db
   ```
   每条命令检查 $LASTEXITCODE；缺少 holdings 文件时记录缺失，不用零替代，不执行该文件命令。审计输出表、列、索引、精确行数、JSON 无效条数、完整性、外键违例及 SHA256；不输出原始 payload。map 输出来源ID，含私人数据，不提交 Git。Audit 允许报告外键违例，Backup/verify/map 拒绝违例。审计以离线稳定文件为前提；immutable 不锁文件，前后校验不是并发安全替代。
4. 保存两份独立备份，并在独立路径以 legacy backup 再复制作恢复演练，legacy verify 校验字节级一致性；原文件永远保留。V2 的 db backup/restore 另按 README 演练。2026-12-14 用户已完成两库实际审计及恢复演练，见下方验收记录。

## 3. 来源 ID 与历史研究资格

唯一来源键 (source, source_id)，旧 trader_id 仅为溯源，不作为跨源自动合并依据。映射报告绑定数据库 SHA256；EvidenceRef 是已核对候选的旧 run_id（Binance）或 radar_record.id（911Quant），无证据为 null。EvidenceCount 为匹配记录数，HistoricalRankRows 是旧成功榜单中 rank 1–100 的行数（未必满足发布标准）。

- Binance：重新核验旧正式发布的 90D/PNL/DESC 完整 Top1000 批次、唯一排名、采集成功、请求范围及原始 JSON 后，历史 Top100 作为资格候选。
- 911Quant：成功 radar 批次的 record→observation→response 链与有效 JSON，作为候选。任意历史真实交易员均具资格，不限当前雷达名单。
- 未发布/早期不同口径的历史 Top100、失败批次中的证据均保留待人工或 M01 原始证据复核，不能当从未进入过 Top100；确认真实历史 Top100 后永久授予。没有充分证据的普通 Top1000 不深采。
- 旧手动关联、收藏、pool、观察池、旧深采数据量不得直接授权，也不得将 911Quant 资格自动传递给 Binance 账号。候选输出不是 runtime EligibilityPolicy，不调用任何交易所接口。

## 4. M01 实际迁移与对账门槛

先在新路径建 V2 库；只读旧快照，按来源/表/主键/修订/旧批次 ID 记录映射及校验和；每批写原始证据+回执+水位同事务。重复导入必须幂等，失败不推进水位。保留完整旧快照直至验收，不丢弃未知表、孤立证据或历史资格候选。V0 尚未实现业务表和写入迁移器。

对账：记录每表源行数、新库映射成功/重复/冲突/缺失数量，按来源和证据键做集合及修订校验，按时间与单位核验覆盖，逐样本比对 raw_json；金额使用原始十进制字符串，旧 REAL 值标记精度不确定，按币种/口径独立核对，不混算。记录异常与待复核清单，不用行数相等替代金额、方向、ID、时间验证。派生结果重算对照，允许有解释的差异，不复制伪准确数据。旧 guard、共享限流窗口、水位、未完成任务必须核对；未知预算保守停止，不允许旧新采集器同时使用额度。

回退：停止新写者，保存新库及日志、回执、实际外部请求预算；不覆盖旧库或回滚真实外部消耗。恢复到另一新路径并验证，只有在完整对账和预算接管后才切换。旧项目仅为只读证据/历史恢复来源，不再功能开发。

## 5. M00 退出验收

| 项目 | 当前 |
|---|---|
| V0.1–V0.3 Linux/Windows Go 1.25 CI | 4f9b503 push/pr 成功 |
| V0.4–V0.5 Linux/Windows Go 1.25 CI | 7cc7b3a push/pr 成功 |
| V0.6–V0.7 固定样本、备份恢复、模块边界测试 | 88fae11、ae75ce6 双平台 CI 成功 |
| 本机 go test/vet/build/CLI | Windows Go 1.27.3：六包及 legacy 专项测试通过；vet/build 未见报错，CLI 0.7.0-dev |
| 真实主库/holdings 盘点、备份及恢复 SHA256 对账 | 两库审计、独立备份、恢复及 verify 均通过 |
| 旧历史资格与来源 ID 样本复核、异常清单 | 1963身份候选盘点完成；1历史Top100待复核及最终业务证据核验交接 M01，不授权 |
| 真实旧库迁移执行/业务对账 | M01，未开始 |
| Issue #1 关闭 | D1 和本机基础验收完成；待 PR 合并及 main CI 核验，见 Issue #1 |

本机报告只分享不含来源 ID、真实原始数据、密钥、账户的统计摘要。公共架构及模块边界只按正式代码及真实验收更新。
