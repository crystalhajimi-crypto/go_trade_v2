# 项目进度与验收

## 2026-12-23 · 产品 1.0 范围已记录

见[路线](00_roadmap.md)和 ADR-025。回测仓位已选 D。每次交付分别记录 1.0 范围验收、后续候选及模块剩余工作，详见路线中的各模块交付节奏。仅规划变更，未验收 Web、跨应用提醒或直接跟随回测。跟踪 [M01](https://github.com/crystalhajimi-crypto/go_trade_v2/issues/2)、[M02](https://github.com/crystalhajimi-crypto/go_trade_v2/issues/3)、[M03](https://github.com/crystalhajimi-crypto/go_trade_v2/issues/4) 的真实验收，分别记录分支与主线证据。M06–M09 按首版子集实施，模块完整清单继续保留。

## 历史记录

更新：2026-12-13。工程基础实施批次；下表不代表代码或真实数据已通过。状态：设计草案 / 实现中 / 自动检查通过 / 真实验收通过 / 阻塞。设计与代码验收分别记录。

| 模块 | 状态 | 下一步 |
|---|---|---|
| M00 公共架构与基础设施 | 实现中 | V0.1–V0.5 CI 通过；V0.6–V0.7 工具与计划实现，待新 CI、本机及 D1 |
| M01 交易员数据采集 | 未开发 | 进入相应阶段后细化验收 |
| M02 市场行情与数据引擎 | 未开发 | 进入相应阶段后细化验收 |
| M03 数据治理与加工 | 未开发 | 进入相应阶段后细化验收 |
| M04 交易员画像与行为研究 | 未开发 | 进入相应阶段后细化验收 |
| M05 市场研究与交易因子 | 未开发 | 进入相应阶段后细化验收 |
| M06 信号与交易策略 | 未开发 | 进入相应阶段后细化验收 |
| M07 历史回测与模拟交易 | 未开发 | 进入相应阶段后细化验收 |
| M08 后端服务与部署 | 未开发 | 进入相应阶段后细化验收 |
| M09 客户端与交易辅助 | 未开发 | 进入相应阶段后细化验收 |

旧仓库数据尚未迁移，未读取本机最新数据库；未进行真实接口测试或用户本机验收；自动检查见下方实际记录。实际提交与Issue以仓库记录为准。

每批交付记录：日期、Issue/PR、commit SHA、改动文件及增删行、范围、解决的问题、测试命令及真实结果、未通过项、迁移/回退及下一步。不编造通过状态。

## 2026-12-13 · M00 V0.1–V0.3 第一批（Issue #1）

- 基线 main 9cbfcb5467258a70a04eae632a3c5373a5d8aa93；交付分支 feature/m00-foundation-v0.3。新增公共领域/时间/数值/配置、基础CLI、单元测试、双平台 CI 和非敏感配置示例；更新公共文档与忽略规则。不修改 M01–M09、不启用采集、不写数据库。
- 本次自动检查：隔离 Linux Go 1.23.2 临时兼容副本（仅测试副本 go.mod 降为 1.23.0）执行 go test -race -cover ./...、go vet ./...、go build ./...、go run ./cmd/gotrade -version、go run ./cmd/gotrade -check-config 均返回成功；覆盖率 CLI 96.2%、config 92.3%、domain 89.7%。固定样本和边界测试，不是真实数据。正式仓库保留 Go 1.25.0。
- 正式 Go 1.25 CI/Linux、Windows及用户本机构建待确认；未运行真实接口、真实库、迁移、长期资源测试。配置的预算尚无实际执行器。任务取消、优雅退出、持久租约、备份恢复随 V0.4–V0.5 实施。
- 实际 commit、变更文件及行数以本分支 Git 比较和 PR 为准；合并前核对正式 CI 结果，不关闭整个 Issue #1。
- 下一批 V0.4–V0.5：SQLite 存储及迁移机制、任务状态和审计；V0.6–V0.7：旧库真实盘点、只读迁移方案和集成验收。

## 2026-12-13 · V0.3 跨平台 CI 修复（PR #11）

- 原提交 9a00576 的 [Push CI #1](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49043447253) 与 [PR CI #2](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49043496823)：Ubuntu Go 1.25.0 测试、vet、build、CLI、race 均通过；Windows Go 1.25.0 在组合格式/文件安全检查退出，未运行后续测试。原日志未打印具体失败文件，CRLF 转换是优先排查原因，不能作为已证实根因。
- 新增 .gitattributes 强制源码及配置 LF；拆开格式、空白及已跟踪忽略文件检查，打印失败文件和 Go 文件换行状态，不跳过任何检查。业务代码不变。
- 修复提交的 Linux/Windows push 与 PR CI 结果以实际 Actions 记录为准；双平台通过前不合并、不进入 V0.4–V0.5。用户本机及真实数据验证仍未执行。

- V0.3 修复提交 4f9b503 的 [push #3](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49043713929)、[PR #4](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49043720004) 均 success，Linux/Windows Go 1.25.0 test/vet/build/CLI/格式/安全通过；Linux race 通过。PR #11 尚未合并，本机未验证。

## 2026-12-13 · V0.4–V0.5 第二批（Issue #1）

- 以已通过 CI 的 4f9b503 为基线，独立分支 feature/m00-storage-tasks-v0.5，PR 以第一批分支为基底，待 #11 合并后调整目标为 main；未擅自合并前批。
- 实现纯 Go SQLite 固定依赖、事务/版本/迁移、非覆盖备份恢复、持久任务/预算/租约/回执、恢复、审计/轮换日志、显式 db CLI；新增测试覆盖旧库拒绝、迁移失败回滚、备份恢复、重复页、跨连接竞争、取消、子进程异常退出、日志轮换与 CLI。
- 本次执行环境 Go 1.23.2 且无法联网下载依赖，未执行实际 Go 1.25/SQLite 集成测试；依赖校验和取自上游 v1.39.1 go.sum 与 Apache Arrow ADBC PR 3669 记录，正式由 go mod download/verify 和双平台 CI 核验。CI 结果以新提交的 Actions 为准；禁止虚构通过。用户本机真实数据库、旧库迁移、长时间运行尚未验证。
- 业务数据表、采集 worker、全局来源预算/准入和实际远程请求未实现；V0.6–V0.7 真实旧库盘点与验收尚未启动。文件及行数以 PR/commit 比较为准。

- V0.5 提交 7cc7b3a 的 [Push](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49044639637)、[PR](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/49044659331) 最终均 completed/success，Go 1.25.0 Linux/Windows；Linux race 通过。PR #11/#12 尚未合并。

## 2026-12-13 · V0.6–V0.7 第三批（Issue #1）

- 基线 7cc7b3a，独立分支 feature/m00-audit-v0.7；不擅自合并前两批。代码盘点基于旧仓库 main 26b9db3、desktop 1205fb3；真实本机数据库尚未读取。
- 新增 legacy 离线只读审计、分类、候选资格映射、备份校验、CLI、固定样本和领域依赖测试；详细旧库映射、对账、回退、本机验收见 [手册](00_legacy_migration.md)。版本 0.7.0-dev。
- 当前环境无网络、Go 1.23.2，未执行真实 Go 1.25 SQLite 测试；新 CI 结果以实际 Actions 为准。未读取本机旧库、未迁移任何实际记录、未做真实恢复、未验证真实接口；M00 不关闭，M01/M02 不提前启动。文件及行数以本批 Git/PR 为准。

## 2026-12-14 · M00 本机验收及 M01 设计交接

- V0.7 本机 Windows Go 1.27.3 六包测试及独立 legacy 测试通过，vet/build 未见报错，版本 0.7.0-dev；88fae11 与设计提交 7d6e02b 的 push/PR CI 均 success。
- 用户实际离线快照：主库 1078734848 bytes、schema 17；holdings 101085184 bytes、schema 0；两库 integrity=true、外键违例0，已检查主库 JSON 字段语法异常0。来源身份1963；177历史Top100候选、14雷达候选、1772未确认（其中1有历史Top100行待复核）。候选不是最终授权。真实业务数据迁移未执行。
- 用户已确认 ADR-024：永久研究资格与当前活跃深采分离，初始退100观察30天、退1000观察14天，归档后停止主动深采，回归再激活；M01 负责实现与验收，不增加 M00 功能版本。
- 剩余 M00 退出门槛：真实两库独立备份恢复及 SHA256 对账结果未收到；1个早期历史Top100候选保留待核验，不自动授权或删除；三个PR仍开放、尚未合并。M01 最终资格核验和业务迁移仍独立验收。

## 2026-12-14 · M00 D1 真实恢复验收及交接

- 用户 PowerShell 实际输出：主库和 holdings 各自独立备份、恢复副本及 legacy verify SHA256 核验均 PASS（目录 20261214，13:02 创建）。verify 同时检查完整性、外键、文件大小和 SHA256；未覆盖原库。用户粘贴的恢复命令未单独显示退出码检查，但最终 verify 对恢复文件成功，足以确认该副本通过字节级核验。
- M00 本机基础测试、真实旧库盘点、离线恢复验收已满足；此前 CI 全通过（ae75ce6 push 49281013222、PR 49281022914）。本次收尾仅文档，不改代码。最终合并及 main CI 状态见 Issue #1。
- 交接 M01：1963 来源身份候选映射已完成，177 Binance +14 911Quant 候选；另1历史Top100待证据复核，保留原始证据、默认禁深采，不删除、不直接授权。按 ADR-024 实现动态活跃授权及来源独立预算；实际业务迁移、字段质量、完整性及旧 guard 预算对账必须另行验收。M02 可在 M00 合并基线上独立开发；未启动实际采集或真实交易。
