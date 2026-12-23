# GoTrade V2

基于 Go 的数据优先、多数据源量化交易研究平台。研究真实交易员的成功与失败，结合市场环境形成可验证的交易优势，以历史回测和实时模拟检验策略，而非单纯跟单。

**当前产品目标为 [1.0](docs/00_roadmap.md)，包含本地 Web、低干扰提醒和基础历史跟随回测。禁止真实资金订单。** 旧 V0–V10 为模块阶段。实际进度见模块文档、Issue 与验收记录。

## 项目原则

- 新仓库、干净架构、一个 Go module；模块化单体，前后端运行边界明确。
- 先验收数据，再开发策略和软件；旧仓库仅作参考和只读迁移来源。
- 交易员不可替代证据长期保存；全市场行情默认不落盘，有限内存实时计算，历史按需下载清理。
- 数据源、研究、信号、决策、仓位、下单/退出、撮合独立扩展；同策略共享历史与实时模拟逻辑。
- 未知不补零，禁止未来数据，原始与派生可追溯；不把 CI 通过等同真实验收。
- GitHub 文档是项目事实基准；模块聊天仅负责对应范围。

## 公共文档

[架构](docs/00_architecture.md) · [开发路线](docs/00_roadmap.md) · [数据底座](docs/00_data_foundation.md) · [数据字典](docs/00_data_dictionary.md) · [接口契约](docs/00_contracts.md) · [决策记录](docs/00_decisions.md) · [进度](docs/00_progress.md) · [协作与聊天](docs/00_workflow.md)

## 模块索引

| 模块 | 阶段 | 文档 |
|---|---|---|
| M00 | V0 | [公共架构与基础设施](docs/00_architecture.md) |
| M01 | V1 | [交易员数据采集](docs/01_trader_collection.md) |
| M02 | V2 | [市场行情与数据引擎](docs/02_market_data.md) |
| M03 | V3 | [数据治理与加工](docs/03_data_processing.md) |
| M04 | V4 | [交易员画像与行为研究](docs/04_trader_research.md) |
| M05 | V5 | [市场研究与交易因子](docs/05_market_research.md) |
| M06 | V6 | [信号与交易策略](docs/06_signal_strategy.md) |
| M07 | V7 | [历史回测与模拟交易](docs/07_backtest_simulation.md) |
| M08 | V8 | [后端服务与部署](docs/08_backend_deployment.md) |
| M09 | V9 | [客户端与交易辅助](docs/09_client.md) |

## 本地启动

```powershell
cd D:\Projects
git clone https://github.com/crystalhajimi-crypto/go_trade_v2.git
cd go_trade_v2
go version
go test ./...
go vet ./...
go build ./...
go run ./cmd/gotrade -version
go run ./cmd/gotrade -config configs/default.example.json -check-config
```

当前入口支持版本、帮助、严格配置检查，默认启动不采集、不写数据库、不运行策略；仅显式 db 子命令操作 V2 数据库。配置默认值为 research、市场缓存512MiB、历史临时文件2048MiB（尚未实际强制限额）。配置优先级：默认值 → 非敏感JSON文件 → GOTRADE_MODE、GOTRADE_MARKET_CACHE_MIB、GOTRADE_HISTORY_TEMP_MIB、GOTRADE_REAL_TRADING_ENABLED、GOTRADE_PERSIST_MARKET_SNAPSHOTS 环境变量。真实交易及连续市场快照配置必须为 false。CLI 退出码 0 成功、1 配置错误、2 参数错误。Go 1.25 为初始建议最低版本，需按本地及CI验证；不强制升级既有更高版本。真实数据、凭据、本地配置和临时历史文件禁止提交。

旧项目：[go_trade](https://github.com/crystalhajimi-crypto/go_trade)。不得覆盖、删除或直接在旧库上执行新迁移。

## V0.5 数据库管理（仅新 V2 库，路径不得指向旧项目）

先创建新项目 data 目录；以下命令仅使用独立示例文件，不能覆盖已存在文件。

```powershell
New-Item -ItemType Directory -Force data
go run ./cmd/gotrade db init data/v2-demo.db
go run ./cmd/gotrade db check data/v2-demo.db
go run ./cmd/gotrade db backup data/v2-demo.db data/v2-demo-backup.db
go run ./cmd/gotrade db restore data/v2-demo-backup.db data/v2-demo-restored.db
go run ./cmd/gotrade db check data/v2-demo-restored.db
go run ./cmd/gotrade db recover data/v2-demo-restored.db
```

check 会通过 V2 Open（检查并应用受信任的兼容迁移），并非旧库只读盘点工具。恢复不会覆盖任何现有库；切换实际库之前必须停写、完整对账并核对备份后预算。硬链接不支持的文件系统安全拒绝发布。当前任务状态和日志基础不代表采集 worker 已实现。

## V0.7 旧库只读审计

先停旧项目全部写入者，按 [旧库迁移与验收手册](docs/00_legacy_migration.md) 制作一致的独立快照。只读工具不修改旧数据库，不删除 WAL/SHM，不导入业务数据。输出只保存在本地 data 或 audit-output，禁止提交真实数据库、报告、身份映射或限流记录。

```powershell
go run ./cmd/gotrade legacy -help
go run ./cmd/gotrade legacy audit data/legacy-main.db
go run ./cmd/gotrade legacy map data/legacy-main.db
go run ./cmd/gotrade legacy backup data/legacy-main.db data/legacy-main-backup.db
go run ./cmd/gotrade legacy verify data/legacy-main.db data/legacy-main-backup.db
```

上面为示例路径，需替换为实际快照。map 是本地候选映射，不是深采授权；旧库 D1 离线盘点及恢复演练已通过用户本机验证；真实业务导入及逐项迁移对账仍归 M01。M00 合并及最终 CI 以 Issue #1 为准。
