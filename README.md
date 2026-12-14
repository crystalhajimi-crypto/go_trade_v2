# GoTrade V2

基于 Go 的数据优先、多数据源量化交易研究平台。研究真实交易员的成功与失败，结合市场环境形成可验证的交易优势，以历史回测和实时模拟检验策略，而非单纯跟单。

**当前阶段：V0.1–V0.3 工程及领域基础实现，正式验收待完成。业务功能尚未实现；禁止真实资金订单。**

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

当前入口支持版本、帮助、严格配置检查，不采集、不写数据库、不运行策略。配置默认值为 research、市场缓存512MiB、历史临时文件2048MiB（尚未实际强制限额）。配置优先级：默认值 → 非敏感JSON文件 → GOTRADE_MODE、GOTRADE_MARKET_CACHE_MIB、GOTRADE_HISTORY_TEMP_MIB、GOTRADE_REAL_TRADING_ENABLED、GOTRADE_PERSIST_MARKET_SNAPSHOTS 环境变量。真实交易及连续市场快照配置必须为 false。CLI 退出码 0 成功、1 配置错误、2 参数错误。Go 1.25 为初始建议最低版本，需按本地及CI验证；不强制升级既有更高版本。真实数据、凭据、本地配置和临时历史文件禁止提交。

旧项目：[go_trade](https://github.com/crystalhajimi-crypto/go_trade)。不得覆盖、删除或直接在旧库上执行新迁移。
