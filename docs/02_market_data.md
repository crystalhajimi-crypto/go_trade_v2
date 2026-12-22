# M02 市场行情与数据引擎

2026-12-12 · V2 设计草案，未实现。依赖：M00。

职责：全市场WebSocket、共享订阅、有界内存、REST、按需历史、数据能力及缺口。

遵循 [架构](00_architecture.md)、[数据底座](00_data_foundation.md)、[契约](00_contracts.md)。本模块不得越权修改公共接口或其他模块。

## 市场能力清单
旧行情连接 wss://fstream.binance.com/market/stream?streams=!markPrice@arr@1s，原QuoteBook只存最新标记价。新项目不直接复用未经验证的路由。
| 流/接口 | 数据 | 默认策略 |
|---|---|---|
| !markPrice@arr@1s | p标记、i指数、r费率、T结算时间、ap/P/st等可用字段 | 全市场最新值 |
| !ticker@arr / !miniTicker@arr | 最新价、24h OHLC/涨跌/成交量额/笔数（简版字段较少） | 二选一 |
| !forceOrder@arr | 收到的强平事件 | 有界时间桶，非完整逐笔 |
| !bookTicker、!contractInfo（待验证） | 最优报价、合约状态 | 最新值、必要元数据历史 |
| symbol@kline_1m | OHLCV、报价成交额、笔数、主动买入量、收盘标志 | 滚动窗口 |
| symbol@aggTrade | 成交ID/价/量/时间/Maker方向 | 重点品种，增量统计 |
| symbol@depth | 订单簿快照+增量 | 重点品种，有序重建 |
| /fapi/v1/openInterest、/futures/data/openInterestHist | OI | 按需、窗口 |
| /futures/data/globalLongShortAccountRatio、topLongShortAccountRatio、topLongShortPositionRatio、takerlongshortRatio、basis | 多空/主动买卖/基差 | 重点品种按需 |
| /fapi/v1/fundingRate、exchangeInfo、klines、markPriceKlines、indexPriceKlines | 结算费率、元数据、历史K线 | 按需 |
| https://data.binance.vision/ | 历史文件 | 分块下载校验清理 |
官方参考 https://developers.binance.com/docs/derivatives/usds-margined-futures/general-info 。接口支持、路由、频率、权限、历史覆盖与限额待实测；不同 public/market/private 路径不得混用。
## 实时与历史
L1全市场最新值，L2主流和研究池活跃合约，L3策略专项高频；引用计数、同品种同数据共享订阅、重连、新鲜度、缺口、背压及有限窗口。订单簿用初始快照与序列，断线失效；CVD重启需预热/新基线。1m收盘K线按周期边界派生更高周期。主动买卖方向不代表开平仓或净资金流。
默认不持久化连续行情，512MB市场缓存、2GB历史临时文件建议预算（待实测）；含解压、队列与并发限额、任务完清理、孤儿恢复。历史按需获取，保存manifest和最小决策证据；不可补回的高频数据明确不可精确回测。REST、历史下载和跟单预算分离且遵守共享平台约束。
## 验收
- [ ] 全市场与指定品种订阅实测、接口字段及历史覆盖表。
- [ ] 断线、过期、乱序、序列缺口、共享释放、预热。
- [ ] 长期运行内存有界，默认无快照写盘，历史超限和清理测试。
- [ ] 历史/实时统一模型与无未来信息读取。

具体子版本、字段映射、实际测试证据、工时在模块开发时更新。

## 2026-12-13 模块启动盘点与开发计划（建议，尚未实施）

基线：main e3912aed417307a9ba188178adc5aec0ab8b330f；递归目录完整，仅有 cmd/gotrade/main.go、go.mod、文档及仓库配置，无 internal/market、行情适配器或测试。Issue #3 Open / Backlog。M00 公共契约未验收，M01/M02 可在 V0 基础验收后并行；不依赖 M01 全部完成。未执行真实接口、构建、自动测试或资源测试。

### 输入输出及边界

| 输入 | 输出 |
|---|---|
| 交易所公开 WebSocket、REST、官方历史文件 | 标准化行情、合约元数据、时间及单位、来源、质量和覆盖 |
| 消费者声明的品种、数据能力、周期、窗口 | 共享订阅句柄、有限窗口、最新值、释放及状态 |
| 历史依赖、时间区间、as_of、资源预算 | 有序分块迭代、缺口、manifest、可用时间及清理结果 |
| M00 时间、品种身份、数值、配置、错误语义 | 复用 MarketReader / MarketSubscription / HistoricalReader 契约，不在本模块私自更改公共定义 |

消费者为 M03/M04（按需关联交易员与市场）、M05（因子）、M07（回测/模拟）及 M08（独立后端查询与状态）。M02 负责行情事实及机械聚合，不负责技术策略、SMC/ICT、信号、交易员准入、账本、UI；不直接接收真实订单。策略不得自行重复订阅。建议先 Binance USDⓈ-M，其他场所按能力适配，不硬编码单一场所身份。

### 建议子版本（净开发工时估计，不含等待、长时间运行及跨模块返工）

| 子版本 | 交付及退出条件 | 小时 |
|---|---|---:|
| V2.1 | 公开接口能力矩阵、真实样本、字段/单位/时间映射、历史覆盖与路由限额；明确支持/不可用/未验证 | 6–10 |
| V2.2 | L1 全市场共享实时引擎、合约元数据、标记/指数/费率、Ticker、报价；强平为观测聚合；断线重连、过期、乱序、共享释放 | 12–18 |
| V2.3 | L2 按需 K 线窗口、周期聚合、OI、比率、基差、REST 限流、覆盖及预热 | 10–16 |
| V2.4 | L3 聚合成交及增量统计、订单簿快照+增量、序列校验、缺口重建、背压；不承诺完整市场逐笔成交/强平 | 12–20 |
| V2.5 | 按需历史下载/REST、校验和、分块迭代、manifest、时间语义及异常清理；不可补回的数据明确拒绝精确回测 | 12–20 |
| V2.6 | 集成及真实数据验收 D8、跨模块 D9/D10 数据支持、资源压测、故障恢复、文档及回退 | 8–14 |

合计 60–98 小时，建议随接口实测修订。子版本是计划，不是已实现或已拆分 Issue。按完整能力批次提交，避免空包及碎片化文件。M00 未验收前仅进行接口盘点和设计，正式公共类型、配置和预算变更由 M00 协调。

### 实施验收矩阵（全部待验证）

- 真实接口：按活跃且支持的合约集合核对覆盖；每项记录实际路由、样本、时间、字段、单位、更新频率、限额与历史可得性；REST 与 WS 仅在口径/时间可比时对账。无法读取不等于零。
- 生命周期：同能力/同品种共享订阅，最后一个消费者释放后按策略关闭专项订阅；全市场基础流独立生命周期。连接断开、过期、重复、乱序、队列溢出、深度序列断裂时显式失效或降级，恢复必须重新确认基线；未知不补零。
- 时间正确性：来源时间、事件时间、接收及实际可用时间分离；未闭合 K 线不作为最终值，历史查询不得越过 as_of；离线历史文件可得不证明历史当时已知。历史与实时同模型、同输入及同时间语义一致。
- 资源：512MB 市场缓存与 2GB 历史临时文件仍为 ADR-009 待实测建议值，不是进程内存上限；有界队列、窗口、订阅和任务并发；建议至少 24 小时真实运行，记录缓存/进程内存、磁盘、队列、连接、缺口与重连，验证无持续无界增长。阈值、测试负载、TTL 在实施前记录。
- 存储：默认无连续行情快照写盘；允许必要合约元数据版本、任务 manifest、最小决策证据；压缩与解压计入临时预算，成功、失败、取消、重启均可清理，活动文件不得误删。
- 历史：记录数据集、范围、来源文件/版本、校验和、缺口、覆盖与可用时间规则；不可恢复的深度、强平或其他历史能力显式标记，不能用模拟数据冒充真实。
- 自动检查：go test ./...、go vet ./...、go build ./...、git diff --check；适用时 race、固定样本、断线/故障注入与资源测试。自动检查和真实接口/长时运行验收独立记录；当前全部未运行。
- 退出：上述能力和资源验收有实际证据；更新 M02 文档及 Issue #3，公共进度/契约变更提交 M00 协调；不因文档完成、CI 或代码行数认定真实验收通过。

## 2026-12-17 · V2.1 启动与接口探测工具

状态：**实现中，真实验收未完成**。本节更新上面的历史启动状态，不删除原计划。Issue #1 已关闭，M00 正式验收完成；main 核对基线 `3415e687b3b118365b19a89e8b6b472536a2453d`（已包含部分 M01）。M01 最终验收与 M02 并行，M03 不提前集成。独立分支 `feature/m02-probe-v2.1`，不切换用户正在验收的工作树，不打开、不修改 M01 数据库、任务、guard 或公共领域契约。主入口 `cmd/gotrade` 保持不变。

### 已核对的来源与能力口径

- 旧项目只读参考：`1205fb3e3e822a6d0b0c5d9f78aea5745711a827` 的 `internal/realtime/quotes.go`。旧代码具有 raw/combined 解析、重连及过期处理，但只保留标记价且使用 float64；新实现使用 M00 Decimal，不能继承旧的后缀推断。
- [Binance USD-M 市场 WS](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/market) / [公开 WS](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public)：标记价、Ticker、强平、合约事件、K线、AggTrade 属于 market 路由；最优报价与深度属于 public 路由。部分流混合 UM/CM；`st=1` 表示 UM，`st=2` 排除 CM；缺失且没有当前活跃 exchangeInfo 精确对应时标记 unknown，禁止以 USDT/USDC 后缀视作证明。数组可能仅含变化项，不因缺少某 symbol 清空其状态。强平与合约信息流事件驱动，观察期没消息不等于不支持。
- [REST 市场数据](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data) / [API 约束](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/general-info)：接口、字段与权重以实际响应及文档核对。OI history 文档为最近约1个月且可能有本来无记录的区间，其他统计接口保留期各自验证。资金费率为比例、24h Ticker 涨跌字段为百分比；主动买卖并非开平仓。若匿名访问被要求认证，明确记录，不添加 API key。
- [历史公开数据与校验和](https://github.com/binance/binance-public-data)：daily/monthly 文件存在性、缺口与修订独立于 REST 可得性。V2.1 仅检查指定日的 4 种 sidecar（交易/标记/指数 K线、聚合成交），不下载 ZIP、不宣称历史连续覆盖；V2.5 完整校验、读取与 manifest。

### V2.1 第一批代码与字段矩阵

`internal/market/schema.go` 实现 30 项候选能力（18 REST、8 WS、4 archive sidecar），逐字段声明 wire path、含义、类型、单位、必选/可空。具体以 `marketprobe` 的默认 JSON plan 为准。覆盖：

| 范围 | 核心字段与限定 |
|---|---|
| 合约元数据 | symbol/contractType/status/baseAsset/quoteAsset/marginAsset；按 filterType 查 PRICE_FILTER.tickSize、LOT_SIZE.stepSize，不用数组索引猜测、不把 precision 当步长；rateLimits 单独读取 |
| L1 | 标记/指数/费率、最后成交价、滚动24h统计、最优报价、观测强平及状态事件；事件时间和结算时间区分 |
| L2 | K线 OHLCV/主动量/笔数/收盘标志；标记/指数K线忽略占位量；OI/历史 OI、多空比、taker ratio、basis、已结算资金费 |
| L3 | AggTrade ID/首尾成交ID/maker 标志，深度 U/u/pu 与 snapshot lastUpdateId；本批不重建订单簿 |
| 历史 | 指定日期 checksum sidecar 的 SHA256 格式与同名文件核对，仅证明 sidecar 被观察，不证明 ZIP 可读、内容完整或历史可用时间 |

`internal/market/probe.go` 与 `cmd/marketprobe` 是独立诊断工具，不是常驻市场引擎。默认 dry run，不联网。显式 `-live` 后每 REST / archive GET 或 WS 握手间隔至少5秒，顺序运行，无自动重试或重定向；仅2组固定公开 route，8个流共享两次连接；HTTP/WS 单消息4MiB、单数组4096行、单WS最多4096帧、窗口1–30秒，archive sidecar 4KiB。访问保护 403/418/429/451、-1003/-1008、非成功 Retry-After 或观测 IP 权重达到300/min时停止后续请求。300 是本次保守停止线，不是 Binance 全平台限额；未提供权重头不代表无消耗。无 API key、无私有流、无下单、无 DB、无连续写盘。报告 stdout JSON + stderr 进度；用户可显式保存有限报告至忽略的 audit-output。真实报告值不提交。

字段精确读取 M00 `domain.Decimal`，时间戳保留来源 UTC Unix ms 并验证毫秒量级，采样/连接/最新观察时刻分离。真实零保持零，缺失/null 为空，错误类型/非法精度显式标识。合约身份、覆盖、每行字段结构、CM排除及未知类型独立计数；`sample_valid` 仅表示本次收到的样本符合已声明结构，不等于完整、实时、业务准确或最终验收。无数据 `no_sample`、匿名权限、网络失败、字段不匹配、不执行分别报告。诊断工具不发布 MarketReader，也未实现缓存、恢复、共享生命周期、订单簿同步或历史重放；这些仍按 V2.2–V2.6 交付。

### 本机隔离操作

首次执行（不切换原目录分支）：

```powershell
git -C D:\Projects\go_trade_v2 fetch origin
git -C D:\Projects\go_trade_v2 worktree add --track -b feature/m02-probe-v2.1 D:\Projects\go_trade_v2_m02 origin/feature/m02-probe-v2.1
cd D:\Projects\go_trade_v2_m02
go test ./...
go vet ./...
go build ./...
go run ./cmd/marketprobe -scope all
```

首次 worktree 已存在则直接进入该独立目录执行 `git pull --ff-only`，不重复创建。默认 plan 中全部 not_run。仅在确认市场 REST/WS 访问预算充足、不影响正在运行的 M01（同出口须先协调，独立目录本身不隔离平台 IP 限额）时进行一次真实探测：

```powershell
New-Item -ItemType Directory -Force audit-output | Out-Null
go run ./cmd/marketprobe -live -scope all -symbol BTCUSDT -archive-date 2026-12-14 -window 15s > audit-output/m02-v2.1-probe.json
$LASTEXITCODE
Get-Content audit-output/m02-v2.1-probe.json -Raw | ConvertFrom-Json | Select-Object -ExpandProperty results | Select-Object id,status,http_status,rows_observed,valid_rows,invalid_rows,um_rows,cm_excluded_rows,unique_um_symbols,reason | Format-Table -AutoSize
```

可以用 `-scope ws` 或 `-only mark_stream` 选择专项，但不能自动并发、连续重试或绕过保护。当前 M01 运行不需要用户立刻执行 live；先完成离线检查。

### 测试与剩余验收

- 专项自动测试覆盖精确十进制、毫秒单位、真正零/缺失、混合 UM/CM/未知市场、增量数组、合约过滤项、错误 HTTP/权重/响应上限、校验和侧文件、WS 合并帧、静默窗口、取消、CLI dry run 和参数校验。
- Linux Go 1.25.0：独立下载且 SHA256 经官方记录校验；从 GitHub 读取并逐个核验 main 84 个文件 blob SHA。仅新增 M02 代码、测试、模块文档及 gorilla/websocket v1.5.3 锁定依赖；不修改其他模块与公共定义。
- 实际网络采样、全仓库检查与下一步证据见本节下方结果记录。Windows / GitHub CI 与用户本机真实接口验收另行确认。D8 未通过，Issue #3 保持 Open。

#### 真实探测记录（2026-12-17 UTC，隔离云端，非用户本机）

一次完整匿名公开接口探测（21:45:08–21:47:33 UTC，BTCUSDT、archive date 2026-12-14、WS 窗口15s）：

| 类别 | 实际观测 | 结论 |
|---|---|---|
| REST | 18/18 HTTP 200，全部声明字段结构合格；exchangeInfo 973 行、825 TRADING | 接口样本可读，非业务正确性/历史范围验收 |
| 全市场标记价 | 15165 行，450 CM 排除，14715 UM，其中 14100 字段合格、615 异常；981 个显式 UM symbol，命中活跃 metadata 825 | 初测失败；981 不能当作活跃市场数，825 命中不意味着全部实时/字段合格 |
| 全市场 Ticker | 2191 行，23 CM 排除，2168 UM 合格；543 活跃 symbol | 有效样本，变化数组非全量 |
| 全市场 bookTicker | 1776 行，59 CM 排除，1717 UM 合格；738 活跃 symbol | 有效样本，非完整订单簿 |
| 强平 | 1 条 UM 样本 | 仅观测事件 |
| 合约信息 | 0 条事件 | 静默/未获样本；能力待验证，非 unsupported |
| BTCUSDT K线 / AggTrade / Depth | 30 / 316 / 148 条合格样本 | 协议样本可读；未验收 K线回补、成交/深度序列连续性 |
| Archive sidecar | 4/4 HTTP 200，格式及文件名相符 | 未下载实际 ZIP、未校验文件内容 |

本轮未触发本工具停止线（部分统计接口无权重头）；进程退出1，因 mark_stream 字段异常，不记全量通过。随后使用新增逐字段计数及首个有界错误样本诊断：

- 21:48:45–21:48:50 UTC 单测 exchangeInfo 再取973行，PRICE_FILTER.tickSize 和 LOT_SIZE.stepSize 全部有合法精确十进制；活跃仍825，观测 REQUEST_WEIGHT 告示2400/min（平台其他配额独立）。退出0。
- 21:48:55–21:49:08 UTC 单测 mark_stream（10s）共9363行、270 CM 排除、9093 UM；8724 合格、369 不合格。逐字段确认唯一异常为可选下次资金结算时间 T=0，首次发生于 WAVESUSDT，其他声明字段没有类型错误。不可将零时间视作 epoch；只对可选资金结算时间 T/nextFundingTime 定义 source_zero_timestamp → missing/null，保留计数与来源原因，不推断永不结算；必填 E 等仍拒绝0，真实费率 r=0 保持数值0。新增回归测试。
- 21:50:00–21:50:14 UTC 同一专项复测：10110行，300 CM 排除，9810 UM 全部字段合格，0 不合格，981 个显式 UM symbol；T 9400 时间值、410 来源零时间标记 missing，0 无效。HTTP upgrade 101，退出0。该专项不带 exchangeInfo，不能用它证明当前活跃覆盖。

真实采样只保留计数及结构结论于文档，有限样本报告在本次隔离工作区 audit-output，不提交原始行情数据。初次全量探测是修复前探测器结果，修复后仅 exchangeInfo / mark_stream 专项复测，不冒充最终版本全量通过。尚缺：用户本机验收（M01 同 IP 预算需协调）、合约信息事件样本、历史实际档案和跨期覆盖、持续资源及断线恢复、M02 统一缓存/消费者契约。下一批 V2.2 应使用活跃合约元数据约束缓存，不将所有 st=1 数据直接计入活跃 universe，显式处理未上市/退市/未知与字段级新鲜度。V2.1 可进入下一批实施，但真实验收缺项持续追踪，D8 不关闭。

自动检查记录（最终代码、Linux Go 1.25.0）：`go mod download`、`go mod verify`、`go test -mod=readonly ./...`、`go vet -mod=readonly ./...`、`go build -mod=readonly ./...` 均已完成并通过；M02 专项 `go test -race -cover ./internal/market ./cmd/marketprobe` 通过（71.7% / 60.0%），gofmt 与 staged diff 检查通过。全仓库 race 已启动，尚待最终退出结果，随后以 Issue #3/CI 记录为准；未把其当成通过。Windows CI 与用户本机验证待完成。

## 2026-12-17 · V2.1 本机补充验收与 V2.2 集中交付

### V2.1 实际补充验证

- 用户 Windows 本机已建立独立 worktree `D:/Projects/go_trade_v2_m02`：M02 为 `feature/m02-probe-v2.1` / `7600e16`，原目录 `D:/Projects/go_trade_v2` 保持 M01 的 `feature/m01-integration-v1.8` / `649f8d5`。两目录不同工作树，共享 Git 对象，不共享工作文件。未切换 M01 分支。
- 用户粘贴的 `go test ./...` 输出中 cmd/gotrade、cmd/marketprobe、collector、config、domain、market、scheduler、storage、telemetry 均 ok，后续 vet/build 返回 PowerShell 且未显示错误；原始粘贴未单列 legacy 或每个退出码，不补造结果。默认 `marketprobe -scope all` 明确列出 30 项全部 not_run（18 REST、8 WS、4 archive），没有运行 live。
- GitHub V2.1 push CI [50166341028](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50166341028) / PR CI [50166378683](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50166378683) 均 completed/success，CI 流程含 Linux/Windows test/vet/build 和 Linux race。V2.1 可继续下一批开发；用户本机不必在 M01 最终稳定性验收期间另做真实联网探测。合约事件、实际历史 ZIP/覆盖、D8 仍待验收。

### V2.2 本批实现（L1，不含 L2/L3/历史）

基于上述 V2.1 commit，继续同一独立 M02 分支及 Draft PR #18 顺序提交，避免 Windows 工作树反复切分支。仅新增 `internal/market/realtime.go`、`live.go`、专项测试和独立 `cmd/marketengine` 入口；追加本模块文档。无需新增依赖、M01 数据库/任务/guard、公共领域契约、配置文件、主入口或公共进度文档修改。无 API key、无真实订单。

| 实际能力 | 实现与限定 |
|---|---|
| 活跃合约宇宙 | 用 USD-M exchangeInfo 完整响应原子发布 TRADING 合约；同名冲突、非法精度、超容量拒绝整批。严格 PRICE_FILTER/LOT_SIZE、上线/交割时间、币种和 domain.InstrumentKey（venue=binance, market=usdm, contractType 来自源）；不靠后缀或 st=1 直接纳入。不持久化历史元数据版本。 |
| 共享 WS | 一个 Engine 生命周期固定 market / public 两条连接；market 包含 mark、ticker、forceOrder、contractInfo，public 包含 bookTicker。消费者读缓存，不自行联网。全市场 L1 独立运行，释放最后一个消费者不关闭 L1；按需 L2/L3 专项引用计数及远端释放留后续。 |
| 标记与指数 | 精确 Decimal 标记、指数、资金费率比例、下次计划结算时间、估算结算价等；T=0 为 missing/null，真实 r=0 保留。原始字段不直接作为通用字段名；Value.Name 用规范化语义（mark_price/index_price/funding_rate 等），SourceField/Kind/Unit 可追踪；可空字段独立 quality/reason。 |
| Ticker | 最新成交价、滚动24h OHLC、价格变化（绝对/百分比）、量额、笔数、加权价、窗口起止；变化数组未包含某品种不清空旧值，过期时则不暴露为 known。非 UTC 日线。 |
| 最优报价 | bid/ask 价量、update_id、源事件和交易时间；验证价量、交叉报价、乱序及重复；best quote 不等于完整订单簿，无连续序列/完整深度承诺。 |
| 观测强平 | 每活跃品种12个1分钟时间桶，只统计收到且接受的 BUY/SELL 强平订单快照消息，保持订单侧不等于持仓侧。相同事件时间的完全重复丢弃、内容冲突拒绝；不能推导完整强平次数/成交量/名义金额。没观测到不建立零桶；输出 partial=true；断线新 generation 首次观测清空旧桶，窗口不可跨缺口使用。 |
| 合约变更 | contractInfo 不当作完整元数据；匹配标的立即 quarantine，触发合并 REST 刷新（至少60s间隔），定时15min刷新，30min catalog TTL。刷新期间发生合约事件时，用 epoch 防旧响应解除隔离；无有效刷新不恢复。新上市按完整 REST 确认；退市移出活跃池。 |
| 数据可用性 | domain.EvidenceTimes 记录 source event、实际接收、处理及 available_at；源必填时间不得晚于接收时间（下次结算为计划时间例外）。事件过期阈值 Mark 5s、Ticker 30s、Book 15s、观测强平12min、元数据30min。未知、冲突、过期、连接断开、等待新 generation 返回明确状态，不返回可决策字段。最新缓存不是历史窗口：若 latest 在 as_of 后才可用则拒绝，不冒充历史查询。 |
| 消费者 | M02 内部窄接口 Engine.Instruments、Read(key,dataset,asOf)、Subscribe(key,dataset)、Updates、Close、Status；最多512消费者，每个1个合并通知槽，不阻塞 WS，不当作逐条事件日志。关闭幂等；读出副本防污染；消费者每次决策按 as_of 查询并判断 quality，TTL 到期不保证主动通知。公共接口语义不改，跨模块正式集成需 M00 协调。 |
| 断线及限流 | 路由独立 generation，断开旧值立即失效，新连接仅发布新采样；5s–60s指数回退，连接读超时30s，连接/REST 请求开始间隔≥5s；普通网络故障重连，403/418/429/451、观测权重≥300、非成功 Retry-After、-1003/-1008 或 WS 1008/1013 保护停止整个引擎。无绕过/备用出口；后台其他进程可能共享 IP 配额，M01 guard 不变。 |
| 资源 | 最大4096活跃标的、单消息/REST body 4MiB、单数组4096条、512个消费者、固定桶/最新值，单线程处理每路消息无无界队列；逻辑缓存预留16KiB/标的、2KiB/消费者，按 M00 MarketCacheMiB 限制，最小2MiB，默认512MiB。该逻辑预留不是 malloc/RSS 硬上限，临时解码/刷新及 Go 运行时开销另外实测。默认不写库、不落盘连续行情，CLI 只 stdout 输出有限状态。 |

实现中的配置取值（TTL、重连、配额停止线、逻辑预留、最大量）是 V2.2 保守初版运行参数，不代表用户已经验收、交易所实际全局限额或后续生产参数。尚未提供已完成的历史 reader、L2/L3、订单簿完整性及长期稳定性的证明。

### V2.2 自动验证（Linux Go 1.25.0）

- `go test -mod=readonly ./...`（含 internal/legacy）、`go vet -mod=readonly ./...`、`go build -mod=readonly ./...`、`go mod verify` 均通过。M02 专项 `go test -mod=readonly -race -cover ./internal/market ./cmd/marketengine` 通过；market 覆盖76.9%、marketengine 32.3%（真实联网 CLI 路径不计入单元覆盖）。
- 测试覆盖 mock REST/两路 WS、真实 Decimal/零/缺失、混合 UM/CM、活跃集合、原子目录/超容量/并发刷新隔离、未来源时间/未来 as_of 拒绝、乱序/重复/冲突、源过期、真实 mock 重连新 generation、退出后两路关闭、保护 HTTP 与 WS 错误帧、慢消费者合并通知/512上限/并发释放、强平窗口封顶、默认 dry run/无连接。全仓库 race 另行记录最终状态；Windows 本机和新 GitHub CI 未验证，不标记通过。

### V2.2 真实验证（隔离云端，非用户本机）

两次明确 opt-in `go run ./cmd/marketengine -live -duration 30s`，均退出0、samples_observed。第一次目录 825 活跃，标记825、Ticker631、报价762、观测强平3个品种；第二次于 catalog available_at 2026-12-17T22:05:34.776Z，包含全部指标如下。最后补充错误码保护与区分失效原因后完成最终自动回归；未第三次联网，不将错误分支说成真实触发过。

| 第二轮实际样本 | 结果 |
|---|---|
| 活跃合约 | 825，quarantine 0 |
| 标记 | 18,150 accepted，825 / 825 fresh |
| Ticker | 2,946 accepted，602 / 825 fresh |
| 最优报价 | 1,890 accepted，743 / 825 fresh |
| 观测强平 | 5 条已接受快照消息，3个品种有新鲜观测；非完整强平活动 |
| 合约信息 | 0 条，静默，仍没有真实变更事件样本 |
| 排除项 | market: 681 CM、3432 不在活跃池；public: 58 CM、0 不在活跃池；两个 route rejected/older_or_duplicate 均0 |
| 连接 | market/public 各1次实际连接；到时各1次关闭，最终 connected=false，所有实时数据 fresh=0，无旧值泄漏 |
| 资源 | 逻辑缓存13,516,800 B（12.89MiB），默认 budget536,870,912 B；每秒采样 Go HeapAlloc 峰值12,899,888 B（约12.30MiB），结束12,515,600 B（约11.94MiB）。不是RSS、实际峰值上限或24h稳定性证明。 |

真实网络样本不提交行情原文，只记录聚合统计；强平和 contractInfo 仍不能按静默时段断言完整性或不支持。数据收集时窗含连接建立和共享节流，变化流覆盖不能据此等同全部活跃品种均有同一时点快照。没有依赖 M01 的运行库或修改其状态。尚未验证长时真实断线、全真实 contractInfo、REST 交叉口径、全天资源稳定与历史需求。

### 本机更新与离线集中检查

M02 worktree 已存在时，仅在对应目录 fast-forward：

```powershell
cd D:\Projects\go_trade_v2_m02
git branch --show-current
git status --short
git fetch origin
git pull --ff-only
git log -1 --oneline
go test ./...
go vet ./...
go build ./...
go run ./cmd/marketengine
```

默认应为 live=false、status=not_run、zero connections、symbols=0；不是实际行情验收。M01 验收期间不要求在同出口执行 `-live`。待确认共享 IP 预算后才可明确运行 `go run ./cmd/marketengine -live -duration 30s`，或协调24h资源验收；不并发重复启动。下一批 V2.3 重点品种 K线滚动/收盘与多周期、OI、多空比、基差、REST 有界调度与专项共享引用，仍须基于现有实际能力开发。Issue #3 保持 Open，M02/D8 未验收。

## 2026-12-17 · V2.2 本机验证与 V2.3 L2 集中交付

### V2.2 补充验证

- 用户 Windows M02 独立工作树从 7600e16 fast-forward 到 fc1457a；全部11个 test 包（含 internal/legacy）均 ok，vet/build 后返回 PowerShell 未显示错误。默认 marketengine 的 live=false、status=not_run、symbols=0、两路 connections=0、reserved_bytes=0、running=false，512MiB 配置与4096标的上限正确显示。未要求用户运行 live，未动 M01 工作树。
- GitHub V2.2 push CI [50169423800](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50169423800) 和 PR CI [50169433773](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50169433773) 均 completed/success，含 Windows/Linux test/vet/build、Linux race。隔离云端全仓 race 亦完成退出0（上一轮最终保护补丁前）；最终代码的 CI 已确认。本机真实长时运行/D8 仍未完成。

### V2.3 实现范围

基于 fc1457a，同一 M02 分支与 Draft PR #18；复用 M00 Decimal、InstrumentKey、EvidenceTimes 与 M02 L1 活跃目录、生命周期及市场网络保护。没有新依赖、数据库、私有 API、订单、连续行情落盘或 M01/公共契约修改。

| 能力 | 实际实现及限制 |
|---|---|
| 重点品种按需订阅 | 每 Engine 在运行前可 EnableL2(maxTargets)，1–16 个活跃且精确匹配目录的 instrument；每个消费者声明 K线及/或具体统计数据集。相同品种同数据集共享缓存和任务，独立引用计数，最后一个引用释放后删除该数据集缓存、取消任务/在途 REST；最后一个数据集释放时移除品种。目录隔离/身份版本改变撤销订阅并关闭通知，调用者须重新确认并订阅。 |
| K线共享 WS | 原两条 L1 连接不增加订阅，L2 按当前 K线目标集合至多一条额外 combined market 连接。相同目标增减消费者不重新连接；目标集合变化取消旧连接、串行重建合并 URL，等待共享 pacing，不使用动态 SUBSCRIBE ACK 协议。重建期间当前开盘数据立即失效，全体保留目标触发有界 REST 预热/修补；这是初版保守选择，会造成短暂连接缺口，后续可优化为验证过的动态订阅。没有 K线目标时不建立连接。只接受明确目录 + 精确 stream/事件/内嵌 symbol 与 1m 周期，初版 stream symbol 支持 ASCII 大写字母、数字、下划线。 |
| 1m 滚动窗 | 每重点品种固定1440个 UTC 分钟槽；首次/重连/缺口触发 `/fapi/v1/klines` 指定 start/endTime、limit=1440，endTime 为当前分钟之前的最后毫秒，按上线时间裁剪。来源 [USD-M REST market data](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data) 支持最大1500根请求。只纳入已结束分钟且边界/身份/时间/价量/笔数合法数据，验证完整响应结构，非连续区间标缺口。正常时每分钟检查最近3个应结束分钟（10秒宽限）；发现未闭合缺口、无效WS或连接重建，按每品种至少60s间隔有界补取。旧缺口仍可能保留到后续修补/滑出窗口，不宣称历史完整。 |
| 开盘与收盘 | WS `k.x=true` 才是 WS 最终收盘；REST 无 closed 标记，只使用明确截止的过去完整分钟请求。未收盘独立 latest open（当前 generation、5s freshness、当前分钟），禁止用于完成周期聚合；断开/重建立即失效。最终同分钟完全相同数据保留最早真实接收时间，跨来源不一致标 conflict，直到滚动淘汰，不用后到值直接覆盖。未收盘乱序拒绝、同事件时间内容冲突明确失效。 |
| 多周期精确聚合 | 1m、3m、5m、15m、30m、1h、2h、4h，UTC 固定周期边界；首开末收、最高最低、加总 base/quote 量、主动买入 base/quote 及笔数。必须连续、全部最终收盘、无冲突且 available_at ≤ as_of；任何缺失/不可用/冲突返回无 candle 的显式状态，不补0。笔数和 Decimal 溢出拒绝。高周期可用时刻取全部组成数据最大 available_at，不伪造历史运算或来源发布时间。 |
| OI / 多空比 | 当前 OI（base quantity，非净多净空）、5m OI历史（数量和 quote notional）、全市场账户多空比、Top账户多空比、Top持仓多空比、taker buy/sell ratio 和源数量；分母与单位分别声明，不把 taker buy/sell 当开平仓或资金净流。 |
| 基差与资金费 | 5m basis 使用 exchangeInfo 的 pair 与经确认 PERPETUAL/CURRENT_QUARTER/NEXT_QUARTER contractType 参数，返回 pair/type 必须精确匹配；无 pair 或类型不支持明确拒绝，不猜测。basis 与费率允许真实负值；结算 funding history 与 L1 当前/预计费率不混淆，可选结算标记价未知为 null。 |
| REST 统计窗口 | 每品种每统计数据集最多288条按原始 source timestamp 的观察记录；5m/资金结算首次与轮询请求12行，当前OI请求1条；初始获取不伪造24h完整统计。5m 时间戳对齐验证、跨行断点明确，资金结算不假定固定间隔。交易 Kline REST 与 taker ratio 无独立每行 symbol，身份由精确请求范围及活跃目录提供；其他统计核对返回的 symbol 或 pair/type。限额范围内重复不覆盖可用时间，修订冲突不猜测。 |
| 新鲜度、时间及读取 | 初次 REST 数据即使历史源时间早于当前，available_at 仍为实际解析/发布时刻；未来源时间拒绝，未发布/未可用不参与当前决策。ReadCandles 仅读取有限缓存内完成周期；ReadOpenCandle 单独返回已知未收盘；ReadStatistics 按需窗口、质量/缺口及可用性。OI刷新目标1min/TTL2min，5m统计刷新目标5min/TTL15min，已结算 funding 15min/TTL24h（初版保守配置，非 SLA）。队列拥挤或网络失败可能未达目标，过期/失败不输出可决策值。统计历史只有当前有限观察窗，不是 V2.5 HistoricalReader。 |
| 有界队列和资源 | 每 L2 目标逻辑容量预留8MiB，加 L2 512消费者×2KiB、每消费者1槽合并通知；创建 L2 时从同一 M00 MarketCacheMiB 划拨并收紧 L1 maxSymbols，不能为 L1 和 L2 各自凭空分配512MiB。容量预留包含未来目标空槽、不是实际 heap/RSS；单响应/帧仍4MiB，固定1440分钟和288统计槽，最多16目标、每目标9数据集、一个 REST 执行循环。临时解码及 Go heap 另测。 |
| 共享接口保护 | L1 两路 WS、L2 目标WS、目录和 L2 REST 共用 liveSource 的至少5s请求/握手起始间隔；按到期任务扫描选择，无无限任务队列。正常网络失败有界重试，取消/释放停止相关请求；命中 HTTP/WS 保护、-1003/-1008 或观测权重≥300/min 时整套 market engine 停止，无自动绕过或改阈值。300是保守停止线，不是交易所真实全局硬限额，不修改 M01 guard。 |

当前窄接口为 Engine.EnableL2、L2.Subscribe/Updates/Close、ReadCandles、ReadOpenCandle、ReadStatistics、Status。市场因子、策略等跨模块消费契约待 M00 协调；本批无 M05 指标/策略、L3 AggTrade/深度、历史文件读取器、标记/指数K线历史或持久化元数据版本实现。

### V2.3 自动验证（最终代码，Linux Go 1.25.0）

- `go test -mod=readonly ./...`、`go vet -mod=readonly ./...`、`go build -mod=readonly ./...`、`go mod verify`、`go test -mod=readonly -race ./...` 全部退出0；专项 race/cover market 79.5%、marketengine 35.3%，真实网络 CLI 不计入单测覆盖。gofmt、diff 检查。
- 专项覆盖：真实 Decimal 精确聚合和笔数/量额、UTC 对齐、未收盘/未来/历史补齐可用性、缺口/同分钟冲突、数据集身份与 basis/负费率/可空、统计连续性/TTL/容量、同品种共享引用、预算/目标拒绝、不在目录/隔离撤销、mock 真实共享 WS+REST、增加/移除目标重建 generation、最后引用取消在途 REST、并发订阅释放、L2 保护停止整个 L1/L2、dry run/输入参数验证。新版本 Windows 用户本机及 CI 尚待验证。

### V2.3 真实采样与保护停止（2026-12-17 UTC，隔离云端）

显式一次 `go run ./cmd/marketengine -live -duration 100s -symbols BTCUSDT -stats`。活跃目录可用于决策时刻 22:18:30.226Z，825 个活跃合约。此前已确认 V2.1/2.2 market/public 路由；本轮新增目标 K线 WS + REST。**本次进程退出1 / status=failed**，不是全部真实验收通过。停止前已实际获得：

| 范围 | 观测结果 |
|---|---|
| BTCUSDT交易K线 REST | 1440根接受收盘1m，滚动槽1440，冲突0 |
| BTCUSDT K线 WS | 138条已接受更新，1条明确收盘消息，拒绝0；采样末尾有新鲜未收盘更新 |
| 多周期组成覆盖 | 最近3个1m、5m、15m、1h、4h窗口各3组完整组成覆盖；精确聚合算法由自动样本测试验证，不把覆盖计数冒充与外部高周期价格逐字段对账 |
| OI | 1条当前持仓量已接受、12条5m历史数据 |
| 其他统计 | 全市场账户、Top账户、Top持仓、taker ratio、basis、已结算资金费各12条样本；8类统计查询最新质量全部 known，未声明30天历史覆盖 |
| 连接及缓存 | L1 market/public 各1次、L2目标1次；L2消费9句柄共享1条目标连接，退出时3条连接均关闭，L2 targets/subscriptions 归零，L1实时 fresh=0 |
| 资源 | L2逻辑预留9MiB（1目标容量8MiB+消费者预留1MiB）；合计 L1/L2 22,953,984 B（21.89MiB），采样 Go HeapAlloc 峰值16,869,392 B（约16.09MiB），结束11,236,456 B（约10.72MiB），非RSS、非长期峰值/压测验收 |

本轮 L2 记录10次 REST 尝试；在已有上述有效数据后，某次响应观测 IP 权重达到保守300/min停止线，返回 `rate limited: conservative IP weight ceiling reached (300/min observed); no further requests`，进程按设计立即保护关闭；rate-limit 停止是终止条件而非普通解析失败。本报告不含触发响应具体接口/权重值，不猜测其他共享出口流量，也不把它当作 HTTP429。没有提高停止线、切换出口或立即重试。随后完善 REST/WS 解析后可用时间发布、L2 protection_stops 计数、窗口聚合质量及 mock 整体保护停止等测试，最终自动回归通过；未再次联网。真实数据仅保留聚合统计，不提交原始行情。

尚缺：用户本机 V2.3 离线回归、新 CI、协调共享IP预算后完整连续真实运行、实际多标的与重连修补/跨周期逐字段对账、长时资源及 D8；没有把保护停止说成全量采样验收。下一批 V2.4 L3 按需聚合成交和深度序列重建，必须保持共享预算与数据缺口语义。

### Windows M02 独立工作树更新

```powershell
cd D:\Projects\go_trade_v2_m02
git branch --show-current
git fetch origin
git pull --ff-only
git log -1 --oneline
go test ./...
go vet ./...
go build ./...
go run ./cmd/marketengine -symbols BTCUSDT -stats
```

默认仍 live=false、status=not_run；L2 target_count/subscriptions/connections/rest_requests 均0。启用 L2 参数只创建计划与逻辑预算，不打开网络、不写库。只有 M01 测试负责人/00 总控协调共享 IP 预算后才明确添加 -live；本批不要求用户本机真实联网，Issue #3 保持 Open。

## 2026-12-18 · V2.4 L3 聚合成交与有界订单簿（代码交付，真实持续验收未完成）

V2.3 基线 6d4a00d：用户 Windows 独立工作树拉取成功，11 个测试包均 ok，vet/build 未显示错误，`-symbols BTCUSDT -stats` 离线输出 live=false、status=not_run、9 MiB L2 逻辑预留，0 实际目标/订阅/连接/REST。GitHub push CI 50172608962、PR CI 50172619319 均 success。该结果不替代 V2.3 共享 IP 保护停止后的真实连续运行验收。

### 本批能力及数据口径

| 功能 | 实际实现及约束 |
|---|---|
| L3 共享引擎 | Engine.EnableL3(1–4)；L3.Subscribe(AggregateFlow / DepthBook)、Updates、Close、ReadFlow、ReadDepth、Status。按品种/能力引用计数，同一能力的消费者共用同一缓存与上线的 combined WS。目标集合变更重建相应单条连接，另一能力不受影响。最后句柄释放清缓存并关闭已无目标的连接；合约身份变化/失效及时拒绝读并释放。 |
| 成交 | /market/stream symbol@aggTrade，保留最新已接受聚合成交 ID、首尾原始 ID、价量、maker、源交易/事件时间以及可用时间。m=true 表示买方为 maker，即观测到主动卖；反之主动买。精确十进制 base 和 quote 量；不是订单数、开平仓、资金净流或完整市场。 |
| Delta / CVD | 固定 60 个 1min 槽，按 trade time 聚合收到的事件；同聚合 ID 不重复累计；发现连续 ID/时间缺口或冲突、断开或重新配置，明确丢弃旧段；新数据建立新段基线。CVD 仅为当前观测段的 buy_base−sell_base 累计，段号/起点和 partial=true 明示。未观测时间桶不补零；最新事件超过 10s 判 stale，不返回旧 CVD；as_of 早于实际发布或未来不返回当前值。 |
| 深度 | /public/stream symbol@depth@100ms，先缓冲后由单一 REST worker 获取 /fapi/v1/depth?limit=1000；首条满足 U ≤ lastUpdateId ≤ u，后续 pu=前一 u，旧序列丢弃，同最新 ID 冲突则失效。绝对数量覆盖、零量删档、交叉/空簿/溢出/断档立即失效。只有成功对齐才发布。快照、连接、目标 epoch 隔离，旧请求不复活已释放目标。 |
| 深度覆盖 | 仅保留初始快照已知价格边界内数据，最多每侧 2000 档；上游更深未见档位不可推断。查询每侧 1–1000 档，按价格精确排序，档位不足显式提示 insufficient_known_price_coverage，partial=true 始终表示非完整市场深度。事件超过 5s stale；未对齐/未就绪/未来 as_of 不返回盘口。 |
| 资源与背压 | 4 目标上限、每目标 12 MiB 逻辑预算、512 消费者槽共1 MiB；深度待衔接缓冲上限128事件及8192价位变更；超限丢旧基线并重新同步，非逐帧无界消费队列。每句柄通知缓冲1合并；保留最近成交而非无限逐笔历史。L1/L2/L3 合计从 M00 市场缓存配置预算扣减，不是进程 RSS 硬上限。 |
| 网络与保护 | L3最多2条共享专项WS，加上 L1 两条、可选 L2 一条；快照重试每目标至少30s，全部复用 liveSource 全局5s请求节奏及保守IP权重停止线、HTTP/WS保护，停止不绕过预算。CLI 为减少联调负载，-l3 与 -stats 互斥且与默认 L2 目标模式分开；程序内可同时 EnableL2/EnableL3，共享总体预算。 |
| 持久化 | 无连续行情、订单簿或成交写库/快照文件；不改 M00 公共契约、M01数据库/任务/限流或其他模块。L3 内部接口尚不是跨模块正式公共契约。 |

接口依据：Binance [USD-M aggregate trade streams](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/market)、[public depth streams](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public)、[order book reconstruction](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/How-to-manage-a-local-order-book-correctly)，2026-12-18 核对。只使用公开接口；保险基金/ADL 不属于该聚合成交流；不声称 aggTrade ID 连续即完整真实交易活动。连续 ID 检查是保守缺口检测策略；实际频率、延迟、断线与覆盖仍需实盘证据。

### 验证与后续

本批新测试使用固定精确样本、受控时钟、localhost mock REST/WS，不会访问交易所。覆盖：主动方向、精确 Delta/CVD、重复与冲突、段复位、可用时间/未来/过期、快照前不发布、首条序列衔接、绝对量及零量删除、覆盖边界、pu 缺口及重建、交叉簿、缓存容量、共享/释放与旧租约、HTTP快照查询、配额触发全引擎停止、CLI 默认离线参数验证。新增 V2.4 的真实交易所长时验证未执行（M01 同一出口仍需协调，V2.3 触发过保守停止线）。实际深度高吞吐性能、不同品种/极端行情、跨重连稳定性仍待验收；不得将本地测试等同于生产通过。

Linux Go 1.25.0 最终代码：全仓 11 包 test/cover、vet、build、依赖校验、格式、staged diff 和 M02 market/marketengine race 均通过；market 覆盖率 80.7%，marketengine 31.6%。录入本节时全仓 race 尚在运行，GitHub 新 CI 与用户 Windows 回归待确认。离线 CLI 实际返回 not_run/live=false，单目标容量逻辑预留 13,631,488 B（13 MiB），0 连接/目标/请求/保护停止。自动测试使用模拟数据，不声明真实 L3 行情完成。

Windows 独立工作树集中回归：

```powershell
cd D:\Projects\go_trade_v2_m02
git branch --show-current
git pull --ff-only
git log -1 --oneline
go test ./...
go vet ./...
go build ./...
go run ./cmd/marketengine -symbols BTCUSDT -l3
```

预期仅 dry-run：requested_l3=true、live=false、status=not_run、l3_final.target_count=0、flow/depth.connections=0、rest_requests=0。不要添加 -live，直至 00/M01 协调出口预算；不要求切换 M01 分支或数据库。下一批 V2.5 按需历史获取、校验及临时文件清理；Issue #3 持续 Open，不认定 D8 完成。

## 2026-12-18 · V2.5 按需历史读取器、验证 manifest 与临时文件生命周期（实现交付）

V2.4 基线 1bd49f5：用户 Windows M02 独立工作树成功 fast-forward，全部11包 test 均 ok，vet/build 未显示报错；`-symbols BTCUSDT -l3` 离线 requested_l3=true、live=false、status=not_run、13,631,488 B（13 MiB）逻辑预留，目标/订阅/连接/REST/保护停止均0。GitHub [push CI 50265079411](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50265079411) 与 [PR CI 50265086569](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50265086569) 均 success，包含两平台基础回归和 Linux race。V2.4 真实持续运行仍未通过验收。

### V2.5 实现范围及保守边界

| 能力 | 实际实现与限制 |
|---|---|
| 数据集 | Binance USD-M 日归档：trade_klines（1m 成交K线，复用 Candle/OHLCV）、mark_klines（1m 标记价格）、index_klines（1m 指数价格，标识为 pair）、agg_trades（聚合成交）。标记/指数仅输出 OHLC 与时间，不把占位量价/笔数当作真实零。聚合成交保留聚合/首尾原成交ID、交易时间、精确价格数量、maker；不是全市场逐笔成交。 |
| 区间计划 | UTC 半开 [start,end)，分钟对齐，允许日内截取；archive 仅已结束 UTC 日期，不推测当天文件可用。每次最多366个日块，按日期升序；可按调用者需求进一步分段。1m 是第一版历史K线基础周期，更高周期需基于完整组成及真实可用性另行聚合。未设置历史合约生命周期字段，不拿当前活跃目录过滤历史归档、也不由后缀猜测合约类型。 |
| 下载校验 | 固定 data.binance.vision/data/futures/um/daily 路由；先获取同名 .CHECKSUM，要求明确文件名与 SHA-256；流式 ZIP 下载并验证哈希，验证单 CSV 条目、非加密普通文件、非ZIP64单卷及有界中央目录；不解压到磁盘。扫描完整 CSV 至 EOF 验证 ZIP CRC、行结构及全部时间分区；两遍读取，整日通过验证后才向消费者输出该日指定范围。空/缺失/重复、逆序、跨日冲突以及超限分别显式处理，不用失败源数据替换已有事实。 |
| REST | 显式 source=rest，仅上述三类 1m 已收盘 K线，每日块最多1440根，按 startTime/endTime（独占end减1ms）/limit；先核对当前 USD-M 精确 symbol/pair，拒绝无法确认的合约，避免迁移后 REST 接口兼容 CM 时混用。响应 SHA-256 用于追溯，不冒充提供方文件校验和；4MiB 响应上限，JSON 结构/边界/顺序校验。不自动以 REST 替代缺失/校验失败归档。 |
| 缺口/质量 | K线按请求的全部分钟槽检查首尾和内部缺口；无有效槽不补0。aggTrade 行按 ID/交易时间单调，跨相邻日检测 ID 跳跃或冲突；未见交易的区间未知。即使无 ID 跳跃也仅标 observed，而非证明市场完整。缺少归档404标 missing 并继续其他日，最终 incomplete/ErrGap；校验/身份/乱序/保护失败直接停。合法但有缺口的日可输出已观测行，块包含 part_status 和 part_gap_count；消费者必须检查最终 manifest，不能把先前成功日或部分行当成完整输入。 |
| 时钟与回放 | 源交易时间/收盘时间与实际下载、验证、发布时刻分离。source_time（来源发布时刻）未知，保持 null；available_at 为完整源块验证后实际可用时刻。可选 as_of 门控，早于实际验证时刻时拒绝向回调输出数据；未声明 as_of 是现时回顾研究读取，不提供虚拟历史可用时间或可直接做历史决策的证明。M07 的模拟历史信息可用性政策由00/M07协调，不能擅自回填。 |
| 读取与 manifest | market.NewHistoryReader / Plan / Read(ctx, request, callback)。同步回调每批最多512行、无后台积压队列；一次按日处理，最多20M源行/日、16KiB行限制。返回来源与区间、URL、实际来源大小/哈希、校验状态、行数、缺口计数及至多32个样本/日、首尾ID/事件时间、观察和可用时间、请求次数、资源峰值及清理状态。CLI markethistory 只输出 JSON manifest/计划，不输出原始连续历史数据或自动写入数据库；调用方可按既定证据策略持久化必要 manifest。 |
| 资源/清理 | 复用 M00 HistoryTempMiB（默认2048MiB），一个配置工作区同一时间只允许一个读任务，单日下载逐块释放；压缩文件实际写入不超预算，压缩+声明解压大小检查且流式验证实际解压/CRC；超限拒绝，不放宽预算。8MiB/s 初始下载读取节奏、独立请求超时、5s 请求起始间隔；REST 使用现有 liveSource 的 HTTP/来源错误与保守权重保护。命中保护停止当前 reader，既不重试也不换出口。archive 同样检查 HTTP 保护。不同进程/不同自定义根目录不是同一全机预算器，生产配置必须统一根目录及共享 IP 协调。 |
| 工作区安全 | 默认 cache/gotrade-market-history-v25；os.Root + OS 独占文件锁（Windows LockFileEx、Linux flock；不支持锁的平台拒绝执行）。只管理固定 archive.zip.part 与独立持久空 owner.lock；不递归删除、不清理其他文件、不删除活动目录。成功、失败、取消均清理当前 scratch；异常退出后下一次持锁操作识别有 lock sentinel 的遗留普通文件；无标记文件、不合规目录/链接拒绝。显式 -cleanup 可离线恢复孤儿。 |
| 禁止伪造 | 历史深度、完整强平、可精确重建的历史订单簿、聚合成交 REST 无限回补、长期 OI/多空比/资金费历史读取、历史合约生命周期及月归档本批未实现，明确 unsupported；L2 有限统计不等于完整历史数据。M01、M00 公共契约和 main 不改，未引入新依赖版本或持续行情持久化。 |

官方字段参考：[Binance public data](https://github.com/binance/binance-public-data)（USD-M Klines、AggTrades、CHECKSUM 格式）；[USD-M market REST](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data)（K线边界/上限及 index pair）。2026-12-18 核对。V2.1 仅真实确认四类 sidecar；本批没有新的真实交易所下载，ZIP/CRC/字段实测覆盖仍需后续验收。不能用模拟的归档或计划 URL 宣称真实文件存在。

### 自动验证及本机回归

新增固定样本与 localhost 模拟：完整1440根精确1m、512/512/416块、部分分钟缺口、价格专属字段、跨日 aggTrade ID 缺口、重复冲突、源区间越界、严格 as_of、文件名/哈希/CRC/条目/行长检查、压缩与展开超预算、请求取消、404、保护停止及后续拒绝、消费者取消、锁竞争、孤儿恢复、拒绝非自有文件、REST 精确查询和目录验证、CLI dry-run 无磁盘与网络副作用。Linux 最终 M02 反复测试及 race/cover 通过（market 81.0%、markethistory 65.4%），Windows amd64 交叉编译通过（不是 Windows 实际执行）。全仓 test/vet/build/依赖校验已通过，提交时全仓 race/新 CI 以实际结果另记。

Windows 工作树集中更新和离线计划（**不是实际下载**）：

```powershell
cd D:\Projects\go_trade_v2_m02
git branch --show-current
git pull --ff-only
git log -1 --oneline
go test ./...
go vet ./...
go build ./...
go run ./cmd/markethistory -symbol BTCUSDT -dataset trade_klines -start 2026-12-14 -end 2026-12-16
```

预期两个 UTC 日块（12-14、12-15，end独占）、status=not_run、temp_budget_bytes=2147483648（默认配置）、peak_logical_temp_bytes=0、requests=0、emitted_rows=0、parts=[]。dry-run 不创建临时目录且 temp_clean=false 表示没有检查文件系统，不是清理失败。可分别替换 dataset 为 mark_klines / index_klines / agg_trades 验证计划。显式 -cleanup 才会尝试持锁清理孤儿；M01 在共享出口验收时**不要添加 -fetch 或启动任何 -live**，只有00/M01协调预算后进行受控真实历史下载及持续行情测试。Issue #3 保持 Open；下一批 V2.6 为集成、跨模块适配证据、受控真实网络/资源/故障恢复及 D8 集中验收，不能将代码与离线回归等同正式验收。

## 2026-12-18 · V2.6 集成、运行诊断与集中验收准备

### V2.5 已完成的补充验证

- 用户 Windows 独立工作树已 fast-forward 到 `0726769`，12 个 Go 测试包均 ok；vet/build 返回 PowerShell 无报错。历史 dry-run 请求 BTCUSDT trade_klines，UTC 2026-12-14 至 12-16（独占），正确生成两个 daily ZIP + CHECKSUM 计划；`not_run`、requests=0、emitted_rows=0、peak_logical_temp_bytes=0、parts=[]，默认临时预算 2147483648。未下载/未检查缓存，因此 temp_clean=false 不是清理失败。
- V2.5 push CI [50277269578](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50277269578) 与 PR CI [50277277830](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50277277830) 均 completed/success。真实 ZIP 下载仍待验证。

### V2.6 集中实现

独立 M02 分支，原有单层命令保留；不修改 M00 公共契约、M01 运行数据库/采集任务/限流保护、主程序或其他模块，不新增外部依赖。

- `marketengine -symbols BTCUSDT -integrated` 同一个 Engine 启用 L1、L2 收盘/开盘K线与 L3 观察成交、序列订单簿；可额外声明 `-stats`。组合模式 1–4 个精确活跃目录标的，`-l3` 旧单层模式仍与 `-stats`/组合互斥。使用原来的预算预留和 shared liveSource，目标消费者共享每类上游连接；不重复全市场订阅/为各层独立分配预算。
- `-live` 默认 false；dry-run 只输出计划状态、无外网/文件副作用。live 每秒分开读取状态，要求请求的确切品种 L1 Mark/Ticker/Book 均 known、目录可用、对应连接在线、L2 收盘窗口有数据且有 WS/REST 证据、请求的统计 known、L3 流与深度均 known，且无目标订阅错误。拒绝跨 L1 generation 或引擎停止的采样；跨层读取是顺序诊断采样，不是原子联合快照或交易决策证据。`samples_observed` 仅为最后运行中采样符合上述最低条件，不代表全程无缺口、真实源对账、D8或24小时通过。静默强平不能要求伪造记录，不属于必须收到的采样条件。
- 记录实际运行起止、持续毫秒数、采样与满足条件次数、最后采样时间、结束原因（到期/调用者取消/错误/返回），当前与峰值逻辑预留、采样 HeapAlloc/HeapSys/goroutine、最终 GC/heap，以及最终全部连接、L2/L3消费者/目标释放检查。采样不是 RSS 上限，保留 L1 有界目录与引擎级预留并不等于订阅泄漏。未完整观测、保护停止或不干净退出返回非零。人工取消即便曾采样成功也不能算完成指定时长。启动、每分钟默认心跳（`-heartbeat 1s–1h`，0禁用）写 stderr，stdout 仍输出单一 JSON；不输出/保存连续行情值。
- 三个 M02 诊断 CLI（marketprobe -live、marketengine -live、markethistory -fetch）在同一工作目录下通过独立 `cache/gotrade-market-network-v26/owner.lock` 的 OS 独占锁串行执行；持锁冲突立即拒绝、零请求，退出自动释放句柄，保留空 sentinel。锁与历史 scratch lock 独立，dry-run/历史离线 cleanup 不需要网络锁。**仅同工作目录 CLI 互斥**，不能防护不同工作树/进程入口/机器/公共出口，也不是跨重启限流冷却，不替代 M01 guard 或 M00 统一网络预算。勿删除活动锁文件；命中真实保护不得改阈值、切出口或立即重试。

### 下游交接范围（D9/D10 信息，不是跨模块接口变更）

| 消费者 | 当前 M02 窄接口及真实限制 |
|---|---|
| M03/M04 | Engine.Instruments/Read/Subscribe，精确 InstrumentKey、来源、质量、可用时间；只关联实际可用的市场事实，目录不能证明过去合约身份。 |
| M05 | L2.ReadCandles/ReadOpenCandle/ReadStatistics、L3.ReadFlow/ReadDepth，共享引用；仅最终完整周期用于收盘指标，不将开盘、过期、冲突、片段 CVD、有限深度误作完整值，不自行发起重复市场订阅。 |
| M07 | HistoryReader.Plan/Read，有界 chunk、manifest/覆盖/校验/实际可用时间；交易/标记/指数 1m archive，aggTrade archive，三类明确 REST K线。历史标记/指数仅价格，不伪造量。过去 as_of 不得用现在下载数据冒充当时已知；精确历史深度、完整逐笔强平及其他未支持能力不可回测。 |
| M08 | Engine.RunBinance 生命周期与各层 Status，CLI 心跳/最终 JSON 可作开发验收诊断，不是已经部署的生产 HTTP/RPC 服务。 |

公共 MarketReader / HistoricalReader 适配、跨模块连接与历史研究时点政策由 M00 协调；M03 在上游交付前不开展实际集成。未迁移其他模块或实现生产服务，不能把本交接表当作 D9/D10 已集成验收。

### 离线与真实验收分离

V2.6 新增 localhost 五路联合运行、重复消费同目标、REST 回补及 depth snapshot/bridge、flow 断线后 generation 废弃/重建、L2 模拟权重保护取消所有工作循环、最后引用释放、共同预留测试；完整模拟 daily ZIP（校验和/CRC/全日验证）与实时 REST 回补对同一闭合分钟的 OHLCV、边界及独立实际可用时间对照；825 模拟合约、40轮总计33,000条 mark 更新，窗口内保留825个标的不增长，四目标 L2/L3 配置共同预留 99,500,032 bytes（不是实测 RSS 或 L3 高负载）。三套集成测试连续三轮通过。新增三 CLI 锁冲突无网络，以及实际第二 OS 进程争锁、错误 sentinel 不修改的测试。Linux Go 1.25.0 最终代码 `go test -mod=readonly -cover ./...`（12包全部通过；market 81.2%、marketengine 52.5%、markethistory 65.9%、marketprobe 63.0%），`go vet -mod=readonly ./...`、`go build -mod=readonly ./...`、`go mod verify`、四个 M02 包 `-race`、Windows amd64 market test binary 与三 CLI 交叉编译全部退出0。组合 dry-run 实际确认所有目标/采样为0及22MiB预留；Windows 实际执行和新 CI 以各自实际输出记录。

| 验收项目 | 实际现有证据 / 未完成 |
|---|---|
| 路由与真实字段 | V2.1 sidecar/REST/WS 样本，V2.2 825 活跃合约真实 L1、V2.3 BTCUSDT 1440 K线和部分统计样本；后者安全停止而非完整验收。合约事件、真实 L3、真实完整历史 ZIP、更多品种和对账仍缺。 |
| 生命周期/质量/精度 | 自动样本、故障注入、联合连接/重连/完整归档模拟通过；真实重连、缺口与相同时间/口径逐字段对账待验收。 |
| 容量/运行与存储 | 逻辑限额、窗口、锁与清理、短时模拟压力检查；24h 实际进程 RSS、磁盘与增长趋势、恢复情况未验收。 |
| 历史与下游 | 严格 as_of、格式及一致性模拟已验证；官方实际档案覆盖和 D9/D10 真实下游消费待确认；公共契约协调未进行。 |

Windows 离线回归（可立即执行，不触碰 M01）：

```powershell
cd D:\Projects\go_trade_v2_m02
git branch --show-current
git pull --ff-only
git log -1 --oneline
go test ./...
go vet ./...
go build ./...
go run ./cmd/marketengine -symbols BTCUSDT -integrated -stats
```

预期 `requested_integrated=true`、`requested_l3=true`、`requested_statistics=true`、`status=not_run`、live=false、L2/L3目标与连接数、REST请求、采样均0；合计初始逻辑预留 23068672 bytes（22MiB）；观察起止时间缺失，正常。验收应保留终端输出，实际 Windows 运行待用户验证。

### 受控真实验收计划（下列命令暂不执行，M00/M01 协调共享 IP 预算后）

1. 确认 M01 当前运行稳定、协调市场请求时段和允许预算，单次先运行一标的 `marketengine -live -symbols BTCUSDT -integrated -duration 120s -heartbeat 10s`。检查 L1 exact、L2 backfill/WS、L3 flow/depth 的 accepted、fresh、sequence、REST 和保护停止。统计部分在单独受控时段加 `-stats`，不得提高300/min 保守停止线。任何保护停止、目标缺失、未采样或不干净退出均不可判通过。
2. 官方归档按数据集逐一做一个已公布的 UTC 日 `markethistory -fetch -symbol BTCUSDT -dataset trade_klines -start 2026-12-14 -end 2026-12-15 -duration 5m`（再分别替换为 mark_klines/index_klines/agg_trades，不能并行启动）。保留 manifest/校验和/实际覆盖/清理；比对相同可确认的 K线时间/身份/口径，单纯文件存在不构成对账。REST 按已实现类型和范围另测。若不可得记录失败、未验证或 partial，不用其他类型填补。
3. 短测通过后再安排持续 24h（建议先编译独立 executable，采集其实际进程 WorkingSet64、PrivateMemorySize64、CPU，避免把 go run 编译进程当作引擎 RSS）。用 stderr 心跳与 stdout 单独最终 JSON 记录进度及状态，例如经协调批准后：
   ```powershell
   New-Item -ItemType Directory -Force audit-output,bin | Out-Null
   go build -o bin/marketengine.exe ./cmd/marketengine
   .\bin\marketengine.exe -live -symbols BTCUSDT -integrated -duration 24h -heartbeat 1m 2> audit-output/m02-soak-heartbeat.log |
       Tee-Object -FilePath audit-output/m02-soak-final.json
   $LASTEXITCODE
   ```
   另开 PowerShell 监控 `Get-Process marketengine | Select-Object Id,CPU,WorkingSet64,PrivateMemorySize64,Handles`、工作区磁盘和心跳；保留定时样本、起止时间、断网/恢复、重连、数据质量及保护证据。判断窗口/队列/磁盘是否有界、预留不超配置，RSS 是否持续无界上升；单次 peak 或 logical bytes 不等于真实内存验收。若退出/失联先保留输出，不自动重启、绕过保护或影响 M01。
4. 正式验收由 M02 提交真实结果给 M00；在共享预算、真实接口/历史覆盖、24h资源、故障恢复及下游交接验收满足前，D8 保持未通过，Issue #3 Open、PR #18 Draft，不合并 main。回退只在 M02 独立工作树以正常 Git 回退流程协调执行，禁止修改正在运行的 M01 工作树。

## 2026-12-19 · V2.6 Windows 离线回归确认与真实验收启动条件

- 用户 Windows 独立工作树真实输出：HEAD 与 origin 同为 `49bc603`，12 个 test 包全部 ok（缓存），vet/build 返回 PowerShell 无错误输出。组合 dry-run `-symbols BTCUSDT -integrated -stats` 三模式均 true，live=false/status=not_run；L2 9MiB、L3 13MiB、合计 23068672 bytes 逻辑预留，512MiB 预算。连接、REST 请求、实际目标、采样均0；未启动故 shutdown_clean=false、catalog_ready=false，不判异常。Windows 本机离线回归通过，不等于真实接口验收。
- V2.6 push [50295894704](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50295894704) / PR [50295900336](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50295900336) completed/success，Ubuntu 与 Windows test/vet/build、Ubuntu race 成功。Issue #3 保持 Open、PR #18 Draft。
- 用户提供 M01 V1.8 收尾信息：历史迁移对账、准入、排行榜、深采、雷达、共享限流、跨页重复专项和修复后30min通过，最终审计/退出码及72h仍待完成（M01 自身正式验收由01/00负责；Issue #2 当日仍 Open）。M02 进入 D8 集中真实验收准备，功能冻结，并不要求等待 M01 完整72h。但是不把“共享限流通过”解读成跨 M01/M02 IP 预算已统一或当前无联网进程。
- 首轮仅 BTCUSDT L1/L2/L3 120s、不加 stats；须确认 M01 未实际联网且共享出口安全预算/保护状态允许，或由00明确协调独立预算时段。若 M01 正进行72h稳定性测试，不擅自停其进程，不自行并发联网。记录终端最后完整 JSON、stderr heartbeat、真实退出码；保护停止立即结束，不改变阈值、不自动重试。通过后再逐项统计、官方历史归档与同口径对账、故障恢复、24h 测试。此次仅记录已有证据，未执行新的网络调用，不改任何代码、公共契约或其他模块。

### 2026-12-19 · 首轮真实联合验收失败（Windows，BTCUSDT，未启用 stats）

- 用户真实运行 `marketengine -live -symbols BTCUSDT -integrated -duration 120s -heartbeat 10s`，代码基线 49bc603，文档 HEAD 14d8911。UTC 13:05:02.937 至 13:07:02.950，120012ms、120次采样、complete=0、status=observation_incomplete、退出码1；duration_elapsed 且 shutdown_clean=true。828活跃合约，五路连接各建立1次，运行心跳无中途断线；最后状态均已关闭、L2/L3目标及引用归零。最后跨层采样靠近退出，与 L2/L3 关闭可能交错；不能用其 connected=false 证明运行中断线。
- L1 market 接受12032（mark 3010、ticker 9021、强平1）、拒绝114299，CM排除3564；public 接受0、拒绝11133、CM排除417。最后运行中 L1 freshness mark/book=0，ticker=513；L2 REST=2、失败0、回补2880行（含重复回补，最终1439闭合槽、冲突0），WS接受0/拒绝271，invalid_ws_sample；L3 flow接受569/拒绝2722，depth接受1/拒绝970，depth REST snapshot=0、两层 protection_stops=0。不能宣称真实数据验收通过。
- 采样 HeapAlloc 峰值11300584 bytes、最终6843968，HeapSys峰值20709376、逻辑预留36634624/536870912 bytes，goroutine峰值15、最终3。仅120s短时采样，不是实际RSS或长期稳定性证明。
- 初步代码复核：L1/L2/L3 都严格拒绝事件时间晚于本机接收时刻；本机时钟偏慢可造成多路同时高拒绝，深度缓存反复失效可能导致无有效缓冲供快照调度，但当前汇总缺少具体拒绝原因/时间差，根因未确认。下一步仅现有 marketprobe 单次 server_time 探测（先确认共享出口及现有限流保护允许），核对服务器时间与本机 started_at/observed_at 及 Windows 时间同步状态。若确认偏差先校正时钟后再验证；若未证实继续细分字段/时间/序列拒绝证据。不得放宽未来数据判断、补造可用时间、扩大限流阈值或盲目重试。本记录仅文档，无业务代码修改、无额外联网采集。D8 仍失败待修复，长测/归档验收继续待安排。

### 2026-12-19 · Windows 校时后单次 server_time 验证

- Windows 管理员 PowerShell 启动 W32Time、`w32tm /resync` 成功，状态来源 time.windows.com；root dispersion 约 8.348s（不是已测时钟偏差）。
- 校时后用户单次 `marketprobe -scope rest -only server_time -live`：UTC 请求开始 13:13:54.7695191Z、接收 13:13:55.3569649Z、源 serverTime=1797686035797（13:13:55.797Z）；HTTP 200、weight=1、sample_valid、1 valid/0 invalid。源报告时间仍领先本机接收约 440ms；校时前同类探测约 434ms，故不能据服务启动或单次结构校验认为偏差已消除。该差值不是精确 NTP offset；不能仅凭交易所端点判定哪一侧 UTC 不准，也不能证明所有拒绝皆由时钟造成。
- 下一步先只读核对本机相对独立 NTP 源的 offset（`w32tm /stripchart /computer:time.windows.com /samples:5 /dataonly`，再对 time.cloudflare.com），区分系统时钟偏差与来源时钟偏差；期间不重复 Binance 联合验收、不启动长期测试、不改 M01 或公共时间契约。事件/接收/可用 UTC 语义保持严格，展示可转北京时间 UTC+8，不能依赖机器所在地时区。若确认来源与标准 UTC 的持续偏差，需要先由00协调时间语义及修复边界；不可直接将 event_time 替换为 observed_at、加宽未来判断或虚构可用性。D8 仍未通过，本次仅追加证据，未改代码、未执行新交易所请求。

### 2026-12-19 · 独立 NTP 交叉验证确认本机时钟偏慢

- 用户在管理员 PowerShell 只读检查，Windows Time 状态来源 time.windows.com，上次成功同步 13:13:02 UTC，轮询1024s。13:18:47–13:19:04 UTC，`w32tm /stripchart` 五次 time.windows.com offset +0.5791098/+0.5786266/+0.5743073/+0.5776158/+0.5786987s；五次 time.cloudflare.com +0.5785509/+0.5781264/+0.5757778/+0.5787348/+0.5791910s。两个独立源一致，十次均约 +574–579ms，本机时间偏慢约578ms。与 Binance 先前 serverTime 领先接收约440ms方向一致，支持时钟偏差是联合运行高拒绝的重要候选根因；尚未完成修复后联合实测，不能宣称所有拒绝已解释或 D8 已通过。
- 后续由用户在确认 M01/M02 无运行任务、非组织管控时钟配置时使用 Windows Time 正常 NTP 同步，独立测量偏差收敛后再进行单次受控 Binance time 探测及短时联合回归；Windows 小偏差可能采用调频逐步修正，不能仅凭 resync 成功即通过。建议暂以两个 NTP 源连续样本绝对偏差约50ms以内作为短测启动参考门槛（不是 M00 契约或正式 SLA）。本次只追加证据，未修改任何代码、限流、时间契约、M01 或系统配置，未增加交易所请求。

## 2026-12-19 · V2.7 有界来源时钟偏差容错（Issue #3）

### 本机真实校时复核

- 用户切换 W32Time 到 Cloudflare 后，`resync /rediscover` 返回成功但 phase offset 0.5796377s，后续两个独立 NTP 源仍约0.54–0.59s，说明成功命令不等于立即校准。本机明确空闲时用户执行一次 `Set-Date -Adjust ([TimeSpan]::FromMilliseconds(578))` 并重新同步成功。
- UTC 13:25:35–13:25:52：Cloudflare 五样本 -0.0006928/+0.0009854/+0.0033331/+0.0026551/+0.0040301s，Microsoft 五样本 +0.0045397/+0.0001531/-0.0002684/+0.0017421/-0.0018934s。十次最大绝对偏差 4.54ms，校时专项通过。未在校时后进行新的真实联合行情采样，不能以此认定 D8 或首轮所有拒绝原因均已验证。用户明确项目非高频交易，无需将50ms NTP 偏差作为长期运行的强制门槛。

### 实现及边界

- V2.7 替代 V2.2–V2.6 对实时来源必填时间必须不晚于实际接收的过严入场规则。默认最大可处理来源领先为 **2s**（模块内部有界参数，非全局 UTC SLA、非允许提前决策）。真实接收 UTC 保持原值，来源 UTC 保持原值；不引入人为校正系统时钟，不修改 M00 domain.Clock/EvidenceTimes/AvailableBy、M01 或其 guard。计算仍 UTC，未来客户端展示北京时间 UTC+8，不依赖部署机器时区。
- L1 mark/ticker/book、观测强平、合约事件，L2 1m WS、L3 aggTrade 与 depth：每个活跃连接一个读取协程和一个有序处理者。仅对可容忍的实际来源领先，按该帧实际事实所需最大时间等待 UTC 追上；正常帧无固定睡眠，无逐帧 goroutine。等待最多2s来源领先、从读取完成起单帧最大排队/等待年龄3s（处理本身仍另有运行耗时）；处理时再次验证来源时间同时不晚于原始接收+2s及当前实际处理时间。发布记录的 available_at 为实际处理/发布时间，不回写至接收时刻或事件时刻。L3 Known view 新增最后一笔合格成交/最后一条合格深度 diff 的 observed_at，非整本簿或全部流窗口的首次发现时刻。最新缓存仍非历史窗口。SLA 不保证传输延迟或全市场不断线。
- 超限来源时间按原有逐行质量/冲突规则拒绝；等待过期、检测到时间回退或队列溢出断开当前 generation，重用已有退避、修复、REST 快照及 U/u/pu 校验，绝不跳过中间增量后继续宣称深度完整。取消即停止等待并释放读者；源 -1003/-1008 与保护关闭码在网络读者内立即识别、取消等待，传播既有整引擎保护。现有限流线、重连节奏、网络互斥及历史取数策略均未放宽。计划资金结算 T 和未收盘 K线结束边界不作为未来事实等待；收盘标志、事件与交易时间顺序、周期对齐、字段、唯一ID、序列和 as_of 要求仍严格。
- L2 REST 统计（包括 OI）使用同一2s等待/双边界检查，原始接收与处理/可用时间分离。REST 历史 K线仍按严格已结束 UTC 分钟及原请求范围，不利用容错提前接受未收盘数据；历史 archive、checksum、回放语义不变。
- 每连接队列上限 4096 帧且保留 raw slice 容量合计8MiB（包含处理中那帧）；每开启路径逻辑预留9MiB（含队列元数据余量）；单次在读/解码临时空间、Go 分配器等不计为队列内原始帧，不是进程 RSS 上限。启动前依现有总缓存预算扣除，预算不足不联网。L1/L2/L3 integrated 五路共45MiB 新逻辑预留，最终退出释放；默认512MiB不变。队列原始帧不落盘，等待有界，满时断代，不丢单条后继续运行。诊断 `clock_gate` 列明 limit、delayed_batches、excess_lead_rows、max_source_lead_ms、max_gate_wait_ms、queue_overflows、wait_failures、peak_route_queue_bytes/frames；来源领先是相对本机读到消息的差，非独立 NTP offset；excess_lead_rows 是超限候选计数，其他拒绝原因仍看各层 rejected/gap；峰值为单路最大，不是跨路求和。心跳新增同类计数，正常时钟不要求有延迟样本。观察到期后不再用跨正常 shutdown 的末次采样覆盖最后有效运行采样；final 仍要求所有队列预留释放。
- 无连续行情持久化、无新依赖、无额外交易所校时请求，dry-run 保持 zero network / not_run。Dry-run 出示策略，未启动队列，初始 integrated+stats 仍22MiB预留，clock_queue_reserved_bytes=0；仅实际 live 时扣除队列预算。

### 本批真实执行的开发验证

- Linux Go 1.25.0：`go test -mod=readonly -cover ./...` 12包全部成功（market 82.1%、marketengine 51.0%、markethistory 65.9%、marketprobe 63.0%）；`go vet -mod=readonly ./...`、`go build -mod=readonly ./...`、`go mod verify` 退出0；market 及三个诊断 CLI 的 `go test -mod=readonly -race` 通过。Windows amd64 market 测试二进制与三个 CLI 交叉编译成功，非 Windows 实际运行。
- 专项覆盖 +578ms L1/L2/L3/REST OI 实际接收与可用时间、未来 as_of 不可读、原始接收时超过2s即使等待很久仍拒绝、计划时间/未收盘区分、FIFO 实际 localhost WS 等待和顺序、保护立即停止、容量溢出断代、时钟回退、预算不足拒绝联网。现有五路 mock 集成对正常时钟与来源快578ms分别执行：共享连接、完整行情观测、REST回补/深度快照 bridge、flow 重连重新预热、共享保护停止与释放；另真实 localhost REST OI 模拟来源快578ms通过。以上都是本地固定样本和模拟源，不是 Binance 实测。
- `go run -mod=readonly ./cmd/marketengine -symbols BTCUSDT -integrated -stats` 实际离线输出 not_run、live=false、clock_gate lead_limit_ms=2000、zero counters、clock_queue_reserved_bytes=0、reserved_bytes=23068672、symbols=0。GitHub Actions 和用户 Windows 更新后执行待确认；未增加任何真实交易所请求、不修改 M01 数据库/任务/限流或公共契约。

### 下一步

用户仅从 M02 工作树 fast-forward、全仓 test/vet/build、dry-run。经00/M01确认共享 IP 预算及保护状态允许后，单次 BTCUSDT `marketengine -live -symbols BTCUSDT -integrated -duration 120s -heartbeat 10s`（暂不加 stats）。检查 clock_gate 与各层真实 accepted/rejected、fresh、depth snapshot/bridge、完整采样、shutdown_clean 和退出码；若出现超限时差/队列溢出/等待失败，记录证据与恢复，不提高阈值或立即盲重试。仅校时或 mock 通过不构成真实验收；D8 仍待复测，PR #18 Draft、Issue #3 Open，不合并 main。

### 2026-12-19 · V2.7 用户 Windows 120 秒真实联合短测通过（BTCUSDT，无 stats）

- 用户独立 M02 worktree fast-forward 到 `7143552`，可见 11 个测试包均 ok（含 market 6.713s），vet/build 未显示报错但未逐个附退出码。真实命令 `marketengine -live -symbols BTCUSDT -integrated -duration 120s -heartbeat 10s`：UTC 13:41:06.5438377–13:43:06.5461119，120002ms，119次观测、68次完整、last_complete=true、status=samples_observed、termination=duration_elapsed、shutdown_clean=true、退出0。约前51s预热，之后心跳完整采样持续增长；五路均建立一次连接，运行中0断开，结束各正常释放，非故障重连。判定本次限定品种和功能范围的真实联合短测通过，非完整 D8 或 24h 稳定性验收。
- 目录828、隔离0，最后运行时 mark 828/ticker 576/book 691/观测强平10品种新鲜；最终 L1 market 接受108212（mark94129/ticker14062/强平21）、拒绝0、CM排除3540、非活跃目录17893；public 10651/0、CM排除361。L2 WS172/0，REST2/0失败；最终运行观察含1440根闭合分钟、无冲突、两条WS确认收盘、1m/5m/15m/1h/4h最近3周期完整，回补累计2880条（含重复）。未加 stats，不能认定统计数据已通过。L3 flow1147/0、gap0、segment1；depth970/2拒绝，记录2次 gap，snapshot REST1/0失败，末次 depth_quality=known、有有效 update ID；缺口原因未从汇总确认，不宣称深度零缺口或完整历史深度。两层 protection_stops=0。
- clock_gate 延迟/超时/超限/队列溢出/等待失败均0，最大单路保留229376 bytes/49帧；本次校时后实际无观察到的正时间领先，确认正常时钟路径可用，不是人为偏差实机容错复测。逻辑预留峰值83820544/536870912 bytes，退出 clock_queue_reserved_bytes=0、L2/L3引用和目标0；采样 HeapAlloc峰值20755488、HeapSys峰值33128448、goroutine峰值19/最终3；不是实际 RSS 或24h资源证据。
- V2.7 Actions push 50494083057 completed/success；PR 50494087018 completed/failure，Windows job success，Ubuntu `Test, vet and build` 的 `TestL2LiveSharedStreamBackfillAndRESTRelease` 等待 mock L2 条件超时（2.01s）；须复核并确保 PR CI 通过，不能将用户真实短测替代 CI。后续协调共享预算，单独统计、历史实际归档校验/同口径对账及真实恢复，再安排24h；D8、Issue #3、PR #18 状态不变。本次只记录已有证据，无代码或其他模块修改、无新的交易所请求。

## 2026-12-19 · V2.7.1 集中专项验收工具与 CI 回归（Issue #3）

- 继续冻结业务功能；保持已通过的 V2.7 120s BTCUSDT 基础联合短测证据，不要求重新运行该短测。修复 CI 模拟测试对宿主真实 UTC 分钟边界的依赖：L2 共享流测试与五路集成测试共用锚定在固定 UTC 分钟内的测试时钟，仍按实际单调经过时间推进，+578ms 来源领先、真实 localhost HTTP/WS、等待超时、重连和保护断言均不削弱；生产时钟、窗口及限流逻辑不改。旧 PR 超时与分钟边界竞态相符（一次回补只返回请求时最后一根闭合分钟，等待 OI 期间可能跨入下一分钟）；未取得失败时刻逐条 mock 数据，不能断言旧 CI 唯一根因。CI 新运行结果待观察。
- `markethistory` 成功完整 K线读取的 manifest 新增 `normalized_format=m02-normalized-1m-v1`、`normalized_sha256`。对已验证、严格时间顺序的 1m 数据流增量哈希：trade 为 UTC 开收盘 Unix ms 及精确十进制 OHLC、base/quote volume、trade count、taker buy base/quote；mark/index 为 UTC 开收盘时间和精确 OHLC（不编造交易量）。JSON 字段和规范十进制编码固定，来源、ZIP/REST 原始 SHA、ObservedAt/AvailableAt 排除于值比较但原报告仍保留。相同 dataset、identifier、UTC 半开范围及格式、完整 row count 均核对后才能比较摘要。仅 complete、全覆盖、清理成功、非空输出摘要；缺口、部分、失败、计划、agg trade 不输出摘要。不保留或打印原始行，对既有 HistoryReader/契约、原始证据语义、预算和网络策略不作修改。不同摘要表示规范化值不一致，不能判通过。
- Linux Go 1.25.0 实际执行：全仓 12 包 `go test -mod=readonly -cover ./...` 成功（market 82.0%、markethistory 69.0%）；`go vet -mod=readonly ./...`、`go build -mod=readonly ./...`、`go mod verify` 成功；market 及 marketengine、marketprobe、markethistory race 成功；两个 UTC 锚定的 mock 测试连续 5 轮通过；Windows amd64 market test binary、markethistory cross build 成功。摘要专项覆盖三类 K线、相同精度归一、跨 chunk 一致、不同值不匹配、缺口/部分/失败/未清理抑制摘要；原有故障注入覆盖本机模拟 WS 断开后新 generation 和旧值失效、恢复重新预热、深度缺口/快照桥接、共享保护、队列溢出、历史 orphan 清理。上述为开发机真实运行的离线/localhost 验证，不是新交易所实测。

### 一次性真机专项运行入口

仅在独立 M02 worktree，确认 M01 未联网或 M00 明确协调共享 IP 安全预算窗口且没有待解除保护后，执行：

```powershell
cd D:\Projects\go_trade_v2_m02
git branch --show-current
git pull --ff-only
git log -1 --oneline
.\scripts\m02-special-acceptance.ps1 -SharedBudgetConfirmed
```

参数若省略，脚本只执行离线检查和编译，不进行真实网络请求。脚本必须在指定 M02 分支运行，不切换分支。每次创建独立 `audit-output/m02-special-<UTC stamp>`，保存 summary.txt、各阶段 JSON 和 stderr 日志；逐步验证 exit code，任何失败立即停止，不自动重试、不移除保护、不更改 M01。PowerShell 脚本在当前 Linux 开发环境无 PowerShell，尚未本机解释执行，需 Windows 实际回传验证；底层 Go 程序与 mock 已验证。正常运行顺序：

1. 全仓 test/vet/build；有界模拟恢复和保护 3 轮；编译两个 M02 CLI。
2. BTCUSDT 单标的 L1/L2 + stats 180s，不重复 L3 短测，不并发其他 M02 命令。要求 8 个统计数据集均有非空 known 最新窗口、完整最后观测、正常到期/干净退出、零保护停止；保存完整诊断（普通失败和采样质量仍需审计）。
3. 成功后空闲 60s，再按 trade_klines、mark_klines、index_klines 分别读取 archive 和 REST，区间 UTC 2026-12-14 00:00 至 2026-12-15 00:00（北京时间 12-14 08:00 至 12-15 08:00）；每种要求 1440 根、无缺口、归档 checksum/CRC、临时清理、两份规范化摘要相同。进程间至少 5s 间隔，不并行，不将原始 ZIP 哈希与 REST raw 哈希直接比较。若源不可达、历史范围不可得或两源确有差异，保留真实失败，不补值。
4. agg_trades 同日归档只读校验；checksum/CRC、非空观察、无已观察 ID 缺口、预算和清理检查。状态只能为 observed，不是完整市场成交证明，REST 历史 aggTrade 对账仍未实现且不擅自扩展。
5. 输出 SPECIAL_BATCH_OK 仅表示以上专项通过，仍须审阅日志。实际交易所重连需独立安全证据（24h 自然断线时审阅 generation、重新预热及恢复；无断线则标记未观测，不能把退出当重连），不人为断开影响 M01/共享网络。其后由 M00/01 协调另一安全测试时段进行 M02 24h（不自动启动），保存心跳、RSS/PrivateMemory、磁盘和最终证据。D8 未通过、Issue #3 Open / PR #18 Draft。无新真实交易所请求或公共契约、M01 改动。

## 2026-12-23 · V2.7.1 Windows 集中专项验收通过（Issue #3）

- 用户提供完整 PowerShell 终端输出（audit-output/m02-special-20261222T233906704Z），前次执行策略拦截后以当前子进程 RemoteSigned 执行脚本，12 包 test/vet/build、专项 mock 恢复/保护及 CLI 编译通过。最终 `SPECIAL_BATCH_OK`，所有 8 个实际联网阶段退出 0，整个脚本退出 0。用户此前确认 M02 代码基线 dd85888；不推断 M01 是否同时在线。
- 180s BTCUSDT L1/L2 + stats：UTC 2026-12-22 23:40:05.8237318–23:43:05.8912176（北京时间 12-23 07:40–07:43），180067ms，179 样本/119 完整，last_complete=true，termination=duration_elapsed，shutdown_clean=true。8 类统计最新窗口全部 known（OI 3 行，其余各 12 行），任务均 sample_observed；L2 541 WS 接受/0 拒绝，REST 11/0 失败，1440 根闭合 K 线/0 冲突、各 1m/5m/15m/1h/4h 最近 3 周期完整。实时目录 832、隔离0，最后运行时标记价832/买卖价763/24h ticker690/观察强平21品种新鲜。L1 market 最终169996、公用20753 接受，均0拒绝；三路运行中0断开，退出释放引用/连接（非故障重连）。时钟门控超限/等待失败/队列溢出均0；保护停止0，逻辑预留峰值51380224/536870912 bytes，采样 heap峰值18479536，goroutine峰值15/末次3；退出 clock_queue_reserved_bytes=0、L2订阅/目标0。短测不代表 RSS/24h 资源或真实故障恢复证据。
- UTC 2026-12-14（半开至 12-15 00:00）同标的 BTCUSDT 三类 1m K 线 archive/REST：每源各1440根、0缺口、complete、temp_clean=true；archive 的 checksum/CRC 均 verified；六次 CLI 各退出0，规范化格式 m02-normalized-1m-v1，三对 digest 全等：trade fc525172c9f094f61dc5ff567cd1811dd46e34e65b47db77bcab584c1701a3be；mark da60406cbfa3c3e90302e165f0381743e2f565bc2f21619083357d8b6878388a；index 906ba3fa651edf037ba46a17219897a7c582218db71df34a6c9334846421bf83。仅证明该日/标的/实现字段的规范化数据一致（共4320根逐值对账），不外推其他标的/日期。
- 同日 agg_trades：observed，2270549 行，ID 3624339611–3626610159，gap_count=0，ZIP checksum/CRC true，压缩 27364837 bytes、展开150847874 bytes、logical temp 峰值178212711/2147483648 bytes、temp_clean=true，退出0。仅确认已取得有效观察文件及序列，无 REST 历史聚合成交对账，不能证明无遗漏交易。最终归档记录 available_at UTC 2026-12-22 23:45:49.0495779。
- dd85888 Actions [push 50495484029](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50495484029)、[PR 50495489631](https://github.com/crystalhajimi-crypto/go_trade_v2/actions/runs/50495489631) 均 completed/success，之前 PR mock 超时经本轮 CI 回归已不再出现。PR #18 仍 Draft/Open。此批专项通过，可继续并行 M03 开发（禁止将未知或未验收的上游能力视作通过）。下一步协调 M00/M01 共享安全预算后进行连续24h实机稳定性，保留心跳、实际进程内存、磁盘/退出码等；若有自然断开则检查重连、generation与重预热，否则仍标记真实恢复未观测。D8最终验收仍未完成、Issue #3 Open。本次仅追加实际验收证据，无生产代码、公共契约、M01、main 修改或额外联网采样。
