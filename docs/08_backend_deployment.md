# M08 后端服务与部署

2026-12-12 · V8 设计草案，未实现。依赖：各已验收模块。

职责：HTTP API、事件订阅、任务生命周期、独立后端、远程部署。

遵循 [架构](00_architecture.md)、[数据底座](00_data_foundation.md)、[契约](00_contracts.md)。本模块不得越权修改公共接口或其他模块。

## 服务和部署
从V0建立独立应用服务边界，V8完善可部署进程。后端拥有采集、调度、数据库、计算、策略及模拟生命周期。HTTP版本化API、WebSocket事件，查询最近成功发布结果，刷新返回任务ID。分页固定发布版本，稳定游标；数据过期/缺失/失败/覆盖明确。启动/暂停/续跑/取消安全边界，重启不重置预算/水位。通知先持久化后投递，历史重放不重复，显示行情可丢旧消息但业务事件不可静默丢。
本地关闭客户端不影响独立后台；远程客户端只访问API，不共用SQLite网络文件；认证、TLS、最小权限、配置/密钥隔离、备份、健康检查、资源限制、Docker/VPS在需要时实现，不预购。故障隔离和恢复演练。
## 验收
- [ ] 无UI时后端运行、API查询/控制、事件订阅恢复。
- [ ] 重启任务与通知恢复、数据新鲜度和分页一致性。
- [ ] 本地/远程部署安全边界、备份恢复及资源实测。

具体子版本、字段映射、实际测试证据、工时在模块开发时更新。

## 2026-12-13 模块初始化审查与实施计划

状态：Backlog / 设计细化，非开发启动。Issue [#9](https://github.com/crystalhajimi-crypto/go_trade_v2/issues/9)。审查基线 main @ 6c6cc9c409615f4441674bae8cb94747690cdf44：仅 cmd/gotrade/main.go 版本/帮助入口，未见 server、service、api、deploy 或业务实现。未执行 Go 构建、CI、真实库或部署验收。下述子阶段、路由和状态细节是建议实施方案，非已实现或已冻结的公共协议；涉及公共语义的变化交 M00 确认。

### 依赖与边界

| 依赖 | 消费内容 |
|---|---|
| M00 | 配置、时钟、领域契约、存储迁移、任务/审计边界 |
| M01 | 采集任务、榜单发布、资格及限流状态 |
| M02 | 共享行情读模型、订阅、新鲜度和缺口 |
| M03 | 标准记录、仓位、身份、对账与质量 |
| M04/M05 | 已发布画像、研究、市场因子及证据 |
| M06/M07 | 信号、策略状态、实验、模拟订单/成交/账本/风险 |
| M09（下游） | 仅通过版本化API及事件协议消费、控制 |

M08 编排和组装已验收模块，不重写准入、采集、标准化、研究、策略、撮合或账本。任务调度机制、存储语义、预算归属由 M00 及业务所有者负责；M08 不另建调度器或独立预算。客户端关闭/断连不取消后台任务；后端退出有独立安全停机流程。

### 输入与输出

- QueryService：版本、过滤、游标、授权上下文 → 最近成功发布的 ResultEnvelope、publication、as_of、watermark、coverage、质量、新鲜度和分页信息。查询不联网、不触发采集或全量计算；无发布/缺失/过期/真实零分别表达，失败不覆盖最后成功结果。
- CommandService：经过授权的启动、刷新、暂停、续跑、取消及允许的配置命令 → job ID 或明确拒绝原因。重复提交与跨进程恢复须幂等；控制与查询分离。
- 事件订阅：授权范围及恢复游标 → 有序业务事件、通知或有界行情展示流。通知先持久化再投递；客户端按稳定 ID 去重，确认进度和已读语义分开。断线可恢复；游标失效明确要求重新同步，不能静默丢业务事件。行情展示允许合并/丢弃过时数据并标识新鲜度。
- 服务运维：配置、进程信号、数据路径、备份/恢复请求 → 健康、就绪、任务状态、诊断、备份清单和恢复报告。敏感值脱敏，禁止真实资金订单。

### 建议子阶段

| 子阶段 | 内容 | 退出条件 |
|---|---|---|
| V8.1 | 独立后端入口、配置校验、依赖组装、健康/就绪、优雅停机 | 无UI启动/退出；未验收模块显式不可用 |
| V8.2 | 版本化 HTTP 查询、统一错误与质量、稳定发布分页 | 查询不触发联网；并发发布不混页；真实零/未知区分 |
| V8.3 | 命令、任务状态、页级安全暂停续跑、租约/预算/水位恢复、审计 | 重复命令不重复执行；故障重启不重置预算；任务状态与真实执行一致 |
| V8.4 | WebSocket、持久通知、断线重放、慢消费者限制 | 关闭客户端后仍记录；重连不漏业务事件、去重；资源有界 |
| V8.5 | 本地独立运行、配置/密钥保护、日志和资源诊断、备份/恢复 | 本地真实数据下无UI运行；一致备份在独立路径恢复并对账 |
| V8.6 | 按需远程部署、认证授权/TLS、Docker/VPS、升级回滚、长期运行与故障演练 | 未授权请求被拒；远端仅访问API；升级/回滚及恢复报告、资源实测 |

V0 仅由 M00 确立服务和任务边界；V8 完整开发以对应依赖的真实验收为启动门槛。可按验收后的能力分批接入，不以 mock 结果替代业务能力。路由可采用 /api/v1/ 下的 traders、rankings、market、research、signals、experiments、jobs、notifications 等资源，另设事件及健康入口；具体字段、状态机、游标、错误码需与 M00/M09 共同确认，不能视作已经可用的 API。

### 验收矩阵（全部待验证）

| 场景 | 预期与证据 |
|---|---|
| 无UI后台 | 关闭/重启客户端，后台采集与合法模拟持续，核查任务日志、数据库和通知 |
| 查询隔离 | 多次查询及多客户端查询不触发外部请求或新任务；使用网络/任务计数及真实接口核查 |
| 分页一致性 | 翻页中切换发布版本仍无重复/漏项；过期游标明确失效 |
| 质量及失败 | 无数据、过期、缺口、上游失败与真实零区分；保留最近成功发布 |
| 任务恢复 | 重复刷新、页级暂停/续跑、进程强制退出、租约过期、限流和超时；检查原始提交、水位、幂等和预算 |
| 持久通知 | 客户端关闭、断线、慢消费者、进程重启；核对事件ID、已读、重放/重新同步及完整性 |
| 备份恢复 | 一致备份含必要 SQLite WAL 语义，独立路径恢复，核验完整性、行数、关键金额、水位及通知；不覆盖旧库 |
| 安全 | 本地默认仅回环绑定（建议），远程认证/TLS/最小权限、越权拒绝、凭据不泄漏、真实订单禁用 |
| 资源与部署 | 测量 CPU/RAM/磁盘/队列/连接、长期运行、断网、磁盘不足、异常退出、升级回滚；市场缓存及历史文件遵循 M00 预算，不作为整个进程上限 |

自动检查建议 go test ./...、go vet ./...、go build ./... 及目标平台集成/竞态测试；真实验收单列环境、提交、数据路径、样本、命令、日志与实际结果。工时、硬件、负载、SLO、备份保留和恢复目标在进入 V8 前按实测确定，当前不承诺数字或预购服务器。未决公共契约与跨模块修改由 M00 协调。

本次仅设计记录，未修改代码、公共文档、其他模块或 Issue 状态；下一步等待 M00 和前序模块验收，届时复核最新仓库和本机证据后启动 V8.1。

## 2026-12-29 · 产品 1.0 本地服务集中交付（Issue #9）

基线 main `3415e687`（已合入 M01 V1.6–V1.7）；独立分支 `feature/m08-product-1.0`，独立 worktree。另读取 M00 产品路线 `docs/m00-product-1-0@8eb14a1`、M03 [跨模块交接](https://github.com/crystalhajimi-crypto/go_trade_v2/blob/e1465f285a61f935197e1cb190c7d25e0b445277/docs/03_top10_handoff.md)、M03 最新分支 `a8038019`、M04 `d6f3d3c`、M01 集成 `a771f1f`。用户正式启动 M08，本次优先独立本地服务，VPS、系统通知及桌面客户端不纳入。保留历史 V8 完整清单，不以产品 1.0 子集关闭整个 Issue。

### 实现与接入边界

- `cmd/m08server` 独立进程，M08 自有 SQLite 状态库，复用 M00 storage；拒绝将非 M08 库当作状态库，不创建或改写业务库。单实例锁、防止同一状态路径双写；异常退出留锁，须确认旧进程及其 worker 全部停止才允许手工删除锁。初次创建异常留下数据库供检查，不覆盖。
- `internal/m08` 后台轮询 M01 已有 CLI（固定命令、固定参数、绝对路径、无 shell）。分支独立，不假定 M01 V1.8 代码已合入；用户明确指定经验证的最新 M01 编译产物与现有 runtime，禁止使用旧版 binary 打开新版库。查询 API 只读最近成功内存快照，不触发 CLI、联网或全量计算。
- M01 CLI 结果映射：status/latest/deep-status/deep-jobs/events；排名只公开名次、稳定不透明 trader_id、来源 PNL 字符串，禁止将原始响应、私有报告、原始来源身份、guard 路径暴露给网页。榜单失败保留最后结果，标记 stale；无发布返回 not_ready。轮询间隔 15s（一次轮询耗时另计）；监管路径不声称实时成交级时延。实际 M01 运行库与二进制联合验收仍待用户执行；默认不启动任何采集。
- 任务管理：只有启动时显式 `-allow-live` 才允许已验证 M01 来源的 worker/刷新及已知 job 的 pause/resume/cancel；每个目标同时最多一个由 M08 发出的命令、总并发四个。worker 复用 M01 现有共享预算及授权，Binance 4/25、911Quant 2/1、24h 为保守起始参数（与 M01 既有命令一致）；非页面生命周期。任务接收记录与 HTTP 请求分离，命令 ID 幂等，完成状态和通知同事务提交。HTTP 202 仅表示本地受理；具体采集作业状态以 M01 为准。后端异常重启将未知 queued/running 标为 interrupted，不自动重放或重置预算。退出可中止外部 worker；M01 必须按原恢复规程核对在途请求、租约及预算后才能再启动，尚未实际验证 Windows 强退恢复。禁止旧采集器及其他 live worker 同时启动。
- 通知以 SQLite 单调 seq 重放，读取和已读分离，事件/上游游标同事务；M01 排名生命周期事件按 runtime 命名空间及持久 ID 去重。相同 event key 内容冲突拒绝。业务事件保留不静默清理；当前无归档/保留上限和备份演练，需监测磁盘。更换/回滚 runtime 或备份须核对游标，禁止旧状态库盲目套用到新库。
- 产品 1.0 优先 SSE (`fetch` 流式读，Bearer Authorization)，替代历史设计中的 WebSocket 本地推送；仅是 M08/M09 本地接口实现选择，公共契约待 M00 确认。最大 8 个连接、单批 100、写超时 5 秒，断线按 seq 重连，不为每个客户端缓存无界消息。游标超过最近 seq 返回 409，客户端清除游标重新同步并按稳定 key 去重。浏览器已关闭期间后台仍保存消息，关闭网页后的即时跨应用弹窗不属于 M08；M09 置顶小窗单独验收。
- 交易提醒持久化方法 `PublishTrade` 验证 live、DecisionEligible、证据、版本、事件/观察/可用时间、有效期、动作及幂等键；**尚无已获许可的真实 M06 信号输入**，不提供公开伪造信号 API，不从离线 M03/M04 私有报告或历史重放发送实盘提醒。当前只可复核合成测试链路。
- M03 冻结库 DATA_REVIEW_REQUIRED，48,200 条明确数量单位 0、DecisionEligible=false；M04 199 画像、3 批输出、日选 1/0 仅研究候选，real_acceptance=false。M02、M03、M04、M06、M07 尚未协调正式读取/发布接口，在 M08 明确 not_ready，不补零，不将候选视为正式 Top10。M03 交接要求的历史仓位、当前推算、交易记录、余额历史、跟单分页四字段升降序、日名单依据/覆盖，待正式发布字段契约后接入。M08 不修改其他模块，不直接读取研究库私有表或报告。
- 默认监听 127.0.0.1:8078，必须设置至少 32 字符的本地 Bearer token 环境变量；禁止外网绑定，CORS 仅显式精确 loopback origin，token 不放 URL/日志，拒绝真实资金交易。M09 不将 token 写进源码或持久化到公有配置；开发环境由用户会话配置。无 VPS、TLS 远端、多用户、实盘下单接口。

### M09 本地 HTTP v1 契约（本模块实际路由）

| 方法/路径 | 请求与响应 |
|---|---|
| GET /healthz | 进程活性，不含业务数据；其余接口需 Bearer token |
| GET /api/v1/status | 各能力状态、M01 状态、深采状态、活跃命令、最新检查时间、真实交易=false |
| GET /api/v1/rankings | limit 1–100，offset 0–1000；下一页须原样传 publication，返回 next_offset；发布变动 409 要求重查第一页；未发布 503、失败仍保留 stale 数据 |
| GET /api/v1/jobs | M01 状态与最近任务列表（各深采源最多100条），不是虚拟调度队列 |
| POST /api/v1/commands | JSON id/action/target；start_worker 目标 binance_copy 或 911quant，refresh_ranking 目标 binance_copy，pause/resume/cancel 目标已显示 job ID；202 受理，重复 ID 同参数返回已有状态，不同参数 409；默认 403 |
| GET /api/v1/commands/{id} | queued/running/succeeded/failed/interrupted；成功表示 CLI 命令退出成功，不代表全部业务数据已验收 |
| GET /api/v1/notifications?after=0&limit=100 | seq 正序分页，next_cursor；不隐式标记已读 |
| POST /api/v1/notifications/{seq}/read | 幂等已读，不修改事件身份及内容 |
| GET /api/v1/events?after=0 | SSE notification，id=seq，data=Event JSON；支持 Last-Event-ID，心跳注释；Bearer 通过 fetch header |
| GET /api/v1/traders[/{id}[/positions、/position-history、/orders、/followers、/balance]] | 503 not_ready，items=null, decision_eligible=false；待上游正式发布 |
| GET /api/v1/top10、/market、/market/klines、/signals、/experiments | 同上；回测创建/控制未开放，不接受模拟报告作为正式输出 |

JSON 错误字段 error；503 not_ready 响应另有 status/reason。所有响应 no-store，HTTP 客户端按 status/质量而非 HTTP 200 推断数据已验收。当前 ranking publication 由 M01 提供，刷新后旧版本游标明示失效，不保留全部历史。M09 实时通知优先依赖持久记录，前端应按 seq/key 去重、区分 lifecycle/command_state/trade_alert，并单独显示首次可用与事件时间。

### 本地启动（Windows PowerShell，无真实采集）

在已创建的 M08 worktree 内执行：
```powershell
go test ./...
go vet ./...
go build ./...
New-Item -ItemType Directory -Force data | Out-Null
$env:GOTRADE_M08_TOKEN = [guid]::NewGuid().ToString("N") + [guid]::NewGuid().ToString("N")
go run ./cmd/m08server -state data/m08-local.db -listen 127.0.0.1:8078
```
另一个终端使用同一 token（从本地安全会话传递，不提交仓库）：
```powershell
Invoke-RestMethod http://127.0.0.1:8078/healthz
$h = @{ Authorization = "Bearer $env:GOTRADE_M08_TOKEN" }
Invoke-RestMethod http://127.0.0.1:8078/api/v1/status -Headers $h
Invoke-RestMethod http://127.0.0.1:8078/api/v1/notifications -Headers $h
```
本次初始无 M01 配置应显示 not_ready，消息为空不是源数据为零。真实联调须先确认 M01 最终验收、停止其他写者及运行安全，使用其独立 worktree 最新构建的 exe 和已验证 runtime 的绝对路径，传 `-m01-exe`、`-m01-runtime`；先不加 `-allow-live` 只验证后台读模型。只有显式确认共享预算和 guard 安全后才开启 live 并通过受控命令启动；不得重复接管或重建 runtime。M09 开发可用 `-web-origin http://localhost:5173`（实际端口按前端配置）；本地 token 仅用户会话。

### 实际验证与剩余门槛

本轮合成测试覆盖 HTTP 鉴权、查询隔离、最新榜单分页版本、原始字段隔离、无发布/失败、持久通知重复/冲突、已读与重启、拒绝未经批准信号、CLI 命令幂等和独立运行、SSE 重放、跨库拒绝。实际单机联调、Windows 本机真实运行、M01 guard/真实任务状态、M02 行情、M03/M04 公共发布、M06 实时信号及 M09 置顶提示尚未验收。VPS 另版，禁止据自动检查签收完整产品。Issue #9 保持 OPEN，M00 协调发布契约和合并。

开发环境实际证据（Linux Go 1.25.0，2026-12-29）：全仓 `go test ./...` 全部包通过；最终 M08 `go test -race -count=1 ./internal/m08` 通过；`go vet -buildvcs=false ./...`、`go build -buildvcs=false ./...` 通过；`GOOS=windows GOARCH=amd64 go build -buildvcs=false -o <临时路径> ./cmd/m08server` 通过。普通 vet/build 在本执行环境因 Git VCS status exit 128 失败，以上仅禁用 VCS stamping 重新执行，未更改 go.mod 或业务代码。独立 Linux 二进制实际监听 loopback，HTTP health/auth/未配置数据 503/空消息/无客户端继续运行及 SIGTERM 退出 0 冒烟通过。Windows 编译不是 Windows 运行验收；没有连接交易所、未读取用户真实 runtime、未触发任何业务采集或真实交易。
