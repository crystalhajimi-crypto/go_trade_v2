# 数据字典 V0 草案

这是逻辑实体与字段语义，不是已建 SQL 表。实际字段、索引、迁移和约束在 M00/M01 实施后更新。统一使用稳定内部ID及来源ID；价格、金额、数量精确十进制语义，禁止用二进制浮点直接作账本；时间UTC；null、零、不支持、缺失、过期和冲突区分。

| 实体 | 关键字段 | 唯一性/语义 |
|---|---|---|
| instrument_version | venue, market, contract_type, symbol, base, quote, settlement, multiplier, quantity_unit, tick_size, step_size, valid_from/to | 同名不同场所/市场不同品种，历史版本 |
| trader | trader_id, status | 内部稳定ID |
| trader_source | source, source_trader_id, trader_id, mapping_version, evidence_id | source+source_trader_id；映射历史 |
| collection_run | run_id, source, dataset, scope, start/end, status, coverage, watermark, error | 不完整与失败不能发布 |
| raw_record | source, dataset, source_record_id/fingerprint, revision, batch_id, payload, event_time, source_time, observed_at, collected_at, available_at, checksum | 不覆盖原始修订 |
| ranking_publication | publication_id, source, ranking_spec, observed_at, coverage, status | 完整批次原子发布 |
| ranking_entry | publication_id, source_trader_id, rank, roi, pnl, mdd, win_rate, copier_pnl, copy_aum, current_copy_count, evidence_id | 排名口径独立，未知保持空 |
| eligibility | trader_source_id, reason, first_qualified_at, evidence_id | 历史Top100或911Quant，普通Top1000不深采 |
| ranking_event | prior/current publication, trader_id, event_type, observed_window | 首入/退出/跌出/回归 |
| standard_order | id, instrument_id, trader_source_id, side, position_side, qty, avg_price, pnl, currency, time, evidence_ids | 聚合订单非逐笔成交 |
| trade_behavior | id, order_ids, action, qty, weighted_price, before/after_qty, confidence, algorithm_version | 期初未知则动作未知 |
| position_lifecycle | id, side, open/close_time, entry/exit_price, max_qty, closed_qty, reported_pnl, evidence, baseline, quality | 来源报告与推导分离 |
| account_observation | source_trader_id, equity, margin_balance, notional, currency, observed_at, quality | 不同资金口径不混 |
| copier_observation | source_copier_id, trader_source_id, margin_balance, pnl, roi, currency, time | 跟单者非带单者 |
| research_result | entity_id, analysis_version, as_of, input_watermark, coverage, metric, value, unit, denominator, evidence | 版本化可复算 |
| news_event | source_id, url, title, published_at, observed_at, available_at, revision, linked_assets | 事后修订不可泄漏 |
| signal | signal_id, source, type, instrument, direction, event/observed/available/expiry, evidence_ids, version | 不等于订单 |
| experiment | experiment_id, mode, strategy_version, parameters, seed, manifest, coverage, cost_model | 独立实验 |
| order_intent / execution_event | intent_id, account_id, instrument, type, qty, price, status, fill_id, fee, time | 幂等，提交≠成交 |
| ledger_entry | account_id, event_id, asset, amount, category, balance, time | 费用/资金/已实现独立 |
| task_state | job_id, scope, cursor, lease, status, budget, retry_at | 安全恢复 |
| market_cache | instrument, type, latest, timestamp, freshness, window, gap | 内存，不默认建历史表 |

每个实际字段实施时补齐来源字段映射、类型、单位、nullable、默认值、精度、时间语义、校验规则、索引、版本和真实样本；没有真实样本不宣称已验证。

## V0.3 公共字段的实际 Go 表达

- 精确数值：domain.Decimal 内部为不可变规范十进制文本，零值为未知（JSON null），真实零为 "0"；JSON 输入接受普通十进制数字或字符串，不经 float64；输出为字符串或 null。最多128个输入数字、64位小数；科学计数法、NaN、非法精度显式报错，适配器不得吞错或补零。加减乘无隐式舍入；除法显式小数位，半值远离零；超限报错。规范化文本不保留原始尾零，来源原始 payload 和合约精度必须另存。此初始实现不是交易所下单精度规则。
- SourceTraderKey = source + source_trader_id；InstrumentKey = venue + market + contract_type + symbol，字段非空，适配器负责标准化；合约历史版本、稳定内部ID映射与唯一约束尚未建表。
- 时间 domain.Timestamp：RFC3339 JSON 字符串，UTC 规范输出；未知为 null；不把 event_time 或 source_time 填作 available_at。EvidenceTimes 有六个字段及初步可用性检查。
- Quality 独立于数值；known、estimated 需要数值；unknown、missing、unsupported 不允许数值；stale/conflict 保留原值或空并要求原因。业务消费者必须校验质量及时间，不可只看数值是否存在。
- 实际数据库字段、金额币种/单位约束及索引由后续模块补齐；没有真实来源样本不宣称字段映射已经验收。

## V0.5 实际 SQLite schema 1

| 表 | 字段及约束 |
|---|---|
| schema_migrations | version INTEGER PK、checksum TEXT、applied_at_ms INTEGER UTC |
| task_state | job_id TEXT PK、scope TEXT、status 六态；cursor TEXT NULL、watermark INTEGER NULL（每任务单调序号/毫秒，业务模块声明口径）；budget_limit/used 非负整数、generation 整数；owner/lease_until_ms 仅 running 非空；retry_at_ms NULL、updated_at_ms INTEGER UTC |
| task_receipt | (job_id,operation_id) 复合PK，外键 task_state；digest 为规范 Page JSON 的 SHA256，含实际 payload SHA256、期望/下一游标、水位；不保存原始 payload |
| audit_event | id INTEGER PK、occurred_at_ms INTEGER UTC、actor/action/subject TEXT（每字段限256字节，非秘密标识）；按id分页 |

任务预算为明确配置的计数额度，不是未知市场数据；游标、水位未知保留 SQL NULL。已知水位不可退回 NULL。真实证据字段及迁移映射尚未建表。

## V0.7 旧库审计输出

Report 包含 SHA256/Bytes/UserVersion/ApplicationID/IntegrityOK/ForeignKeyViolations、表名/分类/行数/列名类型/PK/非空/索引及 InvalidJSON 计数、视图名。Mapping 中 Source+SourceID 为来源键；LegacyTraderID 仅溯源；Qualification 为 historical_top100_candidate/historical_911quant_candidate/unverified；EvidenceRef 为旧 run_id 或 radar_record.id（未命中为 null），EvidenceCount/HistoricalRankRows 是实际查询行数。候选不等于永久资格最终入库；未发布的历史证据不能因未验证而丢弃。
