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
