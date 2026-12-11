# INSTACART — REPORT FLOW

> Big Data Storage and Processing | Group working document
>
> **Proposed title:** A Lambda-Based Big Data System for Purchase Behavior Analytics and Trend-Aware Product Recommendation Using Apache Iceberg, Kafka, Spark, HDFS and MongoDB
>
> **Central narrative:** From raw transactions to behavioral features, event-time trends and adaptive serving.

## 0. Working agreement

- Repository: [instacart-market-basket-analysis](https://github.com/mihikari29/instacart-market-basket-analysis).
- Review baseline: `main` — [`a18ce4a65737af43b7a696649d314fa1d29c2d37`](https://github.com/mihikari29/instacart-market-basket-analysis/tree/a18ce4a65737af43b7a696649d314fa1d29c2d37), reviewed 2026-12-11. All relative code paths below refer to this baseline; update the SHA before final submission.
- Sources: `PresentingFlow.md` (Introduction to Data Science), course syllabus IT4931, course `Guidelines.md`, instructor's feedback and repository `docs/Proposal.md` (original requirements, not current implementation status).
- Priority: data lifecycle, feature engineering, advanced Spark, temporal processing, storage, integration, experiments and lessons. Recommendation is the application; model accuracy is a secondary measure.
- One physical node and a bounded dataset are acceptable. Report actual hardware, records and configuration. Do not imply production scale or high availability.
- No Streamlit. Use existing FastAPI/Web Demo Console only as a thin technical inspector, or CLI/API + charts. Keep visualization to satisfy the assignment.
- English chapter titles and technical terminology; explanatory instructions in Vietnamese. Proposed report length: 40–50 main pages, not a course requirement.

### Evidence policy (mandatory for every author)

| Label | Meaning |
|---|---|
| CODE | Source/configuration exists; not proof of successful execution. |
| HIST | Historical retained receipt; state date, environment, dataset, source SHA and limitations. |
| RUN | Measured on the team's final run with reproducible command, config and artifacts. |
| TODO | Evidence missing or work not implemented/verified; never present as achieved. |

Each substantive technical claim needs a code permalink or run evidence. Record actual values rather than README marketing statements. Never invent results, charts, incidents or citations. `docs/archive/` is historical, not source of truth. `config/pipeline.yaml` is the current configuration baseline; runtime overrides and historical profiles may differ. Example: current ALS max_iter=10/reg_param=0.1, ranker max_iter=20/reg_param=0.05; current scatter=4 weeks while the Oct 3 receipt used 13 weeks. Do not mix them.

## 1. Report overview

| Chapter | Title | Owner role | Pages (suggested) | Priority |
|---|---|---|---:|---|
| 1 | Introduction and Problem Formulation | A | 3 | Context |
| 2 | Background and Related Work | A | 3 | Context |
| 3 | Data Understanding, Quality and Event Synthesis | B | 5 | High |
| 4 | System Architecture and Data Storage | C | 5 | High |
| 5 | Feature Engineering and Batch Processing | D + F | 9 | **Core** |
| 6 | Event-Time Stream Processing | E | 6 | **Core** |
| 7 | Trend-Aware Recommendation and Serving | F | 4 | High |
| 8 | Deployment, Experiments and Lessons Learned | C + all | 9 | **Core** |
| 9 | Conclusion and Future Work | A + all | 2 | Summary |
| | Total | | 46 | |

Owner roles are work packages, not a presumed number of members. Assign names internally; one person may own several roles. Chapter 8 integrates evidence from each module instead of repeating its implementation description. Cross-reference `PresentationFlow.md` for slide handoff.

## Chapter 1. Introduction and Problem Formulation

**Question:** Why does a grocery recommendation problem require batch and streaming data processing?

### 1.1. Background and motivation
- E-commerce baskets, repetitive purchases, discovery of new items, short-term product trends.
- Historical recommendation is stable but does not directly reflect fresh aggregate signals.

### 1.2. Problem statement and Big Data characteristics
- Volume: original dataset vs subset actually executed; Velocity: replay, not live Instacart traffic; Variety: six relational CSVs and generated event JSON; Veracity: raw input and stream contracts; Value: actionable features and trends.
- Define inputs, outputs (batch analytics, features, trend snapshots, ranked products), warm/cold users, and system requirements (correctness, freshness, latency, recovery, resources).
- Define next-basket Top-K task and evaluation cutoff; do not claim click, price, revenue or actual time fields exist.

### 1.3. Objectives, contributions, scope and limitations
- Demonstrate Lambda + Iceberg, advanced Spark, Kafka and temporal processing, MongoDB serving and single-node deployment.
- State confirmed and pending contributions separately. No SOTA claim; no full dataset requirement.

**Deliverable:** problem diagram and objectives/scope table. **Sources:** README, `docs/Proposal.md`, course syllabus/guidelines. Slides 2–3, 8.

## Chapter 2. Background and Related Work

**Question:** Why these design choices instead of simpler alternatives?

### 2.1. Grocery recommendation approaches
Popularity, personal frequency, implicit ALS, co-purchase graphs and two-stage ranking. Summarize only literature that supports the selected method. Compare inputs, strengths, limitations, metrics and citations.

### 2.2. Batch, streaming and Lambda/Kappa
Contrast processing models; explain why the project keeps historical features/model artifacts and a recent event-time trend view. Refer to course Lambda slides, pages 6–8.

### 2.3. Distributed storage and lakehouse
HDFS vs table format (Iceberg) vs query-serving database (MongoDB); discuss why each layer exists and consistency trade-offs, not a generic tutorial.

### 2.4. Design direction
Show a short comparison table and the chosen approach. Do not claim an original research gap without literature evidence.

**Deliverable:** cited comparison table; references to course lecture slides, official documentation for actual versions, dataset source and recommendation literature. Slides 4, 9. No unverified bibliography.

## Chapter 3. Data Understanding, Quality and Event Synthesis — Module 1

**Question:** How does a static dataset become a reproducible event source?

### 3.1. Dataset and schema
- Six CSV files: orders, order_products__prior, order_products__train, products, aisles, departments. Define keys, grain (order vs item), `eval_set` and relationships.
- Historical full-data receipt: 3,421,083 orders; 206,209 users; 49,688 products; 32,434,489 prior + 1,384,617 train rows = 33,819,106 interactions. These are HIST (Oct 3), not a promise that the final demo runs full data.

### 3.2. EDA linked to feature decisions
- Orders/user → activity and cold-start scope; basket size and reorder rates → behavior features; top products → popularity prior; department/hour → time profile; co-purchases → graph.
- `docs/assets/analytics.json` distinguishes prior-only purchase metrics from all-order distributions. Label each plot's scope; do not use evaluation truth for feature learning.

### 3.3. Raw validation and cleaning
- Explain explicit schema, key uniqueness, referential integrity, legal ranges, cart position continuity, eval_set consistency; first-order null gap is meaningful. Inspect exact coercion and failure policy; do not describe invalid records as silently dropped.
- Show before/after schema, count and one rejected sample. Module 1 uses pandas/PyArrow for this stage, not Spark for everything.

### 3.4. Synthetic timestamp generation
- `generate.py`: base 2024-01-01; seeded entity-keyed anchor week + first order weekday; cumulative prior gaps; recorded hour + synthetic minute/second; item offsets via configured sampling; monotonicity repair; chronological Parquet feed.
- Explain `scatter_weeks`, seed, time mode, scenario, exponential/uniform delta sampling. Monotonic repair and synthetic reconstruction need not preserve every original calendar detail; verify actual invariants.
- Distinguish **event-time synthesis** (changes temporal assumptions) from **replay pacing** (changes emission rate without changing source event times). `producer.py` supports replay speed and target events/sec; key = user_id; ACK accounting.
- Dataset has no absolute timestamp. Mark reconstructed dates, item times and cancel/poison scenarios as synthetic. Do not interpret simulated dates as true seasonal behavior.

### 3.5. Data split and leakage boundary
- Offline learning uses prior; internal validation holds out last eligible prior order; official train is evaluation truth. The general feed may include prior+train, so **mixed feed must not be used for offline accuracy evaluation of trends**. Verify prior-only trend source and as-of cutoff for any hybrid accuracy claim.
- Holdout features must be recomputed from training history (not full-prior feature table). Document lineage/run IDs and snapshot identity.

### 3.6. Outputs and quality checks
CSV → clean Parquet → curated tables and synthetic event feed; show row reconciliation, order/cart monotonicity and sample event schema.

**Code:** `src/module1/{clean,generate,producer,event_reader,raw_diagnostic,stage_hdfs,lakehouse_ingest}.py`, `src/module4/split.py`, `tests/test_module1_*`, `config/pipeline.yaml`.
**Deliverables:** ERD; 2–3 EDA charts; raw-to-clean example; timestamp diagram; split diagram; validation/count table. Slides 5–8.

## Chapter 4. System Architecture and Data Storage

**Question:** Where is each data representation stored, and how do the branches interact?

### 4.1. Lambda + Apache Iceberg Lakehouse

```mermaid
flowchart LR
  A[Six CSVs] --> M1[Module 1: validation and synthesis]
  M1 --> H[HDFS / Iceberg curated tables]
  H --> M2[Module 2: KPIs and user features]
  M2 --> F[Iceberg user_features]
  H --> M4[Module 4A/B: ALS, graph, ranker]
  F --> M4
  M1 --> K[Kafka]
  K --> M3[Module 3: event-time trends]
  K --> L[Iceberg live_events]
  M3 --> D[MongoDB trend bundles]
  M2 --> B[MongoDB batch KPIs]
  M4 --> R[MongoDB model / graph artifacts]
  D --> S[Module 4C: hybrid serving]
  R --> S
  S --> API[FastAPI / technical inspector]
  B --> API
```

- Distinguish conceptual dataflow from execution schedule: live Iceberg synchronization/maintenance is a separate path; check actual orchestration. Do not imply automatic continuous batch recomputation or batch/stream per-user feature merging.
- Draw logical architecture, data lineage and deployment topology separately.

### 4.2. HDFS and Iceberg storage design
- NameNode/DataNode, file/block abstraction and single-node replication limitations; Parquet, partitioning, HadoopCatalog, Iceberg metadata/snapshots and ACID table operations. Table format is not a replacement for HDFS.
- Explain actual catalog `lakehouse.instacart.*`, user_features lineage, physical table layout using manifest or metadata evidence.

### 4.3. Live lakehouse mutation and maintenance
- `live_events`: append/merge/delete by event identity/target semantics; compaction `rewrite_data_files`, snapshot expiration `expire_snapshots`; show exact logic from code.
- Compare immutable source events, mutable table state and signed trend counts: cancel is not a guarantee that all other historical features are retracted.

### 4.4. MongoDB serving design
- Separate batch analytics, model/graph rows, finalized trend bundles and hybrid publication; indexes, TTL, version/readiness pointer, retry semantics. More details in Chapters 6–7.
- Explain CAP trade-off theoretically; no measured partition-tolerance or multi-node replication claim.

**Code:** `src/module1/lakehouse_ingest.py`, `src/module2/data.py`, `src/module3/lakehouse_sink.py`, `src/common/spark.py`, `src/common/mongo.py`, `deploy/`, config.
**Deliverables:** architecture diagram, lineage diagram, storage responsibilities table, snapshot/compaction evidence (TODO until measured). Slides 9–10, 18.

## Chapter 5. Feature Engineering and Batch Processing — CORE

**Question:** How are raw purchase rows transformed into useful features, and how does Spark execute the transformations?

### 5.1. Feature lineage and granularity
Distinguish Module 2 KPIs/user-level features, Module 4 pair/item/graph features and Module 3 product/window trend features. Do not label all KPIs as ranker inputs. Show feature grain, source, computation, output, consumer and leakage boundary.

### 5.2. Module 2 batch analytics and user feature store
`src/module2/analytics.py`: prior history joined with orders/product dimensions; product/department purchase count, unique users, reorder rate; user `order_count`, `purchase_count`, `unique_products`, `reorder_rate`, `avg_basket_size`. Materialize prior-only `user_features` with provenance (`module2_run_id`, `feature_scope`, generation time) in Iceberg. Module 4 consumes relevant features with lineage checks; explain recomputation for internal holdout.
- Show actual department × hour pivot/unpivot; verify totals conserved.
- Show rolling 7-day department purchases from synthetic dates using `rangeBetween(-6,0)`; identify input scope separately from prior-only KPI scope.

### 5.3. User–product, temporal, graph and item features

| Actual ranker feature | Meaning / method |
|---|---|
| `f_als_norm` | Normalized model score for candidate |
| `f_graph_affinity` | Recency-weighted one-hop co-purchase affinity |
| `f_graph_pagerank` | Normalized topology-only PageRank |
| `f_reorder_recency` | Sum of order-age exponential decay, normalized by user maximum |
| `f_purchase_ratio` | Product purchase count / user order count, capped at 1 |
| `f_cycle_alignment` | Alignment of current order-age and mean repeat gap; special case for one purchase |
| `f_recent_streak` | Hits in last three order positions / 3, capped at 1 |
| `f_item_reorder_prior` | 0.6 × reorder rate + 0.4 × normalized log purchase count |
| `f_user_avg_basket` | User average basket representation; show exact normalization in code |
| `f_user_reorder_ratio` | User reorder ratio |

Use `ranker.py` (`UNIFIED_FEATURE_COLS`, `_compute_user_history_features`, `_compute_item_priors`, `_compute_graph_candidates`, `_compute_user_behavior_priors`, `_assemble_stage1_features`) to derive exact formula and units. Order age is measured in order numbers, not elapsed calendar days. Feature vector formed by candidate union, left joins, missing value fill and vector assembly/scaling. Include feature dictionary in appendix.

### 5.4. Three worked transformation examples (mandatory)
1. User purchases across baskets → recency decay, purchase ratio, cycle alignment; give intermediate table and hand-check output. Example: latest prior order 10, item purchased at 2,5,9; ages 8,5,1 and half-life 5 orders. Label example as illustrative or select real user.
2. Basket → product pairs → edge weights → neighbor affinity / PageRank; distinguish weighted degree from topology-only PageRank.
3. User order rows → aggregates → Iceberg user_features → ranker feature joins; show grain and no holdout leakage.

### 5.5. Advanced Spark execution and optimization
- Multi-stage joins, window, aggregation, pivot/unpivot, broadcast vs sort-merge, caching/persistence, partition pruning, execution plans, executor scaling. Discuss why built-in Spark expressions are preferred; custom UDF/UDAF and bucketing are not confirmed requirements satisfied by current code; only show if implemented or measured, otherwise explain scope.
- Show physical plan (`BroadcastHashJoin`/`SortMergeJoin`, `BatchScan`, exchanges) and output equality. Distinguish partition pruning from just filtering rows. Avoid claiming speedup without comparable work, warmup, repetitions and cache state.

### 5.6. Feature verification and handoff
Test feature bounds, nulls, uniqueness, grain, provenance, same-history parity, holdout exclusion. Explain data/materialization cost and selected design. Move benchmark results to Chapter 8; no duplication.

**Code:** `src/module2/{analytics,data,benchmarks,executor_benchmark,eventlog}.py`, `src/module4/{ranker,data,graph,split,als}.py`, `tests/test_user_feature_handoff.py`, `tests/test_module2_*`, `tests/test_module4_ranker.py`.
**Deliverables:** feature dictionary; 3 worked examples; pivot/unpivot figure; execution plan comparison; feature lineage and quality evidence. Slides 11–14.

## Chapter 6. Event-Time Stream Processing — Module 3 (CORE)

**Question:** How do new, late, duplicate and invalid events change the system state?

### 6.1. Kafka and event contract
- Topic, four configured partitions, user_id key, partition-local ordering, producer ACK, offsets/replay; payload event_id, event_time, ingestion timestamp, event_type, IDs.
- Explain schema validation, DLQ (`instacart.events.dlq`), malformed events vs late valid events. Do not equate DLQ with all dropped late data.

### 6.2. Event time, processing time and replay clock
- Timeline of source event time, actual producer ingestion timestamp, Spark micro-batch and Mongo publication; distinguish freshness, trigger duration, end-to-end measured boundary and clock skew.

| Profile | Short / long window | Slide | Watermark | Trigger |
|---|---|---|---|---|
| Default config | 30 / 120 min | 5 min | 10 min | 10 s |
| Live demo config | 30 / 120 s | 10 s | 30 s | 5 s |

Use actual run config in results. Count field names `purchase_count_30m` / `purchase_count_120m` are legacy names even when live windows are seconds.

### 6.3. Stateful streaming and watermark
- `withWatermark`, `dropDuplicatesWithinWatermark(event_id)`, one long sliding-window aggregation with conditional short count, RocksDB state store. Explain finalized output/append and `foreachBatch` ranking on static batch; compare conceptual output modes without claiming all modes implemented.
- Show in-order, out-of-order within allowance, too-late and duplicate events; use Spark progress `eventTime.watermark`, state metrics and output rows. Watermark progresses with observed event time/micro-batches, not wall clock alone. Too-late handling is operator/window dependent, not an unconditional filter on every row.

### 6.4. Dynamic product trend features
- Purchase +1, cancel -1; net counts floored at zero. Short count from final short interval inside long window; aggregate by product/window, not per-user recent feature updates.
- Actual `rank_trending_batch`: velocity = (C_short × L/S)/(C_long+1) × log1p(C_short); volume = log1p(C_long). Max-normalize each per window, weighted sum, deterministic Top-K with product_id tie-break. Use actual configured weights. Ignore stale formula in module docstring if it disagrees with function body.
- Show worked purchase/cancel/window example and changed trend score; explain why `log1p` dampens noise relative to raw velocity.

### 6.5. Checkpoint, replay and serving consistency
- Versioned checkpoint identity, compatible source/topic/query, state + offsets; retry-convergent legacy sink vs immutable optional `realtime_trending_windows` bundle (namespace/window identity, content/config hash, TTL).
- Legacy delete/upsert may expose empty/partial results; per-window bundle atomicity does not imply multi-window transaction or end-to-end exactly-once. Test restart on same checkpoint if possible; historical C8B did not do so.
- Mongo TTL processing time vs event-time cutoff and freshness policy. Document actual publication flag/namespace.

**Code:** `src/module3/{parse,trending,stream,metrics,progress_log,dlq,trend_bundle,sink_mongo,replay,benchmark}.py`, `docs/module3-contracts.md`, tests `test_module3_*`, `test_streaming_metrics_offline.py`.
**Deliverables:** event timeline; window/state diagram; trend calculation; reconciliation table; state/latency and recovery evidence. Slides 15–18, 21–22.

## Chapter 7. Trend-Aware Recommendation and Serving — Module 4

**Question:** How does the final output change when a new product trend is available?

### 7.1. Offline candidate generation and learned ranker (4A/4B)
- Implicit ALS `strength_log` (verify formula in ALS/data code), GraphFrames co-purchase graph and topology-only PageRank, historical candidate pool + ALS + one-hop graph + popularity backfill. Stage-2 `unified_logreg` uses 10 features, not 10 separate models. Internal prior holdout and official train evaluation; state actual training sample cap/config.
- Explain that ranker can emit serving score named `als_score`; distinguish legacy field name, raw ALS and ranker score. Verify active model version in each result.

### 7.2. Hybrid score and adaptation (4C)
- `FinalScore = alpha_eff * normalized_model + beta_eff * normalized_PageRank + gamma_eff * normalized_trend`.
- Default requested weights 0.5/0.2/0.3, candidate union from model/ALS and trend (graph contributes score; not necessarily a separate hybrid candidate source). Effective weights depend on available signals.
- Warm + trend → hybrid; warm without trend → `als_fallback_trend_unavailable`; no model rows + trend → `cold_user_trend_only` only after source readiness validated; neither → no candidates. Other modes depend on configured weights.
- Distinguish **implemented adaptation** (aggregate trending, availability-aware fallback, offline behavior features) from **desired extension** (per-user streaming feature update or activity-dependent weights). Do not claim per-user online retraining, dynamic activity threshold, or online learning in main. If implemented later, provide code and tests; otherwise future work.

### 7.3. Serving contract and visualization (4D)
- MongoDB versions/readiness pointer, namespace and as-of event time; FastAPI query + technical Web Demo Console. Show one warm and one cold user, score decomposition, model/graph version, trend window and elapsed query time.
- No Streamlit; not a UI-development chapter. API request timing is not full pipeline latency.

### 7.4. Minimal model evaluation
- Precision/Recall@K, MAP/NDCG, coverage; compare popularity/personal frequency/ALS and current ranker/hybrid only on matched cohort/split. Reordered vs new-to-user discovery separately; weight sensitivity (5 arms in config) only if measured and leakage-safe. Historical `evaluation.json` is not current hybrid/ranker proof; note ALS underperformed personal frequency in historical comparisons.

**Code:** `src/module4/{als,als_pipeline,graph,graph_pipeline,ranker,split,evaluation,baselines}.py`, `src/module4/hybrid/{ranking,service,trend_reader,sink_mongo}.py`, `src/module4/dashboard/api.py`, `config/pipeline.yaml`.
**Deliverables:** ranker pipeline diagram; mode table; score decomposition before/after same user and different windows; warm/cold evidence; compact evaluation table. Slides 19–20, 23.

## Chapter 8. Deployment, Experiments and Lessons Learned

**Question:** What did the team actually observe and learn, and what can the evidence support?

### 8.1. Deployment and operational environment
- Docker Compose live stack: shared Spark Standalone 4 cores (2 workers × 2 cores), 2 reserved for streaming; exclusive ad-hoc Spark actions. Producer triggers consume no Spark cores; no isolated parallel compute claim. Worker recovery is not automatic rebalance on worker return.
- Kubernetes: `deploy/k8s/`, `scripts/k8s/` implement isolated Minikube profile/namespace, HDFS/Kafka/Mongo, local-mode Spark Jobs, PVCs, resources, Secrets, scoped accounts/network policy, acceptance/teardown. **`docs/kubernetes.md` explicitly says runtime acceptance pending.** Do not merge Compose metrics with K8s metrics. Run bounded fixture if feasible and attach actual receipts; if not, present static implementation + pending runtime clearly.
- Record hardware, environment, versions, run ID, dataset subset, config overrides, source commit, commands, logs, monitoring and reproducibility.

### 8.2. Historical evidence inventory

| Evidence file (`docs/assets/`) | Supported finding | Boundary |
|---|---|---|
| `current-hardening-2026-10-03.json` | Full-data historical row equality (33,819,106 interactions), 0 monotonic violations, prior-only KPIs, pivot/unpivot conservation; median sort-merge 17.582s vs broadcast 2.304s; uncached 2.110s, cache build 2.176s, cached reuse 0.088s | Oct 3 isolated 2-core run, 1 warmup + 3 measured repetitions. Not current Iceberg/4-core/K8s benchmark. |
| same receipt | Full scan 3.497s; date filter 1.667s; partition filter 0.075s | Distinguish different rows selected; verify equal filtered outputs and scan plan before comparing. |
| `analytics.json` | EDA/KPIs with explicit scope | Verify source run and compare final dataset. |
| `evaluation.json` | Historical ALS/baseline evaluation; all official train users ALS P@20≈0.0762, R@20≈0.1801 | Not final unified ranker or hybrid metrics. Do not claim ALS beats personal frequency. |
| `c8a-receipt.json` | Synthetic trend change, 20/20 candidate overlap, rank change under selected legacy lambda weights | Historical dirty worktree, not 5-arm current 3-weight ablation, not accuracy or Kafka-to-serving latency. |
| `c8b-receipt.json` | 48 planned/ACKed/consumed, 36 finalized bundles; trend Top-1 product 1→2; publication retry preserved version | Synthetic local[2], dirty historical commit; no checkpoint restart, no accuracy, no production benchmark; receipt notes cleanup caveat. |

### 8.3. Experiment matrix — collect final evidence where possible

| ID | Experiment / controlled comparison | Required evidence | Priority / owner |
|---|---|---|---|
| E01 | Raw validation + timestamp invariance across chunk size/seed/scatter | count, uniqueness, monotonic violations, config | P0 B |
| E02 | Feature correctness and leakage | hand calculation, prior/holdout isolation, Iceberg lineage | P0 D/F |
| E03 | Broadcast vs sort-merge | plan, same result, median runtime/shuffle | P0 D |
| E04 | Iceberg partition pruning, cache reuse | scan metrics/plan, equivalent filters, build + reuse cost | P0 D/C |
| E05 | Kafka rate / partitions or executor resource variation | ACK counts, input vs processed rate, backlog, actual cores | P1 E/D |
| E06 | Watermark and late/duplicate/poison scenarios | same feed, watermark progress, state, dropped rows, DLQ, expected counts | P0 E |
| E07 | Purchase/cancel and Iceberg maintenance | signed counts, target deletion, snapshot IDs, file count before/after | P0 E/C |
| E08 | Checkpoint restart or controlled worker failure | same checkpoint, offsets, reconciled outputs, recovery duration; separate worker drill | P0 E/C |
| E09 | Trend change + warm/cold/fallback | 2 windows, fixed model version, rank differences, effective weights | P0 F/E |
| E10 | Offline baseline/ranker/hybrid evaluation | matched split/cohort, cutoff/source scope, metrics + coverage | P1 F |
| E11 | Bounded Kubernetes acceptance | node/pod/job/PVC inventory, end-to-end output, acceptance receipt | P0 C (pending) |
| E12 | Resource/security/monitoring checks | redacted logs, resource measurements, intended vs tested policy | P1 C/all |

P0 = prioritize; P1 = if feasible. Historical receipts may substitute for a rerun only with explicit HIST labels. Record failed attempts too. Suggested repetition: 1 warmup + ≥3 measured runs for deterministic performance comparisons; report median and spread, hold config fixed. Never invent numbers or treat config target rates as measured throughput. `src/module2/benchmarks.py`, `executor_benchmark.py`, `src/module3/benchmark.py`, `scripts/k8s/`, `docs/module4_demo_runbook.md` provide anchors.

### 8.4. Results organization
- Batch: correctness and performance; streaming: throughput, ACK/consumed/invalid/duplicate/late reconciliation with clearly defined denominators, state, processing/ingestion-to-output latency; storage: snapshots/files/bytes; serving: ranks, scores, query latency; operations: resource and restart evidence.
- Do not force accounting categories to sum if they overlap. Distinguish event count from window rows (sliding windows repeat contributions). Use same run and profile per comparison.

### 8.5. Lessons Learned — all 11 guideline categories

For **each** lesson use the required structure: **Problem Description → Approaches Tried → Final Solution (implementation + metrics/results) → Key Takeaways**. If not tried, say so; a hypothetical trade-off is not a completed lesson.

| Required category | Project-specific topic | Owner |
|---|---|---|
| Data Ingestion | schema rejection, synthetic time, pacing, ACK | B |
| Data Processing with Spark | joins, windows, feature handoff | D |
| Stream Processing | late events, state, output modes, retry boundary | E |
| Data Storage | HDFS/Parquet/Iceberg, snapshots, compaction | C |
| System Integration | Kafka/Spark/Mongo, schema and service readiness | C/E/F |
| Performance Optimization | cache/pruning/executors; shared cluster contention | D/C |
| Monitoring & Debugging | progress JSONL, state, Spark UI, logs | E/C |
| Scaling | physical node vs executor/partition scaling | C/D |
| Data Quality & Testing | split leakage, feature lineage, validation, reconciliation | B/D/F |
| Security & Governance | scoped Secrets/accounts, access boundaries; no untested enforcement claim | C |
| Fault Tolerance | restart/checkpoint, bundle idempotency, worker limits | E/C/F |

**Deliverables:** evidence manifest, experimental tables/plots, deployment diagram, 11 lessons, reproducibility appendix. Slides 21–25.

## Chapter 9. Conclusion and Future Work

Summarize: validated input → meaningful historical features → event-time product trends → adaptive serving, with evidence and trade-offs. List limitations (synthetic time, single node, bounded datasets, aggregate rather than per-user online adaptation, pending tests/runtime). Propose per-user incremental features, verified multi-node scaling, improved monitoring/automation and model evaluation only as future work unless completed. Slide 26.

## Front matter and appendices

Cover, Abstract (write last), TOC, List of Figures/Tables/Abbreviations, References. Appendices: A schema + feature dictionary, B code/config/commands and versions, C evidence/run manifests, D extra tests/plots/logs, E contributions. Use report template from course sources; figures/captions numbered and cross-referenced. No secrets or raw credentials in logs.

## Team coordination and definition of done

| Role | Owns | Sends to slide team |
|---|---|---|
| A — narrative/editor | Ch1–2, 9; final consistency | Slides 1–4, 8, 26; scope and citations |
| B — ingestion | Ch3, E01 | Slides 5–7; schema, timestamp sample, EDA |
| C — architecture/storage/ops | Ch4, 8.1, E07/E11/E12 | Slides 9–10, 18, 21, 25; topology and receipts |
| D — batch features | Ch5 Module 2, E02–04 | Slides 11–14, 22; feature tables and plans |
| E — streaming | Ch6, E05–09 | Slides 15–18, 22–24; timeline, events, state |
| F — models/serving | Ch5 ranker features, Ch7, E09–10 | Slides 12–14, 19–20, 23; score, evaluation |

Suggested shared evidence folder (new, not asserted existing): `report_evidence/<experiment-id>/` with `README.md`, sanitized config/commands, metrics CSV/JSON, plots and screenshots. One row per artifact in a shared manifest: `evidence_id | claim | CODE/HIST/RUN/TODO | commit | run_id | dataset/profile | path | owner | reviewer`.

- [ ] Assign names and agree on final dataset, run profile, presentation duration, language and scope.
- [ ] B freezes schema and sample user/events; D/E/F reuse that sample for worked examples.
- [ ] D and F verify feature lineage and temporal split; C/E agree on deployment/runtime claims.
- [ ] Each owner submits text + editable figure + evidence + lesson(s), not just a slide screenshot.
- [ ] Cross-review: B↔E, D↔F, C↔E; A checks every claim and unifies terminology.
- [ ] Remove TODO from achievement statements; keep unresolved items in limitations.
- [ ] Sync report and slides with one final evidence manifest; freeze commit/config; rehearse demo.
