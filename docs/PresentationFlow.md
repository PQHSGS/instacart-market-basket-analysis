# INSTACART — PRESENTATION FLOW

> Big Data Storage and Processing | Group slide and rehearsal guide
>
> **Title:** A Lambda-Based Big Data System for Purchase Behavior Analytics and Trend-Aware Product Recommendation Using Apache Iceberg, Kafka, Spark, HDFS and MongoDB
>
> **Story:** Follow the data, not the technology logos.

## 0. Shared baseline and presentation rules

- Companion: [ReportFlow.md](ReportFlow.md). Use its evidence policy, experiment IDs and chapter/owner mappings.
- Repository baseline: [`main @ a18ce4a65737af43b7a696649d314fa1d29c2d37`](https://github.com/mihikari29/instacart-market-basket-analysis/tree/a18ce4a65737af43b7a696649d314fa1d29c2d37), reviewed 2026-12-11. Update both files to final commit before presenting.
- Based on the seven-section Data Science `PresentingFlow.md`, IT4931 syllabus, course `Guidelines.md`, instructor feedback and inspected repository.
- Target 20 minutes / 26 slides including demo; time is a proposal, not a confirmed instructor limit. Use English titles and technical labels, Vietnamese speaking notes unless team chooses otherwise.
- Feature Engineering, event-time/state processing and experiments are the focus. No Streamlit, no UI walkthrough as the main content. Existing FastAPI/Web Demo Console or CLI is a technical inspector only.
- CODE = source exists; HIST = retained historical receipt; RUN = final measured run; TODO = pending. Label evidence on slides; use actual run numbers, not configuration targets. Single node / partial dataset accepted; no production-scale claims.

## 1. Overall flow and timing

| Part | Main question | Slides | Time |
|---|---|---|---:|
| I. Introduction | Why is this problem meaningful? | 1–3 | 1:30 |
| II. Related Work | Why choose this direction? | 4 | 0:45 |
| III. Data Preparation | How does historical data become an event source? | 5–7 | 2:30 |
| IV. Problem Formulation | What must the pipeline produce? | 8 | 0:45 |
| V. Methodology | How does data become features, trends and recommendations? | 9–20 | 9:00 |
| VI. Results, Demo and Lessons | What actually happened when we ran it? | 21–25 | 4:45 |
| VII. Conclusion | What did we achieve and learn? | 26 | 0:45 |
| | | **26** | **20:00** |

### Narrative transitions

1. A shopper has long-term habits, while product demand can shift quickly.
2. The public dataset has historical orders but no absolute event timestamps.
3. Generate a reproducible stream, preserve quality and distinguish history from holdout truth.
4. Historical transactions become reusable behavioral features through Spark.
5. Incoming events become event-time product trends, even with delays, duplicates and cancellations.
6. Model/graph scores and fresh trends are combined at serving time; output adapts without retraining on request.
7. Demonstrate correctness, performance trade-offs and lessons, not just a functioning UI.

Use one real or explicitly synthetic user and a small set of products as the example across slides 2, 7, 12, 13, 17, 19 and 23. Do not pretend aggregate product trends are individual user preference updates.

## 2. Slide-by-slide storyboard

| # | Slide title | Core message / content | Required visual or evidence | Owner / report |
|---:|---|---|---|---|
| 01 | Instacart — Trend-Aware Big Data Pipeline | Project title, team, course, one-line objective | HUST cover, no logo wall | A / Front matter |
| 02 | Why Historical Recommendations Are Not Enough | Stable purchase history vs changing product trends | One shopper + two contrasting time windows | A / Ch1 |
| 03 | Why Big Data? | Volume/velocity/variety/veracity/value; original vs demo scope | Actual dataset/fixture counts; synthetic velocity label | A / Ch1 |
| 04 | Existing Approaches and Our Direction | Popularity/personal frequency, ALS, graph, batch vs stream; why Lambda | 1 cited comparison table | A / Ch2 |
| 05 | Inside the Instacart Dataset | Six CSVs, order/item grain, prior/train/test | Simplified ERD and actual counts | B / Ch3 |
| 06 | What the Data Tells Us | EDA → reorder, basket, popularity, temporal and graph features | 2–3 scope-labelled plots from analytics or final run | B / Ch3 |
| 07 | From Static Orders to Event Streams | Validation, deterministic synthetic timestamps, scatter/delta parameters vs replay rate | Raw rows → timeline → Kafka emission, one invalid input example | B / Ch3 |
| 08 | Problem Formulation | Historical features + new events → trend-aware Top-K; temporal split and correctness goals | Input/output + prior/holdout/official train diagram | A + B/F / Ch1,3 |
| 09 | Lambda + Iceberg Architecture | Batch, speed, live lakehouse and serving branches | One logical architecture diagram, consistent with report Ch4 | C / Ch4 |
| 10 | Storage Is More Than Files | HDFS, Parquet, Iceberg metadata/snapshots, MongoDB serving | Storage responsibility diagram, real table evidence if available | C / Ch4 |
| 11 | From Transactions to Behavioral Features | Module 2 KPIs and prior-only user_features; multi-stage joins/aggregation | Raw facts → joined rows → user features; lineage | D / Ch5 |
| 12 | Feature Engineering: Purchase Behavior | Recency, purchase ratio, cycle alignment, recent streak; order age | Worked user–product example + one formula | D + F / Ch5 |
| 13 | Feature Engineering: Product Relationships | Co-purchase pairs, weighted edge, affinity, topology PageRank; all 10 actual ranker features grouped | Small graph + feature dictionary summary | F + D / Ch5 |
| 14 | How Spark Processes Our Features | Window, pivot/unpivot, broadcast vs sort-merge, cache, pruning | Actual pivot table + physical plan; E03/E04 result later | D / Ch5 |
| 15 | Kafka and Streaming State | Key, partition, offsets, micro-batch, RocksDB; parse/DLQ | Event JSON + processing diagram | E / Ch6 |
| 16 | Event Time Is Not Processing Time | In-order, out-of-order, late, duplicate events; watermark trade-off | Timeline with event/arrival/processing clocks and measured watermark | E / Ch6 |
| 17 | Dynamic Trend Feature Engineering | Sliding long window, conditional short count, +1/-1, velocity + volume | Worked window example and trend score before/after | E / Ch6 |
| 18 | Reliable Outputs and Live Lakehouse | Dedup, checkpoint, immutable Mongo bundle, Iceberg append/delete/compact; scope guarantees | Data/state/publication lifecycle diagram; receipt if available | E + C / Ch4,6 |
| 19 | From Features to Recommendation | Candidate union → 10-feature LogisticRegression; hybrid model/graph/trend score | Two-stage diagram + final score equation | F / Ch7 |
| 20 | Adaptation and Serving Modes | Warm/cold/fallback; changed trending score; version/cutoff validation | Same-user score decomposition + mode table | F / Ch7 |
| 21 | Deployment and Operational Boundaries | Compose shared 4-core cluster vs Kubernetes local-mode Jobs; monitoring | Actual deployment topology and runtime proof/pending status | C / Ch8 |
| 22 | Experimental Results — Data and System | Correctness, join/pruning/cache, replay rate/watermark/recovery evidence | 2–3 charts with run metadata and claims limited to evidence | D + E / Ch8 |
| 23 | End-to-End Demo — Observe the Data Change | Same user before/after known event stream; warm/cold/fallback; show ranking response | API/CLI or Web Demo Console with live receipts | E + F / Ch6–8 |
| 24 | What Went Wrong and How We Fixed It | 2–3 actual technical challenges, approaches, solution, measurement | Guideline four-part lessons; add recovery evidence if available | E + all / Ch8 |
| 25 | Engineering Trade-offs and Limitations | Single node, synthetic time, state/freshness, deployment status, model evaluation | Trade-off table; minimal matched-cohort model metrics | C + all / Ch7–8 |
| 26 | Conclusion and Future Work | Data quality → features → event-time trend → adaptive serving; key learning | 3 takeaway statements; Q&A | A / Ch9 |

## 3. Core slide specifications

### Slide 07 — Temporal reconstruction vs replay pacing

Show `order_number`, `order_dow`, `order_hour_of_day`, `days_since_prior_order`, item/cart position. Draw two timelines: synthetic absolute event time from base date, scatter and cumulative gaps; producer wall-clock emission at different rates. Keep event timestamps fixed when changing replay speed. Explain monotonicity repair and seeded sampling. Label historical date/behavior limitations. Use `src/module1/generate.py`, `producer.py` and `config/pipeline.yaml`.

### Slide 09 — One architecture diagram, one vocabulary

```mermaid
flowchart LR
 A[CSV] --> M1[Module 1]
 M1 --> H[HDFS / Iceberg]
 H --> M2[Module 2: Batch KPIs / features]
 H --> M4[Module 4A/B: ALS / graph / ranker]
 M2 --> M4
 M1 --> K[Kafka]
 K --> M3[Module 3: event-time trends]
 K --> L[Iceberg live_events]
 M3 --> N[MongoDB]
 M2 --> N
 M4 --> N
 N --> S[Module 4C: hybrid]
 S --> V[FastAPI / technical inspector]
```

Use arrows for data, not control. No invented automatic feedback loop or per-user stream feature store. Kubernetes/Compose are deployment alternatives, not extra processing layers. See Ch4 for exact storage and lineage details.

### Slides 11–14 — Feature Engineering (largest teaching segment)

- Module 2: `order_count`, `purchase_count`, `unique_products`, `reorder_rate`, `avg_basket_size`. Join fact/dimensions; groupBy; pivot/unpivot department × hour; rolling 7-day department counts on synthetic date with declared scope. Iceberg prior-only `user_features` → Module 4 handoff.
- Actual ranker vector: `f_als_norm`, `f_graph_affinity`, `f_graph_pagerank`, `f_reorder_recency`, `f_purchase_ratio`, `f_cycle_alignment`, `f_recent_streak`, `f_item_reorder_prior`, `f_user_avg_basket`, `f_user_reorder_ratio`.
- Worked example: latest prior order 10; item bought in orders 2,5,9. Ages 8,5,1; recency raw = sum(0.5^(age/5)), then divide by user maximum. Purchase ratio uses number of orders, cycle score uses order gap, not days. Show actual or explicitly illustrative intermediate data and one hand-checked feature value.
- Graph: basket pairs → edge count → one-hop affinity; PageRank is topology-only (do not call it weighted PageRank). Show candidate union and feature joins. Spark plan: label physical operators and relate to measured result, not theory only.
- Data leakage guard: show prior-only features, internal holdout recomputed on training history, official train as evaluation truth. General replay feed may contain prior+train; hybrid accuracy evaluation requires eligible prior-only trend data and cutoff.

**Handoff:** D and F agree on the exact same feature names, grain, normalization, example and input data before creating slides.

### Slides 15–18 — Event time and dynamic features

| Parameter | Default | Live demo |
|---|---|---|
| Short / long windows | 30 / 120 minutes | 30 / 120 seconds |
| Slide | 5 minutes | 10 seconds |
| Watermark | 10 minutes | 30 seconds |
| Trigger | 10 seconds | 5 seconds |

- Use actual profile in the timeline, not mixed units. Count columns have legacy 30m/120m names even for seconds.
- Watermark is based on event-time progress. Explain allowable lateness, operator-specific dropping, state retention; show Spark progress or label diagram illustrative. DLQ is for invalid payloads, not every late event.
- `trending.py`: long sliding window by product with conditional short count, signed net count (+1 purchase, -1 cancel, floor 0), dedup by `event_id` within watermark. Ranking runs on static finalized micro-batch (`foreachBatch`).
- Actual trend formula: velocity = (C_short × L/S)/(C_long+1) × log1p(C_short); volume = log1p(C_long); max-normalize per window and combine weighted signals. Use current weight config / runtime override. Deterministic Top-K.
- Explain RocksDB state and checkpoint version. Immutable bundle publication has per-window guarantees, not blanket end-to-end exactly-once. Live Iceberg sync/maintenance is a separate path. Show what is actually retracted when a cancel is processed.

### Slides 19–20 — Model and adaptive serving

Keep ML theory brief. Implicit ALS + graph candidate features + popularity backfill → 10-feature vector → LogisticRegression ranker (`unified_logreg`). The serving field `als_score` can represent the ranker score; show active model version.

`FinalScore = alpha_eff × normalized_model + beta_eff × normalized_PageRank + gamma_eff × normalized_trend`.

Requested defaults (0.5, 0.2, 0.3); effective weights depend on available signals. Candidate union model/ALS + trend; graph score enriches candidate scoring. Warm hybrid, trend-unavailable fallback, cold_user_trend_only and no_candidates. Verify source readiness before classifying cold user.

**Do not say:** weights adapt to each user's activity frequency automatically, the model retrains in real time, or per-user features are incrementally updated from stream. These are not confirmed by current source. Present aggregate trend responsiveness as implemented and individual online adaptation as future work unless added with evidence.

### Slide 21 — Deployment truth boundary

Compose live stack: 2 Spark Standalone workers × 2 cores, 4 total; streaming reserves 2 cores, ad-hoc jobs compete for shared resources and are serialized where exclusive. Worker return does not automatically redistribute existing healthy executors.

Kubernetes implementation: run-scoped Minikube, local-mode Spark Jobs, HDFS/Kafka/Mongo, PVCs, resource/credential/network policies. `docs/kubernetes.md` explicitly marks runtime acceptance pending at review baseline. If final team run passes, show the real acceptance receipt. Otherwise show design + implementation + pending test. Never call Compose screenshots Kubernetes evidence.

### Slide 22 — Use real results, not invented benchmark bars

Candidate historical evidence (label HIST, dated; see ReportFlow Ch8 for details):

| Receipt | Example result | Boundary |
|---|---|---|
| `current-hardening-2026-10-03.json` | 33,819,106 interaction rows reconciled; 0 monotonic violations; pivot/unpivot totals equal | historical full-data run, not final deployment |
| same | Sort-merge 17.582s vs broadcast 2.304s median; cached reuse 0.088s vs uncached 2.110s (build 2.176s) | 2-core isolated Spark, 3 measured repetitions; not current Iceberg proof |
| `c8b-receipt.json` | 48/48 ACKed/consumed; 36 bundles; Top-1 product changed 1→2 | historical synthetic, no checkpoint restart or accuracy |

Prefer final RUN evidence E02–E09 over historical examples. Use separate panels for data correctness, batch performance and streaming state. Only compare matched workloads. Keep latency definitions and units visible. Historical C8A legacy lambda sweep is not current 5-arm alpha/beta/gamma ablation.

## 4. Demo script — 2 minutes within Part VI

### Before presentation (not on stage)

- [ ] Freeze source commit, dataset slice, profile, selected user, product IDs, model/graph versions, trend namespace and explicit as-of cutoff.
- [ ] Precompute batch features/model outputs; load valid serving sources. Validate `/health`, control-plane, cluster status and actual database readiness separately.
- [ ] Rehearse known bounded producer scenario, late/duplicate/poison handling, watermark advancement and complete trend bundle publication; confirm expected result and time.
- [ ] Prepare recorded screenshots/JSON/video of same scenario as fallback. Label recorded run as such. Use redacted logs and never display credentials.
- [ ] Verify same evidence between slides and report. Do not run an exclusive Spark benchmark, compaction or failover concurrently with the main demo.

### Main demo (fixed data and model versions)

| Time | Action | What to show |
|---|---|---|
| 0:00–0:20 | Query warm user before new events | existing model/graph version, trend window, Top-K and score components |
| 0:20–0:45 | Trigger known bounded scenario | Kafka dispatch, ACK/offset, event IDs/types; same selected namespace |
| 0:45–1:15 | Observe Spark stream progress | processed count, event-time watermark, state/DLQ metrics; finalized trend window |
| 1:15–1:45 | Query same user at later valid cutoff | new window ID, unchanged model version, changed ranking/scores; show actual change or explain no change |
| 1:45–2:00 | Query cold user / summarize | `cold_user_trend_only` if eligible; distinguish aggregate trend from individual online learning |

Finalized windows require watermark advancement; a 120s live window is not guaranteed to finish within two minutes. Use a rehearsed event-time-advancing scenario or pre-recorded evidence if live timing is unsuitable. Do not present a synthetic fixture UI as live Kafka/Spark proof.

### Technical views (no Streamlit)

- Existing Web Demo Console/FastAPI: Scenario B (stream trigger and metrics) and Scenario C (serving inspector). Scenario A can show precomputed batch/lakehouse artifacts. Use only what serves the story.
- Relevant paths in `docs/module4_demo_runbook.md`: `/api/v1/control-plane`, `/api/v1/cluster/status`, `/api/v1/stream/trigger`, `/api/v1/streaming/metrics?source_namespace=...`, `/api/v1/hybrid/serve/{user_id}`. Check exact HTTP method/request schema in source; don't invent requests.
- Alternate: Kafka consumer/producer receipts, Spark UI/progress JSONL, Mongo queries, `kubectl` inventory for verified K8s run, static Python charts. API query latency is not event-to-output latency.
- Recovery/compaction and high-load experiments: show measured evidence on slides or backup video, not risky live operations by default.

## 5. Lessons, results and Q&A

### Slide 24 — Choose two or three actual lessons

For each: **Problem → Approaches tried → Final solution and measured result → Takeaway**. Suggested themes: data correctness & leakage, join/cache trade-off, watermark/state & idempotent publication, shared cluster constraints. Choose based on team evidence, not hypothetical anecdotes. Report contains all 11 required categories.

### Backup slides (not counted in 20 minutes)

| Backup | Question answered | Owner |
|---|---|---|
| B01 | Full schema, raw validation and timestamp assumptions? | B |
| B02 | Full feature dictionary and calculation? | D/F |
| B03 | Why not use UDF/bucketing; what is actually implemented? | D |
| B04 | How do Spark physical plans, partition pruning and caching differ? | D |
| B05 | How does watermark influence state, output mode and latency? | E |
| B06 | Can you prove exactly-once / recovery? What are the limits? | E/C |
| B07 | How do Iceberg cancellation and compaction work? | C/E |
| B08 | ALS, ranker, graph, baselines and accuracy cohorts? | F |
| B09 | How is hybrid trend cutoff enforced; why warm/cold? | F |
| B10 | K8s manifests, PVCs, security, runtime acceptance? | C |
| B11 | Full evidence inventory, run profiles and experiment limitations? | All |
| B12 | Team contributions and references? | A |

## 6. Slide design system

- HUST Beamer template from course sources, 16:9, light academic style; verify available theme settings before editing. Use HUST red #B91C1C, navy #183153, white, slate #64748B. Batch blue #2563EB; streaming teal #0D9488; feature emphasis red; serving purple #7C3AED. Keep semantic colors consistent with report; not dependent on color alone.
- One message per slide. Prefer architecture/data transformations, small tables, timelines, plots and annotated plans over dense bullets. Aim for 2–4 key points, readable labels and short source footers.
- Slide patterns: (1) raw data → operation → output → implication, (2) problem → alternative → selected mechanism, (3) setup → measured result → limitation, (4) lesson in four boxes.
- Use full formulas only on key feature/trend/hybrid slides; put detailed code and derivations in backup. Cite repository paths and course/official/literature sources. Evidence footer: `[HIST/RUN] date | run ID | scope | config | source` (shortened, details in report). Clearly label illustrative tables and mock timelines.

## 7. Collaboration and handoff

Roles match ReportFlow.md; assign names after confirming team size.

| Role | Slide ownership | Deliverable to shared editor |
|---|---|---|
| A — narrative/editor | 1–4, 8, 26 | opening story, transitions, references, unified deck |
| B — ingestion | 5–7, support 8 | ERD, EDA, timestamp example, quality receipt |
| C — architecture/storage/ops | 9–10, 18, 21, 25 | architecture and deployment diagrams, Iceberg/K8s proof |
| D — batch features | 11–14, 22 | feature table, worked example, Spark plans/benchmarks |
| E — streaming | 15–18, 22–24 | event timeline, trend example, progress/late/recovery evidence, demo operator |
| F — model/serving | 12–13, 19–20, 23, 25 | graph/ranker diagram, score/modes, evaluation, demo query |

For shared slides, designate a single editor: D leads 12/14/22, F leads 13/19/20/23, E leads 18/24, C leads 21/25, A leads 8. Contributors send evidence, not competing slide versions. Each role provides 1–2 backup slides and a 30–60 second explanation of key design decisions.

### Definition of done

- [ ] Team assigns names and agrees on 20-minute target (adjust if instructor specifies otherwise).
- [ ] All diagrams use the same module boundaries, data direction and technology terms.
- [ ] Every core slide has claim, visual, evidence/source, spoken takeaway and transition.
- [ ] All numeric claims reconcile with report and common evidence manifest; HIST/RUN distinguished.
- [ ] Show actual feature set and the prior/holdout boundary; no invented per-user online adaptation.
- [ ] Confirm runtime status of Kubernetes, checkpoint restart, exactly-once scope and any pending benchmark.
- [ ] Demo ready with bounded scenario and recorded fallback; no UI-only presentation.
- [ ] Rehearse twice with timer; trim theory/related work first if too long, preserve feature/stream/results.
- [ ] Final editor freezes report/slide references and commit; all members can explain their part and adjacent handoff.

## 8. Final message to audience

> The value of our project is not only a recommendation list. It is the ability to turn validated historical transactions into reusable behavioral features, combine them with event-time product trends, and understand the correctness, performance and operational trade-offs of an end-to-end big-data pipeline.
