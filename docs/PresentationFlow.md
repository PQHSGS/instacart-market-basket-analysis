---
title: "Engineering a Trend-Aware Recommendation Pipeline"
subtitle: "From purchase history to bounded, recoverable and fresh computation"
author: "Instacart project team"
date: "Big Data Storage and Processing"
lang: en
aspectratio: 169
fontsize: 10pt
---

## One recommendation depends on two clocks

\begin{center}
\input{latex/figures/two-clocks.tex}
\end{center}

**Question:** How can we combine stable purchase habits with changing demand, while keeping computation and state under control?

::: notes
Opening: A grocery recommendation looks like a small output, perhaps twenty products. Behind it are two clocks. Historical behavior tells us what this shopper tends to buy. Recent events tell us which products are gaining demand. We use this application to study data engineering: how much work we create, what happens to late or repeated events, and which version a request actually reads.

Presenting strategy: This deck is the complete argument, not a fixed-duration script. First preserve the reasoning, then select slides for the allotted session. The audience PDF contains the visual argument; these English notes explain it. The report carries exact definitions, SQL, controls, the optimization ledger and caveats. The demo supplies before/after observations. Do not read report paragraphs from the slides.

The instructor's seven-part flow is preserved: motivation and alternatives, data and formulation, methods, results, conclusion. We interleave the problem and its solution where that makes the decision easier to follow. No infrastructure experiment is required to complete the narrative.
:::

## The output is small. The work behind it can expand.

| Source scope | Computational consequence |
|---|---|
| **33.8 million** interactions | Repeated scans, joins and aggregation |
| **206,209 users**, **49,688 products** | **10.25 billion** possible user-product pairs |
| A basket grows from 10 to 100 products | Pair expansion grows from **45 to 4,950** |
| Events arrive over time | State, duplicate handling and freshness |

\vspace{0.3em}

**Design goal:** Bound expanding work without changing the question being answered.

\sources{Source counts: retained October batch receipt. Pair counts: derived arithmetic. Event rate is synthetic/configured, not an observed public-data arrival rate.}

::: notes
Distinguish input volume from intermediate volume. Thirty-three million facts is not the same as ten billion user-product combinations. A basket graph has its own expansion even before ranking begins. A streaming query adds a temporal cost because it must remember records or aggregates across batches. These are the reasons for distributed design; a list of five V words would explain less.

The dataset fits on a machine with enough resources. Our claim is that it is a realistic workload for studying mechanisms, not that this project proves an internet-scale service. Later charts show precisely scoped experiments. Report Chapters 1 and 3 contain the arithmetic and limits.
:::

## Different signals justify different methods

| Signal we need | Method role | Engineering obligation |
|---|---|---|
| Repeated personal purchases | Frequency and recency | Grouped temporal history |
| Shared user-item structure | Implicit ALS | Iterative distributed computation |
| Related products | Co-purchase graph | Pair expansion and staged graph work |
| Combine candidate evidence | Logistic ranker | Leakage-safe features and model persistence |
| New aggregate demand | Streaming trend | Event time, state and versioned output |

**One serving result, with explicit historical and trend cutoffs.**

::: notes
This is the related-approaches discussion. Explain why each method exists before naming libraries. Popularity is simple but not personal. Personal history misses related products not yet purchased. ALS and the graph offer different candidate sources. The logistic ranker combines evidence, while trends provide a changing aggregate signal. We do not claim a universally best algorithm or present a hyperparameter contest.

The important choice is separating reusable historical computation from fresh event-time computation. This adds artifact coordination, which we must solve at serving time. It also avoids retraining a historical model for every request. The report includes the formulation and full feature dictionary.
:::

## Orders connect shoppers to products

\begin{center}
\resizebox{0.95\linewidth}{!}{\input{latex/figures/data-contract.tex}}
\end{center}

**Grain matters:** one order-product row is an item interaction, not a user or an order.

**Boundary matters:** prior history supplies features; later orders supply evaluation targets.

::: notes
Walk through one order, its owner and its item rows. Product attributes come from small dimensions. The order table contains orders without labeled item facts, so joining everything without stating the population can change the task. Explain prior versus official train and then chronological holdout. They are related concepts, not interchangeable labels.

Data quality checks include types, required keys, ranges and referential meaning. Before staging we inspect Parquet footers. For content we need stronger invariants. The historical receipt conserved all source interactions and matched fact-event multisets, which detects more than matching total counts. The report lists exact counts and checks.
:::

## Repetition and a long tail motivate complementary signals

![](latex/figures/product-concentration.pdf){width=87%}

**59.0% of prior item rows are reorders.** Personal history captures habits; global popularity alone concentrates exposure.

\sources{MEASURED DATA PROFILE: all 32,434,489 cleaned prior rows. Products sorted by purchase count. Descriptive evidence, not a recommendation-quality result.}

::: notes
This figure gives the feature design an empirical starting point. Fifty-nine percent of prior item interactions carry the source reorder flag, so repeated behavior is a substantial signal. At the same time, the distribution is highly concentrated: roughly one percent of the catalog accounts for 42.8 percent of prior purchases. The dashed diagonal is an equal-purchases reference, not an observed alternative dataset.

Popularity is useful as a prior and candidate source, but its concentration motivates adding personal and related-product signals. This does not prove the hybrid improves accuracy. The new profile scanned the existing full cleaned prior table in bounded batches, validated unique order-product keys and retained input hashes. It neither downloaded a dataset nor ran a distributed benchmark. The report has the exact scope and calculation.
:::

## Synthetic time makes replay reproducible

\begin{center}
\resizebox{0.96\linewidth}{!}{\input{latex/figures/time-construction.tex}}
\end{center}

**Event time stays fixed when replay speed changes.**

\sources{CODE: deterministic synthesis and bounded Arrow/user-batch processing. Absolute timestamps are synthetic. Historical receipt: zero monotonicity violations.}

::: notes
The source has order sequence, gaps and hour information, but not original absolute item-event timestamps. We construct a reproducible time axis. Entity-keyed random choices keep it stable across processing batch sizes; calendar alignment and repair preserve ordering. This lets us test event-time processing, but it cannot establish authentic seasonal demand.

Then separate two independent controls. Changing the source time construction changes event semantics. Changing producer pacing changes wall-clock load. Faster replay should not accidentally make every event more recent. Internally we bound fact reads and expand user batches rather than concatenating all facts in Pandas. The report supplies pseudocode and remaining driver metadata costs.
:::

## A small history makes the features understandable

**Illustrative user: observed orders 1 through 10.**

| Product | Purchased in orders | Raw recency | Normalized recency |
|---|---|---:|---:|
| A | 2, 5, 9 | 1.7004 | 0.909 |
| B | 9, 10 | 1.8706 | 1.000 |

$$R_{u,p}=\sum_{o\in H_{u,p}}2^{-(10-o)/5}$$

A also has purchase ratio **0.30**, mean repeat gap **3.5 orders**, and recent streak **1/3**.

::: notes
Use the same imagined user throughout. Count order age rather than calendar days in this feature. Product A was purchased more often, while B was purchased more recently. That is why frequency and recency are separate. The half-life is five orders in the inspected configuration. User-local normalization makes the largest raw recency equal to one.

These values illustrate the implementation mathematics. They are not an accuracy result. The final model uses ten features, so this table does not predict the final ranking by itself. The report defines all ten and works through cycle alignment as well. This is enough detail for the audience to understand the feature design before seeing its computational cost.
:::

## Candidate retrieval bounds detailed feature work

\begin{center}
\resizebox{0.96\linewidth}{!}{\input{latex/figures/candidates.tex}}
\end{center}

**At most 90 candidates per user before deduplication:** 18.56 million pairs across the source user population, instead of 10.25 billion Cartesian pairs.

\sources{DERIVED from configured source caps. This bounds feature/ranking candidates, not every internal ALS operation. Candidate recall remains a quality ceiling.}

::: notes
Explain the union, then the deduplication. The reduction matters because every remaining pair may require history, graph and model features. The displayed ceiling is simple arithmetic from current source caps. Overlap usually reduces the union, but we do not claim a measured observed cardinality without a receipt.

The engineering trade-off is recall: a ranker cannot select a product it never receives. We prioritize a bounded, explainable workload rather than an exhaustive Cartesian table. Internal ALS candidate retrieval has its own complexity, so this cap must not be used to claim the whole system is ninety times users. The report separates training scope, inference scope and retrieval scope.
:::

## Graph expansion needs a different kind of bound

\begin{center}
\resizebox{0.90\linewidth}{!}{\input{latex/figures/graph-cost.tex}}
\end{center}

**Engineering response:** canonical pairs, edge aggregation, deliberate partitioning and Parquet stage boundaries before iterative graph work.

\sources{CODE plus illustrative basket sizes. A minimum edge weight reduces the retained graph after expansion.}

::: notes
A basket becomes a clique of co-purchase pairs. Removing duplicate products within a basket and canonicalizing pairs avoids redundant edges, but the quadratic expansion remains. Filtering low-weight edges after aggregation cannot retroactively remove the cost of producing those pairs.

The graph provides affinity to a user's anchors and a separate topology PageRank. We repartition before iterative work and materialize selected wide stages through Parquet to avoid an unwieldy lineage. This costs I/O; it should not be repeated after every transformation. The report makes that trade-off explicit instead of describing staging as free acceleration.
:::

## Large baskets contribute disproportionate graph work

![](latex/figures/basket-expansion.pdf){width=87%}

**Baskets above 20 items:** 25.3% of item rows, but **47.7% of pair occurrences**.

\sources{DERIVED from the full measured prior-basket profile using k(k-1)/2. Total: 238.4 million pair occurrences before edge aggregation, not distinct graph edges or measured Spark runtime.}

::: notes
The preceding formula now has a dataset-specific consequence. Baskets with more than twenty products are only 9.44 percent of prior baskets. They contain about a quarter of the item rows, yet generate almost half of the raw pair occurrences. Overall, the 32.4 million prior item rows imply 238.4 million unordered pair occurrences before product-pair aggregation.

These are cardinalities derived from validated basket sizes, not a measured Spark self-join output or a count of distinct retained graph edges. This helps explain graph partitioning, staging and skew awareness without inventing a speedup. A post-aggregation minimum edge weight reduces the retained graph, while the cost of producing candidate pairs has already occurred.
:::

## Small dimensions change how facts move

\begin{center}
\resizebox{0.95\linewidth}{!}{\input{latex/figures/join-plan.tex}}
\end{center}

**Controlled comparison:** same projected inputs, same department aggregate, verified physical joins and equal outputs.

::: notes
Start from the question: we want purchases and reorder totals by department. We need a narrow fact input and small product/department keys. A sort-merge join may redistribute and sort keys. Broadcasting a genuinely small dimension lets executors probe it locally, reducing fact-side movement at the cost of replicated dimension memory.

Spark's production AQE may choose or change plans. For this experiment, strategy isolation requires AQE and automatic broadcast selection to be controlled and physical operators verified. A hint written in code is not evidence of the executed plan. Show the result only after this explanation. Exact SQL and validation live in Chapter 5.
:::

## Small dimension broadcasts reduced this join workload

![](latex/figures/joins.pdf){width=91%}

**Equal department results. Median elapsed time: 17.582 s versus 2.304 s (7.63x).**

\sources{HIST: 2026-10-03, Spark 3.5.5 standalone, 2 cores, one 1 GiB executor, 32 shuffle partitions. One warm-up, three measured repetitions. Earlier source revision.}

::: notes
Read the two bars as a controlled query result, not a general Spark promise. Both arms compute the same department aggregate from the same prior facts and dimensions. The historical medians are 17.582 and 2.304 seconds. The physical explanation is reduced movement of the large fact side when the dimensions fit.

The receipt is full public data, but from an earlier revision. It is not a current end-to-end Iceberg or Kubernetes benchmark. There are only three measured repetitions in the compact receipt and no retained per-trial uncertainty suitable for an invented error bar. Keep this scope visible even if it makes the result less dramatic.
:::

## Physical layout helps only when the predicate exposes it

![](latex/figures/pruning.pdf){width=91%}

**Same seven-day selection: 177,739 rows. Median elapsed time: 1.667 s versus 0.075 s (22.25x).**

\sources{HIST: same October batch environment. Compares equivalent date-expression and partition-column predicates. Full-scan timing has a different output scope.}

::: notes
The data is partitioned by synthetic calendar columns. Two predicates can return the same rows while exposing different opportunities to skip files. Both arms do real aggregate work; the benchmark does not let a metadata-only count become a fake scan.

The relevant denominator is the equivalent date-expression query, not the separate full-scan measurement. The report shows both the semantics and the physical design. Partitioning also creates metadata and small-file costs, which means finer is not always better. This single example connects a SQL choice to storage layout and task work.
:::

## Cache value depends on how many times we reuse it

![](latex/figures/cache.pdf){width=88%}

$$nU\quad\text{versus}\quad B+(n-1)R$$

\sources{DERIVED cost model from historical medians. Build includes the first result. Predicted benefit starts at two uses under these assumptions; eviction and contention can change it.}

::: notes
A cached reuse was fast, but there is no free first use. Uncached cost was about 2.110 seconds. Cache build plus first result cost 2.176 seconds, and later reuse cost 0.088 seconds. The lines calculate what repeated identical use would cost if those component medians remain applicable. They are not measurements of every repetition count on the axis.

This is the right place to explain memory ownership. Cache a narrow intermediate shared by real consumers, verify reuse and unpersist when done. For selected wide graph stages we choose Parquet materialization instead. The report records both mechanisms and their costs.
:::

## Late arrival makes time a correctness problem

\begin{center}
\resizebox{0.96\linewidth}{!}{\input{latex/figures/watermark.tex}}
\end{center}

**A window can finalize after event-time progress passes its end.** A button click and a Kafka ACK do not establish that condition.

\sources{ILLUSTRATIVE event-time timeline. Watermark progress, batch scheduling and serving publication add different delays.}

::: notes
Explain event time and arrival time using the diagram. One event can arrive later but still belong to the retained window. A duplicate event ID must not count twice within the deduplication horizon. Once state has been retired, the system no longer promises arbitrary historical correction.

Watermarks bound how long we retain state at the cost of accepting a finite lateness policy. They are not a sleep duration. In append mode, we need further event-time progress and query processing before a finalized result appears. This is why the demo shows the actual watermark rather than pretending a countdown proves readiness.
:::

## One stateful window supplies volume and recent concentration

$$V=\frac{C_s(L/S)}{C_l+1}\log(1+C_s),\qquad Q=\log(1+C_l)$$
$$T=\lambda\widehat V+(1-\lambda)\widehat Q$$

| Same long-window count: 20 | Short count | Raw velocity $V$ |
|---|---:|---:|
| Product gaining recent demand | 10 | 4.567 |
| Product with dispersed demand | 2 | 0.419 |

**Purchases contribute +1, cancellations -1; net counts floor at zero.**

\sources{ILLUSTRATIVE with L/S = 4. CODE: one long sliding aggregation with a conditional short tail, then static finalized-batch ranking.}

::: notes
The short signal compares recent concentration against the longer window; the log factor reduces the appeal of a one-event spike. The volume term retains broader support. Max normalization happens within the finalized window, then a deterministic tie-break stabilizes Top-K.

We compute the two counts inside one window state rather than joining two independently aggregated streaming relations. Cancellation events in the deterministic demo share logical event time with their purchases but have distinct IDs. That makes the net-count expectation clear. An arbitrary later cancellation is not a promise to roll back every earlier window. The report gives exact membership and limitations.
:::

## Bounded admission and bounded state solve different pressures

| Pressure | Mechanism | Evidence to watch |
|---|---|---|
| Incoming records outpace processing | Offset cap per trigger | Ingress, processing rate, Kafka lag |
| Keys/windows accumulate | Watermark and state eviction | Watermark, state rows/bytes, batch duration |
| Duplicate delivery | Event-ID deduplication horizon | Expected unique counts |
| Expensive work repeats | Checkpoint continuity | Query identity, offsets and before/after state |

**Live profile:** 30 s / 120 s windows, 10 s slide, 30 s lateness allowance.

::: notes
An admission cap keeps one batch from consuming an unbounded amount of input, but it can increase backlog. A watermark makes old state eligible for cleanup, but it cannot fix CPU starvation or a stalled event-time source. Different metrics reveal different pressures.

The live profile is intentionally short enough to observe. It does not redefine the longer replay configuration. We should not quote a configured replay rate as measured sustainable capacity. A useful stress demo shows whether lag stabilizes and state retires, together with batch durations and acknowledged counts. More events on a counter alone proves little.
:::

## Recovery belongs to the layer that owns the lost state

\begin{center}
\resizebox{0.96\linewidth}{!}{\input{latex/figures/recovery.tex}}
\end{center}

**Current acceptance:** recreate a query from its persisted checkpoint and verify continuity. Kubernetes pod replacement is a separate availability mechanism.

::: notes
This answers the earlier question about Kubernetes recovery. We keep Kubernetes because deployment, process replacement and storage isolation are useful. We keep checkpoint recovery because replacing a process alone does not restore its event-time state. They complement one another.

The existing acceptance check has two query phases in the same Spark session and checks persisted identity/path/input continuity. That is narrower than a driver-pod crash experiment. The worker-pod probe checks replacement readiness and registration, not final application correctness. We do not add worker-scaling experiments on a single VM merely for spectacle. The report and demo should name exactly which layer was exercised.
:::

## Versioned publication keeps reads coherent

\begin{center}
\resizebox{0.96\linewidth}{!}{\input{latex/figures/publication.tex}}
\end{center}

**Freshness needs both age and compatible source identity.**

\sources{CODE: immutable bundles, readiness checks and active-pointer validation. This is a serving boundary, not a cross-system transaction.}

::: notes
A reader should not see ten new rows and ten old rows because a publisher is halfway through writing. The system prepares an immutable generation, checks completeness and its source pairing, and then exposes the active pointer. Retries can identify an already active version. Readers inspect generation identity, not merely the newest timestamp.

The live lakehouse sink has separate data merges and offset-metadata commits, including a single-partition merge input. This limits its guarantee and throughput scope. We explain those details in the report rather than adding another crowded slide. The important audience conclusion is that publication coherence has an explicit boundary.
:::

## The components now have a reason to exist

\begin{center}
\resizebox{0.98\linewidth}{!}{\input{latex/figures/architecture.tex}}
\end{center}

**Batch artifacts and event-time trends meet at live request-time ranking.**

::: notes
Only now show the assembled architecture. The audience already knows the work each branch must do. Trace raw inputs to clean tables, distributed historical features/models, the Kafka event stream and window state, then MongoDB generations and request ranking.

Separate storage roles: HDFS stores files, Parquet is a columnar format, Iceberg manages table metadata and snapshots, Kafka retains the event log, and MongoDB serves indexed documents. A checkpoint is a different state artifact. Do not import Airflow, dbt or other components just because they appeared in the course reference architecture. This diagram describes the repository.
:::

## Kubernetes demonstrates deployment integration within one host

**Standalone Spark workers, services and persistent storage** support the six sequential pipeline stages.

| What to claim | Boundary to keep visible |
|---|---|
| Team-reported fixture and acceptance completed | Original receipt not available in inspected materials |
| Pod reconciliation, PVC and network-policy checks | Application state needs its own recovery proof |
| Portable containerized orchestration | Minikube shares one physical host and resource budget |

\sources{TEAM-REPORTED run: cafe20261216. CODE: current standalone-worker topology and acceptance checks. No multi-node speedup or high-availability claim.}

::: notes
This is a completed integration story, not a placeholder saying Kubernetes is pending. The team supplied the success account. We could not locate its original receipt among the inspected materials, so there are no invented completion times or claimed capacity numbers on the slide.

Explain why no new scaling experiment is necessary for this presentation. More worker pods on the same four-core VM share the same physical CPU and memory; that does not establish horizontal speedup. The useful lesson is clear separation between deployment portability, pod availability and application correctness. If the original receipt is recovered, attach it to the report evidence rather than rerunning the system merely for a number.
:::

## A controlled stream changed the active serving version

| Retained C8B observation | Result |
|---|---|
| Planned / broker-acknowledged / consumed | 48 / 48 / 48 events |
| Active window A / B top product | Product 1 / product 2 |
| Complete rows per active version | 20 |
| Repeat publication of B | Same version and rows |
| Last watermark-event ACK to bundle visibility | 12.291 s / 7.329 s |

\sources{HIST: controlled synthetic stream, Spark local[2], 2026-10-13, earlier dirty source tree. Two observations, not a latency distribution. No checkpoint restart or accuracy test in this receipt.}

::: notes
The historical receipt establishes a compact integration proof: the broker accepted the expected events, the query consumed them, the finalized trend changed, and the active serving version advanced coherently. The old rows remained immutable and republishing B returned the same version.

Read the latency label carefully. It begins at the last watermark-advancing event's acknowledgement and ends at bundle visibility. It is neither generic event-to-recommendation latency nor a production SLA. Thirty-six finalized bundle documents across windows are not thirty-six unique input events. The report preserves the historical cleanup caveat and dirty-tree provenance. Those limits are part of good evidence.
:::

## Demo A: compare the same computation

**Before:** identify input scope, aggregate and resource measurements.

**Action:** run the sequential engine comparison.

**Observe:** reconcile results, then compare elapsed time, completion status and sampled RSS.

**Explain:** distribution adds overhead; the outcome depends on input size and available resources.

::: notes
Operator route: use A, Batch efficiency. State the question before pressing Run. Keep input and result semantics visible. Spark RSS covers driver and worker processes; Pandas is a single process. The dashboard's sampling thresholds and deadlines are not hard, perfectly simultaneous cgroup caps. A timeout is a bounded-run outcome, not a completed runtime.

Do not announce a winner in advance. On a small bounded input Pandas may win. The historical join and pruning figures show different, precisely controlled Spark mechanisms and should not be conflated with this engine experiment. Detailed operations remain in the root README Control Room runbook. Capture the actual run's receipt if presenting a live result.
:::

## Demo B: preserve the expected state

**Before:** state the deterministic purchase/cancel expectation and checkpoint identity.

**Action:** run the correctness proof, then checkpoint recovery as a separate exercise.

**Observe:** acknowledged events, offsets, net counts, watermark and recovered state.

**Explain:** query-state continuity and process availability answer different questions.

::: notes
Operator route: use B, Streaming resilience. Use the small deterministic proof before rate-controlled stress. Explain duplicates and cancellation event-time membership. Acknowledge that finalized output requires watermark progress, rather than promising an immediate visual change.

Recovery and stress exclude each other because overlapping runs would invalidate the counts and baseline. The current dashboard returns a conflict if an incompatible scenario is active. If showing stress, interpret rates, backlog and state metrics together. This demo is an application-state exercise, not a cosmetic worker kill. A clearly labeled recording with its receipt can show a longer state-retirement sequence if classroom pacing later requires it.
:::

## Demo C: attribute a change to a fresh input

**Before:** fix one user and capture the model, graph and active trend generation.

**Action:** inject a controlled demand change and wait for a finalized new trend bundle.

**Observe:** request the same user; compare source IDs, component scores and ranking.

**Explain:** live ranking used new demand without retraining the historical model.

::: notes
Operator route: use C, Serving freshness. Keep one user throughout so the audience can attribute the result. Capture before and after source identities and effective weights. A top-ranked product changing is not enough if the model or user also changed. Conversely, a trend component can change without changing the final top product; show the score decomposition and explain why.

Do not make a model accuracy claim from this demonstration. It proves response to changing state. Graph exploration supports interpretability but is optional after the freshness proof. The report describes source readiness and cold-user behavior; the main demo should keep a single controlled path understandable.
:::

## Three lessons connect the whole system

1. **Bound work where it expands.** Facts, candidates, graph pairs and stream state need different controls.
2. **Keep the answer fixed when comparing speed.** Verify outputs, physical work and resource scope.
3. **Make state and versions explicit.** Checkpoints, snapshots and serving generations solve different problems.

**The recommendation workload makes these big-data decisions observable.**

::: notes
Close by returning to the original question. We built a route from stable purchase behavior and changing demand to a small served result. The key learning is how the work and state are bounded, measured and recovered. The report contains the smaller SQL and framework decisions, and the demo shows the boundaries in action.

The remaining limits are specific: synthetic absolute time, bounded ranker training cohort, graph skew, one-host contention, and multi-commit live lakehouse updates. State these when asked; they are not a generic future-work shopping list. Further work should be justified by a real missing guarantee or capacity requirement. Invite questions on the decisions and their evidence.
:::

## Backup: exact guarantees require exact boundaries

| Mechanism | Establishes | Does not alone establish |
|---|---|---|
| Broker ACK | Kafka accepted a record | Window finalized or recommendation changed |
| Iceberg snapshot | One table commit | Atomic update across all tables and offsets |
| Checkpoint restart | Compatible query-state continuity | Host-loss recovery or all-sink exactly-once |
| Active serving pointer | Chosen complete version | Global cross-system transaction |
| Pod replacement | Process availability | Correct recovered application output |

::: notes
Use only when the teacher probes a guarantee. The aim is precise engineering, not a blanket reliability slogan. The report Chapter 6 and Chapter 7 explain the crash boundaries and current limitations. Recovering a process, recovering computation and avoiding duplicate visible effects are separate obligations.
:::

## Backup: learning validity needs its own checks

- Rebuild history, graph and user features using training-only information.
- Fit and persist the full feature/scaler/classifier pipeline.
- Report the 15,000-user ranker training cap separately from inference scope.
- Evaluate matched cohorts and candidate policies before claiming accuracy lift.
- Candidate recall limits the ranker; coefficient size is not causal importance.

::: notes
This is sufficient basic ML discipline for a systems-focused project. We need realistic and valid learning work, but not exhaustive tuning. Historical evaluation from an older ranker must not be rebranded as the current unified model. The current authoring materials do not contain a matched current accuracy experiment, so the main deck makes no accuracy-lift claim.
:::

## Backup: where to find the smaller optimizations

| Report area | Examples |
|---|---|
| Data and preparation | Projected Arrow reads, bounded user batches, writer limits |
| Distributed batch | Narrow joins, plan checks, pruning, cache amortization |
| Graph and learning | Candidate caps, staged lineage, training-only histories |
| Streaming | Offset admission, dedup horizon, RocksDB, state retirement |
| Serving | Immutable versions, source pairing, admission locks |

**The report ledger records each choice, its purpose and its limit.**

::: notes
Do not read the optimization ledger aloud. Its purpose is to show the teacher that the project was optimized at several layers and to make those details available in print. The main presentation selects the decisions with the greatest explanatory value; the report provides the many smaller consequences and trade-offs.
:::
