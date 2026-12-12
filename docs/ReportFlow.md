---
title: "Engineering a Trend-Aware Recommendation Pipeline"
subtitle: "Data contracts, distributed execution, event-time state and reproducible evidence"
author: "Instacart project team"
date: "Technical manuscript | source baseline e771fd5"
lang: en
abstract: |
  This project uses trend-aware grocery recommendation as a workload for studying big-data engineering. Historical transactions produce behavioral features, collaborative candidates and graph signals; Kafka events produce bounded event-time trends. The design addresses intermediate expansion, data movement, state recovery and coherent serving through bounded ingestion, candidate retrieval, physical-plan choices, watermarking, checkpoints and versioned publication. A new descriptive scan of 32.4 million prior interactions finds concentrated product demand and disproportionate graph work from large baskets. Retained historical full-data experiments report equal outputs with 7.63x join and 22.25x equivalent-filter median ratios in their recorded environment. A separate controlled stream demonstrates complete, immutable serving versions. The report distinguishes these measurements from current implementation and team-reported Kubernetes acceptance, and documents the remaining single-host, synthetic-time and external-commit boundaries.
---

# Reading guide

This report explains how a recommendation workload becomes a big-data systems problem. Purchase history supplies stable personal signals; an event stream supplies changing product demand. The engineering objective is to compute both economically, preserve their meaning through retries and delays, and serve a coherent result. Model quality is a workload correctness criterion alongside data conservation, bounded computation, recovery and freshness.

The companion presentation emphasizes the major decisions and observable results. This report supplies the mathematical definitions, implementation reasoning and smaller optimizations in a form that stands alone in print. The demonstration tests a few clear propositions through before/after evidence.

## How to read the evidence

**CODE** means a behavior was traced in the inspected source at `e771fd5`; it establishes implementation, not successful execution at every scale. **HIST** means a retained historical receipt, with its own environment and source revision. **DATA** means a new descriptive profile of the existing full cleaned prior dataset, with file hashes and key/count validation; it is not a distributed runtime measurement. **DERIVED** means arithmetic or a cost model calculated from stated inputs. **ILLUSTRATIVE** means a deliberately small teaching example. **TEAM-REPORTED** means the team described a completed run but its original receipt was unavailable among the inspected authoring materials.

The full-data batch measurements in Chapter 8 are historical October measurements. They are not a new benchmark of the current Iceberg pipeline or Kubernetes deployment. The team reported a successful Kubernetes fixture/acceptance run identified as `cafe20261216`; this report acknowledges that completion without inventing missing timing or scale measurements. Configuration values throughout describe the inspected baseline, not immutable constants; `config/pipeline.yaml` remains authoritative.

# 1. The problem determines the workload

## 1.1 Stable habits and changing demand

A grocery shopper may repeatedly buy a familiar product, buy related products together, and occasionally respond to a change in demand. These signals differ in timescale and computational cost. Personal frequency and recency require historical aggregation. Related-product signals require joins, collaborative filtering or a co-purchase graph. A short-term demand signal requires event-time state that keeps changing after the historical model has been built.

Let $H_{\leq t}$ denote historical interactions available at cutoff $t$, $E_{\leq w}$ the events represented in a finalized trend window ending at $w$, and $u$ a user. The serving task is

$$\operatorname{TopK}_{p\in C(u)} S(u,p\mid H_{\leq t},E_{\leq w}).$$

The candidate set $C(u)$ restricts expensive feature computation. The cutoffs $t$ and $w$ must remain visible because historical model age and stream freshness are different properties. A changing trend score changes the request-time result without retraining the historical model for each request.

## 1.2 Why this is a useful big-data workload

The retained public-data receipt contains 206,209 users, 49,688 products and 33,819,106 item interactions. A user-product Cartesian feature table would contain 10,246,112,792 pairs. That is a different workload from scanning 33.8 million facts. A large basket also creates quadratic graph expansion. Streaming introduces a third difficulty: the result depends on records that can arrive late, arrive twice or reverse an earlier purchase.

These observations motivate four engineering requirements:

1. Preserve data meaning through cleaning, synthesis and storage; make conservation and temporal invariants explicit.
2. Reduce bytes scanned, shuffled and materialized while keeping results equivalent.
3. Bound candidate, graph and streaming state costs; specify what happens outside those bounds.
4. Publish complete, identifiable generations and recover state without silently changing counts.

The project therefore evaluates systems behavior first. A functioning recommendation page alone cannot establish these properties.

## 1.3 Method choices and alternatives

| Approach | Signal supplied | Main engineering consequence |
|---|---|---|
| Personal frequency/recency | Repeated purchases | Distributed grouped history and temporal windows |
| Implicit ALS | Shared user-item structure | Iterative distributed computation, factor storage and candidate retrieval |
| Co-purchase graph | Relationships among products | Basket pair expansion, edge aggregation and PageRank staging |
| Logistic ranker | Combines candidate features | Leakage-safe training, feature consistency and model-pipeline persistence |
| Streaming trends | Recent aggregate demand | Offsets, event-time windows, bounded state and versioned publication |

These are complementary workload roles, not a claim that one algorithm universally wins. A batch-only design simplifies operations but cannot expose a new finalized trend until another batch run. A stream-only design would need to maintain or reconstruct the historical learning workload as well. The ALS workload follows the implicit-feedback framework described by Spark [1]. The implemented batch and streaming paths share a serving boundary. This Lambda-style separation makes the two clocks explicit, at the cost of coordinating two kinds of artifacts.

# 2. Data contracts before distributed processing

## 2.1 Grain, relationships and evaluation boundaries

The six public inputs describe orders, two item-level fact tables, products, aisles and departments. An order belongs to one user; an order-product row identifies an item in that basket. Product dimension keys connect facts to aisle and department labels. The order table also contains test orders without corresponding labeled item facts. A join must therefore state which order population it covers.

| Retained full-data quantity | Rows or entities |
|---|---:|
| Orders | 3,421,083 |
| Prior item facts | 32,434,489 |
| Official train item facts | 1,384,617 |
| Total labeled item interactions | 33,819,106 |
| Users / products | 206,209 / 49,688 |
| Aisles / departments | 134 / 21 |

Source: `docs/assets/current-hardening-2026-10-03.json` [HIST]. Entity counts describe the source scope; not every product must occur in every downstream aggregate. For example, that receipt published 49,677 batch product metrics, not 49,688.

Cleaning checks typed fields, required keys, ranges and references before writing the cleaned Parquet inputs. Orchestration checks all six Parquet footers and the synthesized event file before slow staging. Footer validity catches unreadable output; row, key and multiset checks address content. These are distinct tests.

Historical analytical features use prior interactions. Evaluation hides later orders and reconstructs history-dependent features and graphs from the permitted training history. The official train file remains a separate source split. It should not be casually mixed into a feature table just because its labels are available.

## 2.2 Reconstruct time honestly

The public source provides relative order sequence, day-of-week, hour and gaps between orders, rather than an original absolute event timestamp for every interaction. The generator therefore constructs deterministic absolute event times. Conceptually,

$$t_{u,o,i}=a_u+\sum_{j\leq o}g_{u,j}+h_{u,o}+\sum_{k\leq i}\delta_{u,o,k}+r_{u,o,i},$$

where $a_u$ is a seeded user anchor, $g$ represents order gaps, $h$ the hour alignment, $\delta$ within-order spacing, and $r$ the monotonicity repair. The formula describes the roles; the implementation resolves calendar alignment and repair explicitly. Entity-keyed random values make the result stable when processing batch sizes change.

This creates a reproducible temporal workload. It does not recover genuine historical dates, seasonality or real-world demand shocks. Producer replay speed is a separate wall-clock setting. Replaying an event file faster must not redefine its event timestamps.

## 2.3 Bound synthesis memory

The generator projects fact columns and reads Arrow batches, partitions temporary fact data by user batch, and expands only a bounded group of users at a time. An LRU limit bounds simultaneously open partition writers. A chronological merge produces the ordered event feed. Metadata such as orders and product mappings still has a driver-memory footprint, so this is a bounded-fact design rather than a claim that every input is streamed with constant memory.

```text
validate cleaned inputs
for each projected fact record batch:
    route rows to temporary user-batch partitions
    enforce the open-writer limit
for each user batch:
    join its facts with required order/product metadata
    generate deterministic timestamps and event rows
    write an ordered batch artifact
merge ordered artifacts into the event feed
verify counts, ordering and partition invariants
```

The controls in the inspected configuration are 65,536 fact rows per read batch, 2,000 users per expansion batch and 32 open fact writers. These bound different resources; a user limit would instead change dataset scope. Avoid confusing an implementation batch size with an experimental sample.

## 2.4 Conservation and leakage are first-class tests

The retained historical full-data receipt reports 33,819,106 rows at source, local and HDFS stages, matching fact-event multisets, valid partition membership and zero monotonicity violations. A historical pivot/unpivot check conserved all 32,434,489 prior interactions. Count equality alone would miss a dropped row compensated by a duplicate; multiset equality is stronger.

For learning, a valid split must reconstruct every feature that can see the held-out purchase. Fitting a scaler only on training examples is necessary, but insufficient if the graph, purchase counts or candidate histories already include the future order. The code rebuilds training-history inputs for the ranker. Any accuracy number in the final submission must identify the cohort, cutoff, candidate policy and source revision.

## 2.5 Use observed distributions to motivate feature design

A fresh local profile scans all 32,434,489 existing cleaned prior item rows, covering 3,214,874 prior baskets and 49,677 active products out of the 49,688-product catalog. It validates unique order-product keys across batch boundaries and reconciles basket counts with prior orders. It reads projected fact batches and maintains narrow numeric accumulators. It neither downloads data nor changes any pipeline service.

The source reorder indicator is true on 19,126,536 item rows, or 58.97%. This is an interaction-level reorder rate, not the fraction of users who repeat a purchase or the accuracy of a recommender. The median prior basket has 8 items, the mean is 10.09, the 95th percentile is 25, the 99th percentile is 35, and the maximum is 145. The median observed prior-order count per user is 9.

![Measured product concentration in all cleaned prior interactions [DATA]. The catalog includes zero-prior products; products are sorted by descending prior purchase count. The diagonal is an equal-purchases reference.](latex/figures/product-concentration.pdf){width=92%}

The top approximately 1% of catalog products account for 42.80% of prior purchases, the top 10% for 81.44%, and the top 20% for 90.98%. This motivates using popularity as one prior while retaining personal and relational signals for candidate coverage. It also highlights skew as a systems concern. The distribution alone establishes neither causal preference nor an accuracy benefit from the chosen model.

The reproducible analysis is `scripts/docs/profile_dataset.py`; its compact consumed receipt is `docs/assets/dataset-profile.json`. The receipt records every input's row count, size and SHA-256, the analysis-script hash, source commit, checks and aggregate distributions. Only prior data enters these distributions. Date synthesis and replay do not enter this analysis.

# 3. Feature design creates computational obligations

## 3.1 Start with an understandable user history

Consider an illustrative user with observed orders 1 through 10. Product A appears in orders 2, 5 and 9; product B appears in orders 9 and 10. Order age is $a=o_{\max}-o$. With the configured five-order half-life,

$$R_{u,p}=\sum_{o\in H_{u,p}}2^{-(o_{\max}-o)/5}.$$

A has raw score $2^{-8/5}+2^{-5/5}+2^{-1/5}\approx1.7004$; B has $2^{-1/5}+1\approx1.8706$. Dividing by the largest score for this user gives A approximately 0.909 and B 1.0. This example isolates recency. The final learned score can differ because it also uses frequency, cycle, graph and item signals.

A's purchase ratio is $3/10=0.3$. Its mean repeat gap is $(9-2)/(3-1)=3.5$ orders. With one order elapsed since its last purchase, its cycle-alignment score is $1-|1-3.5|/3.5\approx0.286$. Its recent-streak feature is $1/3$ because only order 9 belongs to the latest three orders. All values are illustrative calculations, not measured recommendation quality.

## 3.2 Retrieve candidates before computing detailed features

The configured union uses up to 35 history, 20 ALS, 15 graph and 20 popularity candidates per user. Duplicates collapse by user-product key. Thus the union has a simple ceiling of 90 candidates per user, or 18,558,810 pairs for 206,209 users before further eligibility changes. This is over 500 times smaller than the Cartesian feature space.

This ceiling applies to the candidate feature/ranking stage. It does not prove that every internal ALS recommendation operation has the same bound or cost. Candidate recall also limits achievable ranking recall: an item absent from the union cannot be recovered by a better ranker. The efficiency-quality trade-off should be stated explicitly.

## 3.3 Graph features need a separate cardinality analysis

Deduplicate basket products, form canonical unordered pairs and aggregate co-purchase counts into edges. A basket with $k$ distinct products creates

$$\binom{k}{2}=\frac{k(k-1)}2$$

pairs: 45 for $k=10$, but 4,950 for $k=100$. Filtering weak aggregated edges reduces the retained graph; it does not avoid the original pair expansion. Heavy baskets and skewed products remain important cost risks.

The graph contributes two different signals. Affinity weights a user's historical anchors by recency and edge strength. PageRank describes topology importance. They should not be presented as interchangeable personal preferences. The implementation repartitions edges before GraphFrames PageRank and stages wide intermediate relations through Parquet to shorten long execution lineages.

![Pair expansion by observed basket size [DATA + DERIVED]. Item shares are measured; pair shares apply k(k-1)/2 to validated distinct basket sizes. This is an intermediate-cardinality analysis, not a Spark runtime comparison.](latex/figures/basket-expansion.pdf){width=92%}

Across the full prior dataset, the basket sizes imply 238,428,378 unordered pair occurrences before product-pair aggregation, approximately 7.35 times the number of item facts. Baskets above 20 products are 9.44% of baskets and 25.33% of item rows, yet contribute 47.68% of pair occurrences. Pair occurrences count repeated co-purchases across baskets; they are not distinct edges or the retained graph after its weight threshold. This is why graph expansion deserves separate cost reasoning from an ordinary fact scan.

## 3.4 Learning and serving use different scopes

The ten-feature logistic ranker combines ALS, graph affinity, graph PageRank, recency, frequency, cycle, streak, item prior, basket size and user reorder ratio. Appendix A defines them. The inspected training configuration caps ranker training at 15,000 users; this is a training-cost choice, distinct from full-user feature generation and inference. It must accompany model claims.

A fitted Spark pipeline preserves assembly, scaling and classification together. Save/load validation checks assembler inputs, scaler statistics, classifier coefficients and intercept within a stated numerical tolerance, rather than promising byte-identical artifacts. Coefficient magnitude is a descriptive property of the fitted model and feature scaling, not a causal explanation of shopping behavior. The project does not need an extensive hyperparameter search to demonstrate the engineering workload.

## 3.5 Separate candidate coverage, classification and ranking validity

For a user $u$, let $Y_u$ be the products in the hidden later order. A retrieved candidate has label $y_{u,p}=1$ if $p\in Y_u$, otherwise zero. These zeros mean not observed in the held-out order; they do not establish permanent dislike. Stage-one coverage is $|C(u)\cap Y_u|/|Y_u|$. The code records a cohort-level candidate recall before interpreting the classifier.

Within the capped training cohort, the code reserves users with `user_id mod 4 = 0` for a deterministic validation fold, fits the entire scaling/classification pipeline on the remaining fold, and computes held-out ROC AUC. It then fits the final pipeline on the training dataset. This is distinct from rebuilding the historical inputs without each user's hidden order. The temporal split prevents future-history leakage; the user fold keeps the fitted classifier/scaler from evaluating on its own training examples.

For a recommendation list $L_u^K$, precision is $|L_u^K\cap Y_u|/K$ and recall is $|L_u^K\cap Y_u|/|Y_u|$, with an explicit empty-truth policy. NDCG discounts a relevant item by its rank and normalizes against the ideal list. ROC AUC over candidate labels and Top-K ranking quality answer different questions. Every comparison should use the same cohort, truth, candidate policy and cutoff, with source-availability behavior reported separately. No current numeric quality improvement is asserted without a matched retained evaluation.

# 4. Architecture follows the two clocks

\begin{figure}[ht]
\centering
\resizebox{\linewidth}{!}{\input{latex/figures/architecture.tex}}
\caption{Implemented logical roles [CODE]. Historical and event-time paths meet at a versioned serving boundary. Arrows show data dependencies, not a global transaction.}
\end{figure}

## 4.1 Storage responsibilities

HDFS provides distributed file storage within the deployment. Parquet supplies columnar files. Iceberg provides table metadata, snapshots and table-level commits on top of those files [4]. Temporary Parquet staging breaks Spark lineage; it is not a substitute name for a durable business table. MongoDB supplies indexed serving documents and active generation pointers. Kafka supplies the replayable event log and offset positions.

These roles should remain separate in the explanation. In particular, an Iceberg snapshot is not a streaming checkpoint, and a MongoDB pointer is not a Kafka offset. Ingestion creates/replaces the six Iceberg tables individually; there is no asserted transaction spanning all six tables.

## 4.2 Partition layout and distributed execution

Synthetic year, month and day columns support date-range partition filtering. Column projection reduces decoded bytes; partition predicates reduce selected files. Each has a different mechanism. A filter on a timestamp expression may preserve correct rows without exposing the same file-pruning opportunity as explicit partition-column predicates. Chapter 8 compares equivalent predicates, not unrelated full-scan and selective outputs.

Spark uses a driver to construct plans and executors to run partition tasks. Narrow transformations can stay within a partition. Joins and grouped aggregates may redistribute records, producing shuffle and stage boundaries. Partition count trades parallelism against task overhead and file count. It is therefore a workload/resource decision rather than an automatic synonym for scale.

## 4.3 Deployment and failure boundaries

The current Kubernetes design runs standalone Spark with worker pods, rather than a set of local-mode Spark Jobs. The full profile reserves four Spark cores in total, two cores per executor, 2,304 MiB executor memory, 1,536 MiB driver memory and 24 shuffle partitions. These are configured reservations, not measured RSS or proof of available physical capacity. Service, storage and streaming overhead must fit the actual host as well.

The canonical orchestration stages are `step_input`, `step_module1`, `step_module2`, `step_module4`, `step_replay`, and `step_hybrid`. They execute in a defined dependency order. Kubernetes reconciles pods and services; persistent volumes preserve selected data; NetworkPolicy limits communication; application checks establish useful outputs. A restarted pod can be ready while an application still needs to reconnect or recover state.

The team-reported `cafe20261216` fixture/acceptance run verified the six-stage workflow, checkpoint recovery, storage/network checks and cleanup. The original receipt was unavailable in the inspected authoring materials, so this report does not attach invented elapsed times or claim a multi-node capacity test. A single-host Minikube deployment demonstrates portability and integration, while sharing the same host's CPU, memory and failure domain.

## 4.4 Operational and security controls

The Kubernetes serving manifests disable automatic service-account token mounting, run the API as a non-root user and specify a read-only root filesystem. The network policy starts with default-deny ingress and egress, then allows named service paths and DNS. Effective isolation depends on a network plugin enforcing those policies; a YAML declaration alone is not runtime proof.

MongoDB bootstrap separates a database-scoped reader from the publisher's read/write identity. API readiness verifies the authenticated identity, read-only role and required serving indexes. These are traced controls in `deploy/k8s/base/` and `scripts/k8s/api_readiness.py`, not a claim that every development container has the same hardening. Source hashes, run identities and immutable versions contribute reproducibility and provenance. They do not establish encryption, regulatory compliance, a complete access audit or disaster recovery.

# 5. Batch efficiency from framework to SQL

## 5.1 Optimize movement before tuning algorithms

A grouped department metric first needs prior item facts, product-department keys and department labels. Reading every column, redistributing a wide relation and caching it indefinitely would inflate memory, network and recovery cost without changing the answer. The implementation projects narrow inputs, chooses an appropriate join strategy, aggregates with native Spark expressions and releases reused intermediates explicitly.

Spark documents caching, join hints and AQE as distinct tuning mechanisms [2]. Production execution enables adaptive query execution (AQE) and partition coalescing. A controlled join experiment disables AQE and automatic broadcast selection so that the two named physical strategies remain distinguishable. The experiment verifies the resulting join operators. A configuration key or SQL hint alone does not prove which physical plan actually ran.

## 5.2 Join experiment: same answer, different movement

The compared queries compute department counts and reorder totals from the same prior facts and dimensions. Their conceptual SQL is:

```sql
SELECT d.department_id, COUNT(*) AS purchases,
       SUM(f.reordered) AS reorders
FROM prior_facts f
JOIN products p ON f.product_id = p.product_id
JOIN departments d ON p.department_id = d.department_id
GROUP BY d.department_id;
```

The benchmark supplies either merge hints or broadcast hints on the small dimension relations. A sort-merge strategy can shuffle and sort join keys. A broadcast hash strategy distributes a small dimension to executors and probes it locally. Broadcast reduces fact-side movement when the dimension fits safely, while increasing replicated executor memory and broadcast setup cost. It is not a universal recommendation to broadcast every table.

The validator requires the expected physical join operators and reconciles the small aggregated output. Only the bounded department result reaches the driver. This distinguishes useful bounded collection from collecting an entire fact relation. A fast query with a different aggregate would fail the comparison.

## 5.3 Partition filtering: prove logical equivalence

The filter comparison selects the same seven-day range using two expressions:

```text
timestamp/date expression: event_date in [start, end)
partition expression: explicit year/month/day predicates for [start, end)
assert equal selected rows and aggregate checksums
inspect selected partitions and physical scan
```

Both arms perform a real scan aggregate, including sums, so a metadata-only row count cannot stand in for reading the data. The physical layout allows the partition expression to exclude unrelated daily files. The historical receipt selected 177,739 rows in both arms. Its separate full-scan timing covers another output scope and is excluded from the equivalent-filter speedup denominator.

Partitioning also creates costs. Fine partitions can create many tiny files and metadata operations. The receipt's 456 daily files describe that experiment, not a guarantee that future replay will maintain ideal file sizes. Compaction and snapshot retention address a different lifecycle stage from query predicate selection.

## 5.4 Cache only when reuse pays

A cache trades memory and materialization work for repeated reads. The benchmark reuses a narrow fact-dimension intermediate in `MEMORY_AND_DISK`, confirms an in-memory scan on reuse, and calls blocking unpersist after the experiment. Wide, long-lived DataFrames do not become safe merely by switching to an RDD with `DISK_ONLY`.

Let $U$ be one uncached result, $B$ cache materialization including the first result, and $R$ one later reuse. The simplified cost model is

$$T_{\mathrm{uncached}}(n)=nU,\qquad
T_{\mathrm{cache}}(n)=B+(n-1)R.$$

When $U>R$, the modeled break-even condition is

$$n>\frac{B-R}{U-R}.$$

The historical medians put the threshold just above one use, so the first integer benefit is two uses under these assumptions. The plotted curve is derived arithmetic; the team did not measure a fresh experiment for every plotted $n$. Cache eviction, memory pressure, competition and different downstream operations can change the result. Quoting only the 24-times reuse ratio hides the initial build cost.

## 5.5 Staging and resource discipline

A long graph or feature plan can retain expensive lineage and grow optimizer work. `stage_parquet()` writes and rereads a selected boundary, creating a materialized relation for the next stage. The cost is extra I/O and temporary storage. This is useful at carefully chosen wide boundaries, not after every transformation. Narrow shared intermediates may instead use bounded cache with clear ownership and unpersist.

Native aggregations, windows and expressions keep work visible to Spark's optimizer and avoid unnecessary Python row serialization. Pivot/unpivot demonstrates a reshaping operation with a conservation check. The assignment explicitly lists custom functions. This report distinguishes composed business aggregates from a registered custom UDAF, and does not claim a row UDF or UDAF implementation without source evidence. Appendix D records that literal requirement boundary.

Production resource choices and benchmark controls serve different purposes. More shuffle partitions can expose useful parallelism, but on a small host can also increase scheduling and I/O overhead. OS page cache remains a limitation of the historical repeated measurements even after Spark caches are cleared. One warm-up and three measured repetitions support a small controlled comparison, not an uncertainty-free general performance law.

# 6. Streaming correctness and bounded state

## 6.1 Events, clocks and ordering

An event identifies itself and supplies user, order, product, type and event time. Kafka append order and offsets describe the log; event time describes when the application says the action occurred; processing time describes when Spark handles it. An acknowledgement confirms broker acceptance, not completed window computation or serving visibility.

The general replay producer keys by user. Some dashboard-generated events are sent without that key, so universal per-user ordering must not be claimed for every path. The parser and invalid-event handling need consistent type/range semantics. Python and Spark coercion rules can differ, including boolean/number cases; a DLQ count alone does not prove every malformed shape follows the same route.

## 6.2 One windowed state, two demand signals

The streaming query deduplicates by event identity within its watermark horizon. It maintains a long sliding window and a conditional count for its short tail. This avoids independently joining two streaming aggregate relations to compute the score.

For product $p$ in a finalized window ending at $w$, let a purchase contribute $+1$ and a cancellation $-1$. Net short- and long-window counts are floored at zero:

$$C_s(p,w)=\max(0,\sum_{e\in[w-S,w)}\sigma_e),\qquad
C_l(p,w)=\max(0,\sum_{e\in[w-L,w)}\sigma_e).$$

These intervals use Spark's start-inclusive, end-exclusive window convention; boundary fixtures must also preserve timestamp precision. The ranking combines a regularized rate contrast with volume:

$$V=\frac{C_s(L/S)}{C_l+1}\log(1+C_s),\qquad Q=\log(1+C_l),$$
$$T(p,w)=\lambda\,\widehat V(p,w)+(1-\lambda)\,\widehat Q(p,w).$$

Hats denote per-window max normalization with zero-safe handling. The $+1$ denominator and logarithm reduce instability from sparse counts, while a deterministic product-id tie-break stabilizes equal scores. Finalized static micro-batches perform Top-K ranking in `foreachBatch`.

For illustration, with $L/S=4$, a product with $C_s=10,C_l=20$ has $V\approx4.567$; one with $C_s=2,C_l=20$ has $V\approx0.419$. They share long-window volume but differ in recent concentration. This illustrates the formula, not a measured demand event.

## 6.3 Watermarks trade completeness for bounded state

Spark defines watermarking and state cleanup in its Structured Streaming guide [3]. A watermark tracks event-time progress relative to a lateness allowance. It lets Spark retire old window and deduplication state. It is not a wall-clock promise that a result appears a fixed number of seconds after a button click. In append mode, a window becomes publishable only after the query observes sufficient event-time progress and processes the relevant micro-batches.

The live profile uses a 30-second short window, 120-second long window, 10-second slide, 30-second watermark allowance, five-second trigger and a 3,000-offset admission limit per trigger. The longer replay profile uses different windows. The legacy output field names containing `30m` and `120m` must not override the active configuration when interpreting the live demonstration.

State size depends on active keys, window overlap, deduplication horizon and arrival rate. Approximate window overlap is $L/\Delta$, where $\Delta$ is the slide; multiplying keys by overlap is a useful conceptual pressure estimate, not an exact RocksDB byte model. Watermark advancement can bound retained state, but key skew and stalled event time can still create pressure.

## 6.4 Separate admission control from capacity

`maxOffsetsPerTrigger` limits admitted Kafka offsets, smoothing batches at the cost of possible backlog. Producer target rate, acknowledged delivery rate, consumed rate and processed rate are different counters. If sustained ingress exceeds service capacity, lag grows even when no process crashes. A sound stress display therefore shows input/processing rates, Kafka backlog, batch duration, watermark and state metrics together.

An input cap does not by itself prove that the system sustains the configured producer rate. Likewise, a configured `full_rate` is not a new measured capacity result. The final presentation should show current receipt data if it exists, or explain the mechanism without a fabricated throughput number.

## 6.5 Recovery has several independent layers

A streaming checkpoint preserves query metadata, offsets and state needed to resume a compatible query. RocksDB is the configured state-store implementation; its local state and checkpointed state have different lifetimes. Kubernetes can restore process availability, while the application checkpoint supplies computational continuity. Both layers are useful, but they answer different questions.

The acceptance recovery check runs two phases with a persisted checkpoint, reconstructs a streaming query in the same Spark session and checks identity/path/input continuity. This is a meaningful stateful query recovery test. It is narrower than killing a driver pod, recovering an entire host or proving exactly-once effects in every external sink. The worker-pod probe checks replacement readiness and Spark registration, which alone cannot establish correct final application output.

For cancellations, the deterministic demo gives purchase and cancellation events the same logical event time and different event IDs. They then share window membership while remaining distinct actions. A cancellation at a substantially different event time can belong to different windows; this is not a universal retrospective transaction rollback. Deduplication outside the retained horizon is also a separate problem from replay within it.

# 7. Serving coherence and freshness

## 7.1 Publish complete generations

Serving should not read half of a newly written Top-K bundle. The publisher builds an immutable, identifiable version, validates its source pairing and completeness, then advances the active pointer. Readers capture the active identity, load its data, and recheck identity when necessary. Repeating publication of an already active version should preserve the version and rows.

This gives a practical publication boundary. It does not create a global transaction across Spark, Kafka, Iceberg and MongoDB. Source generation identity matters because two complete artifacts from different runs can still be incompatible. Freshness is therefore both age and compatibility, rather than the latest timestamp in isolation.

## 7.2 Incremental lakehouse writes have an explicit limitation

The live Iceberg sink reads a bounded Kafka offset range, merges deduplicated purchases, applies cancellations by order-product key and records the next offset as table metadata. Purchases, cancellations and the offset-property update are separate commits. A crash between them requires reasoning about idempotent replay; a blanket end-to-end exactly-once label would hide that boundary.

The current sink coalesces merge inputs to one partition. This makes the bounded demonstration write path simpler but limits parallel write throughput. It should be documented as a ceiling of the current path rather than promoted as a full-scale optimization. Table maintenance and snapshot retention also require an explicit storage lifecycle.

## 7.3 Request-time ranking reads live state

The serving function combines available model, graph and trend scores:

$$S(u,p)=\alpha' M(u,p)+\beta' G(u,p)+\gamma' T(p,w),$$

where effective weights reflect available source components. The configured default weights are 0.5, 0.2 and 0.3 before availability adjustment. The model score can come from the unified ranker; a field historically named `als_score` is not sufficient reason to call every model output raw ALS.

The request reads live MongoDB state and executes the hybrid ranking function. It does not retrain the historical model. A cold user has a different availability pattern from a warm user. Demonstration output should expose source identity, effective weights and current trend version so that a ranking change can be attributed to a real input change.

## 7.4 Keep experiments from corrupting each other's evidence

A launch lock closes control-plane admission races. Stress and checkpoint recovery exclude each other, returning a clear conflict when an incompatible run is active. Kafka send futures are awaited for broker acknowledgement. These are small but consequential measurement controls: without them, simultaneous scenarios or unconfirmed sends could make count reconciliation misleading.

The engine comparison also runs sequentially and reconciles results. Spark memory sampling includes driver and worker process footprints; Pandas is a single-process comparison. Sampling thresholds and deadlines do not provide a hard, perfectly simultaneous cgroup memory ceiling, and CPU entitlement remains a fairness consideration. Do not turn the existence of the dashboard experiment into a claimed measured Spark/Pandas speedup without its retained result artifact.

# 8. Results and what they establish

## 8.1 Experimental design

A useful comparison fixes the input, output semantics and resource scope before interpreting elapsed time. The batch receipt records one warm-up and three measured repetitions, reporting medians. It used Spark 3.5.5, Java 17, Python 3.10, 32 shuffle partitions and standalone Spark with two cores and one 1 GiB executor on an approximately 16 GiB Ubuntu host. Its source-code SHA-256 is recorded in the original JSON. The host memory is not the executor reservation.

The historical command contains retired overrides and is provenance, not a recommended command for the current code. Reproducing the current pipeline should use the current configuration and entrypoints, then retain a new receipt. The source baseline and the receipt baseline must not be silently conflated.

## 8.2 Data correctness before speed

The historical validation conserved all 33,819,106 interactions across source, local output and HDFS, including a matching event multiset. The prior-only analytics preserved the official train split and conserved 32,434,489 rows through pivot/unpivot. Join, filter and cache arms reported equal outputs. These checks support interpreting faster execution as a systems improvement rather than an accidental reduction in work.

## 8.3 Join and partition results

![Historical join comparison. Same department aggregate over the same prior facts. Bars show median elapsed seconds; labels are calculated from the retained receipt.](latex/figures/joins.pdf){width=92%}

The merge-join median was 17.582 s and the broadcast-hash median 2.304 s, a derived ratio of approximately 7.63. This supports broadcasting these small dimensions in that controlled workload. It does not predict arbitrary joins, larger dimensions, another host or the current whole-pipeline runtime.

![Historical equivalent-filter comparison. Both predicates selected 177,739 rows. The separate full-scan experiment is intentionally excluded.](latex/figures/pruning.pdf){width=92%}

The date-expression median was 1.6668 s and the partition-predicate median 0.07491 s, approximately 22.25 times apart. The mechanistic interpretation is reduced selected work through the physical layout. The speedup scope is this equivalent selective query, not all ingestion or all analytics.

## 8.4 Cache result and amortization

![Derived reuse cost from historical component medians. Curves are a cost model, not measured repeated-workload observations.](latex/figures/cache.pdf){width=92%}

Uncached execution took a median 2.1103 s, cache build plus first result 2.1756 s, and a later cached reuse 0.08809 s. Reuse alone is about 23.96 times faster, but one use pays the build cost. Under the model in Chapter 5, two uses cost approximately 4.221 s uncached versus 2.264 s with cache. Real memory contention or eviction can invalidate that estimate.

## 8.5 Controlled streaming publication evidence

The retained C8B receipt is a controlled synthetic demonstration on Spark `local[2]`, Kafka 3.7 and MongoDB 7.0, not the current standalone Kubernetes topology. It records 48 planned, acknowledged and consumed events, with zero invalid events and Kafka offsets 0 through 48. The 36 finalized bundle documents are output rows across windows, not another count of unique input events.

Window A exposed product 1 at rank one; window B exposed product 2. Each active serving version contained 20 rows. The pointer advanced, old version rows stayed immutable, and repeating B returned `already_active` with the same version and rows. The measured intervals from acknowledgement of the last watermark-advancing event to bundle visibility were 12.291 s and 7.329 s. They are two observations of this particular interval, not a latency distribution or a universal event-to-recommendation SLA.

The receipt did not exercise checkpoint restart, evaluate recommendation accuracy or benchmark production capacity. Its historical source tree was dirty, which limits exact reconstruction despite the retained source SHA and report hash. A later audit also found three anonymous Kafka volumes outside the original cleanup check; the original receipt remains unmodified. Keeping this correction visible is more credible than polishing away inconvenient evidence.

## 8.6 Evidence matrix

| Claim | Available basis | Interpretation |
|---|---|---|
| Current prior-data distributions | DATA profile with input hashes | Full cleaned prior scope; descriptive, not runtime |
| Full source-row conservation | HIST batch JSON | Full public-data transformation at its recorded revision |
| Join, pruning and reuse benefits | HIST batch JSON | Controlled query comparisons, not current end-to-end time |
| Complete immutable serving versions | HIST C8B JSON | Controlled two-window publication demonstration |
| Checkpoint continuity logic | CODE acceptance implementation | Query-level test scope; not a driver-pod crash benchmark |
| Kubernetes fixture/acceptance completed | TEAM-REPORTED `cafe20261216` | Keep the completed status; recover the receipt before quoting detailed metrics |
| Current live control room | CODE and affected tests | Implemented behavior; live demonstration should capture its own observed result |
| Current Spark/Pandas advantage | No retained current run inspected | No numeric speedup claim |
| Current model quality improvement | No matched current evaluation inspected | No accuracy-lift claim |

# 9. Demonstration as an observable experiment

The control room has three self-contained questions: batch efficiency, streaming resilience and serving freshness. The audience should know what would count as success before each action begins. A clean demonstration follows **baseline, controlled change, observation, interpretation**. The operator runbook is the root `README.md` Control Room section; this chapter selects the evidence to narrate rather than replacing operational instructions.

## 9.1 Batch efficiency

State the input and aggregate, then compare equivalent outputs before discussing elapsed time or memory. Show that engine execution is sequential and which processes the RSS covers. If a bounded input fits Pandas comfortably, a Pandas win is an informative outcome; distributing a small task adds overhead. If a run reaches its deadline or memory threshold, report that outcome and its sampling limitation instead of inventing a completed runtime.

The historical Spark physical-plan charts are explanatory evidence independent of the live engine comparison. Do not imply that an old broadcast experiment and a new Spark/Pandas run have identical controls.

## 9.2 Streaming resilience

Use the small deterministic purchase/cancel proof to establish expected count changes. Show acknowledged events, observed offsets, net counts and late/duplicate handling. In the checkpoint exercise, identify the persisted checkpoint and compare before/after state continuity. For stress, show rates, lag and state evolution rather than presenting a larger event counter as success. Run recovery and stress separately because their measurement assumptions conflict.

Watermark finalization may take multiple micro-batches. Explain the event-time condition while waiting. If a recording is used to keep the classroom narrative readable, label it as a recorded run with its source/configuration; the underlying behavior remains testable through the live interface.

## 9.3 Serving freshness

Keep the user, model and graph generation fixed. Capture the active trend bundle and score decomposition, inject the controlled events, wait for a finalized new bundle, then request the same user again. Compare version identity, component scores and ranking. A result change is attributable to fresh demand only when the relevant input generation actually changed. A graph click illustrates relationships but does not substitute for the freshness proof.

## 9.4 Stop at the conclusion each action supports

An acknowledged send proves broker acceptance. A finalized window proves a bounded event-time computation. A complete active bundle proves a publication condition. A changed recommendation demonstrates a serving response to changed inputs. None alone establishes production availability, a capacity limit or better ranking accuracy. The strongest demo connects these observations without overstating them.

# 10. Lessons and remaining boundaries

The assignment asks each lesson to state its problem, approaches, final solution and takeaway. The cases below follow that structure. Historical comparisons establish actual experimental outcomes. Conceptual alternatives are labeled as such; no debugging chronology is invented.

## 10.1 Lesson: bound computation at the expansion boundary

**Problem description.** An item-level fact table is only the first cardinality. Full user-product feature construction would create 10.25 billion pairs. The measured prior baskets imply 238.4 million raw graph-pair occurrences from 32.4 million item facts. Full fact expansion on the driver would also consume memory before distributed learning begins.

**Approaches tried or considered.** The implemented generator uses projected fact batches and bounded user expansion; the ranker uses a bounded candidate union; the graph stages selected wide relations. Fully materializing all facts and exhaustively building user-product features are cost-model alternatives, not retained before/after runtime experiments. A graph edge-weight threshold helps only after pair expansion.

**Final solution.** Bound reads, writer handles, user batches and candidate sources independently. Deduplicate basket keys and canonicalize pairs. Repartition graph edges before iteration and materialize selected lineage boundaries through Parquet. The new full-data profile quantifies the need: baskets above twenty items account for 25.33% of facts but 47.68% of pair occurrences. The candidate feature ceiling is 90 per user; it does not bound every internal ALS operation.

**Key takeaways.** Bound the stage where the work expands, rather than merely limiting the final output. State the remaining cost: candidate recall, heavy baskets, staging I/O and driver metadata. A Top-20 output alone says almost nothing about the cost of generating it.

## 10.2 Lesson: optimize a fixed question and account for setup costs

**Problem description.** A faster query can be misleading if it reads fewer logical records, returns another aggregate or omits cache construction. On a small host, extra task and shuffle work can dominate useful computation.

**Approaches tried or compared.** The retained historical experiment actually compares merge versus broadcast joins, equivalent date-expression versus partition predicates, and uncached execution versus cache construction and reuse. It controls physical strategy selection and validates outputs. The separate full scan is deliberately excluded from the selective-query ratio.

**Final solution.** Project narrow inputs, replicate suitably small dimensions, expose partition layout in predicates and cache only an intermediate with real reuse. Verify physical operators and result equivalence. Historical medians show 17.582 s versus 2.304 s for the join and 1.6668 s versus 0.07491 s for equivalent filters. The cache cost model counts its 2.1756 s build-plus-first-result before 0.08809 s reuses. Production AQE remains a separate adaptive execution choice.

**Key takeaways.** Pair every performance number with output semantics, physical work, resources and provenance. A build cost, replicated dimension or additional staging file belongs in the explanation. Historical controlled results establish a mechanism at their recorded scope, not the current whole-system speed.

## 10.3 Lesson: availability, continuity and visibility need separate checks

**Problem description.** A replacement pod can be healthy while streaming state is absent. A completed write can coexist with a partially visible serving generation. A broker acknowledgement can precede both window finalization and serving visibility.

**Approaches tried or considered.** The current source separates Kubernetes pod reconciliation, Spark checkpoint recovery and immutable serving publication. The retained C8B demonstration exercised two finalized serving versions and repeated publication. The checkpoint acceptance code exercises a query restart boundary. Treating a worker-pod deletion as an end-to-end correctness proof is a conceptual shortcut, not an experiment this report claims to have validated.

**Final solution.** Preserve compatible query state in checkpoints; inspect offsets and recovered counts; publish a complete identified bundle before advancing its active pointer; reject incompatible source pairs and conflicting demo actions. C8B retained twenty rows per serving version, preserved older rows and recognized a repeated version. The team separately reported completed Kubernetes fixture/acceptance integration. Original receipt availability and each test's failure scope remain explicit.

**Key takeaways.** Identify what state each layer owns. Kubernetes restores processes, checkpoints restore compatible computation, and version identity protects serving reads and retries. Separate Iceberg merges and offset-property commits remain a crash boundary; neither a checkpoint nor a pod replacement makes that boundary globally atomic.

\clearpage

## 10.4 Coverage of the eleven required lesson categories

| Assignment category | Project lesson / evidence | Boundary stated in this report |
|---|---|---|
| Data ingestion | Lesson 10.1; validation and bounded synthesis | One public source plus synthetic replay; no claim of heterogeneous enterprise ingestion |
| Spark processing | Lessons 10.1--10.2; joins, lineage, resources | Configured partitions need measured calibration |
| Stream processing | Lesson 10.3; event time, state and checkpoints | Finite lateness/dedup horizon and external-sink limits |
| Data storage | Chapters 4 and 7; Parquet, Iceberg and MongoDB roles | Per-table commits and small-file lifecycle |
| System integration | Lesson 10.3; readiness, source pairing and admission | No unverified circuit breaker or global transaction claim |
| Performance optimization | Lesson 10.2; retained equivalent-query comparisons | Historical environment and cache setup cost |
| Monitoring and debugging | Plans, rates, lag, state and source IDs | No claim of a full centralized alert/log platform |
| Scaling | Lesson 10.1; cardinality/resource planning | Single-host evidence; no multi-node capacity or autoscaling result |
| Data quality and testing | Chapter 2; key/count/multiset and split checks | Checks establish their named invariants, not arbitrary correctness |
| Security and governance | Section 4.4; policy, scoped roles and provenance | No verified encryption/compliance or enterprise audit claim |
| Fault tolerance | Lesson 10.3; checkpoint/PVC/publication layers | No demonstrated host-loss disaster recovery or HA |

The remaining boundaries are concrete: synthetic absolute time, a capped training cohort, graph skew, single-host contention, multi-commit lakehouse updates and a single-partition incremental merge input. A stronger deployment or guarantee should target a named missing property rather than add infrastructure for appearance.

\clearpage
\small

# Appendix A. Feature definitions and model contract

## A.1 Implicit ALS supplies a distributed learning workload

For observed purchase count $n_{u,p}$, the configured interaction strength is $r_{u,p}=1+\log(1+n_{u,p})$. In the implicit-feedback formulation, observed interaction indicates preference $q_{u,p}=1$ and its strength increases confidence $c_{u,p}=1+\alpha r_{u,p}$; missing interactions have zero preference and baseline confidence. A conceptual objective is

$$\min_{X,Y}\sum_{u,p}c_{u,p}(q_{u,p}-x_u^Ty_p)^2
+\lambda\bigl(\|X\|_F^2+\|Y\|_F^2\bigr).$$

Spark's blocked ALS implementation alternates user and item factor updates and applies its own regularization scaling [1]. The equation explains the confidence-weighted factorization rather than reproducing every optimizer detail. The inspected configuration uses rank 32, ten iterations, regularization 0.1 and confidence alpha 10. Factor storage, iterative communication and candidate retrieval contribute costs that remain even after detailed feature candidates are capped. Learned dot products are retrieval scores, not calibrated purchase probabilities.

## A.2 The feature vector and logistic model

Let $n_u$ be the latest observed order number, $N_u$ the number of distinct observed orders, $O_{u,p}$ the orders containing product $p$, $m=|O_{u,p}|$, $a=n_u-\max O_{u,p}$, and $h=5$ the configured recency half-life. Sparse/default cases follow the executable implementation; this dictionary explains the principal nonempty case.

| Feature | Definition and purpose |
|---|---|
| ALS normalized score | User-local min-max scaling over ALS candidates; equal-range case uses 0.5. Captures collaborative structure. |
| Graph affinity | Recency-weighted sum of $\log(1+\text{edge weight})$ over selected user anchors, normalized by the user's maximum. |
| Graph PageRank | Min-max normalized topology PageRank. A global graph signal rather than a personal preference. |
| Reorder recency | $\sum_{o\in O_{u,p}}2^{-(n_u-o)/h}$, divided by the user's maximum raw value. |
| Purchase ratio | $\min(1,m/\max(N_u,1))$ using distinct observed orders. |
| Cycle alignment | For $m>1$, let $g=(\max O-\min O)/(m-1)$; score $1-\min(1,|a-g|/\max(g,1))$. Singletons use $0.5e^{-a/5}$. |
| Recent streak | $\min(1,\#\{o\in O:n_u-o\leq2\}/3)$. |
| Item prior | $0.6\times$ item reorder rate plus $0.4\times$ normalized log purchase count. |
| Average basket size | User purchases divided by distinct observed orders. |
| User reorder ratio | Mean historical reorder indicator for that user. |

The Spark pipeline assembles the ten features, applies `StandardScaler` with mean centering and standard deviation scaling, then fits logistic regression. For transformed feature vector $z$, the model score is $\sigma(b+\theta^Tz)$, where $\sigma(x)=1/(1+e^{-x})$. Pipeline persistence preserves the fitted transformations with the classifier. Parameter round-trip checks use a tolerance. Avoid presenting coefficient magnitude as causal importance, or evaluating with future-derived histories.

\clearpage

# Appendix B. Optimization ledger

This ledger makes the small decisions visible without interrupting the main argument. A choice earns space because it protects a named resource or semantic property. CODE rows are implementation descriptions; performance requires corresponding measured evidence.

| Boundary | Choice in the inspected code | Benefit and cost / limit |
|---|---|---|
| Input validation | Parquet footers before staging | Fail before uploads; not a content proof alone |
| Fact ingestion | Projected Arrow reads | Lower fact-read memory; metadata still occupies memory |
| Synthesis | User-batch expansion | Bounds event expansion; large individual users remain relevant |
| Temporary output | Open-writer LRU | Bounds file handles; reopen/I/O overhead |
| Random synthesis | Entity-keyed deterministic seeds | Stable across batch sizes; time is synthetic |
| Event output | Chronological merge | Bounded expansion; temporary disk and merge work |
| Storage | Iceberg per-table commits | Snapshot identity; no six-table atomicity |
| Query input | Column projection | Less decoded/shuffled width; downstream needs must be known |
| Dimension joins | Broadcast small dimensions | Avoid fact-side redistribution; replicated memory cost |
| Join experiment | AQE off and plan checks | Isolates strategy; differs from adaptive production |
| Date access | Explicit partition predicates | File pruning; tiny-file/layout trade-off |
| Scan benchmark | Counts and value sums | Prevents metadata-only shortcut; adds real scan work |
| Reuse | Narrow `MEMORY_AND_DISK` cache | Avoid recomputation; build cost and eviction risk |
| Cache lifecycle | Blocking unpersist | Releases owned memory; synchronizes cleanup |
| Long lineage | Parquet stage boundaries | Shorter plans/restartable intermediates; extra I/O |
| Expressions | Native Spark operations | Optimizer visibility; not every problem fits built-ins |
| Reshape | Pivot/unpivot reconciliation | Detects lost volume; only covers checked invariants |
| Feature candidates | Bounded source union | Avoids full Cartesian feature table; recall ceiling |
| Training | Explicit user cohort cap | Bounded training cost; report cohort with metrics |
| Evaluation | Rebuild training-only history/graph | Avoids future leakage; additional computation |
| Model artifact | Persist full fitted pipeline | Consistent transforms; revision compatibility matters |
| Basket graph | Deduplicate canonical pairs | Avoid duplicate edges; quadratic raw pair expansion remains |
| PageRank | Repartition edges before iteration | Better distribution; partition count needs calibration |
| Kafka producer | Await send futures | Broker acceptance evidence; not sink completion |
| Stream admission | Offset cap per trigger | Bounds admitted work; can increase backlog |
| Stream state | One long window plus short tail | Avoids stream-stream aggregate join; shared-window semantics |
| Duplicates | Watermark-bounded event-ID dedup | Bounded identity state; not lifetime deduplication |
| State backend | RocksDB with checkpoint | Stateful continuity; disk/checkpoint costs |
| Cancellation | Signed counts with floor | Deterministic window adjustment; no universal rollback |
| Top-K output | Static finalized-batch ranking | Bounded serving rows; finalization delays freshness |
| Publication | Immutable version then pointer | Coherent reads/retry identity; no global transaction |
| Read coherence | Source identity/readiness checks | Prevents mixed generations; may defer serving |
| Live Iceberg | Bounded offset-range merges | Incremental updates; multi-commit recovery boundary |
| Merge input | `coalesce(1)` | Simpler bounded writer path; parallelism ceiling |
| Control plane | Locked admission and exclusion | Comparable runs; fewer concurrent demo scenarios |
| Engine benchmark | Sequential runs and RSS sampling | Clearer resource scope; sampling is not a hard memory cap |

\clearpage

# Appendix C. Course coverage and source map

## C.1 Concepts demonstrated

| Course concept | Where the project applies it | Where to explain it |
|---|---|---|
| Data quality and lifecycle | Contracts, source conservation, synthetic time | Chapter 2; report detail |
| HDFS and columnar storage | Distributed files, Parquet layout | Chapter 4; one slide diagram |
| Lakehouse tables | Iceberg snapshots/commits and incremental updates | Chapters 4 and 7 |
| Spark execution | Driver/tasks, shuffles, native expressions | Chapter 5; measured join chart |
| Advanced analytics | Windows, pivot/unpivot, grouped features | Chapters 3 and 5; report examples |
| Iterative computation | ALS and graph PageRank | Chapter 3; candidate/graph visual |
| Kafka | Broker ACK, offsets, replay and lag | Chapter 6; live evidence |
| Event-time processing | Watermarks, overlapping windows, late/duplicate events | Chapter 6; timeline |
| NoSQL serving | Indexed documents, immutable versions and active pointer | Chapter 7; publication visual |
| Batch/stream integration | Two clocks and compatible source generations | Chapters 4 and 7 |
| Kubernetes portability | Sequential Jobs, worker registration, PVC/policy checks | Chapter 4; honest scope statement |
| Reproducible evaluation | Equal outputs, resources, provenance and limits | Chapter 8; every result caption |

The course slide archive is a conceptual reference, not proof that every technology in its diagrams exists here. Relevant anchors are L09 Lambda/Kappa (roles and integration trade-offs), L10 Spark batch (partitions, stages and shuffles), L11 Structured Streaming (state, watermarks and append output), L13 Spark ML (training transformations and leakage), and L14 integration (operational boundaries and anti-patterns). The instructor's `flow.jpg` supplies the sequence introduction, related approaches, data, formulation, methods, results and conclusions. This manuscript follows that progression while linking each mechanism to its motivating problem.

## C.2 Reproducibility anchors

- `config/pipeline.yaml`: configuration source of truth.
- `src/module1/generate.py`: bounded synthesis and deterministic event-time construction.
- `src/module1/lakehouse_ingest.py`: per-table Iceberg ingestion.
- `src/common/spark.py`: Spark configuration and Parquet staging.
- `src/module2/analytics.py` and `src/module2/benchmarks.py`: prior-only analytics and controlled physical-plan comparisons.
- `src/module4/ranker.py` and the Module 4 graph/ALS code: feature definitions, training split and candidates.
- `src/module3/trending.py`: event-time counts and trend scoring.
- `src/module3/lakehouse_sink.py`: incremental sink boundaries.
- `src/module3/parse.py` and Module 3 configuration: executable event and state contracts.
- `src/module4/dashboard/`: live ranking, benchmark admission, recovery and publication inspection.
- `deploy/k8s/`, `scripts/k8s/`, and the root README: deployment and acceptance scope.
- `docs/assets/current-hardening-2026-10-03.json`: retained full-data batch evidence.
- `docs/assets/c8b-receipt.json`: retained controlled streaming evidence.

\clearpage

# Appendix D. Assignment coverage and proposal changes

## D.1 Read requirements without inventing completion

`Guidelines.md` requires an end-to-end Lambda or Kappa system, Spark, distributed storage, a message queue, NoSQL and Kubernetes/cloud deployment. Chapters 1--9 explain the implemented Lambda roles and their evidence. Chapter 10 follows the required lesson structure and maps all eleven categories. The following audit separates broad demonstrated skills from literal subrequirements that should not be silently assumed.

| Spark requirement group | Explained implementation | Qualification |
|---|---|---|
| Complex aggregations | Windows, pivot/unpivot, composed reorder and user metrics | A custom business aggregate is not automatically a registered UDAF |
| Advanced transformations | Multi-stage feature, graph and temporal plans | Native expressions are used; no custom row UDF is claimed here |
| Join operations | Broadcast/merge arms and multi-dimension joins | Plans and equal results checked in the historical experiment |
| Performance optimization | Pruning, cache amortization, staging and AQE | No bucket-layout benchmark is claimed |
| Streaming | Event-time windows, watermark, state, checkpoints and append output | Multiple output modes and universal sink exactly-once are not asserted |
| Advanced analytics | ALS, GraphFrames and logistic ranking | Current quality lift requires matched evaluation evidence |

Coverage is partial at the literal subitem level. Composed business aggregates and native expressions supply this workload's computation; a registered custom UDF/UDAF and a bucket-layout comparison are not claimed in the inspected evidence. The table distinguishes these mechanisms from the broader demonstrated categories. Scaling and security lessons likewise explain the implemented scope and limits without asserting production autoscaling or compliance.

## D.2 Preserve the proposal's intent, update its mechanisms

The proposal motivates stable preference plus recent demand, synthetic replay and an integrated pipeline. That rationale remains. Its detailed design is historical and should not override traced current callers.

| Earlier proposal detail | Current explanation |
|---|---|
| RNG reproduction tied to `batch_users` | Entity-keyed deterministic synthesis is invariant to processing batch size |
| Plain curated Parquet as the storage description | Iceberg table metadata on HDFS/Parquet, with separate temporary staging |
| Streamlit in the technology table | FastAPI and the existing three-tab web control room |
| Two-count trend blend | Volume-regularized velocity plus log volume in current scoring |
| Two-source ALS/trend score | Unified model, graph and trend with effective availability weights |
| Delete/upsert serving snapshot with partial-read caveat | Immutable complete serving versions and active identity checks |
| Small or top-product graph as a risk mitigation | Full-catalog design with explicit pair expansion, threshold and staging costs |
| Full-scan denominator for pruning | Equivalent selective predicates and reconciled output |
| Long technology-by-technology demo schedule | Three self-contained baseline/change/observation proofs |

The proposal's timeline, initial constants and example namespace are planning history. This report derives active behavior from code/configuration and labels runtime evidence separately. No proposed experiment becomes an achieved result merely by appearing in the proposal.

\clearpage

# References

The following primary references explain the framework mechanisms. Project source and retained receipts establish what this repository actually implements and measured; framework documentation does not substitute for those checks.

1. Apache Spark 3.5.5. [Collaborative Filtering](https://archive.apache.org/dist/spark/docs/3.5.5/ml-collaborative-filtering.html). Background for the implicit-feedback ALS workload in Chapters 1 and 3.
2. Apache Spark 3.5.5. [SQL Performance Tuning](https://archive.apache.org/dist/spark/docs/3.5.5/sql-performance-tuning.html). Join hints, caching and AQE concepts used in Chapter 5.
3. Apache Spark 3.5.5. [Structured Streaming Programming Guide](https://archive.apache.org/dist/spark/docs/3.5.5/structured-streaming-programming-guide.html). Event-time, watermark, state and recovery concepts used in Chapter 6. External sink behavior remains an application responsibility.
4. Apache Iceberg. [Table Specification](https://iceberg.apache.org/spec/). Table metadata, snapshots and commit concepts used in Chapters 4 and 7. No claim here depends on newer format features absent from the project.
5. IT4931 course materials supplied in `Slides.zip`: L09 Lambda/Kappa, L10 Spark Batch, L11 Structured Streaming, L13 Spark ML and L14 Lakehouse Integration. Course concepts and presentation scope are mapped in Appendix C.
6. Project primary evidence: `docs/assets/dataset-profile.json`, the October batch receipt, and C8B receipt, with classifications and limitations described in Chapters 2, 3 and 8.
