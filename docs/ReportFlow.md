---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
subtitle: "Distributed computation, event-time state and coherent serving"
author: "Instacart project team"
date: "Big Data Storage and Processing (IT4931)"
lang: en
abstract: |
  Grocery recommendation combines persistent household preferences with changing product demand. This project uses that combination to study a complete big-data pipeline. Historical transactions support behavioral features, implicit collaborative filtering and a co-purchase graph; a streaming layer maintains event-time demand; a serving layer combines compatible published results. The design controls candidate expansion, data movement, memory ownership and persistent state while preserving chronological evaluation boundaries. Analysis of 32.4 million prior interactions finds that 58.97% are reorders and that baskets containing more than 20 products account for 47.68% of raw graph-pair occurrences. Controlled full-data batch experiments produce equal answers with median join and selective-filter time ratios of 7.63 and 22.25. Separate streaming experiments examine versioned publication, duplicate handling, cancellation and replay. The system illustrates how application requirements lead to distributed design choices. Results are interpreted within their resource allocations, synthetic-time construction and single-host deployment scope.
---

# Introduction

## Recommendation as a systems problem

A household may buy the same milk each week, occasionally choose a related product, and respond to demand that changes during the day. These behaviors require different information. Purchase history describes relatively stable preferences. Recent events describe changes across the population. A useful recommendation combines both in a small, ordered product list.

Producing that list requires validation, joins, aggregation, feature construction and learning. Collaborative filtering introduces iterative computation. A basket graph expands item facts into pairs. Streaming computation retains information across arrivals, handles repeated and late records, and publishes results that readers must identify consistently. The engineering problem is to preserve the recommendation's meaning as these computations grow and fail independently.

The project adopts a Lambda architecture [@marz2015]. A batch layer constructs historical models and features; a speed layer maintains recent event-time trends; a serving layer combines complete, compatible generations. Recommendation quality supplies a correctness criterion for the workload. The principal systems objectives are efficient distributed processing, bounded intermediate work, recoverable state and attributable serving freshness.

\begin{figure}
\centering
\diagram{two-clocks}
\caption{Historical personalization and recent demand have independent update boundaries.}
\label{fig:clocks}
\end{figure}

## Questions and contributions

The study addresses three questions:

1. How can detailed feature construction and distributed execution be bounded while preserving the analytical question?
2. How can a stream preserve event semantics through disorder, duplication and interruption while controlling backlog and state?
3. How can serving incorporate fresh demand while keeping the historical model and selected source generations explicit?

The contributions are an integrated implementation of these boundaries, controlled comparisons of physical execution choices, and analysis connecting observed distributions to computational costs. The system includes distributed ingestion and storage, Spark analytics and learning, stateful Kafka processing, versioned NoSQL serving and single-host Kubernetes deployment.

The dataset is a substantial educational workload rather than evidence of an internet-scale production service. It exposes expansion, shuffle, memory, state and integration problems that also arise in larger systems. Each experiment therefore identifies its population, output invariant and resource allocation.

# Data and task formulation

## Relations, grain and evaluation population

The Instacart competition dataset contains orders, order-product facts and product dimensions [@instacart2017]. An item fact represents one product in one order. Order identifiers connect facts to users and order sequences; product identifiers connect them to catalog metadata. This grain determines uniqueness checks, aggregation keys and cancellation semantics.

\begingroup\small
\begin{longtable}{@{}p{0.30\linewidth}p{0.18\linewidth}p{0.44\linewidth}@{}}
\caption{Dataset population and roles.}\label{tab:data}\\
\toprule
\textbf{Relation or population} & \textbf{Size} & \textbf{Role}\\
\midrule
Users & 206,209 & Historical features and batch inference.\\
Orders & 3,421,083 & Ownership, sequence and relative timing.\\
Prior item facts & 32,434,489 & Features, model fitting and graph construction.\\
Official train facts & 1,384,617 & Held-out next-basket evaluation.\\
Products & 49,688 & Candidate catalog and product dimensions.\\
Aisles / departments & 134 / 21 & Small dimension relations.\\
Users with labels & 131,209 & Final evaluation population.\\
\bottomrule
\end{longtable}
\endgroup

The combined fact population contains 33,819,106 interactions. Historical recommendation features use prior facts. The official train basket supplies final truth and is excluded from fitting. Competition test users have no supplied target basket and do not enter the accuracy denominator.

\begin{figure}
\centering
\diagram{data-contract}
\caption{Relational grain and key relationships. The history/target distinction is preserved across joins.}
\label{fig:grain}
\end{figure}

## Observed purchase distributions

A complete prior-fact scan validates order-product uniqueness and reconciles 3,214,874 baskets. Mean basket size is 10.09 products, the median 8, the 95th percentile 25 and the maximum 145. The median user has nine prior orders.

Reordered interactions account for 58.97% of prior facts. This interaction-level proportion describes repeat purchasing, not the proportion of repeating users or prediction accuracy. Demand is also concentrated: the most frequently purchased 1% of catalog products account for 42.80% of purchases; the leading 10% account for 81.44%.

\begin{figure}
\centering
\includegraphics[width=.92\linewidth]{latex/figures/product-concentration.pdf}
\caption{Cumulative purchase concentration in all prior facts, with products ordered by purchase count.}
\label{fig:concentration}
\end{figure}

These distributions explain why personal frequency is a strong baseline and global popularity produces a narrow set. Collaborative and graph signals provide additional candidate mechanisms. Their usefulness is evaluated alongside repeat-based methods rather than inferred from algorithmic complexity.

## Time reconstruction and replay

The source supplies order sequence, day-of-week, hour and gaps between orders, rather than a complete production event log. Deterministic synthesis constructs a timeline from a seeded user anchor and cumulative order gaps, then assigns within-order spacing. Timestamp repair preserves chronology and bounded expansion.

\begin{figure}
\centering
\diagram{time-construction}
\caption{Relative timing becomes a reproducible experimental timeline. Replay pacing changes arrival speed while preserving event timestamps.}
\label{fig:time}
\end{figure}

Synthetic calendar placement, arrival rate and injected disorder are experimental controls. Historical recency therefore uses order age where that is the observed quantity. The live demonstration records ingestion time separately from the event time that determines windows.

## Prediction and available information

For user \(u\), let \(H_u\) denote permitted history and \(Y_u\) the products in a later basket. The system returns an ordered list \(R_u^K\) of at most \(K\) products. Retrieval constructs candidates \(C(u)\), and detailed ranking is restricted to that set.

Internal learning hides the last eligible prior basket and constructs features from earlier prior history, \(H_u^{-}\). Final evaluation uses all prior history, \(H_u\), to predict the separate official train basket. Figure \ref{fig:split} distinguishes these temporal boundaries.

\begin{figure}
\centering
\diagram{temporal-split}
\caption{Temporal availability for internal learning and final evaluation. User-disjoint classifier validation adds a separate split within the learning cohort.}
\label{fig:split}
\end{figure}

Conservation and leakage checks precede model interpretation. Counts and keys are reconciled across stages. Target baskets are excluded from the histories used to construct behavioral features, graph edges, collaborative signals and item priors.

# Recommendation method

## Repeat behavior and recency

Let \(n_u\) be the latest observed order number, \(N_u\) the distinct observed orders, and \(O_{u,p}\) the orders containing product \(p\). Recency is

$$
r_{u,p}=\sum_{o\in O_{u,p}}2^{-(n_u-o)/h},\qquad
\widehat r_{u,p}=\frac{r_{u,p}}{\max_q r_{u,q}},\qquad h=5\text{ orders}.
$$

In an illustrative history ending at order 10, product A appears in orders 2, 5 and 9; B appears in orders 9 and 10. Their raw scores are approximately 1.7004 and 1.8706. B has the larger recency signal despite fewer purchases. A separate frequency feature preserves A's three appearances in ten orders.

\begin{figure}
\centering
\includegraphics[width=.92\linewidth]{latex/figures/recency.pdf}
\caption{Illustrative order-index decay. Dot area represents recency contribution; the half-life is five orders.}
\label{fig:recency}
\end{figure}

Cycle alignment compares the mean repeat gap with orders elapsed since the last purchase. Recent streak measures presence in the latest three order positions. These are complementary behavioral descriptions, not independent causal explanations.

## Collaborative and graph signals

Implicit ALS treats observed purchases as positive evidence with varying confidence [@hu2008]. With strength \(s_{u,p}\), preference \(b_{u,p}=\mathbf{1}[s_{u,p}>0]\) and confidence \(c_{u,p}=1+a_cs_{u,p}\), it minimizes

$$
\sum_{u,p}c_{u,p}(b_{u,p}-x_u^\top y_p)^2+
\lambda_{\mathrm{ALS}}\left(\sum_u\|x_u\|^2+\sum_p\|y_p\|^2\right).
$$

The configured strength is logarithmic in purchase count. An unobserved product is low-confidence absence rather than a recorded dislike.

The co-purchase graph assigns \(w_{p,q}\) equal to the number of baskets containing both products. Aggregated edges below weight two are removed. GraphFrames integrates relational processing and graph algorithms [@dave2016]. PageRank supplies a catalog topology signal, while personalized affinity uses recent anchors:

$$
g_{u,p}=\sum_{q\in A_u}\widehat r_{u,q}\log(1+w_{q,p}).
$$

Up to eight anchors and ten neighbors per anchor bound this traversal before the best graph candidates are retained. Affinity relates the user to products; PageRank describes global graph structure.

## Candidate retrieval bounds detailed work

The catalog implies about 10.25 billion possible user-product pairs. The candidate union instead contains at most 35 history, 20 ALS, 15 graph and 20 popularity candidates, deduplicated by user and product.

\begin{figure}
\centering
\diagram{candidates}
\caption{Retrieval limits detailed feature assembly to at most 90 products per user. This is a ranking-relation bound, not a bound on every internal ALS operation.}
\label{fig:candidates}
\end{figure}

Across 206,209 users, the upper bound is 18,558,810 pairs before deduplication reduces it further. Candidate recall is

$$
\operatorname{Recall}_{C}(u)=\frac{|C(u)\cap Y_u|}{|Y_u|}.
$$

It is evaluated separately because ranking cannot recover an omitted target. The candidate limit is consequently both a computational decision and a relevance constraint.

## Binary next-basket ranking

The internal candidate label is

$$
y_{u,p}=\mathbf{1}[p\in Y_u^{\mathrm{int}}].
$$

Zero means absence from the held-out basket. Ten features combine collaborative score, graph affinity, PageRank, recency, frequency, cycle alignment, recent streak, item prior, average basket size and user reorder ratio. Appendix \ref{sec:features} defines them.

Preprocessing and logistic classification are fitted together. For standardized vector \(z_{u,p}\),

$$
\widehat s_{u,p}=\sigma(b+\theta^\top z_{u,p}),\qquad
\sigma(v)=\frac{1}{1+e^{-v}}.
$$

Fitting uses binary cross-entropy with L2 regularization. The output is a candidate-conditioned model score; calibration as a purchase probability has not been established.

\begin{figure}
\centering
\diagram{training}
\caption{Internal learning rebuilds signals from permitted history and fits feature scaling and classification together.}
\label{fig:training}
\end{figure}

Classifier fitting is capped at 15,000 users to control cost. Approximately one quarter form a deterministic validation fold. The complete preprocessing/classifier pipeline is fitted on the remaining users and assessed by held-out ROC AUC, then refitted on the full capped cohort. This user split complements the chronological split.

## Batch inference and online ranking

Batch inference constructs historical features for the full user population and publishes personal Top-20 lists. The stored pipeline preserves feature order, fitted centering/scaling, coefficients and intercept. Numerical round-trip checks use tolerance \(10^{-6}\).

\begin{figure}
\centering
\diagram{inference}
\caption{Batch scoring and request-time computation have different responsibilities. Requests combine published lists through a bounded calculation.}
\label{fig:inference}
\end{figure}

At request time, personal Top-20 and finalized trend Top-20 yield at most 40 distinct candidates. Verified graph metadata supplies topology. The default serving score is

$$
S(u,p)=\alpha\widehat s_{u,p}+
\beta\widehat{\mathrm{PR}}_p+\gamma\widehat T_p,\qquad
(\alpha,\beta,\gamma)=(0.5,0.2,0.3).
$$

The weighted score expresses a serving policy rather than a probability. Deterministic ordering resolves ties. Requests calculate this result against current published state; learning and historical feature generation remain batch operations.

# System architecture and batch processing

The architecture in Figure \ref{fig:architecture} follows the distinct historical and event-time responsibilities. Batch outputs and finalized trend generations meet at request-time ranking. Storage, query continuity and serving visibility have separate persistent boundaries.

\begin{figure}
\centering
\diagram{architecture}
\caption{Lambda data flow: historical computation and recent event-time computation meet through compatible serving generations.}
\label{fig:architecture}
\end{figure}

## Bound ingestion memory before distributing work

The ingestion path projects required columns and reads facts in bounded batches. User batches bound synthesis; incremental Parquet writers avoid constructing the expanded fact table in driver memory. Bounded external merging supports feeds that require sorting, while an ordered feed uses its declared fast path.

All six cleaned Parquet footers and the synthesized event relation are checked before slow staging. Schema, key and conservation failures are therefore detected before distributed computation consumes corrupted input. Structural preflight complements deeper validation of the relations used by each stage.

## Reduce movement through physical planning

Spark SQL exposes relational expressions to optimization and distributed execution [@armbrust2015]. Small dimensions are projected before broadcast. Facts remain distributed, and only small summaries or bounded metadata are collected by the driver.

\begin{figure}
\centering
\diagram{join-plan}
\caption{Physical strategies for the same analytical join. Broadcasting a small dimension replaces fact redistribution with local probes.}
\label{fig:joinplan}
\end{figure}

For an unpartitioned fact relation of \(N\) rows and width \(w_F\), redistribution moves a volume proportional to \(Nw_F\), in addition to dimension work and sorting. Broadcasting a dimension of size \(D\) to \(P\) workers instead replicates approximately \(PD\). The strategy is advantageous when the replicated relation fits worker memory. Broadcast decisions therefore follow size and plan inspection.

Controlled comparisons disable competing automatic plan changes. Output reconciliation then confirms that the physical strategy changed while the analytical answer remained fixed.

## Align predicates with physical layout

Columnar storage reduces unnecessary column reads. Daily partitioning reduces file selection when a predicate exposes the partition field. The selective-filter experiment compares equivalent seven-day selections and reconciles row counts before measuring elapsed time.

The current historical store uses Iceberg tables backed by Parquet on HDFS. HDFS supplies distributed files; Parquet supplies columnar representation; Iceberg adds table metadata, snapshots and row-level transactions. These responsibilities are distinct. Historical Parquet measurements illustrate the layout mechanism, while current Iceberg behavior is evaluated in its own environment.

## Materialization and memory ownership

Long feature and graph lineages are broken by Parquet stages. Canonical live change rows are likewise materialized before merging into table state. A subsequent stage receives a concrete relation, and earlier intermediates can be released.

Narrow shared relations use memory-and-disk persistence with an identified owner. The owner releases them after the final consumer. Batch-only history and graph edges are released before serving publication; materialized recommendation outputs have their own lifecycle. This prevents publication from unnecessarily retaining the full learning workload.

Caching includes setup cost. Let \(U\) be an uncached use, \(B\) materialization plus the first result, and \(R\) a cached reuse. For \(n\) identical uses,

$$
C_{\mathrm{uncached}}(n)=nU,\qquad
C_{\mathrm{cached}}(n)=B+(n-1)R.
$$

The comparison includes \(B\), rather than presenting only a fast repeated read. Reuse and eviction determine whether persistence is worthwhile.

## Graph expansion and skew

A basket with \(k\) distinct products generates

$$
\binom{k}{2}=\frac{k(k-1)}2
$$

unordered pair occurrences. Ten products yield 45 pairs; 100 yield 4,950. Filtering aggregated edges reduces the retained graph but leaves this initial expansion.

\begin{figure}
\centering
\diagram{graph-cost}
\caption{Basket expansion precedes aggregation of repeated product pairs and filtering of weak edges.}
\label{fig:graphcost}
\end{figure}

\begin{figure}
\centering
\includegraphics[width=.92\linewidth]{latex/figures/basket-expansion.pdf}
\caption{Observed item-row shares and derived pair-occurrence shares, grouped by basket size.}
\label{fig:pairs}
\end{figure}

Prior baskets imply 238,428,378 pair occurrences, about 7.35 times the item-fact count. Baskets above 20 products constitute 9.44% of baskets and 25.33% of item rows, but generate 47.68% of pair occurrences. This concentration motivates narrow edge representations, deliberate edge partitioning and staging before iterative PageRank. The counts describe intermediate work, rather than distinct retained edges or processing time.

# Streaming correctness and persistent state

## Identity, validation and delivery

An action has an immutable event identity, an order/product business key, catalog attributes, event time and ingestion time. Numeric event time determines windows; the formatted timestamp supports validation and inspection. A purchase and its cancellation have distinct action identities.

A broker acknowledgement establishes Kafka acceptance. Processing, window completion and serving publication are later observations. Producers await delivery futures, and experiment counters distinguish requested records from confirmed acknowledgements.

The main stream and quarantine path use the same native Spark parser. A completed invalid batch range is rescanned through that parser; malformed rows are forwarded with source partition and offset. Quarantine sends require acknowledgements. Complete payloads remain in the dead-letter topic while telemetry retains bounded previews. Replay can redeliver a quarantine entry, whose source identity remains available for diagnosis.

## Event time and finalization

Structured Streaming combines incremental execution with event-time state [@armbrust2018]. Event identities are deduplicated within the configured watermark horizon. The watermark reflects observed event-time progress, rather than elapsed wall time.

\begin{figure}
\centering
\diagram{watermark}
\caption{A window becomes eligible for finalization when event-time progress passes its end. Query execution and publication must still complete.}
\label{fig:watermark}
\end{figure}

The live profile uses 30-second and 120-second horizons, a 10-second slide and a 30-second lateness allowance. Windows are start-inclusive and end-exclusive. Boundary fixtures preserve timestamp precision, including actions with the same logical time.

A startup primer establishes processed input, an initialized watermark and an initial trend publication before readiness. A late-event experiment rejects an uninitialized or incompatible clock, making its temporal categories meaningful.

## One windowed state, two demand signals

Let \(\sigma_e=1\) for purchase and \(-1\) for cancellation. For product \(p\), end \(w\), short horizon \(S\) and long horizon \(L\),

$$
C_s(p,w)=\max\left(0,\sum_{e\in[w-S,w)}\sigma_e\right),\qquad
C_l(p,w)=\max\left(0,\sum_{e\in[w-L,w)}\sigma_e\right).
$$

A long-window state with a conditional short-tail contribution supplies both counts. This avoids two independent stateful aggregations and their synchronization cost.

Recent concentration and volume are

$$
V(p,w)=\frac{C_s(p,w)(L/S)}{C_l(p,w)+1}\log(1+C_s(p,w)),
\qquad Q(p,w)=\log(1+C_l(p,w)),
$$
$$
T(p,w)=0.7\,\widehat V(p,w)+0.3\,\widehat Q(p,w),
$$

with normalization within a finalized window. At \(L/S=4\) and \(C_l=20\), short counts 10 and 2 give raw concentration scores about 4.567 and 0.419. Equal longer-term volume can therefore conceal different recent demand patterns.

\begin{figure}
\centering
\includegraphics[width=.92\linewidth]{latex/figures/demand-patterns.pdf}
\caption{Illustrative demand patterns with equal long-window totals and different short-window concentration.}
\label{fig:demand}
\end{figure}

Signed cancellation is a defined window operation. Same-time purchase/cancellation actions remain distinct through deduplication and cancel during aggregation. Quantities, amendments and repeated reversals require a richer transaction model.

## Admission and state solve different pressures

An offset cap limits input admitted per trigger. Watermarking and eviction control state retained across triggers. RocksDB reduces JVM heap pressure by managing state in native memory and on disk; native memory, disk capacity and I/O remain finite resources [@sparkguide].

\begin{figure}
\centering
\diagram{backpressure}
\caption{Admission controls backlog growth; watermark progress controls state retirement. Drainage and state removal are separate observations.}
\label{fig:backpressure}
\end{figure}

The cap of 3,000 offsets per five-second trigger gives a nominal admission ceiling near 600 records/s before processing delays. A planned 2,000-base-record/s burst deliberately exceeds it. This is an overload and catch-up experiment, rather than a sustained-throughput result at the producer's requested rate.

## Durable order-line state and replay

Explicit synchronization writes one terminal state per order/product key into Iceberg. A cancellation tombstone prevents late or replayed purchases from restoring the line. Timestamp and event identity determine selection among actions of the same type.

Complete broker fences include empty partitions. A table merge and its offset-property update are separate commits. Interruption between them can replay the input, and the idempotent merge converges to the defined line state. Topic recreation begins a new source lifetime and requires coordinated reset of its derived state.

Iceberg publishes atomic table snapshots. Compaction rewrites small files, while expiration bounds retained snapshots [@icebergwrites]. Maintenance uses a two-file minimum and retains at least five snapshots. It is explicit work, independent of Kafka acknowledgement.

## Recovery follows the state owner

The recovery protocol seeds identities, fences completed input, stops an explicitly owned stream, buffers replays and new identities, and restarts with the same checkpoint. It observes query identity, partition progress and the expected aggregate replay count.

\begin{figure}
\centering
\diagram{recovery}
\caption{Process availability, query-state continuity and serving visibility have separate recovery responsibilities.}
\label{fig:recovery}
\end{figure}

This verifies a particular continuity property. Complete state-key equality and all finalized product outputs require additional checks. Kubernetes process replacement, query checkpointing and serving publication are therefore treated separately.

# Serving coherence and deployment

## Publish complete generations

Model and graph outputs are published as complete generations. A serving result is prepared from compatible sources, validated and exposed by guarded pointer promotion. Earlier generations remain immutable.

\begin{figure}
\centering
\diagram{publication}
\caption{A complete generation becomes visible after validation. The result identifies the sources selected by the reader.}
\label{fig:publication}
\end{figure}

Calculation and visibility are separated: requests can read a complete generation while another is prepared. Source changes and stale promotion attempts are detected. This publication protocol does not create a transaction across Kafka, Iceberg and MongoDB; identities and replay rules connect those boundaries.

## Warm and cold users

A user with a published personal list receives the hybrid score. A user without that list receives trend-only recommendations when required sources are ready, with effective weights \((0,0,1)\). Missing infrastructure is distinguished from a valid cold-user case.

\begin{figure}
\centering
\diagram{user-freshness}
\caption{Fresh global demand can affect both user types while historical personalization remains fixed. Weight order is model, graph and trend.}
\label{fig:users}
\end{figure}

Live purchases affect global demand after processing, finalization and publication. They reach Iceberg through explicit synchronization. Personal factors, graph-derived history and personal rankings remain batch views. Warming a new user requires integrating live history and publishing a new batch generation; an unchanged historical rerun cannot provide that information.

## Ownership and observability

The control interface serializes experiments that can alter each other's input, stop a stream or compete for resources. Admission and launch are checked together. Producers participate because changing input can invalidate recovery and load observations.

Telemetry distinguishes acknowledgements, offsets, completed batches, watermark, state size, state removal and serving identity. Concurrent readers receive complete JSON reports through atomic replacement. These observations identify stages of progress rather than equating button completion with end-to-end success.

## Kubernetes within one physical host

The deployment runs Spark Standalone inside Kubernetes. HDFS, Kafka and MongoDB provide persistent services; Spark workers execute distributed work; six sequential jobs prepare, ingest, analyze, learn, replay and serve. The API is a separate serving component.

\begin{figure}
\centering
\diagram{kubernetes}
\caption{Eight steady application pods and sequential transient jobs share one four-core host. Persistent volumes preserve their assigned state.}
\label{fig:kubernetes}
\end{figure}

The deployment exercises resource specification, discovery, persistent volumes, network isolation, bounded jobs and teardown. The team completed a fixture/acceptance run; its detailed timings are not used in the quantitative analysis below. Additional pods on the same host would share its physical budget, so this topology establishes integration scope rather than multi-host scaling or high availability.

# Experimental methodology

## Populations and environments

Table \ref{tab:experiments} separates measurements and descriptive analyses with different purposes.

\begingroup\small
\begin{longtable}{@{}p{0.20\linewidth}p{0.42\linewidth}p{0.30\linewidth}@{}}
\caption{Experimental scope.}\label{tab:experiments}\\
\toprule
\textbf{Study} & \textbf{Inputs and environment} & \textbf{Observation}\\
\midrule
Controlled batch & Full public facts; daily Parquet layout; Spark 3.5.5, Java 17, Python 3.10; 16 GiB Ubuntu host; one 1 GiB, two-core executor; 32 shuffle partitions. & One warm-up, three measured repetitions; medians; matched outputs and inspected plans.\\
Prior-data profile & All 32,434,489 prior facts; projected batches with reconciled basket and key counts. & Purchase concentration, basket sizes and derived pair occurrences.\\
Ranking baselines & 131,209 users with nonempty official train truth; prior-only fitting and retrieval. & Ranking quality and catalog coverage; no runtime comparison.\\
Controlled publication & Spark local two-thread execution, Kafka 3.7, MongoDB 7; 48 planned events. & Consumption, version changes and two visibility observations.\\
Integrated deployment & Single-host standalone cluster and single-node Kubernetes fixture; separate batch/stream reservations. & Integration and bounded state/fault checks; no physical scale-out experiment.\\
\bottomrule
\end{longtable}
\endgroup

The batch results are historical measurements of the specified workload. The current integrated profile reserves four batch cores, two 2,304 MiB executors and a 1,536 MiB driver; streaming reserves two cores with 768 MiB executors. These current allocations are not substituted for the older benchmark's resource budget.

## Correctness gates and measurement

Output reconciliation precedes timing. Join alternatives must produce equal department aggregates. Selective predicates must return equal rows. Cache reuse must compute the same result as recomputation. Pivot/unpivot and storage handoffs must conserve their defined counts.

The dashboard engine experiment runs Pandas and Spark sequentially, reconciles aggregates, and samples memory under a common budget and deadline. Spark measurement includes driver process-tree RSS and whole-worker anonymous RSS, including worker overhead. Sampling can overshoot between observations. Execution order, CPU allocation and operating-system cache effects limit a single run's use as a general engine ranking.

The historical batch study retains medians, rather than individual samples sufficient for confidence intervals. Charts show those medians without invented error bars. The cache curve models additive cost from measured components.

## Learning metrics and sensitivity

Precision uses \(K\) as denominator, including lists shorter than \(K\). Recall includes all eligible target products. Evaluation rejects duplicate user/product keys, invalid identities and gaps in rank positions.

For binary relevance \(rel_{u,j}\), normalized discounted cumulative gain follows [@jarvelin2002]:

$$
\mathrm{NDCG@K}(u)=
\frac{\sum_{j=1}^{K}rel_{u,j}/\log_2(j+1)}
{\sum_{j=1}^{\min(K,|Y_u|)}1/\log_2(j+1)}.
$$

Metrics average users with nonempty truth. Catalog coverage counts distinct recommended products and is reported at the associated \(K\). Coverage across users is distinct from novelty for an individual user.

Offline hybrid sensitivity compares five weight settings using a prior-only global-frequency proxy for demand. That proxy protects the official target boundary but does not reproduce temporal streaming trends. The experiment concerns weight sensitivity rather than live freshness.

## Streaming interventions

A warm-up establishes the initial watermark and serving version. Each intervention captures a baseline so initialization records are excluded from its claimed effect.

The data-quality wave requests 600 base records and injects 60 duplicate copies, yielding 660 broker records. The cancellation wave pairs matching business identities and logical timestamps. Overload requests 12,000 base records with 240 duplicate copies, yielding 12,240 sends at a planned 2,000 base records/s. Confirmed acknowledgements and observed wire rate are distinct measurements.

Recovery seeds 20 unique identities, then buffers 20 replays and 500 new identities while the stream is stopped: 540 sends and 520 unique identities across both phases. Success requires the original query, partition fences and expected aggregate replay count. State eviction and finalized output are independent observations.

Serving freshness adds 1,000 product events from a generated warm-user cohort while model and graph generation remain fixed. A user's response is compared across finalized trend versions. A cold-user response illustrates global demand adaptation, rather than a purchase submitted for that selected user.

# Results

## Conservation and computational exposure

Historical batch records reconcile 33,819,106 interactions across source and staging. Pivot/unpivot preserves the prior total of 32,434,489. These invariants establish that compared execution paths represent the same workload.

Figures \ref{fig:concentration} and \ref{fig:pairs} show different concentrations. Popular products can create skew and narrow global recommendations. Large baskets create disproportionate graph work before aggregation. Each distribution therefore leads to a different engineering decision.

## Physical-plan comparisons

\begin{figure}
\centering
\includegraphics[width=.92\linewidth]{latex/figures/joins.pdf}
\caption{Controlled full-data join comparison. Medians of three repetitions after one warm-up; equal department aggregates.}
\label{fig:joinresults}
\end{figure}

Sort-merge took 17.582 seconds versus 2.304 seconds for broadcast-hash, a median ratio of 7.63. The result supports reducing movement when a small dimension can be replicated safely.

\begin{figure}
\centering
\includegraphics[width=.92\linewidth]{latex/figures/pruning.pdf}
\caption{Equivalent seven-day selection: both predicates return 177,739 rows.}
\label{fig:pruning}
\end{figure}

The date-expression predicate took 1.667 seconds versus 0.075 seconds for the partition predicate, a ratio of 22.25. A separate full scan answers a different question and is excluded from this selective baseline.

## Cache amortization

The uncached use was 2.1103 seconds. Materialization plus the first result took 2.1756 seconds; cached reuse took 0.0881 seconds. The reuse-only ratio is approximately 23.96.

\begin{figure}
\centering
\includegraphics[width=.92\linewidth]{latex/figures/cache.pdf}
\caption{Derived total-cost model. The lines represent repeated identical uses, rather than independently measured workloads at every point.}
\label{fig:cache}
\end{figure}

The smallest integer reuse count at which caching pays in this model is two. The conclusion assumes the result remains reusable without eviction or unrelated contention.

## Recommendation baselines

\begin{figure}
\centering
\includegraphics[width=.96\linewidth]{latex/figures/baselines.pdf}
\caption{Historical baselines on all 131,209 labeled users. Both quality and catalog coverage use \(K=10\); the coverage axis is logarithmic.}
\label{fig:baselines}
\end{figure}

NDCG@10 is 0.09788 for popularity, 0.13710 for ALS and 0.38676 for personal frequency. ALS improves on popularity by about 40.1% and expands coverage from 10 to 2,382 products. Personal frequency covers 34,881 products across users and is substantially stronger overall.

The result is consistent with repeat-heavy groceries. High population-wide catalog coverage does not establish individual discovery: different households can repeatedly buy different products. These baselines motivate repeat features alongside collaborative and graph candidates. They do not establish an unmeasured gain from the unified ranker.

## Publication and recovery scope

The separate controlled stream planned, acknowledged and consumed 48 events. It changed the active product and serving version while retaining the preceding generation. Repeating the same publication preserved identity and row count.

Two observations from the final watermark-advancing acknowledgement to bundle visibility were 12.29 and 7.33 seconds. They establish visibility in those cases, not a latency distribution or service-level guarantee.

Deterministic fixtures examine signed cancellation, duplicate handling, chronological learning and replay convergence. The recovery intervention observes checkpoint continuity through query identity, partition completion and aggregate replay suppression. These invariants are interpreted separately from host-loss recovery and sustained capacity.

# Engineering lessons and discussion

## Ingestion: preserve grain while bounding memory

**Problem.** Driver-wide expansion combines input, synthesis and sorting into one memory obligation. **Approaches.** Whole-table construction is convenient but makes peak memory depend on the entire workload. **Adopted solution.** Projected reads, bounded batches, incremental writers and explicit ordering separate the costs. **Takeaway.** A bounded stage must name what it bounds and preserve keys and counts across its output.

## Spark processing: control movement and lineage

**Problem.** Equivalent queries can create different exchanges, sorts and recomputation. **Approaches.** Changing executor counts alone leaves the physical cause unresolved. **Adopted solution.** Broadcast small dimensions, expose layout in predicates, partition edges deliberately and materialize long lineages. **Takeaway.** Plan inspection and answer reconciliation are essential companions to timing.

## Streaming: separate acceptance and completeness

**Problem.** An acknowledged event may remain unprocessed, be too late or wait in an open window. **Approaches.** Producer completion alone hides these distinctions. **Adopted solution.** Observe acknowledgements, offsets, batches, watermark and publication separately. **Takeaway.** A correctness statement needs an identity and a temporal boundary.

## Storage: assign representations distinct responsibilities

**Problem.** Files, snapshots and checkpoints preserve different state. **Approaches.** One generic persistence label obscures recovery. **Adopted solution.** Parquet stores columns; HDFS supplies distributed files; Iceberg publishes table snapshots; checkpoints preserve query continuity; MongoDB serves complete generations. **Takeaway.** Recovery requirements follow state ownership.

## Integration: publish compatible results

**Problem.** Independent source updates can expose a mixed model, graph and trend result. **Approaches.** Incremental replacement of serving rows exposes intermediate states. **Adopted solution.** Validate complete generations before guarded pointer promotion. **Takeaway.** Component availability is weaker than availability of a coherent answer.

## Performance: include setup and distributed cost

**Problem.** A cached read can conceal materialization; memory comparisons can omit executors. **Approaches.** Reuse-only ratios and single-process accounting exaggerate benefits. **Adopted solution.** Include the first result, reconcile outputs and declare the distributed footprint. **Takeaway.** A useful optimization improves a fixed question under a specified budget.

## Monitoring: observe transitions

**Problem.** Missing offsets can resemble zero lag, and a new process can conceal a new query. **Approaches.** A single green status cannot identify the failure. **Adopted solution.** Combine partition fences, query identity, progress, state removal and serving identity according to the experiment. **Takeaway.** Missing evidence remains missing rather than becoming default success.

## Scaling: distinguish parallelism and capacity

**Problem.** More pods on one host still share physical resources. **Approaches.** Pod-count scaling can demonstrate scheduling without increasing capacity. **Adopted solution.** Explicit reservations and serialized experiments protect the shared budget. **Takeaway.** Scaling claims require more physical resources or measured improvements in resource utilization.

## Quality: make invariants executable

**Problem.** Plausible results can contain duplicate ranks, leaked features or stale offsets. **Approaches.** Happy-path checks leave boundaries untested. **Adopted solution.** Test conserved counts, key uniqueness, chronological inputs, contiguous ranks, sparse partitions and replay order. **Takeaway.** Small fixtures isolate mechanisms that full-data measurements alone cannot diagnose.

## Governance: define the trust boundary

**Problem.** A control interface can change input and stop processing. **Approaches.** Treating all controls as read-only obscures ownership. **Adopted solution.** Mutation admission, read-only deployment modes, network policies and credential redaction restrict operational capability. **Takeaway.** Access must match the trust model. Public authentication, encryption and regulatory compliance require additional design beyond this private educational setup.

## Fault tolerance: verify the state that survives

**Problem.** Recreating a worker does not prove restored offsets, aggregates or serving visibility. **Approaches.** Process-kill demonstrations conflate availability and continuity. **Adopted solution.** Checkpoint experiments use input fences and replay identities; serving retains immutable generations; volumes preserve deployment state. **Takeaway.** An informative experiment names its interruption, persistent boundary and observed invariant.

## Limits and justified extensions

The main limits are synthetic time, single-host resources and incomplete statistical replication. Runtime comparisons apply to their recorded layouts and allocations. Ranking baselines and controlled streaming answer different questions and are not combined into a single end-to-end superiority claim.

The most useful extension is a governed path from accepted live order-line state into chronological batch history. It requires frozen cutoffs, cancellation handling, regenerated features/models and complete publication. Calibration becomes useful if probabilities are a product requirement. Multi-host resilience and sustained throughput need separate infrastructure and experiments. These extensions follow identified boundaries.

# Conclusion

The workload exposes three connected obligations. Retrieval and graph-cost analysis control expansion. Physical planning, layout and materialization reduce unnecessary movement and repeated computation. Event-time state, durable replay rules and versioned publication preserve meaning as components progress independently.

Measured batch comparisons show substantial gains from changing execution while preserving the answer. The data profile explains why repeat behavior and large baskets deserve attention. Streaming and deployment work demonstrate that acceptance, continuity and visibility need distinct observations. Together they establish a complete Lambda pipeline whose decisions can be understood and evaluated within explicit resource boundaries.

\clearpage
\appendix

# Feature definitions \label{sec:features}

Let \(m=|O_{u,p}|\), \(a=n_u-\max O_{u,p}\), and \(g=(\max O_{u,p}-\min O_{u,p})/(m-1)\) for repeated purchases. Table \ref{tab:features} defines the fitted vector.

\begingroup\small
\begin{longtable}{@{}p{0.25\linewidth}p{0.69\linewidth}@{}}
\caption{Feature definitions and interpretation.}\label{tab:features}\\
\toprule
\textbf{Feature} & \textbf{Definition}\\
\midrule
Collaborative score & User-local min-max normalization of retrieved ALS scores; equal-range case 0.5.\\
Graph affinity & Recency-weighted neighboring-edge evidence, divided by the user's maximum affinity.\\
PageRank & Catalog-wide min-max normalized PageRank.\\
Recency & \(\sum_{o\in O_{u,p}}2^{-(n_u-o)/5}\), divided by the user's maximum.\\
Purchase ratio & \(\min(1,m/\max(N_u,1))\).\\
Cycle alignment & For repeats, \(1-\min(1,|a-g|/\max(g,1))\); for a singleton, \(0.5e^{-a/5}\).\\
Recent streak & \(\min(1,|\{o\in O_{u,p}:n_u-o\leq2\}|/3)\).\\
Item prior & \(0.6\) times reorder rate plus \(0.4\) times normalized log purchase count.\\
Average basket size & Purchases divided by distinct observed orders.\\
User reorder ratio & Mean historical reorder indicator for that user.\\
\bottomrule
\end{longtable}
\endgroup

Missing candidate-specific signals use defined zero values. Feature order, centering and standard-deviation scaling are preserved with the classifier. Coefficient magnitudes depend on this representation and are descriptive rather than causal.

# Principal parameters

Table \ref{tab:parameters} identifies the integrated workload. The values are declared experimental choices rather than globally optimal settings.

\begingroup\small
\begin{longtable}{@{}p{0.25\linewidth}p{0.23\linewidth}p{0.44\linewidth}@{}}
\caption{Principal model and live-execution parameters.}\label{tab:parameters}\\
\toprule
\textbf{Component} & \textbf{Value} & \textbf{Purpose}\\
\midrule
Implicit ALS & Rank 32; 10 iterations & Collaborative candidates.\\
ALS regularization & 0.1; confidence scale 10 & Regularization and evidence weighting.\\
Graph & Minimum edge weight 2 & Repeated co-purchase relations.\\
PageRank & Reset 0.15; 10 iterations & Bounded topology computation.\\
Graph retrieval & 8 anchors; 10 neighbors & Bound user-specific expansion.\\
Candidate sources & 35 / 20 / 15 / 20 & History / ALS / graph / popularity.\\
Logistic ranker & 20 iterations; L2 0.05 & Binary candidate ranking.\\
Learning cohort & At most 15,000 users & Bound fitting independently of inference.\\
Recency & Half-life 5 orders & Order-age decay.\\
Online blend & 0.5 / 0.2 / 0.3 & Model / graph / trend.\\
Live windows & 30 / 120 s; slide 10 s & Concentration and volume.\\
Watermark & 30 s & Late-data and retirement policy.\\
Input admission & 3,000 offsets / 5 s & Nominal per-trigger cap.\\
Iceberg maintenance & Minimum 2 files; retain 5 snapshots & File and snapshot management.\\
\bottomrule
\end{longtable}
\endgroup

The five offline sensitivity settings are model-only \((1,0,0)\), model/graph \((0.7,0.3,0)\), default \((0.5,0.2,0.3)\), trend-weighted \((0.2,0.2,0.6)\), and trend-only \((0,0,1)\). Their demand input is the prior-frequency proxy.

# Detailed engineering choices

Table \ref{tab:choices} groups smaller decisions by computational obligation. It supplements the mechanisms in the main text.

\begingroup\small
\begin{longtable}{@{}p{0.25\linewidth}p{0.35\linewidth}p{0.32\linewidth}@{}}
\caption{Engineering choices and tradeoffs.}\label{tab:choices}\\
\toprule
\textbf{Obligation} & \textbf{Adopted choice} & \textbf{Tradeoff or scope}\\
\midrule
\endfirsthead
\toprule
\textbf{Obligation} & \textbf{Adopted choice} & \textbf{Tradeoff or scope}\\
\midrule
\endhead
Driver memory & Projected Arrow batches and bounded synthesis. & Bounds a stage, not every possible future distribution.\\
Replay ordering & Deterministic timestamps and bounded external merge. & Sorting incurs I/O when the fast path is unavailable.\\
Early failure & Footer/schema checks before staging. & Complements key and conservation validation.\\
Join traffic & Project dimensions before broadcast. & Replicated data must fit memory.\\
Selective scans & Expose partitions and push down columns. & Benefit depends on layout and selectivity.\\
Repeated work & Persist narrow shared relations; release ownership. & Include materialization and eviction costs.\\
Long lineage & Concrete Parquet stage boundaries. & Extra writes create reusable inputs.\\
Graph skew & Canonical pairs, aggregation and edge partitioning. & Filtering does not avoid raw expansion.\\
Feature volume & Bound candidates before feature joins. & Retrieval recall limits ranking recall.\\
Learning validity & Rebuild signals from permitted history. & Extra computation protects interpretation.\\
Model consistency & Store transforms with classifier. & Parameter checks do not establish calibration.\\
Input pressure & Offset caps and experiment admission. & Admission does not create capacity.\\
Malformed records & Shared native parser and quarantine. & Invalid ranges incur a bounded rescan.\\
Delivery evidence & Await broker acknowledgement. & Quarantine remains replayable.\\
Duplicate state & Event identity with watermark horizon. & Protection has a temporal limit.\\
State memory & RocksDB and watermark retirement. & Native memory, disk and I/O remain finite.\\
Incremental progress & Complete partition fences. & Recreated topics require state reset.\\
Cancellation & Durable terminal tombstones. & Quantities and repeated reversals need richer semantics.\\
Maintenance & Explicit compaction and expiration. & Consumes compute and limits retained history.\\
Serving & Complete generations and guarded promotion. & Cross-system commits remain separate.\\
Request cost & Bounded lists and indexed reads. & Personal learning remains a batch concern.\\
Cold users & Explicit trend-only behavior after readiness checks. & Global freshness differs from personal adaptation.\\
Measurements & Reconciled answers and declared memory scope. & One run cannot establish a universal ranking.\\
Observability & Separate offsets, batches, state and versions. & Missing observations cannot prove success.\\
Deployment & Reservations, volumes and network policies. & One host does not establish host-loss tolerance.\\
\bottomrule
\end{longtable}
\endgroup
