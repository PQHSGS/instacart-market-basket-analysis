---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
subtitle: "Distributed computation, event-time state and coherent serving"
author: "Instacart project team"
date: "Big Data Storage and Processing (IT4931)"
lang: en
aspectratio: 169
fontsize: 10pt
---

## History and demand change on different clocks

\begin{center}
\diagram{two-clocks}
\end{center}

**Question:** How can a small recommendation remain personal, fresh and reproducible?

::: notes
A household has stable habits, but demand changes during the day. The recommendation needs both. We use this application to study three systems questions: how much work we create, what state must survive, and which result a request can safely read.
:::

## The grain determines what a row means

\begin{center}
\diagram{data-contract}
\end{center}

**Prior history builds features. The later official basket evaluates them.**

::: notes
One row is a product in an order, not a user. The order gives us ownership and sequence; the product gives us catalog metadata. We preserve that grain through joins and distinguish historical inputs from later labels. There are 206,209 historical users, but 131,209 have an official labeled target.
:::

## Repeat behavior and a long tail shape the task

\begin{center}
\includegraphics[width=.90\linewidth,height=.58\textheight,keepaspectratio]{latex/figures/product-concentration.pdf}
\end{center}

**58.97% of prior interactions are reorders.**

\sources{Full prior-data profile: 32,434,489 interactions. A descriptive distribution, not prediction accuracy.}

::: notes
The long tail and repeated household purchases point to complementary signals. Personal frequency captures habits; global popularity concentrates on a small catalog slice. Collaborative and graph methods contribute candidates, but their complexity does not make them automatically better.
:::

## Recency and frequency describe different behavior

\begin{center}
\includegraphics[width=\linewidth,height=.60\textheight,keepaspectratio]{latex/figures/recency.pdf}
\end{center}

A appears more often; **B has the larger recency score**.

\sources{Illustrative history ending at order 10. Half-life: five orders.}

::: notes
A occurs three times and B twice, but B's purchases are recent. The recency sum therefore favors B. We retain frequency separately rather than asking one feature to represent every aspect of the history. The report defines cycle alignment, streak and the remaining features.
:::

## Retrieval bounds the detailed ranking relation

\begin{center}
\diagram{candidates}
\end{center}

**At most 18.56 million feature pairs**, compared with 10.25 billion possible pairs.

\sources{Derived bounds for 206,209 users and 49,688 products. The Cartesian alternative is not executed.}

::: notes
We combine history, ALS, graph and popularity candidates before constructing detailed features. The union is at most ninety candidates per user, usually fewer after deduplication. This bounds the ranking relation; ALS still has its own internal cost. Candidate recall tells us what the second stage can possibly recover.
:::

## Every prediction has an information cutoff

\begin{center}
\diagram{temporal-split}
\end{center}

**Labels cannot enter their own feature history.**

::: notes
For internal learning, we hide the last eligible prior basket. For final evaluation, all prior baskets become permitted history and the official train basket remains the target. We also hold out users inside the learning cohort to validate classifier fitting. These are different protections.
:::

## Training combines permitted signals and a binary target

\begin{center}
\diagram{training}
\end{center}

**Fitting: up to 15,000 users. Validation: disjoint users.**

::: notes
The label is one when a retrieved product appears in the held-out basket and zero when it does not. We fit scaling and logistic regression together, validate, and then refit on the capped cohort. This is candidate-conditioned ranking; calibrated purchase probabilities have not been demonstrated.
:::

## Batch inference and request scoring have different scopes

\begin{center}
\diagram{inference}
\end{center}

\sources{Batch inference: 206,209 users. Official labeled evaluation: 131,209 users. Online candidate union: at most 40.}

::: notes
The batch pipeline scores historical candidates and publishes personal Top-20 lists. A request reads published personal and trend lists, checks their source versions and computes the hybrid answer. It does not run Spark learning again. This distinction keeps the request path small and its sources explicit.
:::

## Graph expansion occurs before weak edges disappear

\begin{center}
\diagram{graph-cost}
\end{center}

$$
k=10:\ 45\text{ pairs}\qquad k=100:\ 4,950\text{ pairs}
$$

\sources{Full prior baskets imply 238.4 million raw pair occurrences before edge aggregation; derived cardinality, not runtime.}

::: notes
Candidate retrieval does not solve this earlier expansion. Large baskets generate quadratically more pairs before we can aggregate and filter edges. We partition deliberately and materialize the graph stages before iterative work. The report's basket-size analysis shows where these occurrences concentrate.
:::

## Small dimensions change how facts move

\begin{center}
\diagram{join-plan}
\end{center}

**Compare equal answers before comparing elapsed time.**

::: notes
A sort-merge plan can redistribute and sort the fact relation. A broadcast plan replicates a small projected dimension and probes locally. The useful question is whether the dimension fits and whether the physical plan actually changed. Later results compare the same aggregate.
:::

## Arrival order and event time can disagree

\begin{center}
\diagram{watermark}
\end{center}

**Acknowledged, processed and finalized are different observations.**

::: notes
A late arrival is judged against event-time progress. Waiting on the wall clock alone cannot advance the watermark. This is why the live demonstration first establishes a usable watermark and why a successful producer request cannot stand in for a finalized window.
:::

## Equal totals can conceal different recent demand

\begin{center}
\includegraphics[width=\linewidth,height=.62\textheight,keepaspectratio]{latex/figures/demand-patterns.pdf}
\end{center}

**One windowed state supplies long volume and a short recent tail.**

\sources{Illustration: long horizon 120 s, short horizon 30 s. Raw concentration values follow the stated scoring formula.}

::: notes
Both products have twenty events over the long horizon. One concentrates ten in the recent tail; the other has only two. We combine normalized concentration and volume. A single stateful aggregation supplies both counts, avoiding synchronization between two independent windows.
:::

## Admission and state retirement solve different pressures

\begin{center}
\diagram{backpressure}
\end{center}

::: notes
The burst deliberately exceeds the nominal admission rate. Kafka retains the backlog; Spark catches up after production stops. RocksDB manages state, while watermark progress allows retirement. We observe lag drainage and state removal independently. Neither a producer's target rate nor a drained queue proves sustained capacity.
:::

## Recovery is specific to the state owner

\begin{center}
\diagram{recovery}
\end{center}

::: notes
Kubernetes restores a process and mounts storage. Spark checkpoints preserve compatible query offsets and state. Serving publication protects what readers see. Our checkpoint experiment fences input, replays identities and verifies the original query and expected suppression count. These layers require different evidence.
:::

## A complete generation becomes visible as a unit

\begin{center}
\diagram{publication}
\end{center}

**Build, validate, then promote the active pointer.**

::: notes
The serving boundary is completeness. We prepare a generation, validate compatible sources and expose it through a guarded pointer change. Older generations remain immutable. This protects a coherent read while the next result is being prepared, without pretending that all storage systems share one transaction.
:::

## Global freshness and personal adaptation are different

\begin{center}
\diagram{user-freshness}
\end{center}

::: notes
A cold user has no published personal list and uses trends with effective weights zero, zero, one. A warm user combines the frozen batch generation with fresh demand. Live purchases do not automatically enter training history. That integration and a new batch generation are required for personal adaptation.
:::

## The architecture now has a reason to exist

\begin{center}
\diagram{architecture}
\end{center}

::: notes
The components follow the obligations we have already seen. Distributed history supports batch work. Kafka preserves replayable input. Spark manages event-time computation and checkpoints. Iceberg versions table state; MongoDB publishes complete serving generations. Requests combine the two clocks through bounded live computation.
:::

## Kubernetes integrates deployment within one host

\begin{center}
\diagram{kubernetes}
\end{center}

\sources{Spark Standalone inside Kubernetes. Persistent data and checkpoints; namespace network policies. One host is the physical scaling boundary.}

::: notes
The six jobs run sequentially on the same host. We exercise service discovery, resource limits, persistent volumes, network isolation and teardown. The team completed fixture acceptance. Adding pods here would still share four physical cores, so we do not present it as a horizontal speedup benchmark.
:::

## Broadcasting reduced the controlled join workload

\begin{center}
\includegraphics[width=\linewidth,height=.59\textheight,keepaspectratio]{latex/figures/joins.pdf}
\end{center}

**Same aggregate: 17.582 s to 2.304 s (7.63x).**

\sources{Historical full-data Parquet experiment. One warm-up, three measured repetitions; medians. Spark 3.5.5; two cores; one 1 GiB executor.}

::: notes
The output is reconciled first. The broadcast alternative avoids movement and sorting that the sort-merge plan requires for this workload. The result is tied to a small dimension and the recorded allocation; it is not an end-to-end speedup of the complete recommendation pipeline.
:::

## A partition predicate exposed selective file reads

\begin{center}
\includegraphics[width=\linewidth,height=.59\textheight,keepaspectratio]{latex/figures/pruning.pdf}
\end{center}

**Same 177,739 rows: 1.667 s to 0.075 s (22.25x).**

\sources{Equivalent seven-day selections in the same controlled Parquet study; medians of three repetitions.}

::: notes
Both predicates answer the same question. The explicit partition field enables selective file choice. A full scan would have a different output scope and would be an invalid baseline for this ratio. Current Iceberg queries have a separate table and resource context.
:::

## Caching pays only after its setup cost

\begin{center}
\includegraphics[width=\linewidth,height=.56\textheight,keepaspectratio]{latex/figures/cache.pdf}
\end{center}

$$
nU\quad\text{versus}\quad B+(n-1)R
$$

**Predicted break-even: two identical uses.**

\sources{Derived additive model from measured medians. Build includes the first result; 23.96x concerns reuse only.}

::: notes
The first cached result is slightly more expensive than recomputation. Later uses are cheap. We therefore compare total cost, include materialization and explicitly release the result after its final consumer. These curves are derived, not independently measured at every plotted point.
:::

## Repeat behavior sets a demanding baseline

\begin{center}
\includegraphics[width=\linewidth,height=.59\textheight,keepaspectratio]{latex/figures/baselines.pdf}
\end{center}

**Frequency leads overall; ALS broadens popularity's reach.**

\sources{Historical evaluation: all 131,209 labeled users; prior-only fitting; quality and coverage both at K=10.}

::: notes
Personal frequency is strong because groceries repeat. ALS still improves on popularity by about forty percent in NDCG and reaches many more catalog items. Coverage across users is not the same as discovery for one user. These results motivate complementary signals but do not prove that the unified ranker beats frequency.
:::

## A controlled stream changed the visible generation

\begin{center}
\diagram{observed-publication}
\end{center}

**48 planned, acknowledged and consumed events.**

\sources{Separate local two-thread stream study. Two marker-ACK-to-visibility observations: 12.29 s and 7.33 s; no latency distribution inferred.}

::: notes
The active product and serving generation changed. The previous generation remained intact, and repeating the same publication preserved its identity. This gives direct evidence about visibility and idempotent publication. It is separate from checkpoint restart and throughput capacity.
:::

## Demo A: one computation, sequential engines

\begin{center}
\diagram{engine-demo}
\end{center}

**Observe equality, completion, elapsed time and distributed memory.**

::: notes
We identify the input and aggregation, then run the engines sequentially under the displayed resource budget. We reconcile the answer before interpreting time or memory. Spark includes driver and worker memory. A timeout is a result, not a hidden missing bar, and one demonstration cannot establish a universal winner.
:::

## Demo B: explicit identities and temporal expectations

\begin{center}
\diagram{quality-demo}
\end{center}

**An ACK count is checked against processing and window progress.**

::: notes
The quality wave contains six hundred base records plus sixty duplicate copies. We distinguish schema rejection, duplicate suppression and records behind the active watermark. The purchase/cancel wave uses distinct action identities and matched business keys and timestamps. Its signed contribution is separate from the time at which a window becomes visible.
:::

## Demo B: backlog and continuity need separate checks

\begin{center}
\diagram{load-recovery-demo}
\end{center}

::: notes
The overload wave produces twelve thousand base records plus two hundred and forty duplicate copies. We watch backlog and state removals independently. Recovery is a separate intervention: twenty seeds, twenty replays and five hundred new identities. The original query and expected replay suppression are the continuity checks.
:::

## Demo C: attribute freshness to a new trend generation

\begin{center}
\diagram{freshness-demo}
\end{center}

**Hold the user, model and graph fixed. Observe the finalized trend identity.**

::: notes
We capture the sources, add a thousand product events from the generated cohort and request the same user again after finalization. A changed trend generation gives us an attributable fresh input. The ranking may stay the same; we report the observed scores and order. A cold user demonstrates global trends, not new personal learning.
:::

## Three decisions connect the pipeline

1. **Bound work where it expands:** candidates, joins, graph pairs and retained state.
2. **Verify the state that survives:** input fences, checkpoint identity and replay semantics.
3. **Expose complete answers:** compatible generations with an attributable freshness boundary.

**The recommendation makes the engineering obligations observable.**

::: notes
These are the conclusions of the three questions we began with. The project is valuable because the workload makes movement, expansion and state visible. The strongest evidence preserves the question being answered, names the resource budget and identifies the state boundary.
:::

## Backup: large baskets dominate pair expansion

\begin{center}
\includegraphics[width=\linewidth,height=.63\textheight,keepaspectratio]{latex/figures/basket-expansion.pdf}
\end{center}

**Baskets above 20 products: 25.3% of item rows, 47.7% of pair occurrences.**

\sources{Full prior-data profile. Pair occurrences are derived before aggregation; they are not distinct retained edges.}

::: notes
This supports the graph cost argument. A relatively small portion of baskets contributes a disproportionate share of pair generation. Filtering weak edges later cannot remove the work that already happened.
:::

## Backup: the principal learning choices

| Component | Configuration | Reason |
|---|---|---|
| ALS | Rank 32; 10 iterations | Distributed collaborative candidates |
| Graph | Edge weight at least 2; PageRank 10 iterations | Repeated relations and bounded iteration |
| Graph retrieval | 8 anchors; 10 neighbors | Bound personalized traversal |
| Logistic ranker | L2 0.05; 20 iterations | Combine ten candidate features |
| Recency | Half-life 5 orders | Use the observed order sequence |

**The fitting cap and the inference population are separate choices.**

::: notes
These settings define the implemented workload. We did not perform a broad tuning search or claim global optimality. The fifteen-thousand-user cap concerns fitting; inference and final labeled evaluation use their separately stated populations.
:::

## Backup: each mechanism establishes a different boundary

| Mechanism | Established observation | Scope |
|---|---|---|
| Broker ACK | Kafka accepted a record | Before query processing |
| Iceberg snapshot | A table commit is visible | One table transaction |
| Checkpoint restart | Query and replay continuity | Compatible persisted state |
| Serving pointer | Complete generation selected | Compatible serving sources |
| Kubernetes replacement | Process availability | Within the deployed infrastructure |

::: notes
This table separates several meanings that are often compressed into exactly-once or recovery claims. The report describes the cross-system commit boundaries and the conditions under which replay converges.
:::

## Selected references

\small

- Hu, Koren and Volinsky (2008). *Collaborative Filtering for Implicit Feedback Datasets.*
- Dave et al. (2016). *GraphFrames: An Integrated API for Mixing Graph and Relational Queries.*
- Armbrust et al. (2015). *Spark SQL: Relational Data Processing in Spark.*
- Armbrust et al. (2018). *Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark.*
- Järvelin and Kekäläinen (2002). *Cumulated Gain-Based Evaluation of IR Techniques.*

\sources{The report provides the full bibliography, dataset description, equations and experimental setup.}

::: notes
These references support the adopted methods and execution model. The numerical results in this presentation belong to the project's explicitly scoped experiments.
:::
