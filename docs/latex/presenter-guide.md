---
title: "Presenter Guide"
subtitle: "English script, transitions and demonstration checks"
author: "Instacart project team"
lang: en
---

This guide accompanies the audience deck and technical report. The script is a reasoning aid, not a requirement to read verbatim. Select the final live sequence only after the narrative is clear. The first audience page is the cover; numbered sections below follow it.

# Slide 2. One recommendation depends on two clocks

Opening: A grocery recommendation looks like a small output, perhaps twenty products. Behind it are two clocks. Historical behavior tells us what this shopper tends to buy. Recent events tell us which products are gaining demand. We use this application to study data engineering: how much work we create, what happens to late or repeated events, and which version a request actually reads.

Presenting strategy: This deck is the complete argument, not a fixed-duration script. First preserve the reasoning, then select slides for the allotted session. The audience PDF contains the visual argument; these English notes explain it. The report carries exact definitions, SQL, controls, the optimization ledger and caveats. The demo supplies before/after observations. Do not read report paragraphs from the slides.

The instructor's seven-part flow is preserved: motivation and alternatives, data and formulation, methods, results, conclusion. We interleave the problem and its solution where that makes the decision easier to follow. No infrastructure experiment is required to complete the narrative.

# Slide 3. The output is small. The work behind it can expand.

Distinguish input volume from intermediate volume. Thirty-three million facts is not the same as ten billion user-product combinations. A basket graph has its own expansion even before ranking begins. A streaming query adds a temporal cost because it must remember records or aggregates across batches. These are the reasons for distributed design; a list of five V words would explain less.

The dataset fits on a machine with enough resources. Our claim is that it is a realistic workload for studying mechanisms, not that this project proves an internet-scale service. Later charts show precisely scoped experiments. Report Chapters 1 and 3 contain the arithmetic and limits.

# Slide 4. Different signals justify different methods

This is the related-approaches discussion. Explain why each method exists before naming libraries. Popularity is simple but not personal. Personal history misses related products not yet purchased. ALS and the graph offer different candidate sources. The logistic ranker combines evidence, while trends provide a changing aggregate signal. We do not claim a universally best algorithm or present a hyperparameter contest.

The important choice is separating reusable historical computation from fresh event-time computation. This adds artifact coordination, which we must solve at serving time. It also avoids retraining a historical model for every request. The report includes the formulation and full feature dictionary.

# Slide 5. Orders connect shoppers to products

Walk through one order, its owner and its item rows. Product attributes come from small dimensions. The order table contains orders without labeled item facts, so joining everything without stating the population can change the task. Explain prior versus official train and then chronological holdout. They are related concepts, not interchangeable labels.

Data quality checks include types, required keys, ranges and referential meaning. Before staging we inspect Parquet footers. For content we need stronger invariants. The historical receipt conserved all source interactions and matched fact-event multisets, which detects more than matching total counts. The report lists exact counts and checks.

# Slide 6. Repetition and a long tail motivate complementary signals

This figure gives the feature design an empirical starting point. Fifty-nine percent of prior item interactions carry the source reorder flag, so repeated behavior is a substantial signal. At the same time, the distribution is highly concentrated: roughly one percent of the catalog accounts for 42.8 percent of prior purchases. The dashed diagonal is an equal-purchases reference, not an observed alternative dataset.

Popularity is useful as a prior and candidate source, but its concentration motivates adding personal and related-product signals. This does not prove the hybrid improves accuracy. The new profile scanned the existing full cleaned prior table in bounded batches, validated unique order-product keys and retained input hashes. It neither downloaded a dataset nor ran a distributed benchmark. The report has the exact scope and calculation.

# Slide 7. Synthetic time makes replay reproducible

The source has order sequence, gaps and hour information, but not original absolute item-event timestamps. We construct a reproducible time axis. Entity-keyed random choices keep it stable across processing batch sizes; calendar alignment and repair preserve ordering. This lets us test event-time processing, but it cannot establish authentic seasonal demand.

Then separate two independent controls. Changing the source time construction changes event semantics. Changing producer pacing changes wall-clock load. Faster replay should not accidentally make every event more recent. Internally we bound fact reads and expand user batches rather than concatenating all facts in Pandas. The report supplies pseudocode and remaining driver metadata costs.

# Slide 8. A small history makes the features understandable

Use the same imagined user throughout. Count order age rather than calendar days in this feature. Product A was purchased more often, while B was purchased more recently. That is why frequency and recency are separate. The half-life is five orders in the inspected configuration. User-local normalization makes the largest raw recency equal to one.

These values illustrate the implementation mathematics. They are not an accuracy result. The final model uses ten features, so this table does not predict the final ranking by itself. The report defines all ten and works through cycle alignment as well. This is enough detail for the audience to understand the feature design before seeing its computational cost.

# Slide 9. Candidate retrieval bounds detailed feature work

Explain the union, then the deduplication. The reduction matters because every remaining pair may require history, graph and model features. The displayed ceiling is simple arithmetic from current source caps. Overlap usually reduces the union, but we do not claim a measured observed cardinality without a receipt.

The engineering trade-off is recall: a ranker cannot select a product it never receives. We prioritize a bounded, explainable workload rather than an exhaustive Cartesian table. Internal ALS candidate retrieval has its own complexity, so this cap must not be used to claim the whole system is ninety times users. The report separates training scope, inference scope and retrieval scope.

# Slide 10. Graph expansion needs a different kind of bound

A basket becomes a clique of co-purchase pairs. Removing duplicate products within a basket and canonicalizing pairs avoids redundant edges, but the quadratic expansion remains. Filtering low-weight edges after aggregation cannot retroactively remove the cost of producing those pairs.

The graph provides affinity to a user's anchors and a separate topology PageRank. We repartition before iterative work and materialize selected wide stages through Parquet to avoid an unwieldy lineage. This costs I/O; it should not be repeated after every transformation. The report makes that trade-off explicit instead of describing staging as free acceleration.

# Slide 11. Large baskets contribute disproportionate graph work

The preceding formula now has a dataset-specific consequence. Baskets with more than twenty products are only 9.44 percent of prior baskets. They contain about a quarter of the item rows, yet generate almost half of the raw pair occurrences. Overall, the 32.4 million prior item rows imply 238.4 million unordered pair occurrences before product-pair aggregation.

These are cardinalities derived from validated basket sizes, not a measured Spark self-join output or a count of distinct retained graph edges. This helps explain graph partitioning, staging and skew awareness without inventing a speedup. A post-aggregation minimum edge weight reduces the retained graph, while the cost of producing candidate pairs has already occurred.

# Slide 12. Small dimensions change how facts move

Start from the question: we want purchases and reorder totals by department. We need a narrow fact input and small product/department keys. A sort-merge join may redistribute and sort keys. Broadcasting a genuinely small dimension lets executors probe it locally, reducing fact-side movement at the cost of replicated dimension memory.

Spark's production AQE may choose or change plans. For this experiment, strategy isolation requires AQE and automatic broadcast selection to be controlled and physical operators verified. A hint written in code is not evidence of the executed plan. Show the result only after this explanation. Exact SQL and validation live in Chapter 5.

# Slide 13. Small dimension broadcasts reduced this join workload

Read the two bars as a controlled query result, not a general Spark promise. Both arms compute the same department aggregate from the same prior facts and dimensions. The historical medians are 17.582 and 2.304 seconds. The physical explanation is reduced movement of the large fact side when the dimensions fit.

The receipt is full public data, but from an earlier revision. It is not a current end-to-end Iceberg or Kubernetes benchmark. There are only three measured repetitions in the compact receipt and no retained per-trial uncertainty suitable for an invented error bar. Keep this scope visible even if it makes the result less dramatic.

# Slide 14. Physical layout helps only when the predicate exposes it

The data is partitioned by synthetic calendar columns. Two predicates can return the same rows while exposing different opportunities to skip files. Both arms do real aggregate work; the benchmark does not let a metadata-only count become a fake scan.

The relevant denominator is the equivalent date-expression query, not the separate full-scan measurement. The report shows both the semantics and the physical design. Partitioning also creates metadata and small-file costs, which means finer is not always better. This single example connects a SQL choice to storage layout and task work.

# Slide 15. Cache value depends on how many times we reuse it

A cached reuse was fast, but there is no free first use. Uncached cost was about 2.110 seconds. Cache build plus first result cost 2.176 seconds, and later reuse cost 0.088 seconds. The lines calculate what repeated identical use would cost if those component medians remain applicable. They are not measurements of every repetition count on the axis.

This is the right place to explain memory ownership. Cache a narrow intermediate shared by real consumers, verify reuse and unpersist when done. For selected wide graph stages we choose Parquet materialization instead. The report records both mechanisms and their costs.

# Slide 16. Late arrival makes time a correctness problem

Explain event time and arrival time using the diagram. One event can arrive later but still belong to the retained window. A duplicate event ID must not count twice within the deduplication horizon. Once state has been retired, the system no longer promises arbitrary historical correction.

Watermarks bound how long we retain state at the cost of accepting a finite lateness policy. They are not a sleep duration. In append mode, we need further event-time progress and query processing before a finalized result appears. This is why the demo shows the actual watermark rather than pretending a countdown proves readiness.

# Slide 17. One stateful window supplies volume and recent concentration

The short signal compares recent concentration against the longer window; the log factor reduces the appeal of a one-event spike. The volume term retains broader support. Max normalization happens within the finalized window, then a deterministic tie-break stabilizes Top-K.

We compute the two counts inside one window state rather than joining two independently aggregated streaming relations. Cancellation events in the deterministic demo share logical event time with their purchases but have distinct IDs. That makes the net-count expectation clear. An arbitrary later cancellation is not a promise to roll back every earlier window. The report gives exact membership and limitations.

# Slide 18. Bounded admission and bounded state solve different pressures

An admission cap keeps one batch from consuming an unbounded amount of input, but it can increase backlog. A watermark makes old state eligible for cleanup, but it cannot fix CPU starvation or a stalled event-time source. Different metrics reveal different pressures.

The live profile is intentionally short enough to observe. It does not redefine the longer replay configuration. We should not quote a configured replay rate as measured sustainable capacity. A useful stress demo shows whether lag stabilizes and state retires, together with batch durations and acknowledged counts. More events on a counter alone proves little.

# Slide 19. Recovery belongs to the layer that owns the lost state

This answers the earlier question about Kubernetes recovery. We keep Kubernetes because deployment, process replacement and storage isolation are useful. We keep checkpoint recovery because replacing a process alone does not restore its event-time state. They complement one another.

The existing acceptance check has two query phases in the same Spark session and checks persisted identity/path/input continuity. That is narrower than a driver-pod crash experiment. The worker-pod probe checks replacement readiness and registration, not final application correctness. We do not add worker-scaling experiments on a single VM merely for spectacle. The report and demo should name exactly which layer was exercised.

# Slide 20. Versioned publication keeps reads coherent

A reader should not see ten new rows and ten old rows because a publisher is halfway through writing. The system prepares an immutable generation, checks completeness and its source pairing, and then exposes the active pointer. Retries can identify an already active version. Readers inspect generation identity, not merely the newest timestamp.

The live lakehouse sink has separate data merges and offset-metadata commits, including a single-partition merge input. This limits its guarantee and throughput scope. We explain those details in the report rather than adding another crowded slide. The important audience conclusion is that publication coherence has an explicit boundary.

# Slide 21. The components now have a reason to exist

Only now show the assembled architecture. The audience already knows the work each branch must do. Trace raw inputs to clean tables, distributed historical features/models, the Kafka event stream and window state, then MongoDB generations and request ranking.

Separate storage roles: HDFS stores files, Parquet is a columnar format, Iceberg manages table metadata and snapshots, Kafka retains the event log, and MongoDB serves indexed documents. A checkpoint is a different state artifact. Do not import Airflow, dbt or other components just because they appeared in the course reference architecture. This diagram describes the repository.

# Slide 22. Kubernetes demonstrates deployment integration within one host

This is a completed integration story, not a placeholder saying Kubernetes is pending. The team supplied the success account. We could not locate its original receipt among the inspected materials, so there are no invented completion times or claimed capacity numbers on the slide.

Explain why no new scaling experiment is necessary for this presentation. More worker pods on the same four-core VM share the same physical CPU and memory; that does not establish horizontal speedup. The useful lesson is clear separation between deployment portability, pod availability and application correctness. If the original receipt is recovered, attach it to the report evidence rather than rerunning the system merely for a number.

# Slide 23. A controlled stream changed the active serving version

The historical receipt establishes a compact integration proof: the broker accepted the expected events, the query consumed them, the finalized trend changed, and the active serving version advanced coherently. The old rows remained immutable and republishing B returned the same version.

Read the latency label carefully. It begins at the last watermark-advancing event's acknowledgement and ends at bundle visibility. It is neither generic event-to-recommendation latency nor a production SLA. Thirty-six finalized bundle documents across windows are not thirty-six unique input events. The report preserves the historical cleanup caveat and dirty-tree provenance. Those limits are part of good evidence.

# Slide 24. Demo A: compare the same computation

Operator route: use A, Batch efficiency. State the question before pressing Run. Keep input and result semantics visible. Spark RSS covers driver and worker processes; Pandas is a single process. The dashboard's sampling thresholds and deadlines are not hard, perfectly simultaneous cgroup caps. A timeout is a bounded-run outcome, not a completed runtime.

Do not announce a winner in advance. On a small bounded input Pandas may win. The historical join and pruning figures show different, precisely controlled Spark mechanisms and should not be conflated with this engine experiment. Detailed operations remain in the root README Control Room runbook. Capture the actual run's receipt if presenting a live result.

# Slide 25. Demo B: preserve the expected state

Operator route: use B, Streaming resilience. Use the small deterministic proof before rate-controlled stress. Explain duplicates and cancellation event-time membership. Acknowledge that finalized output requires watermark progress, rather than promising an immediate visual change.

Recovery and stress exclude each other because overlapping runs would invalidate the counts and baseline. The current dashboard returns a conflict if an incompatible scenario is active. If showing stress, interpret rates, backlog and state metrics together. This demo is an application-state exercise, not a cosmetic worker kill. A clearly labeled recording with its receipt can show a longer state-retirement sequence if classroom pacing later requires it.

# Slide 26. Demo C: attribute a change to a fresh input

Operator route: use C, Serving freshness. Keep one user throughout so the audience can attribute the result. Capture before and after source identities and effective weights. A top-ranked product changing is not enough if the model or user also changed. Conversely, a trend component can change without changing the final top product; show the score decomposition and explain why.

Do not make a model accuracy claim from this demonstration. It proves response to changing state. Graph exploration supports interpretability but is optional after the freshness proof. The report describes source readiness and cold-user behavior; the main demo should keep a single controlled path understandable.

# Slide 27. Three lessons connect the whole system

Close by returning to the original question. We built a route from stable purchase behavior and changing demand to a small served result. The key learning is how the work and state are bounded, measured and recovered. The report contains the smaller SQL and framework decisions, and the demo shows the boundaries in action.

The remaining limits are specific: synthetic absolute time, bounded ranker training cohort, graph skew, one-host contention, and multi-commit live lakehouse updates. State these when asked; they are not a generic future-work shopping list. Further work should be justified by a real missing guarantee or capacity requirement. Invite questions on the decisions and their evidence.

# Slide 28. Backup: exact guarantees require exact boundaries

Use only when the teacher probes a guarantee. The aim is precise engineering, not a blanket reliability slogan. The report Chapter 6 and Chapter 7 explain the crash boundaries and current limitations. Recovering a process, recovering computation and avoiding duplicate visible effects are separate obligations.

# Slide 29. Backup: learning validity needs its own checks

This is sufficient basic ML discipline for a systems-focused project. We need realistic and valid learning work, but not exhaustive tuning. Historical evaluation from an older ranker must not be rebranded as the current unified model. The current authoring materials do not contain a matched current accuracy experiment, so the main deck makes no accuracy-lift claim.

# Slide 30. Backup: where to find the smaller optimizations

Do not read the optimization ledger aloud. Its purpose is to show the teacher that the project was optimized at several layers and to make those details available in print. The main presentation selects the decisions with the greatest explanatory value; the report provides the many smaller consequences and trade-offs.
