# Revision scope

**DRAFT — PENDING TEAM APPROVAL**

2026-12-04 · IT4043E Big Data Storage and Processing capstone · T00

## Objectives and constraints

Deliver one reproducible Lambda pipeline demonstration with traceable data lineage, measured behavior, and engineering trade-offs. Preserve the existing HDFS, Kafka, Spark batch and streaming, MongoDB, ALS, GraphFrames, Hybrid, FastAPI, Streamlit, and deployment capabilities in the selected source. Keep changes focused on demonstrated blockers and the three instructor criticisms.

**CONFIRMED (user brief and roadmap §1).** Full-dataset execution is optional. One physical node is acceptable. Recommendation accuracy is secondary. The group may select Spark techniques. The instructor wants genuine implementation experience, measured behavior, and trade-off analysis. The handoff as summarized in the roadmap describes an end-to-end Lambda or Kappa project with storage, processing, messaging, NoSQL, and visualization, and encourages Kubernetes or cloud deployment. Deployment acceptance and the revised Proposal scope still require a team decision. The supplied 2019 syllabus covers the technical topics and a programming, demo, and presentation capstone. Its course information says IT4931. Use IT4043E for this draft as supplied in the brief and confirm reporting metadata before synchronizing documents. [Roadmap](Instacart_Revision_Roadmap.md) · [Supplied syllabus](it4043e-bigdatastorageandprocessing_36.9k.docx)

## Implementation baseline

| Snapshot | Source-level baseline |
|---|---|
| **IMPLEMENTED** in checked-out `be8f7b4581c3df12f1458e91bdea48b282551a6f` | Compose services and M1–M4D code. M1 uses pandas and direct Parquet writes. M2 has three optimization benchmarks. M3 has bounded event-time and checkpoint tooling. M4 serves batch, graph, and finalized trends through a two-source default Hybrid scorer and read-only API/UI. Local edits are documentation and evidence organization. |
| **IMPLEMENTED** in the roadmap’s pinned `main` commit `662a8974997ba9e1358097fc8f347c7ffe93b672` | Stricter M1 input validation and guarded local publication, an opt-in temporal split export, richer M2 feature and executor tooling, M3 telemetry/recovery changes, and Kubernetes B2–B4 orchestration. Use this commit as the proposed starting point for implementation because it contains the contracts and tools referenced by the roadmap. The team needs to approve the integration target and disposition of local docs. |
| **VERIFIED_HISTORICAL** / **VERIFIED_FIXTURE** | Existing artifacts and GitHub jobs cover bounded streaming, fixture/browser checks, and some full-data batch and A/B work. The fresh acceptance matrix starts at **NOT RUN**. |

[Baseline audit](REVISION_BASELINE_AUDIT.md) · [Evidence protocol and acceptance matrix](REVISION_EVIDENCE_PROTOCOL.md)

## Priorities for the revision

| Priority | Deliverables |
|---|---|
| Must-have | Recover a traceable acquisition path (A01). Use a verified representative subset for one clean Compose E2E run through M1–M4D (A02–A10), with independent readback and matching run/input/version identities. Complete E1–E4 scope below. Keep ALS fit and model selection on prior history, and use official train only for final evaluation with popularity and personal-frequency baselines on the same cohort and K. Demonstrate Hybrid with ready inputs and an explicit finalized-trend cutoff. Verify live FastAPI and Streamlit against the run’s own MongoDB outputs. Review the evidence, document limitations and lessons learned, and replay the release candidate (A13). |
| Should-have | Run an intra-host Spark resource comparison (E2-04). Document manual retention for checkpoints, Spark event logs, and serving generations. Qualify Kubernetes static rendering and fresh packaging on the selected source, and run a single bounded B2–B4 fixture when preflight and deployment approval permit (A11). Review archived browser failures and use a fresh four-page smoke with HTTP and Mongo readback. |
| Optional | Standalone executor layouts (E2-05) if both layouts can be observed, a same-semantics single-machine E3 comparator, additional rate/partition arms, and a full-data rerun (A12) if source and capacity qualify. |
| Out of scope for this revision by default | Production HA and host-loss recovery, multi-host or cloud scale-out, new data platforms or architectural migrations, production-wide SLOs, a model-accuracy improvement target, and UI expansion. A future presentation follows T13–T15 and its authorization gate. |

## Course mapping and instructor criticisms

Course learning outcomes below use the syllabus numbering. Module names use the repository numbering.

| Course or instructor concern | Selected techniques and modules | Acceptance and evidence |
|---|---|---|
| HDFS, formats, storage and retrieval (syllabus Ch. 2–3, M1/M2 outcomes). **Where is data stored, and where is it processed?** | M1 local CSV/Pandas → typed Parquet and HDFS raw/curated/feed. M2 and M4 Spark read HDFS and write features/models/graph or serving data. Kafka log lives on the broker. Spark intermediate data use executor memory and local shuffle/spill storage. MongoDB holds serving data. | T03/T05/T11. As-run lineage with formats, paths, processes, versions, mount/host identities, block locations and RF, Kafka partition/offset records, Spark plans and actual executor placement, and independent Mongo/API readback (C02, C03, C09, C14, C15). |
| System design and data integrity (M1/M2 outcomes). **How does ingestion handle dirty data?** | M1 strict schema, required/nullable fields, PK/FK, domains, chronology and basket positions. Validate before publishing. Use the documented fail-fast contract and verify last-good preservation. M3 counts and excludes malformed events before stateful aggregation. | E1 clean/dirty oracle, table/row/field diagnostics, exit codes, before/after identity, retry and path checks, and E4 invalid-event accounting (C01, C04, C09). |
| Spark DAG/DataFrames, graph workloads, and ML (Ch. 6 and 9). **Why Big Data processing for more than min/max/avg?** | M2 SMJ/BHJ, pruning, cache, and resource comparisons. M4B basket pair expansion, shuffle aggregation, weighted degree, and iterative topology PageRank. M4A ALS with a fixed split. M3 event-time state as a second workload. | E2 and E3 equal outputs, physical plans, trials, expansion and skew, memory/shuffle metrics, and measured overhead. ALS split receipt and like-for-like evaluation. E4 state and lag measurements (C05–C13). |
| Kafka, streaming and Lambda/Kappa (Ch. 5, 7–8). | Preserve the Lambda batch, speed, and serving paths. Measure Kafka acknowledgements and offsets, stateful Spark windows/deduplication, and checkpoint continuation. | E4 event oracle, offsets, watermark progress, independent sink reads, and a restart comparison (C09–C11). |
| NoSQL and visualization (Ch. 4 and reported project guideline). | MongoDB ready generations, finalized bundles, bounded FastAPI reads, and four Streamlit pages over HTTP. | T05/T10/T12 run and version lineage, Mongo queries, HTTP/assertion logs and screenshots (C13–C14). |
| Teamwork and programming/demo/presentation (M3.1–M3.5 outcomes). | Assign a stage owner and a different reviewer. Tie the as-built architecture, demos, and lessons learned to retained evidence. | T13 sign-off, one attempted independent reproduction, and evidence freeze before T14 rehearsal (C16). |

## Execution profiles

| Profile | Input and isolation | Acceptance boundary |
|---|---|---|
| `fixture` | Versioned small synthetic data with hand-computable expected output. Use deliberate single-fault mutations and isolated output, topic, checkpoint, and Mongo identities. Record any shortened streaming windows or rates. | Offline/unit or service-fixture contracts as declared. Include E1 fault cases, E3 graph oracle, and E4 deterministic timeline. Kubernetes has a separate fixture with the pinned 50-user/5,000-event limit. |
| `representative` | Select whole user histories and baskets from an approved, verified source. Preserve prior/train labels, referenced products/aisles/departments, and FK closure. Record files, hashes, observed counts, inclusion rule/seed, population bias and realized basket-size distribution. | One host, one clean Compose run and nested E3 scales within T03 resource budget. A source-order cut is deterministic but can be biased. Approve the selection rule before calling its result representative. |
| `full` | All six verified canonical files, unchanged source counts and separate run namespaces. Requires provenance, storage and runtime headroom. | Optional full batch or E2E claim, with stages listed individually. Keep the acquisition or capacity blocker explicit when applicable. Use a separate acceptance row from the representative profile. |

T03 sets Compose limits from measured CPU, available RAM, disk and relevant backing-store capacity, and records the images, actual allocations, runtime defaults and overrides. Select E3 scales, E4 rates, numerical tolerances and permitted case exceptions before measuring. Use new identities for independent trials and coordinated identity reuse for a declared retry or restart.

## Experiment definitions of done

| Experiment | Case coverage and measurable exit criteria |
|---|---|
| **E1 — data quality and publication** | E1-01 clean schema, keys, row counts and exact fact/event reconciliation. E1-02 first-order null gap normalizes to `0.0`. A later-order null or other required missing value is rejected. E1-03 duplicates/key conflicts, E1-04 orphan or mismatched order/product/dimension, E1-05 malformed CSV/header/type/domain/cart position all meet the rejection oracle. E1-06 after a good publish, a rejected input leaves previous output hashes/counts/readback identical. E1-07 record safe rerun, output ownership and applicable path/overlap/symlink checks under the supported single-writer model. Save expected/actual, command, exit code and diagnostics for all seven cases. |
| **E2 — Spark plans and resource trade-offs** | E2-01 SMJ/BHJ with observed physical operators and equal outputs. E2-02 equivalent date/partition predicates with partition filters, files/bytes scanned and equal outputs. E2-03 uncached/build/reuse with cache level/size, observed spill/eviction where available, and build-plus-reuse break-even. Use one warm-up and at least three measured trials per mandatory arm on identical inputs, record median and dispersion, metrics and failures, and describe at least one overhead/trade-off. E2-04 `local[1]` vs `local[2]` or comparable same-host resources and E2-05 standalone executor layouts carry observed allocations and equal outputs, or a scoped `NOT RUN` / `BLOCKED` entry. |
| **E3 — co-purchase complexity and graph correctness** | E3-01 hand oracle includes a repeated item, singleton, repeated pair across baskets and an isolated catalog vertex. On declared prior-only scope verify canonical unique unordered edges, `src < dst`, no self-loops, `P = Σ k(k−1)/2` for distinct basket size `k`, the sum of weights before filtering equals `P`, retained weights reconcile after filtering, and sum of weighted degree equals twice retained weight. E3-02 target at least three bounded workload sizes with fixed config and report basket distribution, `P`, edge count, elapsed time, shuffle, skew, spill or explicit metric gaps. Document a capacity blocker if a scale cannot run. E3-03 check exact integer results and compare PageRank across fresh sessions with preregistered numerical tolerance and actual deviations. E3-04 explain observed self-join/aggregation and iterative costs using plans and measured data, with an optional equivalent single-machine arm. |
| **E4 — stateful streaming and recovery** | E4-01 reconcile planned, acknowledged and consumed events and terminal offsets by partition. Verify finalized windows against a deterministic oracle. E4-02 measure accepted/out-of-order/late cases against actual watermark advancement. E4-03 check bounded duplicate suppression and invalid counters. E4-04 compare uninterrupted output against two Spark processes resuming the same topic/checkpoint after a completed microbatch, including offsets, batches, state and required sink outputs. Record evidence or an explicit limitation for each case. E4-05 record bounded rates, actual input and processing rates, lag, batch duration, state rows/memory, sink receipts and resource/failure limits, or a blocker. Record finite replay’s pending tail and distinguish acknowledgement, processing and finalized-output latency. |

Use the E4 defaults where practical (30-minute short count, 120-minute window, 5-minute slide, 10-minute watermark, 10-second trigger and Top-20). Enable immutable finalized bundles for the Hybrid/API path. Record effective overrides for short oracle fixtures.

## Publication and deployment boundaries

- **PROPOSED — E1 policy.** Use the pinned fail-fast path as the target contract. Preserve source bytes. Allow the documented first-order blank gap normalization and other explicitly supported normalization. On structural, PK/FK, domain or chronology failures, surface diagnostics before publishing. Exact rejection yields a passing test when the expected exit and last-good checks pass. Use `N/A` for exhaustive rejected-row counts when validation stops early. Guarded local publish and staged feed replacement have separate boundaries from raw and curated HDFS writes. A quarantine extension would require approved reject lineage, cascade semantics, and accepted/rejected reconciliation. Fail-fast trades ingestion continuity for a smaller and auditable correctness boundary.
- **PROPOSED — Compose acceptance.** One physical host running the declared services is the primary live deployment. Capture actual NameNode/DataNode and replication, broker and partitions, worker and driver/executor allocations, Mongo process and indexes, persistent paths and checkpoint, and four-page readback through the running API. Verify per-stage identities and distinguish liveness from data/index readiness. Scope recovery to exercised process/checkpoint and sink scenarios. One-host timing supports intra-host observations.
- **PROPOSED — Kubernetes acceptance.** On the pinned baseline or an approved descendant, record static rendering, fresh package imports, B2 serving, B3 isolated pipeline, and B4 separately. B2’s cited reserve is 4 CPU, 6 GiB RAM and 20 GiB disk. B3 requires 6 physical cores, 12 GiB available RAM, 40 GiB free disk and documented backing-disk evidence on WSL. Retain the live fixture’s measured lock, namespace/PVC, scoped Mongo roles, network probes, 14 B4 scenario receipts, and browser/readback evidence. B3 orders jobs as input → M1 → M2 → M4 → replay → Hybrid. Spark executes locally in the jobs. If preflight or authorization blocks live execution, record the cause and any static/package results. Freeze evidence before scoped teardown. [Pinned Kubernetes guide](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/kubernetes.md#storage-and-resource-bounds) · [Pinned acceptance guide](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/acceptance.md#6-phase-4--kubernetes-fixture-acceptance)

## Deferred work and approvals

| Decision for the team | Draft recommendation and rationale |
|---|---|
| Implementation source and local work | Use pinned `main` as the implementation reference and agree on how to retain the existing local documentation changes. Changing revision or runtime identifiers requires an explicit integration decision. |
| Requirements metadata and assignment | Confirm formal course/title presentation, group roster (roadmap Group 3 with five members versus the local Proposal’s four-person plan), and any current class-specific deployment wording. Adopt the roadmap’s five roles for data, batch, stream, graph/recommendation and integration, with named owners and separate reviewers. |
| Deployment and experiment scope | Approve one-host Compose, conditional Kubernetes fixture, optional full-data and executor layouts, representative subset method, budget and tolerances. Agree in advance how a required blocked case limits acceptance. |
| ETL and recovery | Defer Bronze/Silver/Quarantine, distributed Spark ETL, durable invalid-event archive, multi-table commit, and advanced crash injection until a selected test or learning objective demonstrates a need. Prioritize the current fail-fast and process-resume boundaries. |
| Modeling and lifecycle | Defer temporal Hybrid accuracy and additional model tuning, default graph score, Connected Components, stress/multi-host tests and automated retention. The existing synthetic replay mixes prior and train and the Kafka payload has no `eval_set`. Use a leakage-safe design if temporal scoring is selected later. Keep manual retention scoped to runs and ready versions. |

## Gates and dependencies

| Gate | Required result |
|---|---|
| G0 · T00/T01 | Team signs scope, priorities, source and profile choices, acceptance/test IDs, roles and deferred list. T00 draft and T01 audit/protocol are ready for review. |
| G1 · T02–T04 | Approved source receipt and error-path acceptance, then environment/profile and effective-config preflight, then offline regressions and live component smokes. Resolve required blockers before E2E. |
| G2 · T05 | Representative E2E with independent validation from acquisition through UI. Report every incomplete stage and gate downstream claims accordingly. |
| G3 · T06–T11 | E1–E4, serving and deployment receipts with limitations and defect disposition. T06 uses T04/T05. T07–T09 use T05. T10 uses T05/T09. T11 uses T03/T05. |
| G4 · T12/T13 | Clean, pinned release candidate, required reruns/regression/CI, traceable claims and reviewed evidence freeze. |
| G5 · T14/T15 | Technical report and rehearsal follow evidence freeze. Presentation authoring follows the roadmap gate and separate user authorization. |

PASS requires actual evidence and peer review. FAIL triggers scoped defect capture, correction and retest. BLOCKED requires an identified missing prerequisite and an approved disposition. NOT RUN covers an unexecuted check. [Revision evidence protocol](REVISION_EVIDENCE_PROTOCOL.md)
