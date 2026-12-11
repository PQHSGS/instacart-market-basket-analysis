# Revision evidence protocol

2026-12-04 · T01 · Proposed for team review

This protocol follows roadmap §§5–7. The acceptance and claim tables initialize tracking for the draft scope. Fresh execution begins after G0 approval. [Roadmap §7](Instacart_Revision_Roadmap.md#7-cấu-trúc-evidence-đề-xuất) · [Draft scope](REVISION_SCOPE.md) · [Baseline audit](REVISION_BASELINE_AUDIT.md)

## Status and provenance

| Finding classification | Meaning |
|---|---|
| `CONFIRMED` | An instructor decision reported in the brief, or an independently established repository fact with its source stated. |
| `IMPLEMENTED` | Source or configuration implements the behavior on a named revision. |
| `VERIFIED_HISTORICAL` | A dated run or retained receipt supports a claim within its original source, input and environment scope. Identify whether the evidence is local or remotely checked. |
| `VERIFIED_FIXTURE` | A retained fixture execution supports the named oracle or fixture behavior. State run date, revision and whether any services were live. |
| `VERIFIED_FRESH` | A new, authorized run has reviewed evidence tied to the intended revision and profile. A fresh fixture remains fixture-scoped. |
| `CONFIRMED_BUG` | A reproducible failure is demonstrated in evidence, or a deterministic contract violation follows from the reachable source path. State the basis and revision. |
| `UNVERIFIED` | Required behavior or its cause lacks sufficient evidence. |
| `PROPOSED` | Scope, design or test awaiting implementation, execution or approval. |
| `BLOCKED` / `NOT_RUN` | A required prerequisite prevents execution / the check has not been executed in the declared scope. |

Use `PASS`, `FAIL`, `BLOCKED` and `NOT_RUN` as receipt outcomes (`NOT RUN` in tables). `PASS` requires expected and actual observations, artifacts and peer sign-off. A rejection case can pass with a nonzero process exit when the rejection and preservation match the oracle. Capture skips, xfails and exclusions with coverage and reasons. A known issue from a previous run can coexist with `NOT RUN` for a fresh gate. `MISSING` describes artifact availability. `null` means uncollected and zero is an observed value. `N/A` means inapplicable with a stated reason.

## Identity and storage

- Allocate a unique UTC run ID `rev-<YYYYMMDDThhmmssZ>-<profile>-<short-sha>-<8-hex-nonce>` before execution. Use one ID across a coordinated E2E lineage and bind native IDs (CI run/job/attempt, Spark application, Kafka cluster/topic, Mongo namespace, HDFS publication, Kubernetes session) in its manifest. A new attempt gets a new immutable receipt and `parent_run_id` when applicable. A checkpoint continuation may reuse its declared checkpoint/topic within the same scenario, with separate process/attempt identifiers and ordered receipts.
- Use roadmap case IDs `E1-01`–`E1-07`, `E2-01`–`E2-05`, `E3-01`–`E3-04`, `E4-01`–`E4-05`. Treat A01–A13 as stable roll-up IDs. Name subchecks with a stable suffix such as `A11-B4`. Give every experiment case instance an `experiment_id` of `<run-id>.<case-id>` plus arm/trial/attempt in each record. Preserve original IDs for historical evidence and map them through a reference entry.
- For current Compose and CLI operators, keep the native ignored `results/<module>/<run-id>/` or script-owned output paths. Use ignored `results/revision/runs/<run-id>/` as a local receipt and index location when permitted. Import the native paths into the run manifest by recorded URI and hash. Archive required originals and their index in approved durable private storage before cleanup or local eviction.
- Kubernetes and formal acceptance use the pinned runbook’s private operator-owned evidence root outside every Git worktree. Let the coordinator create its supported output children. For other runtimes the same private root can hold `runs/<run-id>/`. Reserve `docs/evidence/revision/` for small reviewed summaries and pointers if the team approves storing them in Git. The checkout uses `docs/evidence/`. The pinned source keeps curated historical assets under `src/module4/dashboard/assets/`. Reference both at their original paths. [Current evidence index](evidence/README.md) · [Pinned acceptance storage convention](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/acceptance.md#p05--private-evidence-location)

Use this logical layout under the evidence root. Native filenames may be linked from the equivalent entry. These are future outputs and templates.

```text
index.md                         # release/run registry and historical references
acceptance-matrix.md              # reviewed successor to the starter matrix below
defect-log.md                     # failed/blocked checks and fix-forward lineage
limitations.md                    # approved exceptions and claim boundaries
claim-map.md                      # C01–C16 with evidence and report/figure references
release-manifest.json             # frozen release SHA, receipts, hashes, reviews
historical/                       # pointer records, original identity, MISSING items
runs/<run-id>/
  manifest.json
  commands.log
  source-receipt.json
  environment.json
  effective-config.json
  topology/
  m1/ m2/ m3/ m4/ deployment/     # checks/readbacks and original artifact pointers
  failures/                       # raw failed/skipped-attempt records
  checksums.sha256
experiments/E1/                   # oracle, mutations, results and preservation hashes
experiments/E2/                   # trials, plans, metrics and equivalence
experiments/E3/                   # oracle, scale, graph and reproducibility
experiments/E4/                   # timeline, progress, offsets, recovery and capacity
figures/                          # source tables, formulas and regeneration commands
```

## Minimum run receipt

Use JSON or YAML with stable explicit fields. This is a template with no execution observations.

```yaml
run_id: null
parent_run_id: null
experiment_id: null
acceptance_ids: []
status: NOT_RUN
scope: null                       # fixture | representative | full
source:
  repository: null
  commit_sha: null
  permalink: null
  branch: null
  dirty: null
  diff_hash: null                  # exact hashed bytes and method identified
  worktree_manifest_hash: null
input:
  provenance: null
  source_version: null
  source_receipt_hash: null
  profile: null
  sampling_method: null
  sampling_seed: null
  row_counts: {}
  files: []                        # file identity, bytes, count, schema, SHA-256
runtime:
  host_count: null
  hardware: null
  images_and_versions: {}
  requested_config_hash: null
  effective_config_hash: null
  native_run_ids: {}
execution:
  command: null
  cwd: null
  started_at_utc: null
  ended_at_utc: null
  exit_code: null
  log_refs: []
validation:
  expected: null
  actual: null
  output_equality: null
  readback_refs: []
  metrics: {}
  artifacts: []                    # relative path/URI, bytes, SHA-256, type, provenance
  limitations: []
review:
  reviewer: null
  checked_at: null
  decision: null
  reproduction_ref: null
```

1. **Source and inputs.** Record repository, full commit SHA, permalink, script/test revision and clean/dirty state including submodules when used. For dirty work, hash the exact staged/unstaged diff bytes and record an explicit untracked-source path/hash manifest. Identify the combined digest recipe. Keep private diffs when needed for reproduction. Mark historical dirty runs without recoverable diffs as incomplete for exact reproduction. Record lawful source/access reference, upstream version, archive hash when available, six source file identities and schema/count validation. Record subset parent, sampling logic, seed or documented ordering, selected population, FK/basket closure and counts. A newly computed checksum anchors byte identity from that point forward. Original-source equivalence requires independent reference provenance or checksums.
2. **Runtime and configuration.** Record OS/architecture, available CPU/RAM/disk and actual hosts/containers, Python/Java/Spark/connector/dependency and service versions, image digests, Compose/Kubernetes tools and relevant storage. Hash the sanitized requested and effective config separately. Record observed Spark master/worker, active executor IDs/hosts/ports/cores/heap, shuffle paths and settings, HDFS RF and paths, Kafka broker/topic/partitions/offset policy, streaming trigger/windows/watermark/dedup/checkpoint, MongoDB database/collections/indexes/TTL and live generation/version pointers. Capture CLI/env/override provenance. Treat YAML intent as a requested setting until confirmed by the actual runtime.
3. **Command and raw logs.** For each stage and validation command, record exact executable and arguments (secret references in place of values), workdir, operator/job, resolved input/output and run IDs, UTC start/end, exit code or signal, and raw stdout/stderr paths. Preserve failed and interrupted attempts, command-specific output, Spark plans/event logs, streaming JSONL/progress, and CI run/job/attempt links with artifact expiry. Record both elapsed monotonic time and UTC span when clocks diverge. State the reason and explicit scope for any missing or truncated log. Record raw and redacted log digests separately if a derived copy is shared.
4. **Independent output validation.** Record expected and actual schema, counts, keys, invariants, versions and logical comparison against the oracle. Read back from the consumer side using an HDFS listing/read or checksum, Spark reads/REST, Kafka offsets/progress, a separate Mongo query, and HTTP assertions plus browser logs/screenshots as relevant. Record readback commands, exit status, query scope, a digest or representative samples and source/run linkage. For byte differences compare canonical logical outputs and state the comparison rule. Declare float tolerances and integer exactness before execution. Verify same-run data lineage and keep fixture UI and isolated module evidence scoped to their original inputs.
5. **Artifact provenance.** For each item capture present/missing/restricted status, path or access-controlled URI, producer command and source/run/attempt, UTC collection timestamp, bytes, SHA-256 of exact stored bytes and content type. For directory outputs hash a sorted relative-path manifest with hashes per file. Retain known author IDs, checksums and reported scopes from original receipts. If CI archives expire, record last access, run/job ID and archive digest where known. Preserve raw artifacts before sanitizing summaries or generating figures. Keep datasets, secrets and credential-bearing logs in authorized private storage.

For E2, record each trial as `run_id,experiment_id,arm,trial,warmup,elapsed_s,input_hash,config_hash,output_check,plan_path,shuffle_read_bytes,shuffle_write_bytes,spill_bytes,status`. Add tasks, scan files/bytes, broadcast/cache sizes or other metrics when observed. Retain failures and count measured successes, skips and failures. Calculate medians and dispersion from successful measured trials, and document any exclusion and its reason. Preserve cold/warm and arm-order information. Use equivalent arms for speedup denominators and include cache build cost in break-even. For each E3 scale keep `k` distribution, pair totals, retained edges, shuffle/skew and comparable provenance. For E4 keep the event timeline, oracle, partition offsets, progress/watermark, resumed and uninterrupted readback and rate/resource data.

## Initial acceptance matrix

All entries are fresh checks. Each row becomes `PASS` only when its required subchecks pass in the approved profile and a peer signs off. The em dash in the last column means there is no fresh run or reviewer yet.

| ID | Acceptance check | Source or historical starting point | Fresh status | Run/evidence/reviewer |
|---|---|---|---|---|
| A01 | Verified source and provenance | Fetcher exists on both SHAs. Pinned `--receipt-only` is count/hash oriented. Historical scheduled fetch failed. | NOT RUN | — |
| A02 | Environment and measured topology | Compose in both snapshots. Kubernetes assets at the pinned SHA. | NOT RUN | — |
| A03 | M1 and E1-01–07 | Strict validation and guarded local publish at pinned SHA. | NOT RUN | — |
| A04 | M2 and E2-01–05 | Batch and optimization code in both. Pinned executor tooling and historical benchmarks. | NOT RUN | — |
| A05 | M3 and E4-01–05 | Stateful streaming, checkpoint and bundles. Historical bounded CI. | NOT RUN | — |
| A06 | M4A | Prior-only ALS, internal holdout, official-train evaluation and historical metrics. | NOT RUN | — |
| A07 | M4B and E3-01–04 | Co-purchase graph and topology PageRank. Historical threshold run and fingerprint gap. | NOT RUN | — |
| A08 | M4C | Versioned Hybrid and historical synthetic C8A/C8B checks. | NOT RUN | — |
| A09 | M4D | API/UI, service fixtures and historical browser checks. Live run readback pending. | NOT RUN | — |
| A10 | Representative E2E | Individual stages implemented. Common-input live run receipt pending. | NOT RUN | — |
| A11 | Kubernetes render, packaging, B2, B3, B4 | Pinned code and historical offline checks. Use `A11-STATIC`, `A11-PACKAGE`, `A11-B2`, `A11-B3`, and `A11-B4`. | NOT RUN | — |
| A12 | Full profile (optional) | Historical full M2/ALS evidence and more recent failed M2 acquisitions. | NOT RUN | — |
| A13 | Clean release, regressions and CI | Historical successful jobs on the pinned SHA. New release candidate pending. | NOT RUN | — |

## Claim traceability

For each candidate claim record source SHA, profile, run/test IDs, expected/actual and artifact references, observed limits, owner and reviewer. Bind future report tables, figures and demo assertions to reviewed claim IDs. Each claim below starts at `NOT RUN` in the fresh matrix.

| Claim | Gate and required evidence |
|---|---|
| C01 · Reproducible source | A01, six-file receipt, counts/schema/hash, command or CI and provenance. |
| C02 · HDFS storage/readback | A02/A03/A10, actual paths, block/replication evidence and independent reads. |
| C03 · Observed Spark batch execution | A02/A04/A10, real allocations/Spark REST or UI, plan, task logs. |
| C04 · Data quality and preservation | A03, E1 oracle and before/after readback. |
| C05 · Join trade-off | A04/E2-01, equal outputs, plans, trials and resource metrics. |
| C06 · Partition-pruning trade-off | A04/E2-02, equivalent predicates, outputs and scan/task evidence. |
| C07 · Cache trade-off | A04/E2-03, build/reuse trials, memory and break-even. |
| C08 · Co-purchase complexity and correctness | A07/E3, pair/degree invariants, scale measures and plans. |
| C09 · Event-time state | A05/E4-01–03, oracle, offsets, watermark, dedup and sink reads. |
| C10 · Checkpoint continuation | A05/E4-04, explicitly modeled interruption and separate-process readback. |
| C11 · Bounded streaming capacity | A05/E4-05, rates, lag, batch duration, state and resource observations. |
| C12 · Prior-only ALS | A06, split/cohort/K, versions and same-cohort baselines. |
| C13 · Hybrid trend response | A08, ready versions, explicit cutoff, effective weights and controlled before/after ranking. |
| C14 · Live serving | A09/A10/A13, Mongo/HTTP/browser readback with common upstream version. |
| C15 · Deployment boundary | A02/A10/A11, measured Compose topology or reviewed Kubernetes lock and scope-specific receipts. |
| C16 · Release reproducibility | A10/A13, clean candidate SHA, manifests and final run plus regression and CI. |

## Defects, review and evidence freeze

- Track each defect with stable ID, priority, classification, affected revision/profile, A/E/C IDs, prerequisite, command, expected/actual, raw evidence, root cause or pending diagnosis, owner, fix SHA, retest run, reviewer and disposition. Keep historic failures and append retests. Record a full-data blocker independently of progress on an approved smaller profile. The [audit backlog](REVISION_BASELINE_AUDIT.md#prioritized-backlog) seeds the register.
- The stage owner links artifacts and validates identity and output. A different reviewer opens the actual artifacts, checks hashes and source/config/output links, verifies arithmetic and claim scope, records a signed decision with UTC timestamp, and attempts at least one selected smoke/test reproduction for the release. Review any exceptions, skipped tests and evidence gaps. Keep the failing or blocked original outcome visible.
- T13 freeze follows T12. Freeze a release ID and clean SHA, run/profile identities, input/environment/effective-config hashes, an artifact index, raw evidence locations and retention, acceptance and claim status, limitations, figure inputs/methods, defects and sign-offs. Verify durable access and checksum integrity before teardown and before technical reporting. Record teardown separately. New acceptance evidence after freeze belongs to a successor manifest that references the prior release. Report only supported claims and carry forward unresolved limitations.
