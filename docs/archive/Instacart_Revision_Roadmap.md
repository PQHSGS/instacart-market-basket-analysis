# INSTACART — REVISION ROADMAP & EVIDENCE OF TRUTH

**Học phần:** IT4043E – Big Data Storage and Processing, HUST  
**Nhóm:** Group 3 (5 thành viên)  
**Đề tài đăng ký:** Building a Distributed Recommendation System with Instacart  
**Repository:** https://github.com/mihikari29/instacart-market-basket-analysis  
**Ngày lập:** 04/12/2026 | **Trạng thái:** Kế hoạch đề xuất, chờ nhóm chốt; chưa thực thi.  
**Baseline được đối chiếu:** `main` – [`662a8974997ba9e1358097fc8f347c7ffe93b672`](https://github.com/mihikari29/instacart-market-basket-analysis/commit/662a8974997ba9e1358097fc8f347c7ffe93b672), commit 30/10/2026.

## 1. Mục tiêu và nguyên tắc

Đích đến không phải thêm thật nhiều tính năng, mà là một pipeline có thể chạy lại, cho kết quả kiểm chứng được, trả lời trực tiếp ba phản biện của thầy và giúp từng thành viên giải thích những trải nghiệm kỹ thuật thực sự.

**Thầy đã xác nhận (theo báo cáo bàn giao):** không bắt buộc full dataset; một node vật lý được chấp nhận; chất lượng model không ưu tiên; được chọn các kỹ thuật Spark; quan trọng là nhóm đã thực hiện, quan sát và hiểu trade-off. Guideline vẫn yêu cầu hệ thống end-to-end theo Lambda/Kappa, storage, processing, message queue, NoSQL, visualization và khuyến khích Kubernetes/Cloud. Chưa có xác nhận miễn hẳn deployment hoặc duyệt mọi mục của Proposal mới.

Giữ hệ thống hiện tại: HDFS, Kafka, Spark batch/streaming, MongoDB, ALS, GraphFrames, Hybrid, FastAPI, Streamlit và Docker/Kubernetes assets. Không xóa tính năng đang hoạt động để đơn giản hóa demo. Không coi Proposal sửa đổi là source of truth về implementation. Mọi mở rộng phải phục vụ phản biện hoặc một mục tiêu học tập cụ thể.

### 1.1. Quy ước trạng thái và độ ưu tiên

- **CONFIRMED:** quyết định của giảng viên được ghi nhận; không đồng nghĩa code đã chạy.
- **IMPLEMENTED:** có trong code; **VERIFIED (historical / fixture / fresh runtime):** có bằng chứng đúng phạm vi, ghi rõ loại.
- **PASS / FAIL / BLOCKED / NOT RUN:** kết quả của từng acceptance/test; **PROPOSED / DEFERRED:** thiết kế chưa thực hiện hoặc phạm vi được hoãn. Test bị skip không được ghi PASS.
- **P0:** chặn pipeline hoặc chặn lập luận cốt lõi; **P1:** cần thiết cho bộ demo/evidence đáng tin cậy; **P2:** mở rộng có điều kiện. Đây là phân loại đề xuất của tài liệu, không phải rubric của thầy. Thứ tự thực hiện theo dependencies, không đơn thuần theo P0/P1.

## 2. Baseline và gap analysis

Đối chiếu chỉ đọc trong lần lập roadmap: HEAD không đổi so với handoff, danh sách Actions gần nhất xác nhận bốn lần scheduled M2 thất bại; đã kiểm tra bước thất bại của lần 29/11, `docs/progress.md`, `docs/implementation-ledger.md`, `README.md`, `AGENTS.md`, các mục trong `docs/acceptance.md` và script fetch. Chưa audit toàn bộ từng dòng code, chưa chạy pipeline/test mới. Các mô tả dưới đây dựa trên tài liệu và lần rà soát đã ghi nhận, không phải chứng nhận mới.

| Khu vực | Baseline | Khoảng trống cần xử lý |
|---|---|---|
| Source & CI | Run M2 01/11 PASS; 08, 15, 22, 29/11 FAIL | Phụ thuộc mirror Kaggle hardcode HTTP 404 (log 22, 29/11 theo handoff); bước fetch FAIL và downstream SKIP ở run 29/11; phục hồi khả năng tái lập |
| M1 | Pandas cleaning, validation PK/FK/schema/domain/cart/chronology, guarded publication, HDFS raw/curated, synthetic replay | Chứng minh các trường hợp dirty data và publication không bị phá hỏng; Pandas là giới hạn single-process; chưa có distributed ETL hoặc Quarantine hoàn chỉnh |
| M2 | Spark analytics, join/pruning/cache benchmark, local-thread và executor-layout tooling | Fresh comparison với output equality, plan và metrics; xác nhận executor thực tế, không chỉ requested config |
| M3 | Validation, watermark, bounded dedup, checkpoint, Mongo sink; immutable bundles opt-in | Fresh runtime recovery, late/duplicate/invalid handling, offset/window/sink reconciliation, bounded capacity; historical 2 GiB heap exhaustion cần ghi nhận |
| M4A | ALS prior-only; prior holdout chọn params, official train để đánh giá cuối | Rerun đại diện, provenance; ALS kém personal frequency theo số liệu lịch sử, không tuning để ép thắng |
| M4B | Distinct items → pair self-join → weighted edges; weighted degree và topology PageRank | E3 complexity; numerical fingerprints có sai khác qua fresh sessions ở medium historical workload, cần kiểm tra hoặc ghi limitation |
| M4C | Ready ALS/graph versions, finalized trend bundles; CLI default lambda 0.7 ALS/trend, không bật graph-score term | Live readiness/version/cutoff checks; không tuyên bố temporal Hybrid accuracy khi feed có prior + train, payload thiếu eval_set |
| M4D | Read-only FastAPI, Streamlit qua HTTP, fixture tests | Real-data API/readback/browser; liveness khác readiness; hai browser assertions lịch sử chưa được giải thích |
| Deployment | Compose 1 host/1 worker; HDFS RF=1, Kafka 1 broker, Mongo 1 process; K8s B2/B3/B4 assets, Spark local trong Jobs | Fresh runtime topology; K8s package/build và live acceptance còn thiếu; không claim HA/multi-host scaling |
| Documentation & lifecycle | Có acceptance guide, config, ledger, curated JSON | Thiếu full historical archive; scope/Proposal chưa đồng bộ; config effective khác YAML intent; retention checkpoints/event logs/Hybrid versions chưa có chính sách rõ |

### 2.1. Bằng chứng lịch sử được giữ riêng

- M2 receipt 03/10/2026: 33,819,106 interactions (prior + train), 3,421,083 orders, 206,209 users, 49,688 products. Benchmark một host, 2 cores, một executor 1 GiB; 1 warm-up, 3 repetitions. SMJ 17.5819 s, BHJ 2.3040 s; date filter 1.6668 s, partition filter 0.0749 s (predicate tương đương); cache build 2.1756 s, cached reuse 0.0881 s, uncached 2.1103 s. Không lấy full scan khác scope để tính speedup; phải tính build cost.
- Historical official-train evaluation: cohort 131,209 users, K=10; Precision/Recall: popularity 0.072523/0.069843, ALS 0.095786/0.121472, personal frequency 0.266928/0.319232.
- C8B: 48 planned = acknowledged = consumed, 36 finalized bundles, zero invalid; không có checkpoint restart. C8A: top-1 thay đổi tại lambda 0/0.5, không đổi ở 0.7; không đo accuracy. M3 CI 30/10 có recovery giữa Spark processes, late-data và throughput smoke; không gộp với C8B.
- Full archive `docs/evidence/` không có trong checkout theo progress; chỉ trích dẫn artifact còn tồn tại với provenance gốc. Không tái tạo số cũ bằng cách sửa JSON hoặc ghép log từ nhiều run.

## 3. Thứ tự thực hiện tổng thể

| Bước | Task ID | Công việc | Ưu tiên | Phụ thuộc / điều kiện ra |
|---:|---|---|---|---|
| 0 | T00 | Scope Freeze + mapping guideline và phản biện | P0 | Nhóm chốt acceptance và phạm vi |
| 1 | T01 | Snapshot baseline và thiết lập evidence protocol | P0 | T00; lưu SHA, CI và danh mục artifact |
| 2 | T02 | Sửa hoặc thay thế phụ thuộc Kaggle 404 có provenance | P0 | T01; source receipt hợp lệ |
| 3 | T03 | Chuẩn hóa môi trường, image, config và subset | P0 | T01/T02; preflight PASS |
| 4 | T04 | Offline regression + service smoke, sửa lỗi thực sự | P0 | T03; regression gate |
| 5 | T05 | Representative E2E baseline trên một host | P0 | T04; output độc lập kiểm tra được |
| 6 | T06 | E1: Data quality và storage/publication integrity | P0 | T04/T05; dirty-case receipts |
| 7 | T07 | E2: Spark optimization & execution topology | P0 | T05; plan + equal outputs + measurements |
| 8 | T08 | E3: Co-purchase complexity và graph correctness | P0 | T05; scale sweep và edge evidence |
| 9 | T09 | E4: Stateful streaming, replay và recovery | P1 | T05; event oracle + recovery evidence |
| 10 | T10 | Serving, Hybrid, evaluation boundaries, browser | P1 | T05/T09; live contracts và readback |
| 11 | T11 | Deployment acceptance, lifecycle và capacity | P1/P2 | T03/T05; K8s fixture hoặc blocker rõ ràng |
| 12 | T12 | Fix-forward, final clean rerun & CI | P0 | T06–T11; tất cả thay đổi đã chốt |
| 13 | T13 | Evidence of Truth package & internal acceptance | P0 | T12; claim → artifact truy vết được |
| 14 | T14 | Technical report, demo rehearsal, slide brief | P1 | T13; evidence freeze |
| 15 | T15 | Slide tiếng Anh theo HUST Beamer (chỉ khi được giao) | P1 | T14 và người dùng cho phép |

T06–T09 có thể chạy song song trên input/commit đã khóa và môi trường cô lập; thứ tự trên là trình tự review, không bắt buộc năm người chờ nhau. T11 preflight có thể bắt đầu từ T03. Nếu phát hiện lỗi tại bất kỳ bước nào, lưu chứng cứ trước, fix nhỏ nhất có thể, regression và rerun bước bị ảnh hưởng. Không đợi đến T12 mới sửa mọi lỗi.

## 4. Work packages chi tiết

### T00 — Chốt phạm vi revision (P0)

- [ ] Viết/duyệt `REVISION_SCOPE.md`: Must-have gồm khôi phục nguồn dữ liệu, E2E đại diện, E1–E4, serving live, evidence và lessons learned. Không ép full-data/accuracy/multi-host.
- [ ] Lập mapping guideline → kỹ thuật chọn → module → test/evidence. Giữ ba phản biện là trục chính. Ghi rõ mục deployment cần chứng minh đến mức nào; chọn K8s fixture có điều kiện, không tuyên bố được miễn.
- [ ] Chốt cách xử lý dirty data: fail-fast có giải thích là baseline; chỉ thêm quarantine/Spark ETL nếu nhóm đồng ý hoặc test cho thấy thiếu sót thực sự. Không thay đổi behavior ngầm.
- [ ] Chốt dataset profiles, giới hạn tài nguyên, test cases, tiêu chí PASS và cách xử lý FAIL/BLOCKED trước khi đo.
- [ ] Đối chiếu Proposal cũ/mới với implementation, course code IT4043E vs IT4931 và 5 thành viên vs 4 trong bản mới; xác nhận metadata trước khi đồng bộ. Không đổi runtime identifiers tùy tiện.

**DoD:** nhóm duyệt scope, acceptance list, phân công và các hạng mục deferred. Chưa cần tạo slide. Proposal mới chỉ được cập nhật sau khi nhóm duyệt, không tự coi là yêu cầu chính thức.

### T01 — Baseline audit và evidence protocol (P0)

- [ ] Ghi SHA, branch, dirty state, diff, danh mục source/config/scripts/tests/workflows và versions. Đọc `AGENTS.md`, `docs/docker.md`, `docs/acceptance.md`, `docs/module3-contracts.md`, `docs/module4-plan.md`, `docs/kubernetes.md` trước khi thao tác.
- [ ] Lập backlog lỗi tách CONFIRMED bug, historical issue, unverified behavior và proposed enhancement. Lưu run IDs, log và artifact chưa hết hạn; nếu không còn, ghi MISSING.
- [ ] Chọn thư mục evidence riêng, run ID duy nhất, schema receipt như mục 7; bắt đầu thu evidence từ bước này, không đợi slide.
- [ ] Tạo working branch nếu được giao triển khai, giữ baseline để so sánh. Không tự push vào main.

**DoD:** baseline có permalink, danh mục nguồn và known issues; test/evidence IDs được thống nhất.

### T02 — Khôi phục data acquisition (P0, blocker đầu tiên)

- [ ] Tái hiện lỗi fetch trên môi trường cô lập hoặc lưu log hiện có. Kiểm tra `scripts/fetch_instacart.py`, `EXPECTED`, URL hardcode, workflow full-data, `--receipt-only`.
- [ ] Tìm nguồn hợp lệ/được phép dùng hoặc bản CSV đã tải đáng tin cậy; kiểm tra quyền truy cập và license, không chọn mirror tùy tiện. Không ghi credentials hoặc redistributable raw data vào Git.
- [ ] Xác minh đủ 6 file: orders, order_products__prior, order_products__train, products, aisles, departments; đúng schema, counts chuẩn theo script, SHA-256 từng file và archive nếu có, provenance/version. Checksum tự tính chỉ chứng minh identity từ lần thu đó, không chứng minh trùng bản gốc nếu thiếu checksum tham chiếu.
- [ ] Hỗ trợ nguồn input được cấu hình hoặc local verified source; retry có giới hạn cho transient errors, fail rõ ràng cho 404/invalid input; tránh ghi đè bản hợp lệ. `--receipt-only` không thay thế xác minh schema/FK. Chỉ chỉnh workflow nếu được giao và test đường tải không tương tác.
- [ ] Chạy lại fetch/receipt validation, test nguồn sai, thiếu file và dữ liệu không đúng count. Nếu không có full source, đánh dấu full-data BLOCKED, tiếp tục fixture/subset từ nguồn đã xác minh, không đổi nhãn run.

**DoD:** source receipt PASS, cách tái lập acquisition và test lỗi; scheduled path có thể phục hồi nếu nguồn phù hợp. Chỉ rerun workflow sau khi sửa blocker (rerun commit cũ không tự có fix).

### T03 — Môi trường, dataset profiles và effective configuration (P0)

- [ ] Đo host CPU/RAM/disk/WSL backing disk nếu dùng WSL; kiểm tra Docker, Java/Python, Spark/GraphFrames, HDFS, Kafka, Mongo, dependencies. Pin image digest/toolchain và lưu build logs.
- [ ] Xác định `fixture` (kiểm tra có oracle), `representative subset` (lấy mẫu theo user/basket nguyên vẹn, deterministic seed, giữ FK, phân chia prior/train), `full` (optional nếu tài nguyên/nguồn đủ). Ghi counts, sampling logic, hash và giới hạn tính đại diện; không cắt CSV độc lập gây orphan FK.
- [ ] Ghi effective config từ CLI/env, Spark UI/REST, stream settings và service runtime; `config/pipeline.yaml` không phải universal control surface. Xác nhận driver/worker/executor, cores/heap, partitions, shuffle dir, checkpoint path, HDFS RF, Kafka topics/partitions/retention, Mongo collections/indexes/versions.
- [ ] Dùng isolated run namespace/topic/checkpoint/output; tránh resume từ stale artifacts. Chuẩn bị clean run và tách test data khỏi outputs thực. Chỉ xóa resource của run sau khi lưu evidence và có quyền.

**DoD:** preflight đủ tài nguyên cho profile đã chọn, environment manifest + data manifest + topology/config receipts. Không mặc định phải thuê cloud hoặc chạy full.

### T04 — Regression, smoke tests và triage (P0)

- [ ] Chạy bộ validation offline/fixture theo acceptance guide (unit, Spark fixture, API contracts, dashboard regressions, static K8s render); lưu counts passed/failed/skipped và exit code.
- [ ] Build fresh images cần cho Compose; kiểm tra HDFS write/read, Kafka produce/consume, Mongo insert/query có quyền phù hợp, Spark submit, API liveness/readiness và package imports. Không coi import cached là image acceptance.
- [ ] Lập defect log: test ID, SHA, command, actual/expected, log, root cause, fix, retest. Ưu tiên lỗi chặn run và lỗi correctness, không refactor diện rộng.

**DoD:** các test bắt buộc và smoke PASS; skip/failure còn lại phải có scope và quyết định rõ. Chưa coi là E2E PASS.

### T05 — Representative end-to-end baseline (P0)

Thực hiện theo runbook hiện có, không tạo bộ CLI giả định. Một run sạch, chung dataset/source identity và run/profile ID. Mỗi stage giữ command, start/end, exit code và output receipt.

| Stage | Công việc | Kiểm tra/evidence |
|---|---|---|
| M1 | Validate/clean → typed Parquet → raw/curated HDFS → synthetic feed | Source/handoff receipt, counts/schema, raw checksum, `hdfs dfs -ls`/readback, fact/event parity |
| M2 | Spark batch metrics/features | Spark plan/UI, stage metrics, HDFS feature counts, Mongo collections và independent sample queries; prior_only labels |
| M4A/B | ALS và co-purchase graph | Prior-only input, model/graph identities, evaluation split, graph edge/weight invariants, ready publication |
| M3 | Kafka replay và Structured Streaming | Planned/acked/consumed reconciliation, partition offsets, invalid counts, checkpoint, finalized bundles (enable rõ ràng), pending tail |
| M4C | Hybrid với cutoff/versions xác định | Ready source pointers, trend bundle cutoff, rank output, weights effective và fallback behavior |
| M4D | FastAPI/Streamlit với upstream outputs của chính run | HTTP responses, Mongo readback, browser screenshots và assertion logs, version IDs; không fixture giả live |

**DoD:** từng stage PASS với independent readback và identity nối được giữa stages. E2E partial phải ghi rõ nhánh FAIL/BLOCKED/NOT RUN. Capture storage/computation topology: raw/curated ở HDFS DataNode, Kafka log ở broker, intermediate ở executor memory/local shuffle, serving ở Mongo; đo thay vì vẽ topology lý tưởng.

### T06 — E1: Data quality, cleaning và safe publication (P0)

Mục đích: trả lời phản biện 2; ưu tiên kiểm chứng behavior hiện có trước khi đề xuất tính năng mới. Dùng bản sao nhỏ có oracle; mỗi case chỉ thay đổi lỗi cần test, source gốc bất biến.

| Case | Expected / tiêu chí nghiệm thu |
|---|---|
| E1-01 clean control | PASS; schema, keys, counts và fact/event reconciliation đúng |
| E1-02 missing values | Missing days_since_prior_order của first order được phép và quy đổi 0.0 theo contract; missing field bắt buộc bị reject |
| E1-03 duplicate/PK conflict | Reject theo key contract; không âm thầm drop hoặc overwrite |
| E1-04 invalid FK | Reject orphan/order/product/dimension mismatch; log chỉ rõ table/row/field theo contract |
| E1-05 malformed CSV/schema/domain | Thiếu/thừa/duplicate header, noncanonical integer, ngoài range, invalid eval_set hoặc cart positions; fail rõ ràng |
| E1-06 invalid input sau một lần publish hợp lệ | Hash/count/output identity cũ giữ nguyên khi validation fail; HDFS/staging không claim atomic global transaction |
| E1-07 retry & path safety | Kiểm tra supported rerun/single-writer guard, recognized directory, path overlap/symlink nếu phù hợp; không ghi đè dữ liệu khác run |

**Đo:** input records, valid/rejected/unknown theo khả năng quan sát, lý do reject, exit code, schema, prior output hashes/counts; nếu fail-fast không có row-level reject count đầy đủ thì ghi N/A (không suy diễn quarantine). Có thể thêm fixture malformed rows cho streaming ở E4.

**DoD:** matrix expected/actual/evidence đầy đủ, kết luận chính sách và giới hạn. Case expected rejection được coi là test PASS khi hệ thống reject đúng. Nếu yêu cầu recover từng record được nhóm chốt, bổ sung Quarantine có lý do, lineage và accepted + rejected reconciliation, sau đó rerun; không mặc định phải viết lại Pandas thành Spark.

### T07 — E2: Spark performance, execution plan và tài nguyên (P0)

Mục đích: chứng minh cách Spark xử lý workload và giải thích trade-off, không chỉ nêu thời gian. Dùng cùng data, kết quả logic và môi trường cho mỗi comparison; giữ input hashes, effective plans/config; warm-up 1, tối thiểu 3 measured trials/arm là protocol đề xuất. Nếu không đủ thì ghi số lần thực tế. Tách cold/warm và randomize/interleave order nếu có thể.

| Case | So sánh | Evidence và tiêu chí |
|---|---|---|
| E2-01 | Sort-Merge Join vs Broadcast Hash Join | Cùng join/output; actual physical plan, median, min/max hoặc dispersion, shuffle read/write, broadcast size, tasks; giải thích memory trade-off |
| E2-02 | Date filter vs partition pruning | Predicate tương đương, output equality, partition filters/scan files/bytes; không lấy full scan khác scope làm denominator |
| E2-03 | Uncached vs cached | Tách materialization và reuse, cache size/storage level, eviction/spill nếu quan sát được; tính tổng chi phí theo số lần reuse |
| E2-04 | local[1] vs local[2] hoặc resource profiles | Dùng benchmark có sẵn; actual threads/cores, same workload, plans, metrics; chỉ claim intra-host parallelism |
| E2-05 | Standalone executor layout (nếu khả thi) | `src/module2/executor_benchmark.py`; Spark REST/UI registered executor IDs, hosts, ports, allocated cores/memory; nếu không tạo được hai layout thật, NOT RUN hoặc BLOCKED |

**Cách đo:** elapsed per trial, median, I/O, shuffle, peak memory/spill/GC nếu lấy được, actual executors, output equality bằng canonical comparison/hash hoặc exact multiset; float tolerance công bố trước. `speedup = median_baseline / median_variant`; không đặt yêu cầu Spark luôn nhanh hơn. Cache break-even dùng build cost + n × reuse so với n × uncached; ghi rõ chi phí nào đã gồm query.

**DoD:** E2-01–03 có dữ liệu và plans thực tế; E2-04/05 được thực hiện theo khả năng, hoặc có giới hạn ghi rõ. Giải thích ít nhất một trường hợp overhead/đánh đổi làm tối ưu không đáng dùng. Không gọi kết quả 1 host là horizontal scaling.

### T08 — E3: Co-purchase complexity & graph correctness (P0)

Mục đích: trả lời phản biện 3 bằng workload có chi phí tăng theo basket size. Với mỗi basket b có k_b sản phẩm distinct, số unordered pairs là k_b(k_b−1)/2. Tổng P là sum qua tất cả baskets. Số distinct graph edges có thể nhỏ hơn P.

- [ ] E3-01 oracle fixture: basket lặp item, singleton, hai baskets cùng pair; tính bằng tay, so sánh graph thực tế. Kiểm tra src < dst, no self-loop, no duplicate edges, sum edge weights = P (trên đúng scope trước/sau filter được khai báo), weighted-degree invariant và isolated catalog vertices.
- [ ] E3-02 scale sweep: ít nhất 3 mức representative workload nhỏ/vừa/lớn trong budget, deterministic nested user/basket subsets nếu phù hợp; giữ cấu hình cố định. Ghi N orders/items/users, distribution k, P, edges, wall time, shuffle bytes, task skew (max/median hoặc percentile), spill/GC/peak nếu có. Không tăng số dòng bằng cách lặp data mà không ghi rõ.
- [ ] E3-03 kiểm chứng integer outputs và PageRank qua fresh sessions cùng config. Dùng tolerance số thực định trước; nếu fingerprint vẫn khác, cô lập ordering/numeric nondeterminism và ghi actual deviation. Không sửa thuật toán chỉ để hash trùng, không claim đã biết root cause.
- [ ] E3-04 giải thích self-join/aggregation/shuffle và iterative PageRank, weighted degree khác PageRank topology. Nếu resource cho phép, thêm comparator local Pandas/DuckDB cùng semantics và budget như P2; nếu không, workload metrics vẫn đủ để giải thích vì sao cần parallel processing, không chứng minh vượt mọi single-machine engine.

**DoD:** oracle PASS; scale sweep hoặc các mức đo thực tế có lý do thiếu; integer correctness và numerical reproducibility được báo cáo trung thực. Lưu graph plan, metrics, output summary và dữ liệu dựng chart.

### T09 — E4: Stateful streaming, event time và recovery (P1)

Dùng deterministic synthetic sequence với expected output tính trước; cùng topic/run identity trong restart test; topic mới/checkpoint mới giữa các case độc lập. Giữ default nếu có thể: window 120 phút, slide 5 phút, short-count 30 phút, watermark 10 phút, trigger 10 giây, Top-20; nếu rút ngắn cho test, ghi rõ effective config. Bật immutable finalized bundles khi cần Hybrid/API.

| Case | Kịch bản và tiêu chí |
|---|---|
| E4-01 | Clean replay: planned/acked/consumed terminal offsets reconcile theo partition; log invalid count; finalized windows đúng oracle |
| E4-02 | On-time, out-of-order trong giới hạn và beyond-watermark events: ghi actual watermark/progress; kiểm tra output mong đợi theo query/state; không suy từ wall clock |
| E4-03 | Duplicate event_id trong state horizon và invalid payload: dedup/invalid accounting theo contract; ghi giới hạn khi state đã evict |
| E4-04 | Stop sau completed microbatch, restart Spark process với checkpoint/topic/state phù hợp, replay phần còn lại; đối chiếu offsets/batch IDs, sink/output và baseline uninterrupted. Nếu thử crash giữa sink/commit thì tách scenario, ghi failure boundary |
| E4-05 | Bounded rate/capacity smoke ở vài mức phù hợp RAM, Kafka partitions và actual consumption; đo input/processed rows per second, lag, batch duration, state rows/memory, GC/spill, sink receipts. Không cố chạy 456-day feed nếu có nguy cơ OOM |

Phân biệt Kafka ack latency, processing/batch duration và ingestion-to-finalized-output (bao gồm watermark delay/clock skew); không gộp thành UI latency. Finite replay drain không chứng minh tail finalized; dùng event-time advance có kiểm soát hoặc ghi pending tail. Sink Mongo row và immutable bundle có semantics khác nhau; kiểm tra cả đường cần claim. Checkpoint restart không chứng minh end-to-end exactly-once qua HDFS/Kafka/Mongo, cũng không chứng minh node loss/HA. Nếu heap exhaustion tái hiện, giữ log, điều chỉnh bounded workload/rate/window với config được ghi lại, không bỏ case thất bại.

**DoD:** E4-01–04 có actual evidence và oracle hoặc limitation rõ; E4-05 bounded smoke có resource/lag profile hoặc blocker; kết luận recovery scope và state cost. Không lấy C8B làm evidence restart.

### T10 — M4 live acceptance, recommendation và browser (P1)

- [ ] M4A: fit ALS với prior-only interactions, parameter selection bằng prior-history holdout; official train chỉ dùng final evaluation. Lưu model generation, parameters, cohort, K, coverage/cold-start handling, metrics và baseline popularity/personal frequency trên cùng cohort. Một subset evaluation không được so sánh trực tiếp với historical full cohort như cải thiện model.
- [ ] M4B: liên kết E3 và ready graph generation; không gọi topology PageRank là weighted PageRank. Xác nhận output/version được publish và có thể đọc.
- [ ] M4C: kiểm tra ready source identity, cutoff của finalized bundle, missing/stale source handling, deterministic Top-K và immutable per-user version/readiness pointer; xác nhận default lambda 0.7, graph-score term không được kích hoạt trong CLI mặc định. Chạy controlled responsiveness demo với trend input thay đổi, báo cáo cả trường hợp top-1 không đổi. Không gọi đây là accuracy test.
- [ ] Data leakage gate: ordinary replay chứa prior + official train, payload không có eval_set, timestamps là synthetic. Không dùng trend này để chấm held-out train. Nếu nhóm chọn temporal Hybrid evaluation, phải có split/cutoff leakage-safe, source identity và comparator cùng cohort; nếu không, giữ Hybrid quality NOT RUN/DEFERRED. Không dùng official test làm ground truth khi thiếu labels.
- [ ] M4D: kiểm tra API bounded reads, missing/empty/unavailable/malformed responses, indexes, readiness và role read-only; kiểm tra Streamlit gọi HTTP, không Mongo trực tiếp; smoke 4 pages với data từ T05 hoặc rerun mới. Xem lại hai browser assertions chưa được giải thích trong historical style regression, ghi expected/actual và fix nếu tái hiện. Screenshot phải đi kèm HTTP JSON và assertion log, phân biệt fixture UI và live upstream.

**DoD:** service/API/UI đọc đúng version của một run; có dữ liệu train/test lineage rõ và controlled Hybrid demo. Chất lượng model không phải acceptance threshold. Không chỉnh UI chỉ để che lỗi upstream.

### T11 — Deployment, capacity, lifecycle (P1/P2)

**P1 — xác nhận deployment thực tế:**

- [ ] Compose: inventory containers, mounts, resource limits, HDFS NameNode/DataNode + RF, Spark master/worker/actual executors, Kafka partitions/broker và Mongo processes. Ghi host count. Thể hiện storage path, checkpoint và network endpoints; không lộ secrets.
- [ ] K8s: đọc acceptance guide; thử static rendering và fresh packaging/image imports; chốt một live fixture demo B2/B3/B4 nếu máy phù hợp. Preflight B3 reserve theo repo: 6 physical CPU cores, 12 GiB available RAM, 40 GiB disk; fixture giới hạn 50 users/5,000 events theo ledger. Đo lại theo hướng dẫn hiện hành, không bypass admission checks. B2 riêng có reserve khác; không coi B2 PASS là B4 PASS.
- [ ] Nếu đủ điều kiện, đo version lock (host/cluster/storage/images/tools), isolated namespace/PVC, B2 serving → B3 pipeline (`input → module1 → module2 → module4 → replay → hybrid`) → B4 14 scenarios theo acceptance guide; lưu session, stage receipts, scenario evidence, API/browser/storage và allowed/denied network paths. Spark chạy local trong Jobs, không được mô tả là distributed executors trên K8s.
- [ ] Nếu không đủ nguồn lực/không được phép deploy: ghi preflight và blocker, mức static/package đã kiểm chứng, phần live NOT RUN/BLOCKED; nhóm quyết định phần trình bày. Không tự tuyên bố thầy miễn Kubernetes/Cloud.
- [ ] Kiểm tra retention/export policy cho HDFS checkpoint, event logs, published Hybrid versions; đo disk use, định nghĩa retention có bảo toàn latest ready version và run evidence. Nếu không triển khai lifecycle automation, ghi manual policy + limitation; không xóa dữ liệu đang dùng hoặc phá checkpoint recovery. Lưu evidence trước teardown; tách runtime PASS và teardown status.

**P2 — chỉ làm nếu có lợi ích rõ và được duyệt:** full-feed stress, multi-worker/multi-host, Kafka partition scaling beyond smoke, K8s full-data hoặc cloud, failure injection mất node, retention automation. Không đặt production-grade HA làm yêu cầu mặc định. Một host nhiều container không chứng minh HA.

**DoD:** topology thật có bằng chứng; K8s có trạng thái rõ cho mỗi phạm vi; giới hạn và cleanup được ghi. Không cần mua cloud để chạy thử nếu chưa được phê duyệt.

### T12 — Fix-forward, regression và final clean rerun (P0)

- [ ] Review các phát hiện E1–E4, live M4, deployment; phân loại correctness/blocker vs optimization vs cosmetic. Fix tối thiểu cần thiết; code review chéo, chạy test liên quan + regression, giữ failed receipts.
- [ ] Đồng bộ tài liệu đã duyệt: README, Proposal/REVISION_SCOPE, progress/ledger, runbook và effective config. Ghi implemented/verified/planned đúng; không sửa historical numbers hoặc dùng docs thay evidence.
- [ ] Chốt release-candidate SHA sạch; clean representative E2E rerun với config/profile đã pin, test/live API/readback. Rerun từng experiment bị ảnh hưởng bởi diff; ưu tiên toàn bộ E1–E4 trên SHA cuối nếu khả thi. Evidence cũ vẫn phải ghi SHA gốc và phạm vi; không gán SHA cuối cho kết quả trước đó.
- [ ] Chạy các CI workflows liên quan (Fast validation, Module 2 full-data nếu có source, M3 streaming, M4A/B runtime, packaging nếu chọn K8s) trên revision được phép. Nếu schedule chưa tới, dùng supported trigger hoặc local equivalent và ghi rõ không phải scheduled PASS. Full-data có thể NOT RUN/BLOCKED với lý do, không đánh đổi representative run.
- [ ] Kiểm tra runbook từ clean checkout, không phụ thuộc file local ngầm hay cached state. Lưu run logs, CI links, artifact hashes và failure inventory. Review cross-module contracts và output lineage.

**DoD:** một candidate có thể tái lập; không còn lỗi P0 correctness/blocker trong scope Must-have; tất cả exception được nhóm duyệt và ghi rõ. Nếu còn lỗi chặn, không gọi toàn hệ thống PASS. Không tự merge/push khi chưa được giao.

## 5. Evidence of Truth — quy tắc và ma trận claim

“Evidence of Truth” là bộ bằng chứng có thể kiểm toán, không phải bộ screenshot đẹp hoặc bảng số liệu viết tay. Mỗi claim cần có source identity, scope, phương pháp kiểm tra, actual outputs và link/path artifact. Chỉ dùng kết quả PASS trong đúng phạm vi của nó; kết quả FAIL có giá trị để phân tích hạn chế. NOT RUN không phải PASS/FAIL.

| Claim ID | Claim có thể trình bày nếu có chứng cứ | Evidence tối thiểu | Nguồn task |
|---|---|---|---|
| C01 | Đã khôi phục input có thể tái lập | Source provenance, 6 CSV schema/count/hash, fetch/receipt exit, CI hoặc local log | T02 |
| C02 | Dữ liệu được lưu và đọc từ HDFS | Actual paths, HDFS listing/report, raw hashes, curated readback/schema/count, RF | T03/T05 |
| C03 | Xử lý batch trên Spark với executor được xác định | Spark REST/UI, actual allocation, physical plan, stage/event logs, host topology | T05/T07 |
| C04 | Xử lý dữ liệu lỗi đúng policy | E1 oracle, expected/actual, diagnostics, output before/after identity | T06 |
| C05 | Broadcast join cải thiện/không cải thiện trong môi trường đo | Equal outputs, SMJ/BHJ plan, trials, shuffle & memory | E2-01 |
| C06 | Partition pruning giảm scan trên predicate tương đương | Filter/scan plan, outputs equal, bytes/partitions, timing | E2-02 |
| C07 | Cache có trade-off build vs reuse | Build/reuse/uncached trials, memory, break-even | E2-03 |
| C08 | Co-purchase workload có pair expansion, shuffle | k distribution, P, distinct edges, weight invariants, scale/time/resource data | T08 |
| C09 | Streaming có event-time state, late handling và bounded dedup | Input timeline, event IDs, offsets, watermarks, expected vs actual windows, sink results | E4-01–03 |
| C10 | Checkpoint continuation trong failure model đã thử | Separate process identities, checkpoint, progress/offset before-after, oracle uninterrupted vs resumed | E4-04 |
| C11 | Capacity được quan sát ở bounded rates | Actual rate, lag, state size/memory, batch latency, failures | E4-05 |
| C12 | ALS training/evaluation không trộn official train vào training | Split receipt, parameters, cohort/K, baselines, output version | T10 |
| C13 | Hybrid kết hợp long-term & finalized trend signals | Ready generations, cutoff, effective scoring, controlled ranking before/after; không phải accuracy | T10 |
| C14 | Live serving/dashboard sử dụng output pipeline | Mongo readback, HTTP response, browser assertion + screenshot cùng run/version | T05/T10/T12 |
| C15 | Deployment scope được nghiệm thu | Actual Compose topology hoặc K8s measured lock + B2/B3/B4 scenario receipts (scope riêng) | T11 |
| C16 | Pipeline tái lập trên release candidate | Clean SHA, environment/input/config manifests, E2E run, regression/CI links | T12 |

Tất cả C01–C16 là claim candidates, **chưa được đánh dấu fresh PASS trong tài liệu này**. Claim không đủ evidence phải loại khỏi phần thành tựu hoặc đổi thành limitation/future work. Không ghép một hình Spark UI từ run A, số đo run B và screenshot dashboard fixture C thành một claim E2E.

### 5.1. Trả lời trực tiếp ba phản biện

| Phản biện | Deliverable trả lời | Claims chính |
|---|---|---|
| Data lưu ở đâu, xử lý ở đâu? | As-built architecture + runtime topology + bảng data lineage: path, format, stage, process, output, identity. Giải thích HDFS block storage, Kafka logs, Spark execution/local shuffle và Mongo serving | C02, C03, C09, C14, C15 |
| Ingestion/cleaning xử lý lỗi ra sao? | Data-quality case matrix, validation rules, rejection diagnostics, preservation test, fail-fast vs quarantine trade-off, giới hạn Pandas | C01, C04 |
| Vì sao cần Big Data thay vì min/max/avg? | Co-purchase pair expansion, actual physical plans, shuffle/skew/resource measurements; join/pruning/cache results; stateful streaming và iterative ALS/PageRank; chỉ rõ trường hợp overhead lớn | C05–C13 |

## 6. T13 — Đóng gói evidence và internal acceptance (P0)

- [ ] Tổng hợp mọi run receipts, actual metrics và scripts dùng để parse/vẽ chart. Giữ số liệu raw, derivation formula, units, scope, denominators; chart có thể regenerate.
- [ ] Điền acceptance matrix mỗi module, E1–E4, deployment, API/UI, source và CI. Một reviewer khác xác minh artifact tồn tại và mở được, kiểm tra checksum, kiểm tra logic claim và cố gắng tái lập ít nhất một smoke/test đã chọn.
- [ ] Phân biệt source-level implementation, historical receipt, fixture, representative runtime, full runtime. Dùng cùng run IDs để nối data path; ghi thiếu archive không được phục dựng giả.
- [ ] Kiểm tra lỗi còn mở, blockers, deferred scope và mọi giới hạn: one node, HDFS RF=1, synthetic time, train leakage, mutable sink vs finalized bundles, PageRank semantics, graph fingerprint, config intent/effective, retention, browser. Mỗi claim trên slide phải khớp evidence matrix.
- [ ] Khóa evidence release ID + SHA; export báo cáo/tables/charts đã review, backups hoặc private storage có quyền truy cập. Không đưa raw data, credentials, connection strings nhạy cảm hoặc private logs lên public repo.

**DoD:** Evidence freeze manifest, acceptance matrix đầy đủ, danh sách limitations, reviewer sign-off. Không còn claim không thể trace. Việc hoàn tất tài liệu không thay thế kết quả test.

## 7. Cấu trúc evidence đề xuất

Đây là quy ước mới được đề xuất, không phải các đường dẫn đã tồn tại trong repo. Giữ artifacts lớn/nhạy cảm ở storage riêng; trong Git chỉ lưu index, summaries và artifact links/hash phù hợp. Có thể dùng tên khác theo runbook hiện có.

```text
evidence/
  index.md
  release-manifest.json
  acceptance-matrix.md
  defect-log.md
  limitations.md
  historical/                 # original identity, archive availability
  runs/<run-id>/
    manifest.json             # commit, input, runtime, config, timestamps
    commands.log
    source-receipt.json
    environment.json
    effective-config.json
    topology/
    m1/ m2/ m3/ m4/           # receipts, output checks, readback, logs
    deployment/               # compose or k8s receipts
    failures/                 # preserved logs, not edited
    checksums.sha256
  experiments/E1/             # cases, expected/actual, hashes
  experiments/E2/             # trials.csv, plans, metrics, equality
  experiments/E3/             # scale.csv, oracle, graph receipts
  experiments/E4/             # timeline, progress, offsets, recovery
  figures/                    # chart data + regeneration command
  slide-claim-map.md
```

### 7.1. Receipt schema tối thiểu (mẫu, chưa có dữ liệu thực nghiệm)

```yaml
run_id: null
experiment_id: null
status: NOT_RUN
scope: null                    # fixture / representative / full
source:
  commit_sha: null
  dirty: null
  diff_hash: null
input:
  provenance: null
  source_receipt_hash: null
  profile: null
  sampling_seed: null
  row_counts: {}
runtime:
  host_count: null
  hardware: null
  images_and_versions: {}
  effective_config_hash: null
execution:
  command: null
  started_at_utc: null
  ended_at_utc: null
  exit_code: null
validation:
  expected: null
  actual: null
  output_equality: null
  metrics: {}
  artifacts: []                # relative path or URI + sha256 + type
  limitations: []
review:
  reviewer: null
  checked_at: null
```

Một PASS bắt buộc có expected/actual, nguồn artifact và người review; null nghĩa là chưa thu thập, không phải số 0. Với benchmark, lưu CSV mỗi trial (`run_id, experiment_id, arm, trial, warmup, elapsed_s, input_hash, config_hash, output_check, plan_path, shuffle_read_bytes, shuffle_write_bytes, spill_bytes, status`); chỉ tính median từ measured successful trials, ghi failure count và không loại outlier mà không giải thích.

### 7.2. Acceptance matrix — mẫu ban đầu

| ID | Nội dung | Implementation baseline | Fresh status | Run/evidence | Reviewer |
|---|---|---|---|---|---|
| A01 | Verified source / provenance | Fetch/receipt code; historical fetch FAIL | NOT RUN | — | — |
| A02 | Environment / effective topology | Compose + K8s assets | NOT RUN | — | — |
| A03 | M1 + E1 | Validation/guarded publish | NOT RUN | — | — |
| A04 | M2 + E2 | Batch/benchmark code | NOT RUN | — | — |
| A05 | M3 + E4 | Streaming + historical CI | NOT RUN | — | — |
| A06 | M4A | ALS + historical evaluation | NOT RUN | — | — |
| A07 | M4B + E3 | Graph + historical comparison | NOT RUN | — | — |
| A08 | M4C | Hybrid + historical synthetic demo | NOT RUN | — | — |
| A09 | M4D | API/UI + fixture checks | NOT RUN | — | — |
| A10 | Representative E2E | Components implemented | NOT RUN | — | — |
| A11 | K8s fixture B2/B3/B4 | Orchestration implemented | NOT RUN | — | — |
| A12 | Full-data rerun (optional) | Historical M2 PASS, recent fetch FAIL | NOT RUN | — | — |
| A13 | Final regression/CI + release | Historical CI success on baseline | NOT RUN | — | — |

Không tự cập nhật fresh status dựa trên commit metadata hoặc lịch sử CI. Mỗi dòng có thể tách thành nhiều test IDs; PASS chỉ khi mọi điều kiện bắt buộc của phạm vi đã duyệt đều đạt.

## 8. T14 — Technical report, lessons learned và demo rehearsal (P1)

- [ ] Viết technical report từ kết quả đã freeze: problem, as-built Lambda architecture, data contracts, workload, experimental method, results, correctness, limitations, lessons learned. Tách pipeline train/evaluation và inference/serving; ghi synthetic time và prior/train boundary.
- [ ] Mỗi E1–E4 trả lời bốn câu: What did we implement? Why? What did we measure? What did we learn? Ghi cả khi kết quả không tốt hoặc không đủ evidence. So sánh expected vs actual, không viết kết luận trước khi đo.
- [ ] Chuẩn bị runbook demo: source/profile/SHA, service startup, commands đã xác thực, expected data locations, live outputs, timing quan sát được, fallback là recorded run có label rõ nếu live demo lỗi. Không dùng fixture giả làm live run.
- [ ] Rehearse với nhóm: từng người trình bày phần mình và review chéo một phần khác; kiểm tra demo dependency, mở được artifacts/API, người nghe có thể hỏi theo ba phản biện.
- [ ] Chuẩn bị slide brief bằng tiếng Anh (chưa tạo slide): claim IDs, figure/table inputs, citations, as-built diagram, train pipeline một slide và test/evaluation pipeline một slide theo yêu cầu đã ghi trong handoff, experiments và limitations. Chọn số slide sau khi biết evidence thực tế.

**DoD:** technical report và evidence notes thống nhất; demo rehearsal ghi nhận PASS/FAIL; có slide brief, không có claim chưa kiểm chứng được trình bày như thành tựu.

## 9. T15 — Slide readiness gate (chỉ thực hiện khi được giao)

- [ ] Scope đã được duyệt; SHA, data provenance, environment và effective config đã khóa.
- [ ] Có representative E2E với readback hoặc ghi cụ thể nhánh không chạy; E1–E4 có actual results hoặc limitations công khai.
- [ ] Đã trả lời ba phản biện bằng evidence, không chỉ sơ đồ/tên công nghệ.
- [ ] Acceptance matrix và claim map đã review; số liệu lịch sử/fixture/current được phân biệt.
- [ ] Chart tái lập được, source links mở được, các claim accuracy/scalability/HA/exactly-once không vượt phạm vi.
- [ ] Demo rehearsal và nội dung technical report đã hoàn tất ở mức nhóm chấp nhận.
- [ ] Người dùng giao nhiệm vụ tạo slide.

Khi đạt gate, dùng HUST Beamer ZIP trong Sources, tiếng Anh, ưu tiên evidence và lessons learned; không lặp Proposal. Slide chỉ trích xuất sự thật đã xác minh, không phải nơi để đặt thêm kết quả. Rà soát PDF/Overleaf layout, alignment và readability sau khi tạo. Nếu gate chưa đạt, chỉ soạn outline có nhãn planned khi được yêu cầu.

## 10. Phân công đề xuất (5 vai trò, chưa gán người)

| Vai trò | Owner chính | Review chéo đề xuất | Deliverables |
|---|---|---|---|
| A – Data quality/storage | T02, M1 T05, T06 | B | Verified input, E1, HDFS lineage |
| B – Batch/performance | M2 T05, T07 | D | Spark trials, plans, runtime topology |
| C – Streaming | M3 T05, T09 | A | Event oracle, offsets, recovery/lag |
| D – Graph/recommendation | M4A/B/C T05, T08, phần T10 | C | Graph complexity, split/evaluation/ranking |
| E – Integration/CI/docs | T00/T01/T03/T04 coordination, M4D, T11–T14 | A–D | Clean E2E, CI, deployment, evidence release |

Cả nhóm tham gia T00 và T12–T14; mỗi work package có owner chịu trách nhiệm và một reviewer khác. Vai trò E điều phối chứ không tự làm thay tất cả. Chốt tên thành viên và ngày hạn thực tế khi biết lịch báo cáo; không tự đặt deadline khi chưa được cung cấp.

## 11. Scope mở rộng có điều kiện (P2)

| Hạng mục | Chỉ nâng lên scope chính nếu | Không được claim trước khi |
|---|---|---|
| Bronze/Silver/Quarantine, Spark distributed ETL | Fail-fast/Pandas không đáp ứng scope nhóm chốt hoặc có mục tiêu so sánh rõ | Có code, lineage, reject reconciliation, tests và run receipts |
| DuckDB/Pandas comparator | E3/E2 cần đối chứng single-machine engine có cùng workload/semantics | Có equal outputs, resource limits, fair methodology |
| Full-data end-to-end/stress | Source hợp lệ và capacity đủ; có giá trị kỹ thuật | Có fresh full profile receipts; historical batch không thay thế |
| Multi-host/K8s distributed Spark, HA | Có nguồn lực, thời gian, câu hỏi học tập cụ thể | Có actual host/executor topology và failure/capacity evidence |
| Temporal Hybrid quality, tuning, Connected Components | Nhóm thật sự chọn mục tiêu model/graph mở rộng | Có leakage-safe evaluation hoặc algorithm tests đúng scope |
| UI nâng cao, lifecycle automation | Cần cho demo/operational correctness | Có acceptance riêng |

Không tự mở rộng chỉ vì Proposal mới liệt kê. Không tự xóa existing features. Nếu scope thay đổi, cập nhật T00, dependencies, acceptance matrix và lý do trước khi code.

## 12. Việc giao ngay và checkpoint quản lý

**Nhiệm vụ đầu tiên:** chốt T00 (`REVISION_SCOPE.md`) và T01 (baseline/evidence protocol). **Lỗi kỹ thuật đầu tiên:** T02 (Kaggle 404). Sau T02, làm preflight + regression trước khi đo, rồi chạy E2E baseline. Nhóm không nên bắt đầu bằng model tuning, thêm công nghệ hoặc làm slide.

| Checkpoint | Điều kiện chuyển tiếp |
|---|---|
| G0 Scope lock | T00–T01 duyệt; priorities, acceptance, roles, dataset profiles |
| G1 Reproducible setup | T02–T04 đạt cho profile chọn; blocker full-data ghi rõ |
| G2 Baseline integration | T05 có E2E receipts hoặc partial/blocker inventory |
| G3 Experiments complete | T06–T11 có actual findings; fix và scope exceptions rõ |
| G4 Evidence freeze | T12–T13 release candidate, claim map, reviewer sign-off |
| G5 Presentation ready | T14 hoàn tất, T15 checklist đạt và người dùng giao slide |

Nếu một gate bị BLOCKED, chỉ tiếp tục các task không phụ thuộc, không hạ acceptance tiêu chí sau khi nhìn kết quả. Báo cáo mỗi task theo mẫu: `Task ID | SHA | scope | status | expected | actual | artifact | blocker | next action | reviewer`.

## 13. Nguồn và giới hạn của roadmap

**Tài liệu bàn giao:** `Instacart_Project_Chat_Handoff_2026-12-03(1).md`, mục 2–4 (guideline và phản hồi thầy), 5–7 (implementation và historical evidence/CI), 8–14 (proposal discrepancies, revision, slide requirements, outstanding work). Phản hồi thầy được tiếp nhận từ bản bàn giao, không xác minh độc lập ảnh gốc trong lần lập kế hoạch này.

**Repository source/documentation (pin theo baseline SHA):**

- [README.md](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/README.md), [progress.md](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/progress.md), [implementation-ledger.md](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/implementation-ledger.md).
- [acceptance.md](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/acceptance.md), [AGENTS.md](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/AGENTS.md), [fetch_instacart.py](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/scripts/fetch_instacart.py).
- [Docker runbook](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/docker.md), [Module 3 contracts](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/module3-contracts.md), [Module 4 plan](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/module4-plan.md), [Kubernetes guide](https://github.com/mihikari29/instacart-market-basket-analysis/blob/662a8974997ba9e1358097fc8f347c7ffe93b672/docs/kubernetes.md): runbook links được xác định từ tài liệu repo; đọc chi tiết trước khi thực thi.

**Actions đã đối chiếu danh sách trong lần lập kế hoạch:** [M2 29/11 FAIL](https://github.com/mihikari29/instacart-market-basket-analysis/actions/runs/46251992361) (đã kiểm tra steps: fetch failure, Spark downstream skipped), [22/11 FAIL](https://github.com/mihikari29/instacart-market-basket-analysis/actions/runs/45009102155), [15/11 FAIL](https://github.com/mihikari29/instacart-market-basket-analysis/actions/runs/43699100977), [08/11 FAIL](https://github.com/mihikari29/instacart-market-basket-analysis/actions/runs/42465177778), [01/11 PASS](https://github.com/mihikari29/instacart-market-basket-analysis/actions/runs/41292327147), [Fast validation 30/10](https://github.com/mihikari29/instacart-market-basket-analysis/actions/runs/41072149689), [M3 30/10](https://github.com/mihikari29/instacart-market-basket-analysis/actions/runs/41072149612), [M4A/B 30/10](https://github.com/mihikari29/instacart-market-basket-analysis/actions/runs/41072149571). Root-cause HTTP 404 từ log lịch sử được ghi trong handoff và URL hardcode đã được đối chiếu trong script; chưa thử tải nguồn trong lần lập roadmap.

**Giới hạn:** Chưa chạy code, chưa sửa repository, chưa trigger CI, chưa nghiệm thu runtime, chưa kiểm tra trực tiếp toàn bộ artifacts/logs hoặc toàn bộ source. Chưa có deadline, capacity hiện tại của máy, nguồn thay thế được xác minh, phân công tên và approval của nhóm. Các task IDs, priorities, benchmark protocol, case matrix, evidence schema, scope freeze gates và vai trò là đề xuất quản lý/kỹ thuật, không phải yêu cầu nguyên văn của thầy. Khi thực thi, kiểm tra HEAD, runbook và environment lại; không coi file kế hoạch là bằng chứng đã thực hiện.
