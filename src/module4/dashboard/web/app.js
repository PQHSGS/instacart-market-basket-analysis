(() => {
  "use strict";

  const state = {
    catalog: null,
    benchmarks: null,
    alsEval: null,
    cluster: null,
    activeProductId: null,
    activeProductName: null,
    activeUserId: null,
    batchBaseline: {},
    streamTimer: null,
    streamInFlight: false,
    hybridInFlight: false,
    clusterInFlight: false,
    benchPollTimer: null,
    recoveryPollTimer: null,
    stressPollTimer: null,
    rushInFlight: false,
    rushTargetPid: null,
    lastDispatchedText: "Ready",
    lastDispatchedSub: "Click a Kafka scenario above",
  };

  const $ = (id) => document.getElementById(id);

  function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    })[ch]);
  }

  function fmtNum(v, digits = 0) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
    return Number(v).toLocaleString("en-US", {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    });
  }

  function fmtBytes(bytes) {
    const n = Number(bytes);
    if (!Number.isFinite(n) || n <= 0) return "0 B";
    if (n >= 1024 ** 3) return `${(n / 1024 ** 3).toFixed(2)} GB`;
    if (n >= 1024 ** 2) return `${(n / 1024 ** 2).toFixed(2)} MB`;
    if (n >= 1024) return `${(n / 1024).toFixed(1)} KB`;
    return `${n} B`;
  }

  async function apiRequest(url, options = {}, timeoutMs = 10000) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const resp = await fetch(url, {
        ...options,
        headers: { Accept: "application/json", ...(options.headers || {}) },
        signal: controller.signal,
      });
      const data = await resp.json();
      if (!resp.ok) {
        const msg = data?.error?.message || `HTTP ${resp.status}`;
        throw new Error(msg);
      }
      return data;
    } finally {
      clearTimeout(timer);
    }
  }

  function apiGet(url, timeoutMs = 10000) {
    return apiRequest(url, {}, timeoutMs);
  }

  function renderTabs() {
    document.querySelectorAll(".tab").forEach((btn) => {
      btn.addEventListener("click", () => {
        const target = btn.dataset.tab;
        document.querySelectorAll(".tab").forEach((b) => {
          b.classList.toggle("active", b === btn);
          b.setAttribute("aria-selected", String(b === btn));
        });
        document.querySelectorAll(".tab-panel").forEach((panel) => {
          panel.classList.toggle("active", panel.id === `tab-${target}`);
        });
        if (target === "streaming") refreshStreaming();
        if (target === "serving") serveHybridUser();
      });
    });
  }

  function renderBars(container, rows) {
    container.innerHTML = "";
    if (!rows.length) {
      container.innerHTML = `<p class="muted">No finalized trend rows available yet.</p>`;
      return;
    }
    const peak = Math.max(...rows.map((r) => Number(r.value) || 0), 1e-9);
    rows.forEach((r) => {
      const row = document.createElement("div");
      row.className = "bar-row";
      const pct = Math.max(2, Math.min(100, (Number(r.value) / peak) * 100));
      row.innerHTML = `
        <span class="bar-label" title="${esc(r.label)}">${esc(r.label)}</span>
        <div class="bar-track"><div class="bar-fill" style="width:${pct.toFixed(1)}%"></div></div>
        <span class="bar-val">${esc(r.display ?? fmtNum(r.value, 4))}</span>
      `;
      container.appendChild(row);
    });
  }

  /* ---------------- SCENARIO A: BATCH EVIDENCE & ENGINE COMPARISON ---------------- */

  function renderTab1() {
    const arts = state.benchmarks?.artifacts || {};
    const comp = arts.storage_compression || {};
    const ing = arts.ingestion_manifest || {};
    const bench = arts.live_module2_benchmarks || arts.archived_benchmarks || {};
    const m4Spark = arts.live_module4_spark_metrics || {};
    const m4Graph = arts.live_module4_graph_validation || {};

    if (comp.compression_ratio) {
      $("kpi-compression").textContent = `${Number(comp.compression_ratio).toFixed(2)}×`;
      const evNote = ing.events ? ` (${fmtNum(ing.events)} events)` : "";
      $("kpi-compression-sub").textContent = `Local files: ${comp.raw_csv_mb} MB CSV → ${comp.clean_parquet_mb} MB Parquet${evNote}`;
    } else if (ing.events) {
      $("kpi-compression").textContent = "Unavailable";
      $("kpi-compression-sub").textContent = `Encoding-size comparison unavailable; manifest describes ${fmtNum(ing.events)} events across ${fmtNum(ing.days)} dates`;
    }

    const getTm = (arm) => arm?.task_metrics || arm?.trials?.[0]?.task_metrics || {};
    const getMatched = (arm) => arm?.matched_rows || arm?.trials?.[0]?.result?.[0]?.events || null;

    const jb = bench.join_benchmark || {};
    const jbBroad = jb.broadcast_hash || {};
    const jbSort = jb.sort_merge || {};
    const jbBroadTm = getTm(jbBroad);
    const jbSortTm = getTm(jbSort);
    const jbRatio = jbBroad.median_seconds > 0 ? jbSort.median_seconds / jbBroad.median_seconds : 0;
    $("kpi-join").textContent = jbRatio ? `${jbRatio.toFixed(2)}×` : "—";
    const shufBroad = jbBroadTm.shuffle_read_bytes;
    const shufSort = jbSortTm.shuffle_read_bytes;
    const shufRatio = shufBroad > 0 && shufSort > 0 ? Math.round(shufSort / shufBroad) : 0;
    $("kpi-join-sub").textContent = jbBroad.median_seconds
      ? `${jbBroad.median_seconds.toFixed(2)}s vs ${jbSort.median_seconds.toFixed(2)}s${shufRatio ? ` | ${fmtNum(shufRatio)}× less shuffle` : ""}`
      : "vs Sort-Merge Join";

    const pb = bench.partition_pruning || {};
    const pbPart = pb.partition_filter || {};
    const pbDate = pb.date_filter || {};
    const pbPartTm = getTm(pbPart);
    const pbDateTm = getTm(pbDate);
    const pbFullTm = getTm(pb.full_scan);
    const pbRatio = pbPart.median_seconds > 0 && pbDate.median_seconds > 0 ? pbDate.median_seconds / pbPart.median_seconds : 0;
    $("kpi-prune").textContent = pbRatio ? `${pbRatio.toFixed(2)}×` : "—";
    const inPart = pbPartTm.input_bytes;
    const inDate = pbDateTm.input_bytes;
    const byteRatio = inPart > 0 && inDate > 0 ? inDate / inPart : 0;
    const matched = getMatched(pbPart);
    $("kpi-prune-sub").textContent = inPart && inDate
      ? `${fmtBytes(inPart)} vs ${fmtBytes(inDate)} (${byteRatio.toFixed(1)}× fewer bytes${matched ? ` on ${fmtNum(matched)} rows` : ""})`
      : "Recorded date / partition filter timings";

    const groups = Object.values(m4Spark).filter((v) => v && typeof v === "object" && "tasks" in v);
    const totalTasks = groups.reduce((acc, g) => acc + Number(g.tasks || 0), 0);
    const failedTasks = groups.reduce((acc, g) => acc + Number(g.failed_task_attempts || 0), 0);
    const totalInput = groups.reduce((acc, g) => acc + Number(g.input_bytes || 0), 0);
    const totalShuffle = groups.reduce((acc, g) => acc + Number(g.shuffle_read_bytes || 0), 0);
    const m4Tag = m4Spark.run_dir ? `${m4Spark.run_dir}: ` : "";
    $("kpi-stability").textContent = totalTasks ? `${fmtNum(totalTasks)} tasks` : "Unavailable";
    $("kpi-stability-sub").textContent = totalTasks
      ? `${m4Tag}${failedTasks} failed attempts | ${fmtBytes(totalInput)} read | ${fmtBytes(totalShuffle)} shuffle; recovery is measured separately`
      : "No batch stage metrics mounted";

    if (bench.run_dir) $("m2-run-tag").textContent = `${arts.live_module2_benchmarks ? "Stored" : "Archived"} run: ${bench.run_dir}`;

    const steps = [
      {
        title: "1. Clean Data & Dates",
        meta: ing.events
          ? `${fmtNum(ing.events)} events | ${ing.days} represented dates`
          : "Schema contract & sorted event time",
      },
      {
        title: "2. Local columnar preparation",
        meta: comp.compression_ratio
          ? `${comp.raw_csv_mb} MB CSV → ${comp.clean_parquet_mb} MB (${comp.compression_ratio}× smaller)`
          : "Local encoding-size measurement unavailable",
      },
      {
        title: "3. Query Optimizer",
        meta: shufRatio
          ? `Broadcast join (${fmtNum(shufRatio)}× less shuffle) + in-memory cache`
          : "BroadcastHashJoin + PartitionPruning",
      },
      {
        title: "4. Co-Buy Graph & Staging",
        meta: m4Graph.pair_expansion_count
          ? `${(m4Graph.pair_expansion_count / 1e6).toFixed(2)}M pairs | ${fmtNum(m4Graph.edge_count)} edges | HDFS Parquet stage`
          : "Graph workload telemetry unavailable",
      },
    ];
    $("pipeline-flow-box").innerHTML = steps
      .map((s) => `<div class="pipe-step"><strong>${esc(s.title)}</strong><span>${esc(s.meta)}</span></div>`)
      .join("");

    const cb = bench.cache_benchmark || {};
    const cbCachedTm = getTm(cb.cached_reuse);
    const cbUncachedTm = getTm(cb.uncached);
    const rows = [
      ["Broadcast Hash Join", jbBroad.median_seconds, jbBroadTm.shuffle_read_bytes, jbBroadTm.input_bytes, jbBroadTm.tasks],
      ["Sort-Merge Join", jbSort.median_seconds, jbSortTm.shuffle_read_bytes, jbSortTm.input_bytes, jbSortTm.tasks],
      ["Partition Filter", pbPart.median_seconds, pbPartTm.shuffle_read_bytes, pbPartTm.input_bytes, pbPartTm.tasks],
      ["Unpruned Date Filter", pbDate.median_seconds, pbDateTm.shuffle_read_bytes, pbDateTm.input_bytes, pbDateTm.tasks],
      ["Full Table Scan", pb.full_scan?.median_seconds, pbFullTm.shuffle_read_bytes, pbFullTm.input_bytes, pbFullTm.tasks],
      ["Cached Reuse", cb.cached_reuse?.median_seconds, cbCachedTm.shuffle_read_bytes, cbCachedTm.input_bytes, cbCachedTm.tasks],
      ["Uncached Scan", cb.uncached?.median_seconds, cbUncachedTm.shuffle_read_bytes, cbUncachedTm.input_bytes, cbUncachedTm.tasks],
    ].filter((r) => r[1] != null);

    $("catalyst-table-wrap").innerHTML = rows.length
      ? `<table>
          <thead><tr><th>Spark Strategy</th><th>Bytes Read</th><th>Shuffle Read</th><th>Tasks</th><th>Median Wall</th></tr></thead>
          <tbody>${rows.map((r) => `
            <tr>
              <td>${esc(r[0])}</td>
              <td>${r[3] != null ? fmtBytes(r[3]) : "—"}</td>
              <td>${r[2] != null ? fmtBytes(r[2]) : "—"}</td>
              <td>${r[4] != null ? fmtNum(r[4]) : "—"}</td>
              <td><strong>${Number(r[1]).toFixed(3)}s</strong></td>
            </tr>`).join("")}
          </tbody>
        </table>`
      : `<p class="muted">No Spark Catalyst benchmark summary found.</p>`;

    const stageWrap = $("spark-stages-wrap");
    if (stageWrap) {
      const nodesLbl = m4Graph.vertex_count ? ` (${fmtNum(m4Graph.vertex_count)} Nodes)` : "";
      const stageCatalog = [
        ["module4.input_validation", "Input Scan & Split Validation"],
        ["module4.als.final", "Distributed Matrix Factorization"],
        ["module4.ranker", "Two-Stage Vectorized Feature Engineering & Scoring"],
        ["module4.graph.raw_edges", "Basket Co-Occurrence Pair Expansion"],
        ["module4.graph.final_metrics", `GraphFrames PageRank (Unweighted Topology)${nodesLbl}`],
        ["module4.mongo.recommendations", "Batch View Publication"],
        ["module4.mongo.graph", "Graph Node Publication"],
      ];
      const stageRows = stageCatalog
        .filter(([k]) => m4Spark[k] && typeof m4Spark[k] === "object")
        .map(([k, label]) => [label, m4Spark[k]]);
      const head = $("spark-stages-heading");
      if (head && m4Spark.run_dir) {
        head.textContent = `Distributed Spark Job Execution Telemetry (Run: ${m4Spark.run_dir})`;
      }
      stageWrap.innerHTML = stageRows.length
        ? `<table>
            <thead><tr><th>Distributed Spark Stage</th><th>Tasks (Fails)</th><th>Input Read</th><th>Shuffle R / W</th><th>Spill (Mem / Disk)</th><th>GC / Skew</th><th>Executor Time</th></tr></thead>
            <tbody>${stageRows.map(([label, g]) => `
              <tr>
                <td>${esc(label)}</td>
                <td>${fmtNum(g.tasks)} (<strong>${fmtNum(g.failed_task_attempts || 0)}</strong>)</td>
                <td>${fmtBytes(g.input_bytes || 0)}</td>
                <td>${fmtBytes(g.shuffle_read_bytes || 0)} / ${fmtBytes(g.shuffle_write_bytes || 0)}</td>
                <td>${g.memory_bytes_spilled != null ? `${fmtBytes(g.memory_bytes_spilled)} / ${fmtBytes(g.disk_bytes_spilled || 0)}` : "—"}</td>
                <td>${g.jvm_gc_time_ms != null ? `${(Number(g.jvm_gc_time_ms) / 1000).toFixed(2)}s | ${g.task_skew_ratio != null ? `${Number(g.task_skew_ratio).toFixed(2)}×` : "—"}` : "—"}</td>
                <td><strong>${(Number(g.executor_run_time_ms || 0) / 1000).toFixed(1)}s</strong></td>
              </tr>`).join("")}
            </tbody>
          </table>`
        : `<p class="muted">No distributed Spark stage event metrics loaded yet.</p>`;
    }

    const integrityWrap = $("integrity-contracts-wrap");
    if (integrityWrap) {
      const m4Split = arts.live_module4_split || {};
      const m4Ranker = arts.live_module4_ranker || {};
      const m4Ckpt = arts.live_module4_checkpoint || {};
      const m4Mongo = arts.live_module4_mongo_validation || {};
      const lakeSnaps = arts.live_lakehouse_snapshots || {};
      const snapTables = lakeSnaps.tables || {};
      const snapEntries = Object.entries(snapTables).filter(([, s]) => s && s.snapshot_id);
      const lakeLine = snapEntries.length
        ? `<li><strong>Iceberg ACID:</strong> <code>${esc(lakeSnaps.catalog || "lakehouse")}.${esc(lakeSnaps.namespace || "instacart")}</code> | ${snapEntries.length} tables (${snapEntries.slice(0, 3).map(([t, s]) => `${esc(t)}#${String(s.snapshot_id).slice(-6)}`).join(", ")})</li>`
        : `<li><strong>Iceberg snapshots:</strong> Unavailable (no snapshot receipt mounted).</li>`;
      const splitLine = m4Split.order_sets_disjoint != null
        ? `<li><strong>Holdout Split:</strong> <code>disjoint=${String(m4Split.order_sets_disjoint)}</code> | <code>train_overlap=${fmtNum(m4Split.official_train_overlap)}</code> | ${fmtNum(m4Split.training_orders)} train / ${fmtNum(m4Split.heldout_orders)} eval orders</li>`
        : `<li><strong>Holdout Split:</strong> Unavailable (no split receipt mounted).</li>`;
      const featCount = Array.isArray(m4Ranker.feature_columns) ? m4Ranker.feature_columns.length : null;
      const fsSource = m4Ranker.feature_store_source
        ? ` | Features: <code>${esc(m4Ranker.feature_store_source)}</code>${m4Ranker.user_features_snapshot_id ? `#${String(m4Ranker.user_features_snapshot_id).slice(-6)}` : ""}${featCount ? ` (${featCount})` : ""}`
        : "";
      const graphScope = m4Ranker.holdout_graph_scope ? ` | Graph: <code>${esc(m4Ranker.holdout_graph_scope)}</code>` : "";
      const rankerLine = m4Ranker.holdout_roc_auc != null
        ? `<li><strong>Stage-2 Ranker:</strong> ROC-AUC <strong>${Number(m4Ranker.holdout_roc_auc).toFixed(4)}</strong> (<code>${esc(m4Ranker.auc_evaluation_scope || "out_of_sample_user_fold")}</code>)${fsSource}${graphScope}${m4Ckpt.reused_als_model != null ? ` | ALS: <code>${m4Ckpt.reused_als_model ? "reused" : "trained"}</code>` : ""}</li>`
        : (fsSource
          ? `<li><strong>Feature Lineage:</strong>${fsSource}${graphScope}</li>`
          : `<li><strong>Stage-2 Ranker:</strong> Unavailable (no ranker receipt mounted).</li>`);
      const impPairs = Object.entries(m4Ranker.feature_importances || {})
        .sort((a, b) => Number(b[1]) - Number(a[1]))
        .slice(0, 4)
        .map(([k, v]) => `${esc(k)} ${(Number(v) * 100).toFixed(1)}%`)
        .join(", ");
      const impLine = impPairs ? `<li><strong>Top Learned Weights:</strong> ${impPairs}</li>` : "";
      const mongoLine = m4Mongo.single_writer_policy
        ? `<li><strong>Mongo Swap:</strong> <code>${esc(m4Mongo.single_writer_policy)}</code> | ${fmtNum(m4Mongo.recommendations?.documents)} user recs + ${fmtNum(m4Mongo.graph?.documents)} nodes</li>`
        : `<li><strong>Mongo Swap:</strong> Unavailable (no publication receipt mounted).</li>`;
      integrityWrap.innerHTML = `<ul style="margin:0;padding-left:1.15rem">${lakeLine}${splitLine}${rankerLine}${impLine}${mongoLine}</ul>`;
    }

    const evalWrap = $("eval-als-wrap");
    if (evalWrap) {
      const liveEval = arts.live_module4_evaluation;
      const evalDoc = liveEval || state.alsEval;
      const evalSourceLabel = liveEval ? `Stored run: ${liveEval.run_dir || "current"}` : "Archived full run";
      const head = $("eval-als-heading");
      if (head) head.textContent = `Offline Ranking Evaluation (${evalSourceLabel})`;
      const cohort = evalDoc?.cohorts?.all_official_train_users;
      const metricsMap = cohort?.metrics || {};
      const modelOrder = [
        ["unified_ranker", "Unified Ranker"],
        ["als", "ALS Factors"],
        ["personal_frequency", "Personal Freq."],
        ["global_popularity", "Global Pop."],
      ].filter(([k]) => metricsMap[k]);
      const evalRows = [];
      for (const [mKey, mLabel] of modelOrder) {
        for (const kStr of ["10", "20"]) {
          const rec = metricsMap[mKey]?.[kStr];
          if (rec) evalRows.push([mLabel, kStr, rec]);
        }
      }
      const hist = evalDoc?.history_subgroups || {};
      const historyModel = metricsMap.unified_ranker ? "unified_ranker" : "als";
      const historyLabel = historyModel === "unified_ranker" ? "Unified ranker" : "ALS";
      const reordUnified = hist.reordered?.[historyModel]?.["10"]?.recall_at_k;
      const newUnified = hist.new_to_user?.[historyModel]?.["10"]?.recall_at_k;
      const histNote = reordUnified != null || newUnified != null
        ? `<p class="muted small-note" style="margin:0.45rem 0 0"><strong>${historyLabel} recall@10 by purchase history:</strong> Repeat = <strong>${reordUnified != null ? Number(reordUnified).toFixed(4) : "—"}</strong> | New to user = <strong>${newUnified != null ? Number(newUnified).toFixed(4) : "—"}</strong></p>`
        : "";
      const ablationArms = arts.live_module4_performance?.hybrid_evaluation?.ablation_sweep || [];
      const ablationBlock = ablationArms.length
        ? `<h4 class="subhead" style="margin:0.75rem 0 0.35rem;font-size:0.86rem">Hybrid weight sensitivity</h4>
           <p class="small-note muted">Offline comparison using a prior-frequency demand proxy. This measures weight sensitivity, not live streaming freshness.</p>
           <table>
             <thead><tr><th>Arm</th><th>Weights (&alpha;/&beta;/&gamma;)</th><th>NDCG@10</th><th>Recall@20</th><th>Coverage@20</th><th>Gini@20</th></tr></thead>
             <tbody>${ablationArms.map((a) => {
               const m10 = a.metrics?.["10"] || {};
               const m20 = a.metrics?.["20"] || {};
               const w = a.weights || {};
               return `<tr>
                 <td>${esc(a.label)}</td>
                 <td><code>${Number(w.alpha ?? 0).toFixed(1)}/${Number(w.beta ?? 0).toFixed(1)}/${Number(w.gamma ?? 0).toFixed(1)}</code></td>
                 <td><strong>${fmtNum(m10.ndcg_at_k, 4)}</strong></td>
                 <td>${fmtNum(m20.recall_at_k, 4)}</td>
                 <td>${fmtNum(m20.catalog_coverage)}</td>
                 <td>${m20.popularity_gini != null ? fmtNum(m20.popularity_gini, 3) : "—"}</td>
               </tr>`;
             }).join("")}</tbody>
           </table>`
        : "";
      evalWrap.innerHTML = evalRows.length
        ? `<table>
            <thead><tr><th>Model</th><th>K</th><th>NDCG</th><th>MAP</th><th>Recall</th><th>Cov.</th><th>Gini</th><th>Entropy</th></tr></thead>
            <tbody>${evalRows.map(([mLabel, kStr, rec]) => `
              <tr>
                <td>${esc(mLabel)}</td>
                <td>${esc(kStr)}</td>
                <td><strong>${fmtNum(rec.ndcg_at_k, 4)}</strong></td>
                <td>${fmtNum(rec.map_at_k, 4)}</td>
                <td>${fmtNum(rec.recall_at_k, 4)}</td>
                <td>${fmtNum(rec.catalog_coverage)}</td>
                <td>${rec.popularity_gini != null ? fmtNum(rec.popularity_gini, 3) : "—"}</td>
                <td>${rec.normalized_entropy != null ? fmtNum(rec.normalized_entropy, 3) : "—"}</td>
              </tr>`).join("")}
            </tbody>
          </table>${histNote}${ablationBlock}`
        : `<p class="muted">Evaluation metrics unavailable yet.</p>`;
    }
  }

  function renderEngineBenchmark(data) {
    const box = $("pandas-vs-spark-box");
    const btn = $("btn-live-bench");
    if (!data) return;

    const lim = data.memory_limit_mib;
    const pd = data.pandas || {};
    const sp = data.spark || {};
    if (btn) {
      btn.disabled = Boolean(data.running) || !data.dataset_available;
      btn.textContent = data.running ? "Comparison running…" : "Run comparison";
    }

    if (pd.status === "idle" && sp.status === "idle") {
      box.innerHTML = `<p class="muted">Sequential Pandas vs. Spark 32.43M+3.42M join/groupby under a <strong>${fmtNum(lim)} MiB sampled RSS budget</strong> and <strong>${fmtNum(data.timeout_seconds)}s deadline</strong> (Spark includes driver + worker RSS; requires idle workers).</p>`;
      return;
    }

    const pdPct = Math.min(100, (Number(pd.peak_rss_mib || 0) / lim) * 100);
    const spPct = Math.min(100, (Number(sp.peak_rss_mib || 0) / lim) * 100);
    const sparkBreakdown = (eng) => {
      const timing = eng.jvm_startup_seconds != null && eng.query_seconds != null
        ? ` (JVM ${Number(eng.jvm_startup_seconds).toFixed(1)}s + Query ${Number(eng.query_seconds).toFixed(1)}s)`
        : "";
      if (eng.driver_rss_mib != null && eng.executor_rss_mib != null) {
        return `${timing} | Peak total ${fmtNum(eng.peak_rss_mib, 0)} MiB; latest driver ${fmtNum(eng.driver_rss_mib, 0)} + workers ${fmtNum(eng.executor_rss_mib, 0)} MiB`;
      }
      return eng.peak_rss_mib ? `${timing} | Peak ${fmtNum(eng.peak_rss_mib, 0)} MiB Cluster RSS` : timing;
    };
    const statusBadge = (eng, isSpark) => {
      if (eng.status === "crashed") return `<strong style="color:var(--danger)">CRASHED (exit ${eng.exit_code}) @ ${eng.elapsed_seconds.toFixed(2)}s | Peak ${fmtNum(eng.peak_rss_mib, 0)} MiB RSS</strong>`;
      if (eng.status === "completed") return `<strong style="color:var(--ok)">COMPLETED @ ${eng.elapsed_seconds.toFixed(2)}s${isSpark ? sparkBreakdown(eng) : ""}</strong>`;
      if (eng.status === "running") return `<strong style="color:var(--accent)">RUNNING ${eng.elapsed_seconds.toFixed(1)}s | ${fmtNum(eng.current_rss_mib, 0)} MiB ${isSpark ? "Cluster RSS (Driver + Workers)" : "RSS"}</strong>`;
      return `<span class="muted">${esc(eng.status)}</span>`;
    };

    if (!$("bench-log-pd")) {
      box.innerHTML = `
        <div class="replay-track">
          <div class="replay-head"><span>Pandas (${lim} MiB sampled RSS budget)</span><span id="bench-pd-badge"></span></div>
          <div class="replay-bar"><div id="bench-pd-fill" class="replay-fill crash"></div></div>
          <div id="bench-pd-stage" class="replay-stage"></div>
        </div>
        <div class="replay-track">
          <div class="replay-head"><span>Spark (${esc(data.spark_master)} | ${lim} MiB sampled total RSS budget)</span><span id="bench-sp-badge"></span></div>
          <div class="replay-bar"><div id="bench-sp-fill" class="replay-fill spark"></div></div>
          <div id="bench-sp-stage" class="replay-stage"></div>
        </div>
        <div class="bench-logs-grid">
          <div id="bench-log-pd" class="crash-log"></div>
          <div id="bench-log-sp" class="crash-log"></div>
        </div>
        <p id="bench-result-check" class="muted small-note"></p>
        <p id="bench-stream-control" class="muted small-note"></p>
      `;
    }

    $("bench-pd-badge").innerHTML = statusBadge(pd, false);
    $("bench-pd-fill").style.width = `${pdPct.toFixed(1)}%`;
    $("bench-pd-stage").textContent = pd.summary || pd.logs?.[pd.logs.length - 1] || "Waiting";
    $("bench-sp-badge").innerHTML = statusBadge(sp, true);
    $("bench-sp-fill").style.width = `${spPct.toFixed(1)}%`;
    $("bench-sp-stage").textContent = sp.summary || sp.logs?.[sp.logs.length - 1] || "Waiting";
    $("bench-result-check").textContent = data.results_reconciled === true
      ? "All 6 aggregate checks match across both engines."
      : data.results_reconciled === false
        ? "Aggregate checks differ — invalid for timing comparison."
        : "Aggregate reconciliation awaits both engines finishing.";
    $("bench-stream-control").textContent = data.lifecycle_error
      || `Stream container: ${data.stream_control}.`;

    const syncLog = (el, text) => {
      if (el.textContent === text) return;
      const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 20;
      el.textContent = text;
      if (atBottom) el.scrollTop = el.scrollHeight;
    };
    syncLog($("bench-log-pd"), (pd.logs || []).join("\n") || "Pandas idle.");
    syncLog($("bench-log-sp"), (sp.logs || []).join("\n") || "Spark idle.");
  }

  async function refreshEngineBenchmark() {
    try {
      const data = await apiGet("/api/v1/benchmark/engines");
      renderEngineBenchmark(data);
      if (data.running && !state.benchPollTimer) {
        state.benchPollTimer = setInterval(async () => {
          try {
            const cur = await apiGet("/api/v1/benchmark/engines");
            renderEngineBenchmark(cur);
            if (!cur.running) {
              clearInterval(state.benchPollTimer);
              state.benchPollTimer = null;
            }
          } catch {
            clearInterval(state.benchPollTimer);
            state.benchPollTimer = null;
          }
        }, 500);
      }
    } catch (err) {
      $("pandas-vs-spark-box").innerHTML = `<p class="muted">Benchmark endpoint unavailable: ${esc(err.message)}</p>`;
    }
  }

  async function triggerEngineBenchmark() {
    try {
      const data = await apiRequest("/api/v1/benchmark/engines", { method: "POST" });
      renderEngineBenchmark(data);
      refreshEngineBenchmark();
    } catch (err) {
      $("pandas-vs-spark-box").innerHTML = `<p class="muted">Cannot launch live benchmark: ${esc(err.message)}</p>`;
    }
  }

  /* ---------------- SCENARIO B: STREAMING CORRECTNESS ---------------- */

  function renderStreamSparkline(batches) {
    const container = $("stream-sparkline");
    const pts = (batches || []).slice(-24);
    if (!pts.length) {
      container.innerHTML = `<p class="muted" style="padding:1rem">Waiting for non-idle executed Spark batches… Click a Kafka scenario above.</p>`;
      return;
    }
    const w = 540, h = 215, padL = 44, padR = 54, padT = 26, padB = 28;
    const plotW = w - padL - padR, plotH = h - padT - padB;
    const maxRate = Math.max(...pts.map((p) => Number(p.proc_rate || p.input_rate || 0)), 1);
    const maxTrig = Math.max(...pts.map((p) => Number(p.trigger_ms || 0)), 1);
    const maxState = Math.max(...pts.map((p) => Number(p.state_rows_total || 0)), 1);
    const trigLabel = maxTrig >= 1000 ? `${(maxTrig / 1000).toFixed(1)}s` : `${fmtNum(maxTrig)}ms`;

    const coord = (vals, peak) => vals.map((val, i) => {
      const x = padL + (vals.length === 1 ? plotW / 2 : (i / (vals.length - 1)) * plotW);
      const y = padT + plotH - (val / peak) * plotH;
      return { x, y, val };
    });
    const rPts = coord(pts.map((p) => Number(p.proc_rate || p.input_rate || 0)), maxRate);
    const tPts = coord(pts.map((p) => Number(p.trigger_ms || 0)), maxTrig);
    const sPts = coord(pts.map((p) => Number(p.state_rows_total || 0)), maxState);
    const hasState = pts.some((p) => Number(p.state_rows_total || 0) > 0);
    const drops = pts.map((p, i) => {
      const total = Number(p.dedup_dropped || 0) + Number(p.watermark_dropped || 0);
      const x = rPts[i].x;
      return { x, total, dup: Number(p.dedup_dropped || 0), late: Number(p.watermark_dropped || 0), evicted: Number(p.state_rows_removed || 0) };
    }).filter((d) => d.total > 0 || d.evicted > 0);
    const maxDrop = Math.max(...drops.map((d) => Math.max(d.total, d.evicted)), 1);
    const lineStr = (arr) => arr.map((p) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" ");

    container.innerHTML = `
      <svg viewBox="0 0 ${w} ${h}" width="100%" height="215" role="img" aria-label="Spark executed batch throughput, compute time, and RocksDB state">
        <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + plotH}" stroke="#253456" />
        <line x1="${padL}" y1="${padT + plotH}" x2="${w - padR}" y2="${padT + plotH}" stroke="#253456" />
        ${drops.map((d) => {
          const bh = Math.max(4, Math.min(28, (Math.max(d.total, d.evicted) / maxDrop) * 26));
          const col = d.total > 0 ? "#f43f5e" : "#14b8a6";
          return `<rect x="${(d.x - 3).toFixed(1)}" y="${(padT + plotH - bh).toFixed(1)}" width="6" height="${bh.toFixed(1)}" rx="1" fill="${col}" opacity="0.78"><title>Dropped: ${fmtNum(d.dup)} dup, ${fmtNum(d.late)} late | RocksDB evicted: ${fmtNum(d.evicted)}</title></rect>`;
        }).join("")}
        ${rPts.length > 1 ? `<polyline fill="none" stroke="#38bdf8" stroke-width="2.5" points="${lineStr(rPts)}" />` : ""}
        ${tPts.length > 1 ? `<polyline fill="none" stroke="#f59e0b" stroke-width="2" stroke-dasharray="4 3" points="${lineStr(tPts)}" />` : ""}
        ${hasState && sPts.length > 1 ? `<polyline fill="none" stroke="#14b8a6" stroke-width="1.8" stroke-dasharray="2 2" points="${lineStr(sPts)}" />` : ""}
        ${rPts.map((p) => `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="3.2" fill="#38bdf8"><title>Processed: ${fmtNum(p.val, 1)} ev/s</title></circle>`).join("")}
        ${tPts.map((p) => `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="2.8" fill="#f59e0b"><title>Trigger compute: ${fmtNum(p.val)} ms</title></circle>`).join("")}
        <text x="${padL}" y="14" fill="#38bdf8" font-size="10">Peak Rate: ${fmtNum(maxRate, 0)} ev/s</text>
        ${hasState ? `<text x="${w / 2}" y="14" fill="#14b8a6" font-size="10" text-anchor="middle">RocksDB Peak: ${fmtNum(maxState)} keys</text>` : ""}
        <text x="${w - padR}" y="14" fill="#f59e0b" font-size="10" text-anchor="end">Peak Compute: ${fmtNum(maxTrig)} ms</text>
        <text x="${padL - 5}" y="${padT + 4}" fill="#93a4c3" font-size="9" text-anchor="end">${fmtNum(maxRate, 0)}</text>
        <text x="${w - padR + 5}" y="${padT + 4}" fill="#f59e0b" font-size="9">${esc(trigLabel)}</text>
        <text x="${padL}" y="${h - 8}" fill="#93a4c3" font-size="10">${pts.length} executed batch(es) (Batch #${pts[0].batch_id} → #${pts[pts.length - 1].batch_id})</text>
      </svg>`;
  }

  function renderCheckpointRecovery(data) {
    const box = $("recovery-box");
    const btn = $("btn-checkpoint-recovery");
    if (!box || !data) return;
    btn.disabled = data.running || !data.available;
    btn.textContent = data.running ? "Checking recovery…" : "Test checkpoint recovery";
    if (!data.available && data.phase === "unavailable") {
      box.textContent = "Unavailable in this deployment. Recovery requires the explicitly owned live Docker stream; Kubernetes and read-only deployments do not expose this control.";
      return;
    }
    if (data.phase === "idle") {
      box.textContent = "Controlled interruption: seed event IDs, stop the stream, queue duplicates and new events, then check the query identity, each Kafka partition and duplicate suppression after restart.";
      return;
    }
    const ev = data.evidence || {};
    const fences = ev.target_offsets || {};
    const consumed = ev.consumed_offsets || {};
    const reached = Object.keys(fences).length && Object.entries(fences).every(([part, offset]) => consumed[part] >= offset);
    box.innerHTML = `
      <div class="replay-head"><strong>${esc(data.phase.replaceAll("_", " "))}</strong><span>${Number(data.elapsed_seconds).toFixed(1)}s · ${fmtNum(data.buffered_events)} queued</span></div>
      <div class="verdict-grid">
        <div class="verdict-card ${ev.checkpoint_resumed ? "ok" : ""}"><span>Query continuity</span><strong>${ev.checkpoint_resumed ? "Same query identity" : "Not verified"}</strong></div>
        <div class="verdict-card ${reached ? "ok" : ""}"><span>Partition offsets</span><strong>${reached ? "All acknowledged fences reached" : "Not verified"}</strong></div>
        <div class="verdict-card ${ev.state_restored ? "ok" : ""}"><span>Retained deduplication state</span><strong>${ev.state_restored ? `${fmtNum(ev.duplicates_suppressed)} replay drops observed` : "Not verified"}</strong></div>
      </div>
      <p class="muted small-note">${esc(ev.scope || "This check does not establish finalized output correctness or exactly-once delivery.")}</p>
      ${ev.restart_error ? `<p class="banner">${esc(ev.restart_error)}</p>` : ""}
      <details class="evidence-details"><summary>Recovery log and partition evidence</summary><pre class="crash-log">${esc((data.logs || []).join("\n"))}</pre><p class="small-note">Targets: <code>${esc(JSON.stringify(fences))}</code><br>Consumed: <code>${esc(JSON.stringify(consumed))}</code></p></details>`;
  }

  async function refreshCheckpointRecovery() {
    try {
      const data = await apiGet("/api/v1/cluster/checkpoint-recovery");
      renderCheckpointRecovery(data);
      if (data.running && !state.recoveryPollTimer) {
        state.recoveryPollTimer = setInterval(async () => {
          try {
            const cur = await apiGet("/api/v1/cluster/checkpoint-recovery");
            renderCheckpointRecovery(cur);
            refreshClusterStatus();
            if (!cur.running) {
              clearInterval(state.recoveryPollTimer);
              state.recoveryPollTimer = null;
              refreshStreaming();
            }
          } catch {
            clearInterval(state.recoveryPollTimer);
            state.recoveryPollTimer = null;
          }
        }, 1200);
      }
    } catch (err) {
      if ($("recovery-box")) $("recovery-box").innerHTML = `<span class="muted">Checkpoint recovery endpoint unavailable: ${esc(err.message)}</span>`;
    }
  }

  async function triggerCheckpointRecovery() {
    try {
      const data = await apiRequest("/api/v1/cluster/checkpoint-recovery", { method: "POST" });
      renderCheckpointRecovery(data);
      refreshCheckpointRecovery();
      refreshClusterStatus();
    } catch (err) {
      if ($("recovery-box")) $("recovery-box").innerHTML = `<span class="muted">Checkpoint recovery blocked/failed: ${esc(err.message)}</span>`;
      refreshClusterStatus();
    }
  }

  function renderStressWave(data) {
    const box = $("stress-wave-box");
    const btn = $("btn-stress-wave");
    if (!box || !data) return;
    if (btn) {
      btn.disabled = Boolean(data.running) || !data.available;
      btn.textContent = data.running ? "Stress wave running…" : `Stress · ${fmtNum(data.target_events)} base events at ${fmtNum(data.requested_rate_ev_s)}/s`;
    }
    if (data.phase === "idle" || data.phase === "unavailable") {
      box.classList.add("hidden");
      return;
    }
    box.classList.remove("hidden");
    const lagDone = data.phase === "completed" && data.current_kafka_lag === 0;
    box.innerHTML = `
      <div class="replay-head">
        <span><strong>Overload and catch-up</strong> · ${esc(String(data.phase).toUpperCase())} (${Number(data.elapsed_seconds || 0).toFixed(1)}s)</span>
        <span>${fmtNum(data.events_sent)} Kafka records acknowledged @ <strong>${fmtNum(data.emit_rate_ev_s, 0)} records/s</strong></span>
      </div>
      <p class="small-note muted">${fmtNum(data.base_events_sent)} base records + ${fmtNum(data.duplicate_events_sent)} duplicate copies; ${fmtNum(data.poison_events_sent)} malformed records. Planned rate: ${fmtNum(data.requested_rate_ev_s)} base records/s.</p>
      <div class="replay-bar"><div class="replay-fill spark" style="width:${Number(data.progress_pct || 0)}%"></div></div>
      <div class="verdict-grid">
        <div class="verdict-card ${lagDone ? "ok" : ""}"><span>Wave offset backlog</span><strong>Peak ${fmtNum(data.peak_kafka_lag)} &rarr; ${fmtNum(data.current_kafka_lag)}</strong></div>
        <div class="verdict-card ${data.batches_observed > 1 ? "ok" : ""}"><span>Observed batches</span><strong>${fmtNum(data.batches_observed)} micro-batch(es)</strong></div>
        <div class="verdict-card ${data.rocksdb_peak_rows > 0 ? "ok" : ""}"><span>RocksDB State</span><strong>Peak ${fmtNum(data.rocksdb_peak_rows)} keys</strong></div>
        <div class="verdict-card ${data.rocksdb_evicted_rows > 0 ? "ok" : ""}"><span>Observed state eviction</span><strong>${fmtNum(data.rocksdb_evicted_rows)} keys evicted</strong></div>
      </div>
      <p class="small-note muted">${lagDone ? "Acknowledged wave drained." : (data.phase === "timed_out" ? "Observation timed out; the wave has not been verified as drained." : "Observing offset progress.")} ${data.rocksdb_evicted_rows > 0 ? "State removals observed." : "State eviction not observed."} Offset drain does not finalize event-time windows.</p><div class="small-note muted">${esc((data.logs || []).slice(-1)[0] || "")}</div>
    `;
  }

  async function refreshStressWave() {
    try {
      const data = await apiGet("/api/v1/stream/stress");
      renderStressWave(data);
      if (data.running && !state.stressPollTimer) {
        state.stressPollTimer = setInterval(async () => {
          try {
            const cur = await apiGet("/api/v1/stream/stress");
            renderStressWave(cur);
            refreshStreaming();
            if (!cur.running) {
              clearInterval(state.stressPollTimer);
              state.stressPollTimer = null;
            }
          } catch {
            clearInterval(state.stressPollTimer);
            state.stressPollTimer = null;
          }
        }, 1200);
      }
    } catch {
      /* optional in read-only mode */
    }
  }

  async function triggerStressWave() {
    const log = $("stream-dispatch-log");
    try {
      const data = await apiRequest("/api/v1/stream/stress", { method: "POST" });
      renderStressWave(data);
      if (log) log.textContent = `Stress wave started: ${fmtNum(data.target_events)} base events plus duplicates. Observe actual emission rate, backlog and state removals below.`;
      setProofStep(1, "stress emitting", "active");
      refreshStressWave();
    } catch (err) {
      if (log) log.textContent = `Stress wave unavailable: ${err.message}`;
    }
  }

  async function refreshStreaming() {
    const ns = $("stream-namespace").value;
    if (!ns || state.streamInFlight) return;
    state.streamInFlight = true;
    try {
      const [m, nowIso] = [
        await apiGet(`/api/v1/streaming/metrics?source_namespace=${encodeURIComponent(ns)}`),
        new Date().toISOString(),
      ];
      const snap = m.metrics || {};
      const pol = snap.policy || {};
      const tot = snap.session_totals || {};
      renderReconciliation(snap);
      if (Number(tot.input_rows ?? 0) > 0) {
        setProofStep(2, 'batch observed', 'done');
        setProofStep(3, 'waiting for window…', 'active');
      }
      const inputRate = Number(snap.input_rows_per_second || 0);
      const procRate = Number(snap.processed_rows_per_second || 0);
      const recent = snap.recent_batches || [];
      const lastExec = recent.length ? recent[recent.length - 1] : null;

      $("stm-rate-val").textContent = m.available
        ? (procRate > 0 ? `${fmtNum(procRate, 1)} ev/s` : (lastExec?.proc_rate ? `${fmtNum(lastExec.proc_rate, 1)} ev/s` : "Idle"))
        : "Awaiting";
      $("stm-rate-sub").textContent = m.available
        ? (procRate > 0
            ? `Batch #${snap.batch_id} | In ${fmtNum(inputRate, 1)} ev/s | ${pol.watermark || "30s"} WM`
            : `Idle @ Batch #${snap.batch_id} | Last active Batch #${lastExec?.batch_id ?? snap.batch_id} (${fmtNum(lastExec?.input_rows || 0)} rows) | ${pol.watermark || "30s"} WM`)
        : "Waiting for first micro-batch";

      const dedupTot = Number(tot.dedup_dropped_rows ?? snap.dedup_dropped_rows ?? 0);
      const wmDropTot = Number(tot.watermark_dropped_rows ?? snap.watermark_dropped_rows ?? 0);
      const validTot = Number(tot.valid_records ?? snap.valid_records ?? 0);
      const dlqTot = Number(tot.dlq_events ?? snap.dlq_events ?? 0);
      const dlqSamples = snap.dlq_recent_samples || [];
      const latestDlq = dlqSamples.length ? dlqSamples[dlqSamples.length - 1] : null;
      const dlqNote = latestDlq
        ? ` | Last DLQ: ${latestDlq.reason} (off ${latestDlq.offset})`
        : "";
      $("stm-dedup-val").textContent = m.available ? `${fmtNum(dedupTot)} dup | ${fmtNum(wmDropTot)} late | ${fmtNum(dlqTot)} DLQ` : "0 | 0 | 0";
      $("stm-dedup-sub").textContent = m.available
        ? `Valid: ${fmtNum(validTot)}${dlqNote} | ${state.lastDispatchedText}`
        : state.lastDispatchedSub;

      const wmText = snap.event_time_watermark ? new Date(snap.event_time_watermark).toLocaleTimeString() : "Priming";
      $("stm-wm-val").textContent = m.available ? wmText : "—";
      $("stm-wm-sub").textContent = m.available
        ? `RocksDB: ${fmtNum(snap.state_rows_total)} rows (${fmtBytes(snap.state_memory_bytes)}) | Evicted: ${fmtNum(snap.state_rows_removed ?? 0)}`
        : "Bounded Spark RocksDB state store";

      const ioLat = snap.ingestion_to_output_latency || {};
      const trigMs = snap.trigger_execution_ms ?? lastExec?.trigger_ms;
      const addMs = snap.add_batch_ms ?? 0;
      $("stm-latency").textContent = m.available ? `${fmtNum(trigMs ?? 0)} ms` : "—";
      if (!m.available) {
        $("stm-updated").textContent = "No active batch";
      } else if (ioLat.status === "measured" && ioLat.latency_ms?.mean != null && ioLat.latency_ms.mean <= 300_000) {
        const p95 = ioLat.latency_ms.p95 != null ? ` | p95 ${fmtNum(ioLat.latency_ms.p95, 0)} ms` : "";
        const maxL = ioLat.latency_ms.max != null ? ` | max ${fmtNum(ioLat.latency_ms.max, 0)} ms` : "";
        $("stm-updated").textContent = `addBatch: ${fmtNum(addMs)} ms | Close: mean ${fmtNum(ioLat.latency_ms.mean, 0)} ms${p95}${maxL} (${ioLat.sample_count} rows)`;
      } else if (ioLat.status === "measured") {
        $("stm-updated").textContent = `addBatch: ${fmtNum(addMs)} ms | Window finalized (${ioLat.sample_count} rows across pause)`;
      } else {
        $("stm-updated").textContent = `addBatch: ${fmtNum(addMs)} ms | Window open (awaiting ${pol.watermark || "30s"} watermark)`;
      }

      $("stream-spark-pill").textContent = recent.length
        ? `${recent.length} active batch(es) | Window ${pol.window_short || "30s"}/${pol.window_long || "120s"}`
        : `Batch #${snap.batch_id ?? 0} (idle)`;
      renderStreamSparkline(recent);

      const trends = await apiGet(`/api/v1/trends?source_namespace=${encodeURIComponent(ns)}&as_of_event_time=${encodeURIComponent(nowIso)}`);
      if (trends.available && trends.items?.length) {
        setProofStep(3, 'window visible', 'done');
        const hashShort = trends.content_sha256 ? ` | SHA ${trends.content_sha256.slice(0, 8)}` : "";
        $("trend-window-pill").textContent = `Window end ${new Date(trends.window_end).toLocaleTimeString()}${hashShort}`;
        renderBars($("trend-bars"), trends.items.slice(0, 12).map((item) => ({
          key: String(item.product_id),
          label: `#${item.trend_rank} ${item.product_name || `Product #${item.product_id}`}`,
          value: item.trend_score,
          display: `${item.purchase_count_30m}/${item.purchase_count_120m} | ${Number(item.trend_score).toFixed(3)}`,
        })));
      } else {
        $("trend-window-pill").textContent = `Status: ${trends.status}`;
        $("trend-bars").innerHTML = `<p class="muted">No finalized window bundle yet (${esc(trends.reason || trends.status)}).</p>`;
      }

      try {
        const cl = await apiGet("/api/v1/cluster/status");
        state.cluster = cl;
        updateClusterBadge(cl);
        const kf = cl.kafka || {};
        $("kafka-lag-strip").innerHTML = kf.available
          ? `Topic <strong>${esc(kf.topic)}</strong> | <strong>${kf.partitions}</strong> partitions | End offsets: <code>${esc(JSON.stringify(kf.end_offsets))}</code> | Consumer lag: <strong>${fmtNum(kf.total_lag)}</strong>`
          : `<span class="muted">Kafka broker telemetry unavailable.</span>`;
      } catch {
        $("kafka-lag-strip").textContent = "Kafka partition lag check unavailable.";
      }
    } catch (err) {
      $("stream-dispatch-log").textContent = `Telemetry refresh warning: ${err.message}`;
    } finally {
      state.streamInFlight = false;
    }
  }

  function setProofStep(n, text, kind) {
    const el = $(`proof-step-${n}`);
    if (!el) return;
    el.textContent = `${n} | ${text}`;
    el.className = `pill ${kind === 'done' ? 'pill-ok' : (kind === 'active' ? 'pill-info' : 'pill-muted')}`;
  }

  function renderReceipt(data) {
    const box = $('last-trigger-receipt');
    if (!box) return;
    const composition = `${fmtNum(data.beyond_watermark_events || 0)} past-WM | ${fmtNum(data.within_watermark_events || 0)} late-OK | ${fmtNum(data.duplicate_events || 0)} duplicate | ${fmtNum(data.poison_events || 0)} poison`;
    box.innerHTML = `<div><strong>Injection #${fmtNum(state.injectionCount || 1)}</strong> — ${esc(data.scenario)} | <strong>${fmtNum(data.events_sent)} events</strong> dispatched at ${esc(new Date(data.dispatched_at).toLocaleTimeString())}</div>
      <div class="small-note muted">Expected composition: ${esc(composition)} → topic <code>${esc(data.topic)}</code>. Watch the reconciliation box below for the accounting.</div>`;
    box.classList.remove('muted');
  }

  function renderReconciliation(m) {
    const box = $('reconciliation-box');
    const pill = $('recon-pill');
    if (!box) return;
    const t = m?.session_totals || {};
    const input = Number(t.input_rows ?? 0);
    if (!input) {
      box.innerHTML = '<span class="muted">No micro-batch has consumed rows yet. Inject a scenario above; this updates when Spark commits the batch.</span>';
      if (pill) { pill.textContent = 'Awaiting batch'; pill.className = 'badge-tag'; }
      return;
    }
    const valid = Number(t.valid_records ?? 0);
    const invalid = Number(t.invalid_records ?? 0);
    const dedup = Number(t.dedup_dropped_rows ?? 0);
    const wm = Number(t.watermark_dropped_rows ?? 0);
    const dlq = Number(t.dlq_events ?? 0);
    const schemaDelta = Math.abs(input - (valid + invalid));
    const dlqDelta = Math.abs(invalid - dlq);
    const okSchema = schemaDelta === 0;
    const okDlq = dlqDelta === 0;
    if (pill) {
      pill.textContent = okSchema && okDlq ? 'Counters consistent' : 'Review counters';
      pill.className = `badge-tag ${okSchema && okDlq ? 'pill-ok' : 'pill-bad'}`;
    }
    box.innerHTML = `
      <div class="verdict-grid">
        <div class="verdict-card ${okSchema ? "ok" : "warn"}"><span>Session accounting</span><strong>${fmtNum(input)} = ${fmtNum(valid)} + ${fmtNum(invalid)} (Δ ${fmtNum(schemaDelta)})</strong></div>
        <div class="verdict-card ${dedup > 0 ? "ok" : ""}"><span>Duplicates Suppressed (RocksDB)</span><strong>${fmtNum(dedup)} dropped</strong></div>
        <div class="verdict-card ${wm > 0 ? "ok" : ""}"><span>Beyond-Watermark Dropped</span><strong>${fmtNum(wm)} dropped</strong></div>
        <div class="verdict-card ${okDlq ? "ok" : "warn"}"><span>Session DLQ deliveries</span><strong>${fmtNum(dlq)} / ${fmtNum(invalid)} ${okDlq ? "matched" : "review"}</strong></div>
      </div><p class="muted small-note">Completed-batch counters cover the current query process, not this injection alone. Duplicates and watermark drops are operator counts; a visible trend window is not proof of a particular wave.</p>`;
  }

  async function dispatchStreamScenario(scenario, count = 600) {
    const log = $("stream-dispatch-log");
    log.textContent = `Dispatching ${fmtNum(count)} ${scenario} events to Kafka…`;
    try {
      const data = await apiRequest("/api/v1/stream/trigger", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario, count: Number(count) || 600 }),
      });
      const poisonNote = data.poison_events ? ` | ${data.poison_events} poison` : "";
      state.injectionCount = (state.injectionCount || 0) + 1;
      state.lastTrigger = data;
      state.lastDispatchedText = `${fmtNum(data.events_sent)} sent`;
      state.lastDispatchedSub = `${data.beyond_watermark_events} past-WM | ${data.within_watermark_events} late-OK | ${data.duplicate_events} dups${poisonNote}`;
      log.textContent = `Dispatched ${fmtNum(data.events_sent)} events (${data.beyond_watermark_events} past-watermark, ${data.within_watermark_events} in-watermark, ${data.duplicate_events} duplicates${poisonNote}) to ${data.topic} at ${new Date(data.dispatched_at).toLocaleTimeString()}.`;
      renderReceipt(data);
      setProofStep(1, 'injected', 'done');
      setProofStep(2, 'accounting…', 'active');
      [2500, 6000, 10000, 15000].forEach((ms) => setTimeout(() => refreshStreaming(), ms));
    } catch (err) {
      log.textContent = `Scenario trigger: ${err.message}`;
    }
  }

  /* ---------------- SCENARIO C: SERVING INSPECTOR ---------------- */

  function renderGraphScaleBanner() {
    const m4g = state.benchmarks?.artifacts?.live_module4_graph_validation;
    const pStage = state.benchmarks?.artifacts?.live_module4_spark_metrics?.["module4.graph.final_metrics"];
    const trials = state.benchmarks?.artifacts?.live_module4_graph_trials?.trials || [];
    const parts = [];
    if (m4g) {
      parts.push(`<strong>${esc(m4g.run_dir)} GraphFrames (${fmtNum(m4g.vertex_count)} Full-Catalog Nodes):</strong> ${(m4g.pair_expansion_count / 1e6).toFixed(2)}M pair expansions → ${fmtNum(m4g.raw_edge_count_at_weight_1)} raw → <strong>${fmtNum(m4g.edge_count)}</strong> undirected / ${fmtNum(m4g.directed_edge_count)} directed edges (degree checksum ${fmtNum(m4g.weighted_degree_sum)})`);
    }
    if (pStage) {
      parts.push(`<strong>PageRank Spark Compute:</strong> ${fmtBytes(pStage.input_bytes)} read / ${fmtBytes(pStage.shuffle_read_bytes)} shuffle | ${fmtNum(pStage.tasks)} tasks | ${pStage.failed_task_attempts || 0} fails`);
    }
    if (trials.length) {
      parts.push(`Threshold sensitivity: ${trials.map((t) => `w≥${t.min_edge_weight}: ${fmtNum(t.edge_count)} edges${t.runtime_ms != null ? ` (${(t.runtime_ms / 1000).toFixed(1)}s)` : ""}`).join(" | ")}`);
    }
    $("graph-scale-banner").innerHTML = parts.join("<br/>") || "Batch graph scale receipt unavailable. The selected neighborhood is read from MongoDB.";
  }

  async function loadGraphNeighbors(productId, fallbackName = null) {
    state.activeProductId = productId;
    if (fallbackName) state.activeProductName = fallbackName;
    document.querySelectorAll(".rec-item").forEach((el) => el.classList.toggle("active", Number(el.dataset.pid) === productId));
    try {
      const data = await apiGet(`/api/v1/graph/neighbors/${productId}`);
      state.activeProductName = data.product_name;
      $("graph-focus-title").textContent = `${data.product_name} (#${data.product_id})${data.department ? ` | ${data.department}` : ""} | ${data.query_latency_ms} ms`;
      $("graph-metrics-pill").textContent = `PageRank ${data.pagerank.toFixed(3)} | ${data.neighbor_count} edges`;
      drawRadialGraph(data);
    } catch (err) {
      $("graph-focus-title").textContent = `${fallbackName || `Product #${productId}`}: neighborhood unavailable`;
      $("graph-metrics-pill").textContent = "Unavailable";
      $("graph-svg-wrap").innerHTML = `<p class="muted">Graph lookup failed: ${esc(err.message)}</p>`;
      $("graph-neighbors-list").innerHTML = "";
    }
  }

  function drawRadialGraph(data) {
    const wrap = $("graph-svg-wrap");
    const list = $("graph-neighbors-list");
    const nbrs = data.top_neighbors || [];
    const w = 460, h = 340, cx = w / 2, cy = h / 2, r = 118;
    const maxW = Math.max(...nbrs.map((n) => n.weight), 1);
    const lines = [];
    const nodes = [];

    nbrs.forEach((n, idx) => {
      const angle = (2 * Math.PI * idx) / Math.max(nbrs.length, 1) - Math.PI / 2;
      const nx = cx + r * Math.cos(angle);
      const ny = cy + r * Math.sin(angle);
      const strokeW = 1.5 + 4.5 * (n.weight / maxW);
      lines.push(`<line x1="${cx}" y1="${cy}" x2="${nx.toFixed(1)}" y2="${ny.toFixed(1)}" stroke="#38bdf8" stroke-opacity="0.45" stroke-width="${strokeW.toFixed(1)}" />`);
      const mx = (cx + nx) / 2, my = (cy + ny) / 2;
      lines.push(`<text x="${mx.toFixed(1)}" y="${my.toFixed(1)}" fill="#93a4c3" font-size="10" text-anchor="middle">${fmtNum(n.weight)}</text>`);
      const shortName = n.product_name.length > 20 ? n.product_name.slice(0, 19) + "…" : n.product_name;
      nodes.push(`
        <g class="graph-node" data-pid="${n.product_id}" style="cursor:pointer">
          <circle cx="${nx.toFixed(1)}" cy="${ny.toFixed(1)}" r="20" fill="#16213a" stroke="#14b8a6" stroke-width="2" />
          <text x="${nx.toFixed(1)}" y="${(ny + 3).toFixed(1)}" fill="#e6edf7" font-size="9" text-anchor="middle">#${n.product_id}</text>
          <text x="${nx.toFixed(1)}" y="${(ny + 32).toFixed(1)}" fill="#cbd5e1" font-size="10" text-anchor="middle">${esc(shortName)}</text>
        </g>`);
    });

    const centerTitle = data.product_name.length > 22 ? data.product_name.slice(0, 21) + "…" : data.product_name;
    wrap.innerHTML = `
      <svg viewBox="0 0 ${w} ${h}" width="100%" height="340" role="img" aria-label="Co-purchase graph">
        ${lines.join("")}
        ${nodes.join("")}
        <circle cx="${cx}" cy="${cy}" r="28" fill="#0284c7" stroke="#f8fafc" stroke-width="2" />
        <text x="${cx}" y="${cy + 3}" fill="#ffffff" font-size="10" font-weight="bold" text-anchor="middle">#${data.product_id}</text>
        <rect x="${cx - 82}" y="${cy + 30}" width="164" height="16" rx="4" fill="#0b1224" fill-opacity="0.92" />
        <text x="${cx}" y="${cy + 42}" fill="#38bdf8" font-size="11" font-weight="bold" text-anchor="middle">${esc(centerTitle)}</text>
      </svg>`;
    wrap.querySelectorAll(".graph-node").forEach((node) => {
      node.addEventListener("click", () => loadGraphNeighbors(Number(node.dataset.pid)));
    });

    list.innerHTML = nbrs.length
      ? nbrs.map((n) => `<button type="button" class="nbr-chip" data-pid="${n.product_id}">${esc(n.product_name)} (${fmtNum(n.weight)}×)</button>`).join("")
      : `<span class="muted">No outgoing edges above threshold.</span>`;
    list.querySelectorAll(".nbr-chip").forEach((chip) => {
      chip.addEventListener("click", () => loadGraphNeighbors(Number(chip.dataset.pid)));
    });
  }

  async function triggerProductPurchase(productId, productName) {
    if (state.rushInFlight || !state.catalog?.kafka_trigger_enabled) return;
    const settings = state.catalog.demo.serving;
    const status = $("rush-countdown-bar");
    const comparison = $("freshness-comparison");
    const before = await serveHybridUser();
    if (!before || $("serve-mode").value !== "hybrid") {
      status.textContent = "Select live serving and load a shopper before sending a burst.";
      return;
    }
    state.rushInFlight = true;
    state.rushTargetPid = productId;
    const controls = [...document.querySelectorAll("#tab-serving input, #tab-serving select, #tab-serving button")];
    controls.forEach((el) => { el.disabled = true; });
    const beforeRank = before.items.find((item) => item.product_id === productId)?.rank;
    const describe = (data) => `<strong>${esc(data.model_version || "No batch model")}</strong><span>Trend window: ${data.trend_window_end ? esc(new Date(data.trend_window_end).toLocaleTimeString()) : "unavailable"}</span><span>Target rank: ${fmtNum(data.items.find((item) => item.product_id === productId)?.rank)}</span>`;
    comparison.innerHTML = `<div class="comparison-card"><span class="eyebrow">Before</span>${describe(before)}</div><div class="comparison-card"><span class="eyebrow">After</span><strong>Waiting for a newer trend window</strong></div>`;
    try {
      const receipt = await apiRequest("/api/v1/stream/trigger", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario: "peak_hour_rush", count: settings.rush_events, focus_product_id: productId }),
      });
      const started = Date.now();
      const deadline = started + settings.observation_seconds * 1000;
      let after = null;
      while (Date.now() < deadline) {
        status.textContent = `${fmtNum(receipt.events_sent)} events acknowledged for ${productName}. Waiting for event-time progress (${Math.round((Date.now() - started) / 1000)}s).`;
        await new Promise((resolve) => setTimeout(resolve, settings.poll_interval_seconds * 1000));
        after = await serveHybridUser(before.user_id, before.source_namespace);
        const newer = after?.trend_window_end && (!before.trend_window_end || Date.parse(after.trend_window_end) > Date.parse(before.trend_window_end));
        const target = after?.items.find((item) => item.product_id === productId);
        if (newer && target?.from_trend) {
          const sameModel = before.model_version === after.model_version;
          const movement = beforeRank != null ? `Rank #${beforeRank} → #${target.rank}.` : `Target is now #${target.rank}.`;
          comparison.innerHTML = `<div class="comparison-card"><span class="eyebrow">Before</span>${describe(before)}</div><div class="comparison-card"><span class="eyebrow">After · observed</span>${describe(after)}</div>`;
          status.textContent = `Newer trend window observed; target contributes a trend score. ${movement} Batch model ${sameModel ? "unchanged" : "changed"}. This comparison does not establish causality or a guaranteed rank lift.`;
          return;
        }
      }
      comparison.innerHTML = `<div class="comparison-card"><span class="eyebrow">Before</span>${describe(before)}</div><div class="comparison-card"><span class="eyebrow">Latest observation</span>${after ? describe(after) : "Unavailable"}</div>`;
      status.textContent = `Update not observed within ${settings.observation_seconds}s. Kafka acknowledgement does not prove a finalized window. Check streaming progress; event time must advance.`;
    } catch (err) {
      status.textContent = `Freshness check failed: ${err.message}`;
    } finally {
      state.rushInFlight = false;
      controls.forEach((el) => { el.disabled = false; });
      $("serve-weights").disabled = $("serve-mode").value === "batch_only";
    }
  }

  async function serveHybridUser(explicitUid = null, sourceNamespace = null) {
    const uid = Number(explicitUid || state.activeUserId || $("shopper-select").value);
    const mode = $("serve-mode")?.value || "hybrid";
    const weightSel = $("serve-weights");
    if (weightSel) weightSel.disabled = state.rushInFlight || mode === "batch_only";
    if (!uid || state.hybridInFlight) return;
    state.activeUserId = uid;
    const inp = $("shopper-id-input");
    if (inp) inp.value = String(uid);
    state.hybridInFlight = true;
    const ns = sourceNamespace || $("stream-namespace").value || state.catalog?.trend_namespaces?.[0];
    const list = $("hybrid-recs-list");
    const [alphaVal, betaVal, gammaVal] = (weightSel?.value || "0.5,0.2,0.3").split(",");
    const weightQuery = mode === "hybrid"
      ? `&alpha=${encodeURIComponent(alphaVal)}&beta=${encodeURIComponent(betaVal)}&gamma=${encodeURIComponent(gammaVal)}`
      : "";
    try {
      const data = await apiGet(`/api/v1/hybrid/serve/${uid}?source_namespace=${encodeURIComponent(ns)}&mode=${encodeURIComponent(mode)}${weightQuery}`);
      if (mode === "batch_only") {
        state.batchBaseline[uid] = Object.fromEntries(data.items.map((it) => [it.product_id, it.rank]));
      } else if (data.mode !== "cold_user_trend_only" && !state.batchBaseline[uid]) {
        const base = await apiGet(`/api/v1/hybrid/serve/${uid}?source_namespace=${encodeURIComponent(ns)}&mode=batch_only`);
        state.batchBaseline[uid] = Object.fromEntries(base.items.map((it) => [it.product_id, it.rank]));
      }
      const baselineRanks = state.batchBaseline[uid] || {};

      const tPill = $("hybrid-trend-pill");
      if (tPill) {
        tPill.textContent = mode === "batch_only"
          ? "Mode: Batch + Graph Views Only"
          : (data.mode === "cold_user_trend_only"
            ? `Unseen user · trend only ( ${new Date(data.trend_window_end).toLocaleTimeString()})`
            : (data.trend_available ? `Trend source (${new Date(data.trend_window_end).toLocaleTimeString()})` : "Trend source unavailable"));
      }

      const liftedCount = mode === "hybrid"
        ? data.items.filter((it) => baselineRanks[it.product_id] != null && baselineRanks[it.product_id] > it.rank).length
        : 0;
      const newFromKafkaCount = mode === "hybrid"
        ? data.items.filter((it) => !it.from_model && it.from_trend).length
        : 0;
      const liftSummary = mode === "hybrid" && data.trend_available
        ? ` | vs batch-only ranking: <strong>${liftedCount} promoted</strong>, <strong>${newFromKafkaCount} trend-only candidates</strong>`
        : "";

      const w = data.weights || {};
      const aW = Number(w.model ?? 0);
      const bW = Number(w.graph ?? 0);
      const gW = Number(w.trend ?? 0);
      const weightText = ` | Weights (α=${aW.toFixed(2)}, β=${bW.toFixed(2)}, γ=${gW.toFixed(2)})`;
      const verText = `Model: <code>${esc(data.model_version || "none")}</code> | Graph: <code>${esc(data.graph_version || "none")}</code> | Window: <code>${data.trend_window_end ? esc(new Date(data.trend_window_end).toLocaleTimeString()) : "none"}</code>`;
      $("serving-speed-strip").innerHTML = `
        <span><span class="metric-hi">Source reads + ranking: ${data.query_latency_ms} ms</span> | User #${uid} (${esc(data.mode)}) | Index: <code>${esc(data.index_used)}</code>${weightText}${liftSummary}</span>
        <span class="small-note" style="margin:0;">${verText}</span>
      `;

      const rushSel = $("rush-product-select");
      if (rushSel && data.items.length) {
        const prevChoice = Number(rushSel.value);
        rushSel.innerHTML = data.items.map((it) => `<option value="${it.product_id}">#${it.rank} | ${esc(it.product_name)} (#${it.product_id})</option>`).join("");
        const defaultIdx = Math.min(data.items.length - 1, 11);
        const keepPrev = data.items.some((it) => it.product_id === prevChoice);
        rushSel.value = String(keepPrev ? prevChoice : data.items[defaultIdx].product_id);
      }

      list.innerHTML = "";
      data.items.forEach((item, idx) => {
        const baseRank = baselineRanks[item.product_id];
        const delta = mode === "hybrid" && baseRank != null ? baseRank - item.rank : 0;
        const deltaBadge = mode === "hybrid" && !item.from_model && item.from_trend
          ? `<span class="tag-pill tag-new">TREND-ONLY CANDIDATE</span>`
          : (delta > 0
            ? `<span class="tag-pill tag-climb">&#x25B2; +${delta} vs Batch</span>`
            : (delta < 0 ? `<span class="tag-pill tag-drop">&#x25BC; ${delta} vs Batch</span>` : ""));

        const cAlpha = aW * Number(item.normalized_model_score || 0);
        const cBeta = bW * Number(item.pagerank_norm || 0);
        const cGamma = gW * Number(item.trend_score || 0);
        const totC = Math.max(0.0001, cAlpha + cBeta + cGamma);
        const pA = (cAlpha / totC) * 100;
        const pB = (cBeta / totC) * 100;
        const pG = (cGamma / totC) * 100;

        const card = document.createElement("div");
        card.className = "rec-item"
          + (item.product_id === state.activeProductId ? " active" : "")
          + (item.product_id === state.rushTargetPid ? " target-highlight" : "");
        card.dataset.pid = String(item.product_id);
        card.dataset.rank = String(item.rank);
        card.innerHTML = `
          <div class="rec-top">
            <span class="rec-title">#${item.rank} | ${esc(item.product_name)}</span>
            <span class="rec-badges">
              ${deltaBadge}
              ${item.from_model ? `<span class="tag-pill">BATCH</span>` : ""}
              ${item.from_trend ? `<span class="tag-pill tag-spike">TREND</span>` : ""}
            </span>
          </div>
          <div class="score-stack" title="α Model ${cAlpha.toFixed(3)} | β Graph ${cBeta.toFixed(3)} | γ Trend ${cGamma.toFixed(3)}">
            <span class="seg-alpha" style="width:${pA.toFixed(1)}%"></span>
            <span class="seg-beta" style="width:${pB.toFixed(1)}%"></span>
            <span class="seg-gamma" style="width:${pG.toFixed(1)}%"></span>
          </div>
          <div class="muted small-note" style="margin:0">Score <strong>${item.final_score.toFixed(3)}</strong> | α Model ${cAlpha.toFixed(3)} | β Graph ${cBeta.toFixed(3)} | γ Trend ${cGamma.toFixed(3)}${item.department ? ` | ${esc(item.department)}` : ""}</div>
        `;
        card.addEventListener("click", () => loadGraphNeighbors(item.product_id, item.product_name));
        list.appendChild(card);
        if (idx === 0 && !state.activeProductId) loadGraphNeighbors(item.product_id, item.product_name);
      });
      return data;
    } catch (err) {
      list.innerHTML = `<p class="muted">Shopper #${esc(uid)}: ${esc(err.message)}</p>`;
      return null;
    } finally {
      state.hybridInFlight = false;
    }
  }

  function pickRandomShopper() {
    const sel = $("shopper-select");
    const n = sel.options.length;
    if (!n) return;
    let idx = Math.floor(Math.random() * n);
    if (n > 1 && idx === sel.selectedIndex) idx = (idx + 1) % n;
    sel.selectedIndex = idx;
    state.activeUserId = Number(sel.value) || null;
    state.activeProductId = null;
    serveHybridUser(state.activeUserId);
  }

  /* ---------------- LIVE CLUSTER TELEMETRY (WORKSPACE 2) ---------------- */

  function updateClusterBadge(cl) {
    const sp = cl?.spark || {};
    $("cluster-pill").textContent = sp.available
      ? `Workers: ${sp.alive_workers} (${sp.cores_used}/${sp.cores_total}c | ${(sp.memory_mib / 1024).toFixed(1)} GiB)`
      : "Workers: Offline";
  }

  function renderControlPlane(cl) {
    const cp = cl?.control_plane || null;
    if (!cp) {
      if ($('control-plane-box')) $('control-plane-box').innerHTML = '<span class="muted">Control plane unavailable.</span>';
      return;
    }
    const budget = cp.resource_budget || {};
    const active = cp.active_exclusive_action;
    const activeLabel = active && cp.actions?.[active] ? cp.actions[active].label : 'none';
    if ($('ops-mode-pill')) $('ops-mode-pill').textContent = `Exclusive owner: ${activeLabel}`;
    const rows = Object.values(cp.actions || {}).map((a) => {
      const stateCls = a.state === 'ready' ? 'pill-ok' : (a.state === 'blocked' ? 'pill-bad' : 'pill-muted');
      const why = a.reason || (a.class === 'stream_mutation' ? 'Changes stream inputs; serialized with other experiments.' : 'Can run when no other experiment owns the shared cluster.');
      return `<tr><td>${esc(a.label)}</td><td>${a.class === "stream_mutation" ? "Stream inputs" : "Spark resources"}</td><td><span class="pill ${stateCls}">${esc(a.state)}</span></td><td class="muted">${esc(why)}</td></tr>`;
    }).join('');
    const sp = cl?.spark || {};
    const workers = (sp.workers || []).map((w) => `<li><code>${esc(w.host || w.id || '?')}</code> — ${fmtNum(w.cores_used || 0)}/${fmtNum(w.cores || 0)} cores used</li>`).join('');
    const apps = (sp.active_apps || []).map((a) => `${esc(a.name || a.id)} [${esc(a.state || '?')}, ${fmtNum(a.cores || 0)} cores]`).join('<br/>') || '<span class="muted">No active Spark apps reported.</span>';
    if ($('control-plane-box')) $('control-plane-box').innerHTML = `
      <div class="ops-summary">
        <span><strong>Cluster:</strong> ${fmtNum(budget.total_cluster_cores)} cores (${fmtNum(budget.streaming_reserved_cores)} streaming / ${fmtNum(budget.adhoc_job_cores)} ad-hoc)</span>
        <span><strong>Workers:</strong> ${fmtNum(sp.alive_workers || 0)} alive | ${fmtNum(sp.cores_used || 0)}/${fmtNum(sp.cores_total || 0)} cores used</span>
        <span><strong>Exclusive owner:</strong> ${esc(activeLabel)}</span>
      </div>
      <details class="ops-details">
        <summary>Admission rules &amp; executor placement (expand)</summary>
        <p class="muted small-note" style="margin-top:.5rem;">${esc(cp.note || '')}</p>
        <div class="table-wrap"><table><thead><tr><th>Action</th><th>Class</th><th>Admission</th><th>Why</th></tr></thead><tbody>${rows}</tbody></table></div>
        <div class="two-col" style="margin-top:.75rem;">
          <div><div class="subhead">Active Spark apps</div><div class="small-note">${apps}</div></div>
          <div><div class="subhead">Workers / executor placement capacity</div><ul class="small-note" style="margin:.2rem 0 0 1rem;">${workers || '<li class="muted">No workers reported.</li>'}</ul></div>
        </div>
      </details>`;
  }

  async function refreshClusterStatus() {
    if (state.clusterInFlight) return;
    state.clusterInFlight = true;
    try {
      const ns = $("stream-namespace")?.value || "instacart-live";
      const [cl, sm] = await Promise.all([
        apiGet("/api/v1/cluster/status"),
        apiGet(`/api/v1/streaming/metrics?source_namespace=${encodeURIComponent(ns)}`).catch(() => null),
      ]);
      state.cluster = cl;
      updateClusterBadge(cl);
      renderControlPlane(cl);
      const sp = cl.spark || {};
      const kf = cl.kafka || {};
      const mg = cl.mongo || {};
      const stm = sm?.metrics || {};

      $("cluster-spark-box").innerHTML = sp.available
        ? `<p><strong>Workers (${sp.workers.length}):</strong> ${sp.cores_used}/${sp.cores_total} cores allocated (${sp.cores_total - sp.cores_used} free cores for one ad-hoc Spark job)</p>
           <table>
             <thead><tr><th>Worker</th><th>Cores</th><th>Memory</th></tr></thead>
             <tbody>${sp.workers.map((w) => `<tr><td>${esc(w.host)}</td><td>${w.cores_used}/${w.cores}</td><td>${w.memory_used_mib}/${w.memory_mib} MiB</td></tr>`).join("")}</tbody>
           </table>
           <p class="subhead">Active Spark Applications (${sp.active_apps.length})</p>
           <table>
             <thead><tr><th>App Name</th><th>Cores</th><th>Executor RAM</th><th>State</th></tr></thead>
             <tbody>${sp.active_apps.map((a) => `<tr><td>${esc(a.name)}</td><td>${a.cores}</td><td>${a.memory_per_executor_mib} MiB</td><td><strong>${esc(a.state)}</strong></td></tr>`).join("") || "<tr><td colspan='4'>None active</td></tr>"}</tbody>
           </table>`
        : `<p class="muted">Spark Master JSON not reachable from API host.</p>`;

      const counts = Object.entries(mg.counts || {});
      const ready = mg.readiness || {};
      const cpInfo = stm.query_id
        ? `<code>${esc(stm.query_id.slice(0, 12))}…</code> | ${fmtNum(stm.state_rows_total)} observed state rows (${fmtBytes(stm.state_memory_bytes)})`
        : "Query and state telemetry unavailable; checkpoint storage has not been inspected";
      $("cluster-kafka-box").innerHTML = `
        <p><strong>Kafka End Offsets:</strong> <code>${esc(JSON.stringify(kf.end_offsets || {}))}</code> | <strong>Lag:</strong> <code>${esc(JSON.stringify(kf.lag_by_partition || {}))}</code></p>
        <p><strong>Stream query:</strong> ${cpInfo}</p>
        <p><strong>Active Live Run:</strong> run <code>${esc(ready.run_id || "—")}</code> | batch view <code>${esc(ready.model_version || "—")}</code> | graph view <code>${esc(ready.graph_version || "—")}</code></p>
        <table>
          <thead><tr><th>MongoDB Collection (Active DB)</th><th>Live Docs</th><th>Indexes</th></tr></thead>
          <tbody>${counts.map(([c, n]) => `<tr><td>${esc(c)}</td><td><strong>${fmtNum(n)}</strong></td><td>${(mg.indexes?.[c] || []).length}</td></tr>`).join("")}</tbody>
        </table>
      `;
    } catch (err) {
      $("cluster-spark-box").innerHTML = `<p class="muted">Cluster query error: ${esc(err.message)}</p>`;
    } finally {
      state.clusterInFlight = false;
    }
  }

  async function refreshDlqInspector() {
    const box = $("dlq-inspector-box");
    const pill = $("dlq-count-pill");
    if (!box) return;
    try {
      const data = await apiGet("/api/v1/stream/dlq?limit=8");
      if (pill) pill.textContent = `${fmtNum(data.total_messages)} message(s)`;
      if (!data.records?.length) {
        box.innerHTML = `<span class="muted">DLQ topic <code>${esc(data.dlq_topic)}</code> is clean (0 quarantined records). Send a <strong>data-quality</strong> or <strong>purchase/cancel</strong> wave to route poison payloads here.</span>`;
        return;
      }
      box.innerHTML = `<table>
        <thead><tr><th>Offset</th><th>Reason</th><th>Payload Preview</th></tr></thead>
        <tbody>${data.records.map((r) => `<tr><td><code>p${r.partition}:${r.offset}</code></td><td><strong>${esc(r.reason)}</strong></td><td><code>${esc(r.payload.slice(0, 95))}</code></td></tr>`).join("")}</tbody>
      </table>`;
    } catch (err) {
      if (pill) pill.textContent = "Unavailable";
      box.innerHTML = `<span class="muted">${esc(err.message)}</span>`;
    }
  }

  async function refreshLakehouseStatus() {
    const box = $("lakehouse-status-box");
    if (!box) return;
    try {
      const [tablesRes, maintRes] = await Promise.all([
        apiGet("/api/v1/lakehouse/tables"),
        apiGet("/api/v1/lakehouse/maintain").catch(() => null),
      ]);
      const btn = $("btn-lakehouse-maintain");
      if (btn && maintRes) {
        btn.disabled = Boolean(maintRes.running) || !maintRes.available;
        btn.textContent = maintRes.running ? "Sync and compaction running…" : "Sync & compact";
      }
      const rows = (tablesRes.tables || []).map((t) => {
        const ops = (t.snapshots || []).slice(0, 3).map((s) => esc(s.operation)).join(" ← ");
        return `<tr>
          <td><code>${esc(t.table.split(".").pop())}</code></td>
          <td>${t.exists ? fmtNum(t.total_records) : "—"}</td>
          <td>${t.exists ? fmtNum(t.total_data_files) : "—"}</td>
          <td>${ops || "<span class='muted'>not initialized</span>"}</td>
        </tr>`;
      }).join("");
      const mLine = maintRes?.last_compact
        ? `<div class="verdict-grid">
             <div class="verdict-card ok"><span>Incremental Sync</span><strong>+${fmtNum(maintRes.last_sync?.purchases_synced)} buys / -${fmtNum(maintRes.last_sync?.cancellations_applied)} cancels</strong></div>
             <div class="verdict-card ok"><span>File Compaction</span><strong>${fmtNum(maintRes.last_compact.before_data_files)} &rarr; ${fmtNum(maintRes.last_compact.after_data_files)} file(s)</strong></div>
             <div class="verdict-card"><span>Kafka Rows Scanned</span><strong>${fmtNum(maintRes.last_sync?.kafka_rows_scanned)} (${maintRes.last_sync?.incremental ? "incremental" : "full"})</strong></div>
           </div>`
        : (maintRes?.logs?.length ? `<p class="small-note muted" style="margin:0.45rem 0 0">${esc(maintRes.logs[maintRes.logs.length - 1])}</p>` : "");
      box.innerHTML = `<table>
        <thead><tr><th>Iceberg Table</th><th>Records</th><th>Data Files</th><th>Latest Ops</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>${mLine}`;
    } catch (err) {
      box.innerHTML = `<span class="muted">Lakehouse inspect error: ${esc(err.message)}</span>`;
    }
  }

  async function triggerLakehouseMaintain() {
    const box = $("lakehouse-status-box");
    try {
      await apiRequest("/api/v1/lakehouse/maintain", { method: "POST" });
      await refreshLakehouseStatus();
      if (!state.lakehouseTimer) {
        state.lakehouseTimer = setInterval(async () => {
          try {
            const st = await apiGet("/api/v1/lakehouse/maintain");
            await refreshLakehouseStatus();
            if (!st.running) {
              clearInterval(state.lakehouseTimer);
              state.lakehouseTimer = null;
            }
          } catch {
            clearInterval(state.lakehouseTimer);
            state.lakehouseTimer = null;
          }
        }, 1200);
      }
    } catch (err) {
      if (box) box.innerHTML = `<span class="muted">${esc(err.message)}</span>`;
    }
  }

  /* ---------------- INIT ---------------- */

  async function init() {
    renderTabs();
    $("btn-live-bench")?.addEventListener("click", triggerEngineBenchmark);
    $("btn-checkpoint-recovery")?.addEventListener("click", triggerCheckpointRecovery);
    $("btn-stress-wave")?.addEventListener("click", triggerStressWave);
    $("btn-stream-refresh").addEventListener("click", refreshStreaming);
    $("btn-control-refresh")?.addEventListener("click", refreshClusterStatus);
    $("btn-random-user")?.addEventListener("click", pickRandomShopper);
    $("btn-cold-user")?.addEventListener("click", () => {
      state.activeProductId = null;
      state.activeProductName = null;
      if ($("serve-mode")) $("serve-mode").value = "hybrid";
      serveHybridUser(999999999);
    });
    $("btn-target-rush")?.addEventListener("click", (ev) => {
      const sel = $("rush-product-select");
      const pid = Number(sel?.value);
      if (!pid) return;
      const label = sel.options[sel.selectedIndex]?.textContent || `Product #${pid}`;
      triggerProductPurchase(pid, label);
    });
    $("btn-lookup-user")?.addEventListener("click", () => {
      const raw = Number($("shopper-id-input")?.value);
      if (raw > 0) {
        state.activeProductId = null;
        state.activeProductName = null;
        serveHybridUser(raw);
      }
    });
    $("shopper-id-input")?.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter") $("btn-lookup-user")?.click();
    });
    $("btn-cluster-refresh")?.addEventListener("click", () => {
      refreshClusterStatus();
      refreshDlqInspector();
      refreshLakehouseStatus();
    });
    $("btn-dlq-refresh")?.addEventListener("click", refreshDlqInspector);
    $("btn-lakehouse-refresh")?.addEventListener("click", refreshLakehouseStatus);
    $("btn-lakehouse-maintain")?.addEventListener("click", triggerLakehouseMaintain);
    $("shopper-select").addEventListener("change", () => {
      state.activeUserId = Number($("shopper-select").value) || null;
      state.activeProductId = null;
      state.activeProductName = null;
      serveHybridUser(state.activeUserId);
    });
    $("serve-mode")?.addEventListener("change", () => serveHybridUser(Number($("shopper-id-input")?.value) || null));
    $("serve-weights")?.addEventListener("change", () => serveHybridUser(Number($("shopper-id-input")?.value) || null));


    document.querySelectorAll(".stream-trigger").forEach((btn) => {
      btn.addEventListener("click", () => dispatchStreamScenario(btn.dataset.scenario, Number(btn.dataset.count) || 600));
    });

    state.streamTimer = setInterval(() => {
      if ($("tab-streaming").classList.contains("active") && $("stream-autopoll").checked) {
        refreshStreaming();
        refreshDlqInspector();
      }
    }, 5000);

    try {
      const h = await apiGet("/health");
      $("health-pill").textContent = h.status === "ok" ? "API Online" : "API Degraded";
      $("health-pill").className = "pill pill-ok";
    } catch {
      $("health-pill").textContent = "API Offline";
      $("health-pill").className = "pill pill-bad";
    }

    try {
      const [cat, bench, alsEval] = await Promise.all([
        apiGet("/api/v1/control-room/catalog"),
        apiGet("/api/v1/control-room/benchmarks"),
        apiGet("/api/v1/evaluation/als").catch(() => null),
      ]);
      state.catalog = cat;
      $("btn-target-rush").textContent = `Send ${fmtNum(cat.demo.serving.rush_events)} events`;
      $("btn-target-rush").disabled = !cat.kafka_trigger_enabled;
      $("btn-stress-wave").textContent = `Stress · ${fmtNum(cat.demo.stress.target_events)} base events at ${fmtNum(cat.demo.stress.rate_ev_s)}/s`;
      state.benchmarks = bench;
      state.alsEval = alsEval;
      $("model-pill").textContent = `Graph: ${cat.active_graph_version || "pending"}`;

      const nsSel = $("stream-namespace");
      nsSel.innerHTML = cat.trend_namespaces.map((ns) => `<option value="${ns}">${ns}</option>`).join("");

      const uSel = $("shopper-select");
      uSel.innerHTML = cat.sample_user_ids.length
        ? cat.sample_user_ids.map((u) => `<option value="${u}">Shopper #${u}</option>`).join("")
        : `<option value="">None published</option>`;
      const cohortLbl = $("shopper-cohort-label");
      if (cohortLbl) {
        cohortLbl.textContent = cat.total_indexed_users
          ? `Published users (${fmtNum(cat.sample_user_ids.length)} of ${fmtNum(cat.total_indexed_users)})`
          : "Published users";
      }

      document.querySelectorAll(".stream-trigger").forEach((btn) => {
        btn.disabled = !cat.kafka_trigger_enabled;
      });
      if ($("btn-stress-wave")) $("btn-stress-wave").disabled = !cat.kafka_trigger_enabled;
      if (!cat.kafka_trigger_enabled) {
        $("stream-dispatch-log").textContent = "Live scenario trigger disabled (read-only deployment without Kafka bootstrap).";
      }

      const sparkLink = $("spark-ui-link");
      if (sparkLink && cat.spark_master_ui_url) {
        sparkLink.href = cat.spark_master_ui_url;
        sparkLink.classList.remove("hidden");
      }

      renderTab1();
      renderGraphScaleBanner();
      await refreshEngineBenchmark();
      await refreshCheckpointRecovery();
      await refreshStressWave();
      await refreshClusterStatus();
      await refreshDlqInspector();
      await refreshLakehouseStatus();
      if (cat.sample_user_ids.length) serveHybridUser();
    } catch (err) {
      $("global-banner").textContent = `Demo console initialization warning: ${err.message}`;
      $("global-banner").classList.remove("hidden");
    }
  }

  document.addEventListener("DOMContentLoaded", init);
})();
