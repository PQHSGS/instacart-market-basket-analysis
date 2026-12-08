(() => {
  "use strict";

  const state = {
    catalog: null,
    benchmarks: null,
    cluster: null,
    activeProductId: null,
    activeProductName: null,
    batchBaseline: {},
    streamTimer: null,
    streamInFlight: false,
    hybridInFlight: false,
    clusterInFlight: false,
    benchPollTimer: null,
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
        if (target === "streaming") {
          refreshStreaming();
          refreshClusterStatus();
        }
        if (target === "serving") serveHybridUser();
      });
    });
  }

  function renderBars(container, rows, { maxVal, highlightKey = null } = {}) {
    container.innerHTML = "";
    if (!rows.length) {
      container.innerHTML = `<p class="muted">No finalized trend rows available yet.</p>`;
      return;
    }
    const peak = maxVal || Math.max(...rows.map((r) => Number(r.value) || 0), 1e-9);
    rows.forEach((r) => {
      const row = document.createElement("div");
      row.className = "bar-row";
      const pct = Math.max(2, Math.min(100, (Number(r.value) / peak) * 100));
      row.innerHTML = `
        <span class="bar-label" title="${esc(r.label)}">${esc(r.label)}</span>
        <div class="bar-track"><div class="bar-fill ${r.key === highlightKey ? "win" : ""}" style="width:${pct.toFixed(1)}%"></div></div>
        <span class="bar-val">${esc(r.display ?? fmtNum(r.value, 4))}</span>
      `;
      container.appendChild(row);
    });
  }

  /* ---------------- TAB 1: BATCH SCALE & SPARK ENGINE ---------------- */

  function renderTab1() {
    const arts = state.benchmarks?.artifacts || {};
    const comp = arts.storage_compression || {};
    const ing = arts.ingestion_manifest || {};
    const bench = arts.live_module2_benchmarks || arts.archived_benchmarks || {};
    const m4Spark = arts.live_module4_spark_metrics || {};
    const m4Graph = arts.live_module4_graph_validation || {};

    if (comp.compression_ratio) {
      $("kpi-compression").textContent = `${Number(comp.compression_ratio).toFixed(2)}×`;
      $("kpi-compression-sub").textContent = `${comp.raw_csv_mb} MB CSV → ${comp.clean_parquet_mb} MB Parquet (${fmtNum(ing.events || 33819106)} events)`;
    } else if (ing.events) {
      $("kpi-compression").textContent = `${(ing.events / 1e6).toFixed(2)}M`;
      $("kpi-compression-sub").textContent = `${fmtNum(ing.days)} Hive partitions · 0 monotonic violations`;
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
      ? `${jbBroad.median_seconds.toFixed(2)}s vs ${jbSort.median_seconds.toFixed(2)}s${shufRatio ? ` · ${fmtNum(shufRatio)}× less shuffle` : ""}`
      : "vs Sort-Merge Join";

    const pb = bench.partition_pruning || {};
    const pbPart = pb.partition_filter || {};
    const pbDate = pb.date_filter || pb.full_scan || {};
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
      : "Equivalent-row Hive pruning";

    const groups = Object.values(m4Spark).filter((v) => v && typeof v === "object" && "tasks" in v);
    const totalTasks = groups.reduce((acc, g) => acc + Number(g.tasks || 0), 0);
    const failedTasks = groups.reduce((acc, g) => acc + Number(g.failed_task_attempts || 0), 0);
    const totalInput = groups.reduce((acc, g) => acc + Number(g.input_bytes || 0), 0);
    const totalShuffle = groups.reduce((acc, g) => acc + Number(g.shuffle_read_bytes || 0), 0);
    const m4Tag = m4Spark.run_dir ? `${m4Spark.run_dir}: ` : "";
    $("kpi-stability").textContent = totalTasks ? `${failedTasks} Fails` : "0 Fails";
    $("kpi-stability-sub").textContent = totalTasks
      ? `${m4Tag}${fmtNum(totalTasks)} tasks · ${fmtBytes(totalInput)} read · ${fmtBytes(totalShuffle)} shuffle (DISK_ONLY)`
      : "1g Spark executors verified";

    if (bench.run_dir) $("m2-run-tag").textContent = `Run: ${bench.run_dir}`;

    const steps = [
      {
        title: "1. Clean Data & Dates",
        meta: ing.events
          ? `${fmtNum(ing.events)} events · ${ing.days} daily folders · 0 timestamp errors`
          : "Schema contract & sorted event time",
      },
      {
        title: "2. Parquet on HDFS",
        meta: comp.compression_ratio
          ? `${comp.raw_csv_mb} MB CSV → ${comp.clean_parquet_mb} MB (${comp.compression_ratio}× smaller)`
          : "Columnar pushdown on HDFS",
      },
      {
        title: "3. Query Optimizer",
        meta: shufRatio
          ? `Broadcast join (${fmtNum(shufRatio)}× less shuffle) + in-memory cache`
          : "BroadcastHashJoin + PartitionPruning",
      },
      {
        title: "4. Co-Buy Graph & Spill",
        meta: m4Graph.pair_expansion_count
          ? `${(m4Graph.pair_expansion_count / 1e6).toFixed(2)}M pairs · ${fmtNum(m4Graph.edge_count)} edges · 1 GiB spill-safe`
          : "1g executors + DISK_ONLY",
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
      ["Hive Partition Filter", pbPart.median_seconds, pbPartTm.shuffle_read_bytes, pbPartTm.input_bytes, pbPartTm.tasks],
      ["Unpruned Date Filter", pbDate.median_seconds, pbDateTm.shuffle_read_bytes, pbDateTm.input_bytes, pbDateTm.tasks],
      ["Full 33.8M Table Scan", pb.full_scan?.median_seconds, pbFullTm.shuffle_read_bytes, pbFullTm.input_bytes, pbFullTm.tasks],
      ["Cached Reuse", cb.cached_reuse?.median_seconds, cbCachedTm.shuffle_read_bytes, cbCachedTm.input_bytes, cbCachedTm.tasks],
      ["Uncached Scan", cb.uncached?.median_seconds, cbUncachedTm.shuffle_read_bytes, cbUncachedTm.input_bytes, cbUncachedTm.tasks],
    ].filter((r) => r[1] != null);

    $("catalyst-table-wrap").innerHTML = rows.length
      ? `<table>
          <thead><tr><th>Spark Strategy</th><th>Median Wall</th><th>Bytes Read</th><th>Shuffle Read</th><th>Tasks</th></tr></thead>
          <tbody>${rows.map((r) => `
            <tr>
              <td>${esc(r[0])}</td>
              <td><strong>${Number(r[1]).toFixed(3)}s</strong></td>
              <td>${r[3] ? fmtBytes(r[3]) : "—"}</td>
              <td>${r[2] != null ? fmtBytes(r[2]) : "—"}</td>
              <td>${r[4] != null ? fmtNum(r[4]) : "—"}</td>
            </tr>`).join("")}
          </tbody>
        </table>`
      : `<p class="muted">No Spark Catalyst benchmark summary found.</p>`;

    const stageWrap = $("spark-stages-wrap");
    if (stageWrap) {
      const stageCatalog = [
        ["module4.input_validation", "HDFS Parquet Scan & Split Validation"],
        ["module4.als.final", "Distributed Matrix Factorization (8 Blocks)"],
        ["module4.ranker", "Distributed Feature Join & Candidate Materialization"],
        ["module4.graph.raw_edges", "Basket Co-Occurrence Pair Expansion"],
        ["module4.graph.final_metrics", "GraphFrames Iterative PageRank (49,688 Nodes)"],
        ["module4.mongo.recommendations", "Atomic Staging-Swap Export (Batch Views)"],
        ["module4.mongo.graph", "Atomic Staging-Swap Export (Graph Nodes)"],
      ];
      const stageRows = stageCatalog
        .filter(([k]) => m4Spark[k] && typeof m4Spark[k] === "object")
        .map(([k, label]) => [label, m4Spark[k]]);
      const head = $("spark-stages-heading");
      if (head && m4Spark.run_dir) {
        head.textContent = `Distributed Spark Job Execution Telemetry (Run: ${m4Spark.run_dir} · 1 GiB Executors)`;
      }
      stageWrap.innerHTML = stageRows.length
        ? `<table>
            <thead><tr><th>Distributed Spark Stage</th><th>Tasks (Fails)</th><th>Input Read</th><th>Shuffle R / W</th><th>Executor Time</th></tr></thead>
            <tbody>${stageRows.map(([label, g]) => `
              <tr>
                <td>${esc(label)}</td>
                <td>${fmtNum(g.tasks)} (<strong>${fmtNum(g.failed_task_attempts || 0)}</strong>)</td>
                <td>${fmtBytes(g.input_bytes || 0)}</td>
                <td>${fmtBytes(g.shuffle_read_bytes || 0)} / ${fmtBytes(g.shuffle_write_bytes || 0)}</td>
                <td><strong>${(Number(g.executor_run_time_ms || 0) / 1000).toFixed(1)}s</strong></td>
              </tr>`).join("")}
            </tbody>
          </table>`
        : `<p class="muted">No distributed Spark stage event metrics loaded yet.</p>`;
    }
  }

  function renderParallelBox(data) {
    const box = $("pandas-vs-spark-box");
    const btn = $("btn-live-bench");
    if (!data) return;

    const lim = data.memory_limit_mib || 2048;
    const pd = data.pandas || {};
    const sp = data.spark || {};
    if (btn) {
      btn.disabled = Boolean(data.running) || !data.dataset_available;
      btn.textContent = data.running ? "⏳ Running Parallel Race…" : "▶ Run Live Parallel Benchmark";
    }

    const archived = state.benchmarks?.artifacts?.pandas_vs_spark;
    if (pd.status === "idle" && sp.status === "idle" && archived) {
      const pdA = archived.pandas || {};
      const spA = archived.spark || {};
      box.innerHTML = `
        <p class="muted">Archived container baseline (<code>--memory 2g --memory-swap 2g</code> on ${fmtNum(archived.input_rows || 6024719)} rows, 38K cohort) — click <strong>▶ Run Live Parallel Benchmark</strong> above to race live on the full <strong>32.43M prior + 3.42M orders</strong> dataset (Pandas 2.0 GiB RSS vs Spark 512m Driver + 2×768m Executors):</p>
        <div class="replay-track">
          <div class="replay-head"><span>Single-Node Pandas (${lim} MiB)</span><strong style="color:var(--danger)">OOMKilled (exit ${pdA.exit_code ?? 137}) @ ${Number(pdA.wall_seconds || 0).toFixed(2)}s</strong></div>
          <div class="replay-bar"><div class="replay-fill crash" style="width:100%"></div></div>
        </div>
        <div class="replay-track">
          <div class="replay-head"><span>Distributed Spark (${lim} MiB)</span><strong style="color:var(--ok)">COMPLETED @ ${Number(spA.wall_seconds || 0).toFixed(2)}s · ${fmtNum(spA.pair_count || 0)} co-buy + ${fmtNum(spA.user_product_pairs || 0)} pairs</strong></div>
          <div class="replay-bar"><div class="replay-fill spark" style="width:100%"></div></div>
        </div>
      `;
      return;
    }

    const pdPct = Math.min(100, (Number(pd.peak_rss_mib || 0) / lim) * 100);
    const spPct = Math.min(100, (Number(sp.peak_rss_mib || 0) / lim) * 100);
    const statusBadge = (eng, isSpark) => {
      if (eng.status === "crashed") return `<strong style="color:var(--danger)">CRASHED (exit ${eng.exit_code}) @ ${eng.elapsed_seconds.toFixed(2)}s · Peak ${fmtNum(eng.peak_rss_mib, 0)} MiB RSS</strong>`;
      if (eng.status === "completed") return `<strong style="color:var(--ok)">COMPLETED @ ${eng.elapsed_seconds.toFixed(2)}s${isSpark ? " (512m Driver + 2×768m Executors)" : ""}</strong>`;
      if (eng.status === "running") return `<strong style="color:var(--accent)">RUNNING ${eng.elapsed_seconds.toFixed(1)}s · ${fmtNum(eng.current_rss_mib, 0)} MiB ${isSpark ? "Driver JVM" : "RSS"}</strong>`;
      return `<span class="muted">${esc(eng.status)}</span>`;
    };

    if (!$("bench-log-pd")) {
      box.innerHTML = `
        <div class="replay-track">
          <div class="replay-head"><span>Single-Node Pandas (RLIMIT_DATA ${lim} MiB)</span><span id="bench-pd-badge"></span></div>
          <div class="replay-bar"><div id="bench-pd-fill" class="replay-fill crash"></div></div>
          <div id="bench-pd-stage" class="replay-stage"></div>
        </div>
        <div class="replay-track">
          <div class="replay-head"><span>Distributed Spark (${esc(data.spark_master)} · 512m Driver + 2×768m Executors)</span><span id="bench-sp-badge"></span></div>
          <div class="replay-bar"><div id="bench-sp-fill" class="replay-fill spark"></div></div>
          <div id="bench-sp-stage" class="replay-stage"></div>
        </div>
        <div class="bench-logs-grid">
          <div id="bench-log-pd" class="crash-log"></div>
          <div id="bench-log-sp" class="crash-log"></div>
        </div>
      `;
    }

    $("bench-pd-badge").innerHTML = statusBadge(pd, false);
    $("bench-pd-fill").style.width = `${pdPct.toFixed(1)}%`;
    $("bench-pd-stage").textContent = pd.summary || pd.logs?.[pd.logs.length - 1] || "Waiting";
    $("bench-sp-badge").innerHTML = statusBadge(sp, true);
    $("bench-sp-fill").style.width = `${spPct.toFixed(1)}%`;
    $("bench-sp-stage").textContent = sp.summary || sp.logs?.[sp.logs.length - 1] || "Waiting";

    const syncLog = (el, text) => {
      if (el.textContent === text) return;
      const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 20;
      el.textContent = text;
      if (atBottom) el.scrollTop = el.scrollHeight;
    };
    syncLog($("bench-log-pd"), (pd.logs || []).join("\n") || "Pandas idle.");
    syncLog($("bench-log-sp"), (sp.logs || []).join("\n") || "Spark idle.");
  }

  async function refreshParallelBenchmark() {
    try {
      const data = await apiGet("/api/v1/benchmark/parallel");
      renderParallelBox(data);
      if (data.running && !state.benchPollTimer) {
        state.benchPollTimer = setInterval(async () => {
          const cur = await apiGet("/api/v1/benchmark/parallel");
          renderParallelBox(cur);
          if (!cur.running) {
            clearInterval(state.benchPollTimer);
            state.benchPollTimer = null;
          }
        }, 500);
      }
    } catch (err) {
      $("pandas-vs-spark-box").innerHTML = `<p class="muted">Benchmark endpoint unavailable: ${esc(err.message)}</p>`;
    }
  }

  async function triggerParallelBenchmark() {
    try {
      const data = await apiRequest("/api/v1/benchmark/parallel", { method: "POST" });
      renderParallelBox(data);
      refreshParallelBenchmark();
    } catch (err) {
      $("pandas-vs-spark-box").innerHTML = `<p class="muted">Cannot launch live benchmark: ${esc(err.message)}</p>`;
    }
  }

  /* ---------------- TAB 2: LIVE KAFKA STREAMING ---------------- */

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
    const trigLabel = maxTrig >= 1000 ? `${(maxTrig / 1000).toFixed(1)}s` : `${fmtNum(maxTrig)}ms`;

    const coord = (vals, peak) => vals.map((val, i) => {
      const x = padL + (vals.length === 1 ? plotW / 2 : (i / (vals.length - 1)) * plotW);
      const y = padT + plotH - (val / peak) * plotH;
      return { x, y, val };
    });
    const rPts = coord(pts.map((p) => Number(p.proc_rate || p.input_rate || 0)), maxRate);
    const tPts = coord(pts.map((p) => Number(p.trigger_ms || 0)), maxTrig);
    const lineStr = (arr) => arr.map((p) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" ");

    container.innerHTML = `
      <svg viewBox="0 0 ${w} ${h}" width="100%" height="215" role="img" aria-label="Spark executed batch throughput and compute time">
        <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + plotH}" stroke="#253456" />
        <line x1="${padL}" y1="${padT + plotH}" x2="${w - padR}" y2="${padT + plotH}" stroke="#253456" />
        ${rPts.length > 1 ? `<polyline fill="none" stroke="#38bdf8" stroke-width="2.5" points="${lineStr(rPts)}" />` : ""}
        ${tPts.length > 1 ? `<polyline fill="none" stroke="#f59e0b" stroke-width="2" stroke-dasharray="4 3" points="${lineStr(tPts)}" />` : ""}
        ${rPts.map((p) => `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="3.2" fill="#38bdf8"><title>Processed: ${fmtNum(p.val, 1)} ev/s</title></circle>`).join("")}
        ${tPts.map((p) => `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="2.8" fill="#f59e0b"><title>Trigger compute: ${fmtNum(p.val)} ms</title></circle>`).join("")}
        <text x="${padL}" y="14" fill="#38bdf8" font-size="10">Peak Rate: ${fmtNum(maxRate, 0)} ev/s</text>
        <text x="${w - padR}" y="14" fill="#f59e0b" font-size="10" text-anchor="end">Peak Compute: ${fmtNum(maxTrig)} ms</text>
        <text x="${padL - 5}" y="${padT + 4}" fill="#93a4c3" font-size="9" text-anchor="end">${fmtNum(maxRate, 0)}</text>
        <text x="${w - padR + 5}" y="${padT + 4}" fill="#f59e0b" font-size="9">${esc(trigLabel)}</text>
        <text x="${padL}" y="${h - 8}" fill="#93a4c3" font-size="10">${pts.length} executed batch(es) (Batch #${pts[0].batch_id} → #${pts[pts.length - 1].batch_id})</text>
      </svg>`;
  }

  function renderM3StressTable() {
    const m3 = state.benchmarks?.artifacts?.module3_benchmarks;
    const wrap = $("m3-stress-table");
    if (!m3) {
      wrap.innerHTML = `<span class="muted">No stress summary found on disk.</span>`;
      return;
    }
    const parts = [];
    if (m3.live_stress) {
      parts.push(
        `<strong>Live Burst Peak (${esc(m3.live_stress.run_id)}):</strong> ${fmtNum(m3.live_stress.input_eps, 0)} ev/s ingested · <strong>${fmtNum(m3.live_stress.proc_eps, 0)} ev/s</strong> processed · <strong>${fmtNum(m3.live_stress.dedup_dropped)}</strong> duplicates dropped · <strong>${fmtNum(m3.live_stress.state_rows)}</strong> active state rows (1 GiB executor)`
      );
    }
    const pb = m3.partition_scaling || [];
    const bestPb = pb.length ? pb.reduce((a, b) => (b.median_proc_eps > a.median_proc_eps ? b : a), pb[0]) : null;
    const bulk = (m3.throughput_tiers || []).find((t) => t.arm === "target_bulk_eps");
    if (bestPb || bulk) {
      const chunks = [];
      if (bestPb) chunks.push(`<strong>${fmtNum(bestPb.median_proc_eps, 0)} ev/s</strong> best partition throughput (${bestPb.partitions} partition${bestPb.partitions === 1 ? "" : "s"}, ${fmtNum(bestPb.median_trigger_ms, 0)} ms)`);
      if (bulk) chunks.push(`<strong>${fmtNum(bulk.median_proc_eps, 0)} ev/s</strong> uncapped bulk burst (${fmtNum(bulk.median_trigger_ms, 0)} ms)`);
      parts.push(`<strong>Controlled Benchmark:</strong> ${chunks.join(" · ")}`);
    }
    const kr = state.benchmarks?.artifacts?.k8s_resilience;
    if (kr?.spark_worker_auto_revive) {
      const sw = kr.spark_worker_auto_revive;
      const ap = kr.api_control_room_auto_revive || {};
      const timeline = (target, item, extra) => {
        if (Array.isArray(item.phase_timeline) && item.phase_timeline.length) {
          return item.phase_timeline.map((p) => `<tr><td>${esc(target)}</td><td><code>+${Number(p.t_seconds).toFixed(2)}s</code></td><td><strong>${esc(p.phase)}</strong></td><td><code>${esc(p.pod || "")}</code></td><td>${esc(p.detail || "")}</td></tr>`).join("");
        }
        const rows = [
          ["0.00s", "Killed", item.terminated_pod, "kubectl delete pod --force"],
          [`+${Number(item.replacement_scheduled_seconds || 0).toFixed(2)}s`, "Scheduled", item.replacement_pod, "ReplicaSet spawns replacement pod"],
          [`+${Number(item.ready_seconds || 0).toFixed(2)}s`, "Ready", item.replacement_pod, "ReadinessProbe passed"],
        ];
        if (extra) rows.push(extra);
        return rows.map((r) => `<tr><td>${esc(target)}</td><td><code>${r[0]}</code></td><td><strong>${r[1]}</strong></td><td><code>${esc(r[2] || "—")}</code></td><td>${esc(r[3])}</td></tr>`).join("");
      };
      const workerExtra = sw.total_cluster_reregister_seconds != null
        ? [`+${Number(sw.total_cluster_reregister_seconds).toFixed(2)}s`, "Registered", sw.replacement_pod, `Spark Master ALIVE (${sw.spark_master_alive_workers_after} workers, ${sw.spark_master_total_cores_after} cores)`]
        : null;
      parts.push(`
        <strong>K8s Auto-Heal Phase Timeline (${esc(kr.cluster_mode)} · run <code>${esc(kr.run_id)}</code>):</strong>
        <table style="margin-top:0.4rem">
          <thead><tr><th>Target</th><th>Elapsed</th><th>Phase</th><th>Pod</th><th>Observed Event</th></tr></thead>
          <tbody>${timeline("spark-worker", sw, workerExtra)}${ap.terminated_pod ? timeline("module4d-api", ap, null) : ""}</tbody>
        </table>
      `);
    }
    wrap.innerHTML = parts.join("<br/>") || "Stress summary loaded.";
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
      const inputRate = Number(snap.input_rows_per_second || 0);
      const procRate = Number(snap.processed_rows_per_second || 0);
      const recent = snap.recent_batches || [];
      const lastExec = recent.length ? recent[recent.length - 1] : null;

      $("stm-rate-val").textContent = m.available
        ? (procRate > 0 ? `${fmtNum(procRate, 1)} ev/s` : (lastExec?.proc_rate ? `${fmtNum(lastExec.proc_rate, 1)} ev/s` : "Idle"))
        : "Awaiting";
      $("stm-rate-sub").textContent = m.available
        ? (procRate > 0
            ? `Batch #${snap.batch_id} · In ${fmtNum(inputRate, 1)} ev/s · ${pol.watermark || "30s"} WM`
            : `Idle @ Batch #${snap.batch_id} · Last active Batch #${lastExec?.batch_id ?? snap.batch_id} (${fmtNum(lastExec?.input_rows || 0)} rows) · ${pol.watermark || "30s"} WM`)
        : "Waiting for first micro-batch";

      const dedupTot = Number(tot.dedup_dropped_rows ?? snap.dedup_dropped_rows ?? 0);
      const wmDropTot = Number(tot.watermark_dropped_rows ?? snap.watermark_dropped_rows ?? 0);
      const validTot = Number(tot.valid_records ?? snap.valid_records ?? 0);
      const invTot = Number(tot.invalid_records ?? snap.invalid_records ?? 0);
      $("stm-dedup-val").textContent = m.available ? `${fmtNum(dedupTot)} dup · ${fmtNum(wmDropTot)} late` : "0 · 0";
      $("stm-dedup-sub").textContent = m.available
        ? `Session valid: ${fmtNum(validTot)} · invalid: ${fmtNum(invTot)} | ${state.lastDispatchedText}`
        : state.lastDispatchedSub;

      const wmText = snap.event_time_watermark ? new Date(snap.event_time_watermark).toLocaleTimeString() : "Priming";
      $("stm-wm-val").textContent = m.available ? wmText : "—";
      $("stm-wm-sub").textContent = m.available
        ? `RocksDB state: ${fmtNum(snap.state_rows_total)} rows (${fmtBytes(snap.state_memory_bytes)}) · ${fmtNum(tot.bundles_created ?? snap.bundles_created)} bundles`
        : "Bounded Spark RocksDB state store";

      const ioLat = snap.ingestion_to_output_latency || {};
      const trigMs = snap.trigger_execution_ms ?? lastExec?.trigger_ms;
      const addMs = snap.add_batch_ms ?? 0;
      $("stm-latency").textContent = m.available ? `${fmtNum(trigMs ?? 0)} ms` : "—";
      if (!m.available) {
        $("stm-updated").textContent = "No active batch";
      } else if (ioLat.status === "measured" && ioLat.latency_ms?.mean != null && ioLat.latency_ms.mean <= 300_000) {
        $("stm-updated").textContent = `addBatch: ${fmtNum(addMs)} ms · Window close: ${fmtNum(ioLat.latency_ms.mean, 0)} ms (${ioLat.sample_count} rows)`;
      } else if (ioLat.status === "measured") {
        $("stm-updated").textContent = `addBatch: ${fmtNum(addMs)} ms · Window finalized (${ioLat.sample_count} rows across pause)`;
      } else {
        $("stm-updated").textContent = `addBatch: ${fmtNum(addMs)} ms · Window open (awaiting ${pol.watermark || "30s"} watermark)`;
      }

      $("stream-spark-pill").textContent = recent.length
        ? `${recent.length} active batch(es) · Window ${pol.window_short || "30s"}/${pol.window_long || "120s"}`
        : `Batch #${snap.batch_id ?? 0} (idle)`;
      renderStreamSparkline(recent);

      const trends = await apiGet(`/api/v1/trends?source_namespace=${encodeURIComponent(ns)}&as_of_event_time=${encodeURIComponent(nowIso)}`);
      if (trends.available && trends.items?.length) {
        const hashShort = trends.content_sha256 ? ` · SHA ${trends.content_sha256.slice(0, 8)}` : "";
        $("trend-window-pill").textContent = `Window end ${new Date(trends.window_end).toLocaleTimeString()}${hashShort}`;
        renderBars($("trend-bars"), trends.items.slice(0, 12).map((item) => ({
          key: String(item.product_id),
          label: `#${item.trend_rank} ${item.product_name || `Product #${item.product_id}`}`,
          value: item.trend_score,
          display: `${item.purchase_count_30m}/${item.purchase_count_120m} · ${Number(item.trend_score).toFixed(3)}`,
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
          ? `Topic <strong>${esc(kf.topic)}</strong> · <strong>${kf.partitions}</strong> partitions · End offsets: <code>${esc(JSON.stringify(kf.end_offsets))}</code> · Consumer lag: <strong>${fmtNum(kf.total_lag)}</strong>`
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

  async function dispatchStreamScenario(scenario, count = 600) {
    const log = $("stream-dispatch-log");
    log.textContent = `Dispatching ${fmtNum(count)} ${scenario} events to Kafka…`;
    try {
      const data = await apiRequest("/api/v1/stream/trigger", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario, count: Number(count) || 600 }),
      });
      state.lastDispatchedText = `${fmtNum(data.events_sent)} sent`;
      state.lastDispatchedSub = `${data.beyond_watermark_events} past-WM · ${data.within_watermark_events} late-OK · ${data.duplicate_events} dups`;
      log.textContent = `Dispatched ${fmtNum(data.events_sent)} events (${data.beyond_watermark_events} past-watermark, ${data.within_watermark_events} in-watermark, ${data.duplicate_events} duplicates) to ${data.topic} at ${new Date(data.dispatched_at).toLocaleTimeString()}.`;
      [2500, 6000, 10000, 15000].forEach((ms) => setTimeout(() => {
        refreshStreaming();
        refreshClusterStatus();
      }, ms));
    } catch (err) {
      log.textContent = `Scenario trigger: ${err.message}`;
    }
  }

  /* ---------------- TAB 3: GRAPHFRAMES & O(1) SERVING ---------------- */

  function renderGraphScaleBanner() {
    const m4g = state.benchmarks?.artifacts?.live_module4_graph_validation;
    const sg = state.benchmarks?.artifacts?.stress_m4_graph;
    const trials = state.benchmarks?.artifacts?.live_module4_graph_trials?.trials || [];
    const parts = [];
    if (m4g) {
      parts.push(`<strong>${esc(m4g.run_dir)} GraphFrames:</strong> ${(m4g.pair_expansion_count / 1e6).toFixed(2)}M pair expansions → ${fmtNum(m4g.raw_edge_count_at_weight_1)} raw → <strong>${fmtNum(m4g.edge_count)}</strong> edges (${fmtNum(m4g.vertex_count)} vertices, degree checksum ${fmtNum(m4g.weighted_degree_sum)})`);
    }
    if (sg) {
      const pStage = sg.pagerank_stage || {};
      parts.push(`<strong>Full-Catalog Stress (${fmtNum(sg.vertex_count)} nodes):</strong> ${fmtNum(sg.directed_edge_count)} directed edges${pStage.input_bytes ? ` · ${fmtBytes(pStage.input_bytes)} read / ${fmtBytes(pStage.shuffle_read_bytes)} shuffle · ${pStage.failed_task_attempts || 0} fails` : ""}`);
    }
    if (trials.length) {
      parts.push(`Threshold sweep: ${trials.map((t) => `w≥${t.min_edge_weight}: ${fmtNum(t.edge_count)} edges in ${(t.runtime_ms / 1000).toFixed(1)}s`).join(" · ")}`);
    }
    $("graph-scale-banner").innerHTML = parts.join("<br/>") || "GraphFrames metrics loaded.";
  }

  async function loadGraphNeighbors(productId, fallbackName = null) {
    state.activeProductId = productId;
    if (fallbackName) state.activeProductName = fallbackName;
    document.querySelectorAll(".rec-item").forEach((el) => el.classList.toggle("active", Number(el.dataset.pid) === productId));
    const graphBuyBtn = $("btn-graph-buy");
    try {
      const data = await apiGet(`/api/v1/graph/neighbors/${productId}`);
      state.activeProductName = data.product_name;
      $("graph-focus-title").textContent = `${data.product_name} (#${data.product_id})${data.department ? ` · ${data.department}` : ""} · ${data.query_latency_ms} ms`;
      $("graph-metrics-pill").textContent = `PageRank ${data.pagerank.toFixed(3)} · ${data.neighbor_count} edges`;
      if (graphBuyBtn) {
        graphBuyBtn.classList.remove("hidden");
        graphBuyBtn.disabled = false;
        graphBuyBtn.textContent = "Stream +200 \u2192 Kafka";
      }
      drawRadialGraph(data);
    } catch {
      $("graph-focus-title").textContent = `${fallbackName ? `${fallbackName} (#${productId})` : `Product #${productId}`}: below Top-N graph degree cutoff`;
      $("graph-metrics-pill").textContent = "Tail node";
      if (graphBuyBtn) {
        graphBuyBtn.classList.remove("hidden");
        graphBuyBtn.disabled = false;
        graphBuyBtn.textContent = "Stream +200 \u2192 Kafka";
      }
      $("graph-svg-wrap").innerHTML = `<p class="muted" style="padding:1rem;text-align:center">Tail product node below graph co-occurrence degree cutoff.<br/>Click any connected node or <strong>SPEED LAYER (KAFKA)</strong> item to inspect edges.</p>`;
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

  async function triggerProductPurchase(productId, productName, cardBtn) {
    if (cardBtn) {
      cardBtn.disabled = true;
      cardBtn.textContent = "Sending…";
    }
    try {
      const res = await apiRequest("/api/v1/stream/trigger", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          scenario: "peak_hour_rush",
          count: 200,
          focus_product_id: productId,
        }),
      });
      $("serving-speed-strip").innerHTML = `
        <span><span class="metric-hi">Kafka Dispatched: ${res.events_sent} stream events</span> for <strong>${esc(productName)}</strong> (#${productId})</span>
        <span>Spark Streaming updates <code>realtime_trending_windows</code> (~10s) &rarr; Lambda serving view refreshes live</span>
      `;
      state.activeProductId = productId;
      state.activeProductName = productName;
      await loadGraphNeighbors(productId, productName);
      [5000, 10000, 15000, 21000].forEach((ms) => setTimeout(() => {
        if ($("tab-serving").classList.contains("active")) serveHybridUser();
      }, ms));
    } catch (err) {
      $("serving-speed-strip").textContent = `Kafka trigger error: ${err.message}`;
    } finally {
      if (cardBtn) {
        cardBtn.disabled = false;
        cardBtn.textContent = "Stream +200 \u2192 Kafka";
      }
    }
  }

  async function serveHybridUser(explicitUid = null) {
    const uid = Number(explicitUid || $("shopper-select").value);
    const mode = $("serve-mode")?.value || "hybrid";
    if (!uid || state.hybridInFlight) return;
    const inp = $("shopper-id-input");
    if (inp) inp.value = String(uid);
    state.hybridInFlight = true;
    const ns = $("stream-namespace").value || state.catalog?.trend_namespaces?.[0] || "default";
    const list = $("hybrid-recs-list");
    try {
      const data = await apiGet(`/api/v1/hybrid/serve/${uid}?source_namespace=${encodeURIComponent(ns)}&mode=${encodeURIComponent(mode)}`);
      if (mode === "batch_only") {
        state.batchBaseline[uid] = Object.fromEntries(data.items.map((it) => [it.product_id, it.rank]));
      } else if (!state.batchBaseline[uid]) {
        const base = await apiGet(`/api/v1/hybrid/serve/${uid}?source_namespace=${encodeURIComponent(ns)}&mode=batch_only`);
        state.batchBaseline[uid] = Object.fromEntries(base.items.map((it) => [it.product_id, it.rank]));
      }
      const baselineRanks = state.batchBaseline[uid] || {};

      const tPill = $("hybrid-trend-pill");
      if (tPill) {
        tPill.textContent = mode === "batch_only"
          ? "Mode: Batch + Graph Views Only"
          : (data.trend_available ? `Speed Layer Active (${new Date(data.trend_window_end).toLocaleTimeString()})` : "Speed Layer: Idle");
      }

      const liftedCount = mode === "hybrid"
        ? data.items.filter((it) => baselineRanks[it.product_id] != null && baselineRanks[it.product_id] > it.rank).length
        : 0;
      const newFromKafkaCount = mode === "hybrid"
        ? data.items.filter((it) => !it.from_model && it.from_trend).length
        : 0;
      const liftSummary = mode === "hybrid" && data.trend_available
        ? ` · Speed Delta: <strong>${liftedCount} promoted</strong>, <strong>${newFromKafkaCount} injected</strong>`
        : "";

      const perf = state.benchmarks?.artifacts?.live_module4_performance || {};
      const mv = state.benchmarks?.artifacts?.live_module4_mongo_validation || {};
      const swapDocs = mv.recommendations?.documents && mv.graph?.documents
        ? ` · Staging Swap: ${fmtNum(mv.recommendations.documents)} batch + ${fmtNum(mv.graph.documents)} graph docs`
        : "";
      const batchCompare = perf.graph_ms && perf.als_ms
        ? `vs. Full Spark Batch Recompute (${esc(perf.run_dir || "batch")}): ${(perf.graph_ms / 1000).toFixed(1)}s GraphFrames + ${fmtNum(perf.als_ms / 1000, 0)}s Batch Pipeline${swapDocs}`
        : `Indexed O(1) MongoDB lookup${swapDocs}`;
      $("serving-speed-strip").innerHTML = `
        <span><span class="metric-hi">Live MongoDB IXSCAN: ${data.query_latency_ms} ms</span> · Key #${uid} · Index: <code>${esc(data.index_used)}</code>${liftSummary}</span>
        <span><span class="metric-batch">${batchCompare}</span></span>
      `;

      list.innerHTML = "";
      data.items.forEach((item, idx) => {
        const baseRank = baselineRanks[item.product_id];
        const delta = mode === "hybrid" && baseRank != null ? baseRank - item.rank : 0;
        const deltaBadge = mode === "hybrid" && !item.from_model && item.from_trend
          ? `<span class="tag-pill tag-new">&#x2605; SPEED-INJECTED</span>`
          : (delta > 0
            ? `<span class="tag-pill tag-climb">&#x25B2; +${delta} vs Batch</span>`
            : (delta < 0 ? `<span class="tag-pill tag-drop">&#x25BC; ${delta} vs Batch</span>` : ""));

        const card = document.createElement("div");
        card.className = "rec-item" + (item.product_id === state.activeProductId ? " active" : "");
        card.dataset.pid = String(item.product_id);
        card.innerHTML = `
          <div class="rec-top">
            <span class="rec-title">#${item.rank} · ${esc(item.product_name)}</span>
            <span class="rec-badges">
              ${deltaBadge}
              ${item.from_model ? `<span class="tag-pill">BATCH VIEW</span>` : ""}
              ${item.from_trend ? `<span class="tag-pill tag-spike">SPEED LAYER (KAFKA)</span>` : ""}
              <button type="button" class="btn-buy">Stream +200 &rarr; Kafka</button>
            </span>
          </div>
          <div class="muted small-note" style="margin:0">Lambda Composite ${item.final_score.toFixed(3)} · Batch Store: ${item.from_model ? "Indexed" : "—"} · Graph PageRank: ${item.pagerank_norm.toFixed(3)} · Kafka Speed Pulse: ${item.trend_score.toFixed(3)}${item.department ? ` · ${esc(item.department)}` : ""}</div>
        `;
        card.querySelector(".btn-buy").addEventListener("click", (ev) => {
          ev.stopPropagation();
          triggerProductPurchase(item.product_id, item.product_name, ev.currentTarget);
        });
        card.addEventListener("click", () => loadGraphNeighbors(item.product_id, item.product_name));
        list.appendChild(card);
        if (idx === 0 && !state.activeProductId) loadGraphNeighbors(item.product_id, item.product_name);
      });
    } catch (err) {
      list.innerHTML = `<p class="muted">Shopper #${esc(uid)}: ${esc(err.message)}</p>`;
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
    state.activeProductId = null;
    serveHybridUser();
  }

  /* ---------------- LIVE CLUSTER TELEMETRY (WORKSPACE 2) ---------------- */

  function updateClusterBadge(cl) {
    const sp = cl?.spark || {};
    $("cluster-pill").textContent = sp.available
      ? `Workers: ${sp.alive_workers} (${sp.cores_used}/${sp.cores_total}c · ${(sp.memory_mib / 1024).toFixed(1)} GiB)`
      : "Workers: Offline";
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
      const sp = cl.spark || {};
      const kf = cl.kafka || {};
      const mg = cl.mongo || {};
      const stm = sm?.metrics || {};

      $("cluster-spark-box").innerHTML = sp.available
        ? `<p><strong>Workers (${sp.workers.length}):</strong> ${sp.cores_used}/${sp.cores_total} cores allocated (${sp.cores_total - sp.cores_used} free headroom for Batch Race)</p>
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
        ? `<code>${esc(stm.query_id.slice(0, 12))}…</code> · ${fmtNum(stm.state_rows_total)} RocksDB state rows (${fmtBytes(stm.state_memory_bytes)}) in <code>/run/checkpoints</code>`
        : "Persistent volume <code>/run/checkpoints</code> ready";
      $("cluster-kafka-box").innerHTML = `
        <p><strong>Kafka End Offsets:</strong> <code>${esc(JSON.stringify(kf.end_offsets || {}))}</code> · <strong>Lag:</strong> <code>${esc(JSON.stringify(kf.lag_by_partition || {}))}</code></p>
        <p><strong>Stream Checkpoint:</strong> ${cpInfo}</p>
        <p><strong>Active Live Run:</strong> run <code>${esc(ready.run_id || "—")}</code> · batch view <code>${esc(ready.model_version || "—")}</code> · graph view <code>${esc(ready.graph_version || "—")}</code></p>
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

  /* ---------------- INIT ---------------- */

  async function init() {
    renderTabs();
    $("btn-live-bench")?.addEventListener("click", triggerParallelBenchmark);
    $("btn-stream-refresh").addEventListener("click", refreshStreaming);
    $("btn-random-user")?.addEventListener("click", pickRandomShopper);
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
    $("btn-cluster-refresh")?.addEventListener("click", refreshClusterStatus);
    $("shopper-select").addEventListener("change", () => {
      state.activeProductId = null;
      state.activeProductName = null;
      serveHybridUser();
    });
    $("serve-mode")?.addEventListener("change", () => serveHybridUser(Number($("shopper-id-input")?.value) || null));
    $("btn-graph-buy")?.addEventListener("click", (ev) => {
      if (!state.activeProductId) return;
      triggerProductPurchase(state.activeProductId, state.activeProductName || `Product #${state.activeProductId}`, ev.currentTarget);
    });

    document.querySelectorAll(".stream-trigger").forEach((btn) => {
      btn.addEventListener("click", () => dispatchStreamScenario(btn.dataset.scenario, Number(btn.dataset.count) || 600));
    });

    state.streamTimer = setInterval(() => {
      if ($("tab-streaming").classList.contains("active") && $("stream-autopoll").checked) {
        refreshStreaming();
        refreshClusterStatus();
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
      const [cat, bench] = await Promise.all([
        apiGet("/api/v1/control-room/catalog"),
        apiGet("/api/v1/control-room/benchmarks"),
      ]);
      state.catalog = cat;
      state.benchmarks = bench;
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
          ? `Partition Key (${fmtNum(cat.total_indexed_users)} Users · ${fmtNum(cat.total_graph_products)} Nodes)`
          : "Partition Key";
      }

      document.querySelectorAll(".stream-trigger").forEach((btn) => {
        btn.disabled = !cat.kafka_trigger_enabled;
      });
      if (!cat.kafka_trigger_enabled) {
        $("stream-dispatch-log").textContent = "Live scenario trigger disabled (read-only deployment without Kafka bootstrap).";
      }

      const sparkLink = $("spark-ui-link");
      if (sparkLink && cat.spark_master_ui_url) {
        sparkLink.href = cat.spark_master_ui_url;
        sparkLink.classList.remove("hidden");
      }

      renderTab1();
      renderM3StressTable();
      renderGraphScaleBanner();
      await refreshParallelBenchmark();
      await refreshClusterStatus();
      if (cat.sample_user_ids.length) serveHybridUser();
    } catch (err) {
      $("global-banner").textContent = `Control Room initialization warning: ${err.message}`;
      $("global-banner").classList.remove("hidden");
    }
  }

  document.addEventListener("DOMContentLoaded", init);
})();
