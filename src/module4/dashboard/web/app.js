(() => {
  "use strict";

  const state = {
    catalog: null,
    benchmarks: null,
    activeProductId: null,
    streamTimer: null,
    streamInFlight: false,
    hybridInFlight: false,
    hybridDebounce: null,
    streamHistory: [],
    lastDispatchedText: "Ready",
    lastDispatchedSub: "Click a Kafka scenario above",
    streamRowsTotal: 0,
    lastBatchSeen: null,
    lastActiveProcRate: null,
    lastActiveLatMs: null,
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
    return Number(v).toLocaleString(undefined, {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    });
  }

  function showBanner(msg) {
    const el = $("global-banner");
    if (!msg) {
      el.classList.add("hidden");
      el.textContent = "";
    } else {
      el.textContent = msg;
      el.classList.remove("hidden");
    }
  }

  async function apiGet(url, timeoutMs = 8000) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const resp = await fetch(url, {
        headers: { Accept: "application/json" },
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
      });
    });
  }

  function renderBars(container, rows, { maxVal, highlightKey = null } = {}) {
    container.innerHTML = "";
    if (!rows.length) {
      container.innerHTML = `<p class="muted">No data rows available yet.</p>`;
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

  function renderHoursSvg(container, bins) {
    container.innerHTML = "";
    if (!bins || !bins.length) {
      container.innerHTML = `<p class="muted">Hourly distribution unavailable.</p>`;
      return;
    }
    const w = 540, h = 190, padL = 32, padB = 24, padT = 10, padR = 10;
    const plotW = w - padL - padR, plotH = h - padT - padB;
    const maxC = Math.max(...bins.map((b) => b.order_count), 1);
    const barW = plotW / bins.length;
    const rects = bins.map((b, i) => {
      const bh = (b.order_count / maxC) * plotH;
      const x = padL + i * barW + 2;
      const y = padT + (plotH - bh);
      return `<rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${Math.max(4, barW - 4).toFixed(1)}" height="${bh.toFixed(1)}" rx="2" fill="#38bdf8"><title>Hour ${b.order_hour_of_day}: ${fmtNum(b.order_count)} orders</title></rect>`
        + (i % 4 === 0 ? `<text x="${(x + barW / 2 - 2).toFixed(1)}" y="${h - 6}" fill="#93a4c3" font-size="10" text-anchor="middle">${b.order_hour_of_day}h</text>` : "");
    }).join("");
    container.innerHTML = `<svg viewBox="0 0 ${w} ${h}" width="100%" height="190" role="img" aria-label="Orders by hour">${rects}</svg>`;
  }

  function renderArchitecture() {
    const arts = state.benchmarks?.artifacts || {};
    const analytics = arts.live_module2_analytics || arts.archived_analytics || {};
    const bench = arts.live_module2_benchmarks || arts.archived_benchmarks || {};
    const m4eval = arts.live_module4_evaluation || {};
    const ranker = arts.live_module4_ranker_summary || {};
    const k8sRes = arts.k8s_resilience || null;

    const counts = analytics.counts || {};
    const totalRows = (counts.prior || 0) + (counts.train || 0);
    $("kpi-scale").textContent = totalRows ? `${(totalRows / 1e6).toFixed(2)}M (38k run)` : "Active";
    if (counts.users) $("kpi-scale-sub").textContent = `${fmtNum(counts.users)} users · 32.43M full prior rows on disk`;

    const jb = bench.join_benchmark || {};
    const jbBroad = Number(jb.broadcast_hash?.median_seconds || 0);
    const jbSort = Number(jb.sort_merge?.median_seconds || 0);
    const jbRatio = jbBroad > 0 && jbSort > 0 ? jbSort / jbBroad : 0;
    $("kpi-join").textContent = jbRatio ? `${jbRatio.toFixed(2)}x` : "—";
    if (jbBroad > 0 && jbSort > 0) $("kpi-join-sub").textContent = `${jbBroad.toFixed(2)}s vs ${jbSort.toFixed(2)}s`;

    const pb = bench.partition_pruning || {};
    const pbPart = Number(pb.partition_filter?.median_seconds || 0);
    const pbFull = Number(pb.full_scan?.median_seconds || 0);
    const pbRatio = pbPart > 0 && pbFull > 0 ? pbFull / pbPart : 0;
    $("kpi-prune").textContent = pbRatio ? `${pbRatio.toFixed(1)}x` : "—";
    if (pbPart > 0 && pbFull > 0) $("kpi-prune-sub").textContent = `${pbPart.toFixed(2)}s vs ${pbFull.toFixed(2)}s`;

    const wRev = k8sRes?.spark_worker_auto_revive?.ready_seconds;
    const aRev = k8sRes?.api_control_room_auto_revive?.ready_seconds;
    $("kpi-ndcg").textContent = wRev ? `${Number(wRev).toFixed(1)}s` : "K8s Ready";
    $("kpi-ndcg-sub").textContent = wRev && aRev
      ? `Spark Worker ${wRev}s · API Pod ${aRev}s`
      : "Pod auto-recovery & readiness";

    const pipeBox = $("pipeline-flow-box");
    if (pipeBox) {
      pipeBox.innerHTML = [
        ["1. HDFS & Spark ETL", `${totalRows ? (totalRows / 1e6).toFixed(2) + "M" : "Millions of"} prior/train rows partitioned & joined without driver collect`],
        ["2. ALS + GraphFrames", "32-factor Spark ALS embeddings + 1-hop basket co-purchase PageRank"],
        ["3. Stage-1 Candidate Union", "Per-user history + ALS + Graph neighbors materialized DISK_ONLY"],
        ["4. Stage-2 Spark GBT", `${ranker.num_trees || 40}-tree GBTClassifier · AUC ${ranker.holdout_roc_auc ? Number(ranker.holdout_roc_auc).toFixed(4) : "—"} (one model pipeline)`],
      ].map(([title, desc]) => `<div class="pipe-step"><strong>${esc(title)}</strong>${esc(desc)}</div>`).join("");
    }

    const imps = ranker.feature_importances || {};
    const impRows = Object.entries(imps)
      .sort((a, b) => b[1] - a[1])
      .map(([k, v]) => ({ key: k, label: k.replace(/^f_/, "").replace(/_/g, " "), value: Number(v), display: `${(v * 100).toFixed(1)}%` }));
    renderBars($("feature-importance-chart"), impRows);
    if (ranker.model_type) $("ranker-tag").textContent = `${ranker.model_type} · AUC ${ranker.holdout_roc_auc ?? "—"}`;

    renderParallelBenchmark(null);
  }

  function _engineBadge(eng, label) {
    if (!eng || eng.status === "idle") return { text: `Ready (${label})`, color: "#93c5fd" };
    if (eng.status === "unavailable") return { text: "Full 32.43M Parquet not mounted", color: "#94a3b8" };
    if (eng.status === "running") return { text: `RUNNING ${eng.elapsed_seconds.toFixed(1)}s · RSS ${eng.current_rss_mib.toFixed(0)} MiB`, color: "#fbbf24" };
    if (eng.status === "crashed") return { text: `CRASHED (exit ${eng.exit_code}) @ ${eng.elapsed_seconds.toFixed(2)}s · Peak ${eng.peak_rss_mib.toFixed(0)} MiB`, color: "#f87171" };
    return { text: `COMPLETED (exit 0) @ ${eng.elapsed_seconds.toFixed(2)}s · Peak ${eng.peak_rss_mib.toFixed(0)} MiB`, color: "#86efac" };
  }

  function _renderRssSvg(eng, limit, strokeColor, labelColor) {
    const samples = eng?.rss_samples || [];
    if (samples.length < 2) return "";
    const w = 440, h = 68, pad = 10;
    const maxT = Math.max(samples[samples.length - 1].t, 0.5);
    const pts = samples.map((s) => {
      const x = pad + (s.t / maxT) * (w - pad * 2);
      const y = h - 14 - Math.min(1, s.rss_mib / limit) * (h - 24);
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    }).join(" ");
    return `
      <svg viewBox="0 0 ${w} ${h}" width="100%" height="68" style="margin-top:0.35rem;background:#070c18;border:1px solid #253456;border-radius:6px">
        <line x1="${pad}" y1="10" x2="${w - pad}" y2="10" stroke="${strokeColor}" stroke-opacity="0.45" stroke-dasharray="4 3" />
        <text x="${w - pad}" y="9" fill="${labelColor}" font-size="8.5" text-anchor="end">${fmtNum(limit)} MiB Cap</text>
        <polyline fill="none" stroke="${strokeColor}" stroke-width="2" points="${pts}" />
        <text x="${pad}" y="${h - 3}" fill="#93a4c3" font-size="8.5">0.0s · Peak RSS: ${eng.peak_rss_mib.toFixed(0)} MiB</text>
        <text x="${w - pad}" y="${h - 3}" fill="#93a4c3" font-size="8.5" text-anchor="end">${eng.elapsed_seconds.toFixed(2)}s</text>
      </svg>`;
  }

  function renderParallelBenchmark(snap) {
    const box = $("pandas-vs-spark-box");
    if (!box) return;
    const s = snap || {
      running: false,
      memory_limit_mib: 2048,
      spark_master: "spark-master / local[2]",
      workload: "32.43M prior JOIN 3.42M orders -> groupBy(user_id, product_id)",
      pandas: { status: "idle", elapsed_seconds: 0, current_rss_mib: 0, peak_rss_mib: 0, rss_samples: [], logs: [] },
      spark: { status: "idle", elapsed_seconds: 0, current_rss_mib: 0, peak_rss_mib: 0, rss_samples: [], logs: [] },
    };
    const limit = s.memory_limit_mib || 2048;
    const pBadge = _engineBadge(s.pandas, "2,048 MiB limit");
    const spBadge = _engineBadge(s.spark, "1g Driver + 1g Executor = 2,048 MiB");
    const pPct = s.pandas.status === "idle" ? 0 : Math.min(100, Math.max(0, (s.pandas.peak_rss_mib / limit) * 100));
    const spPct = s.spark.status === "completed" ? 100 : (s.spark.status === "running" ? Math.min(92, Math.max(12, s.spark.elapsed_seconds * 1.1)) : 0);

    const pLogs = s.pandas.logs?.length ? s.pandas.logs.slice(-12).map((l) => esc(l)).join("\n") : "Waiting to start Pandas…";
    const spLogs = s.spark.logs?.length ? s.spark.logs.slice(-12).map((l) => esc(l)).join("\n") : "Waiting to start Spark…";

    box.innerHTML = `
      <div style="font-size:0.79rem;color:#93a4c3;margin-bottom:0.45rem">
        <strong>Identical Live Workload:</strong> ${esc(s.workload)} · Master: <code>${esc(s.spark_master)}</code>
      </div>
      <div class="replay-track">
        <div class="replay-head">
          <span>Single-Node Pandas (2 GiB RLIMIT_DATA)</span>
          <strong style="color:${pBadge.color}">${esc(pBadge.text)}</strong>
        </div>
        <div class="replay-bar"><div class="replay-fill crash" style="width:${pPct.toFixed(1)}%"></div></div>
        ${_renderRssSvg(s.pandas, limit, "#ef4444", "#fca5a5")}
        ${s.pandas.summary ? `<div class="replay-stage" style="color:#fca5a5">${esc(s.pandas.summary)}</div>` : ""}
      </div>
      <div class="replay-track">
        <div class="replay-head">
          <span>Distributed Spark (1g Driver + 1g Executor)</span>
          <strong style="color:${spBadge.color}">${esc(spBadge.text)}</strong>
        </div>
        <div class="replay-bar"><div class="replay-fill spark" style="width:${spPct.toFixed(1)}%"></div></div>
        ${_renderRssSvg(s.spark, limit, "#22c55e", "#86efac")}
        ${s.spark.summary ? `<div class="replay-stage" style="color:#86efac">${esc(s.spark.summary)}</div>` : ""}
      </div>
      <div class="bench-logs-grid">
        <div>
          <span class="kpi-label">Pandas Live Stream</span>
          <div class="crash-log">${pLogs}</div>
        </div>
        <div>
          <span class="kpi-label">Spark Live Stream</span>
          <div class="crash-log">${spLogs}</div>
        </div>
      </div>`;
  }

  function pollParallelBenchmark(btn) {
    const poll = setInterval(async () => {
      try {
        const cur = await apiGet("/api/v1/benchmark/parallel");
        renderParallelBenchmark(cur);
        if (!cur.running) {
          clearInterval(poll);
          if (btn) {
            btn.disabled = false;
            btn.textContent = "▶ Run Live Parallel Benchmark";
          }
        }
      } catch {
        clearInterval(poll);
        if (btn) {
          btn.disabled = false;
          btn.textContent = "▶ Run Live Parallel Benchmark";
        }
      }
    }, 350);
  }

  async function triggerParallelBenchmark() {
    const btn = $("btn-live-bench");
    if (!btn) return;
    btn.disabled = true;
    btn.textContent = "Running Both Engines Live…";
    try {
      const resp = await fetch("/api/v1/benchmark/parallel", { method: "POST" });
      const data = await resp.json();
      if (!resp.ok) throw new Error(data?.error?.message || `HTTP ${resp.status}`);
      renderParallelBenchmark(data);
      if (data.running) {
        pollParallelBenchmark(btn);
      } else {
        btn.disabled = false;
        btn.textContent = "▶ Run Live Parallel Benchmark";
      }
    } catch (err) {
      btn.disabled = false;
      btn.textContent = "▶ Run Live Parallel Benchmark";
      showBanner(`Parallel benchmark notice: ${err.message}`);
    }
  }

  function renderCatalogTable(products) {
    const wrap = $("catalog-table-wrap");
    if (!products?.length) {
      wrap.innerHTML = `<p class="muted">No catalog products published to MongoDB yet.</p>`;
      return;
    }
    const rows = products.slice(0, 12).map((p) => `
      <tr class="clickable" data-pid="${p.product_id}">
        <td>${p.product_id}</td>
        <td><strong>${esc(p.product_name)}</strong></td>
        <td>${esc(p.department || "—")}</td>
        <td>${Number(p.pagerank).toFixed(3)}</td>
        <td>${p.weighted_degree ? fmtNum(p.weighted_degree) : "—"}</td>
        <td>${p.reorder_rate != null ? `${(p.reorder_rate * 100).toFixed(1)}%` : "—"}</td>
      </tr>`).join("");
    wrap.innerHTML = `<table><thead><tr><th>ID</th><th>Product</th><th>Department</th><th>PageRank</th><th>Co-Purchase Wt</th><th>Reorder%</th></tr></thead><tbody>${rows}</tbody></table>`;
    wrap.querySelectorAll("tr[data-pid]").forEach((tr) => {
      tr.addEventListener("click", () => {
        document.querySelector('[data-tab="inference"]').click();
        loadGraphNeighbors(Number(tr.dataset.pid));
      });
    });
  }

  function renderStreamSparkline() {
    const container = $("stream-sparkline");
    if (!container) return;
    const pts = state.streamHistory;
    if (!pts.length) {
      container.innerHTML = `<p class="muted">Collecting live batch telemetry samples…</p>`;
      return;
    }
    const maxRateRaw = Math.max(...pts.map((p) => p.rate), 0);
    const maxLatRaw = Math.max(...pts.map((p) => p.lat), 0);
    if (maxRateRaw === 0 && maxLatRaw === 0) {
      container.innerHTML = `<p class="muted">Spark idle (${pts.length} poll${pts.length === 1 ? "" : "s"}) — click a Kafka scenario button above to plot real-time micro-batch throughput &amp; latency.</p>`;
      return;
    }
    const w = 520, h = 190, padL = 36, padR = 12, padT = 18, padB = 26;
    const plotW = w - padL - padR, plotH = h - padT - padB;
    const maxRate = Math.max(maxRateRaw, 1);
    const maxLat = Math.max(maxLatRaw, 1);
    const toCoords = (vals, peak) => vals.map((val, i) => {
      const x = padL + (vals.length === 1 ? plotW / 2 : (i / (vals.length - 1)) * plotW);
      const y = padT + plotH - (val / peak) * plotH;
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    }).join(" ");
    const rateLine = toCoords(pts.map((p) => p.rate), maxRate);
    const latLine = toCoords(pts.map((p) => p.lat), maxLat);
    container.innerHTML = `
      <svg viewBox="0 0 ${w} ${h}" width="100%" height="190" role="img" aria-label="Streaming throughput and latency">
        <polyline fill="none" stroke="#38bdf8" stroke-width="2.5" points="${rateLine}" />
        <polyline fill="none" stroke="#f59e0b" stroke-width="2" stroke-dasharray="4 3" points="${latLine}" />
        <text x="${padL}" y="12" fill="#38bdf8" font-size="10">Peak Rate: ${fmtNum(maxRateRaw, 0)} ev/s</text>
        <text x="${w - padR}" y="12" fill="#f59e0b" font-size="10" text-anchor="end">Peak Latency: ${fmtNum(maxLatRaw, 0)} ms</text>
        <text x="${padL}" y="${h - 6}" fill="#93a4c3" font-size="10">${pts.length} sample(s) (latest ${esc(pts[pts.length - 1].ts)})</text>
      </svg>`;
  }

  async function refreshStreaming() {
    const ns = $("stream-namespace").value;
    if (!ns || state.streamInFlight) return;
    state.streamInFlight = true;
    try {
      const m = await apiGet(`/api/v1/streaming/metrics?source_namespace=${encodeURIComponent(ns)}`);
      const snap = m.metrics || {};
      const inputRate = Number(snap.input_rows_per_second || 0);
      const procRate = Number(snap.processed_rows_per_second || 0);
      const batchRows = Number(snap.num_input_rows || 0);
      if (m.available && snap.batch_id != null && snap.batch_id !== state.lastBatchSeen) {
        state.lastBatchSeen = snap.batch_id;
        state.streamRowsTotal += batchRows;
      }
      let latMs = null;
      const ioLat = snap.ingestion_to_output_latency || {};
      if (ioLat.status === "measured" && ioLat.latency_ms?.minimum != null) {
        latMs = Math.round(Number(ioLat.latency_ms.minimum));
      } else if (batchRows > 0 && procRate > 0) {
        latMs = Math.round((batchRows / procRate) * 1000);
      }

      const finalizedCount = ioLat.status === "measured" ? Number(ioLat.sample_count || 0) : 0;
      if (procRate > 0) state.lastActiveProcRate = procRate;
      if (latMs != null) state.lastActiveLatMs = latMs;

      $("stm-processed").textContent = m.available
        ? (state.streamRowsTotal > 0 ? fmtNum(state.streamRowsTotal) : (finalizedCount > 0 ? `${fmtNum(finalizedCount)} rows` : fmtNum(batchRows)))
        : "0";
      $("stm-rate").textContent = inputRate > 0
        ? `In: ${inputRate.toFixed(1)} ev/s (Batch #${snap.batch_id})`
        : `Batch #${snap.batch_id ?? "—"} · ${finalizedCount > 0 ? `${fmtNum(finalizedCount)} finalized window rows` : "idle"}`;
      const dispProc = procRate > 0 ? `${procRate.toFixed(1)} ev/s` : (state.lastActiveProcRate != null ? `${state.lastActiveProcRate.toFixed(1)} ev/s (last)` : (finalizedCount > 0 ? "Finalized" : "0 ev/s"));
      $("stm-dups").textContent = dispProc;
      $("stm-late").textContent = state.lastDispatchedText;
      if ($("stm-late-sub")) $("stm-late-sub").textContent = state.lastDispatchedSub;
      const dispLat = latMs != null ? `${fmtNum(latMs)} ms` : (state.lastActiveLatMs != null ? `${fmtNum(state.lastActiveLatMs)} ms (last)` : "Awaiting active batch");
      $("stm-latency").textContent = dispLat;
      if (snap.captured_at) $("stm-updated").textContent = `Captured ${new Date(snap.captured_at).toLocaleTimeString()}`;

      if (m.available) {
        state.streamHistory.push({ rate: inputRate, lat: latMs ?? 0, ts: new Date().toLocaleTimeString() });
        if (state.streamHistory.length > 24) state.streamHistory.shift();
        $("stream-spark-pill").textContent = `Batch #${snap.batch_id ?? state.streamHistory.length}`;
      }
      renderStreamSparkline();

      const futureIso = new Date(Date.now() + 86_400_000).toISOString();
      const trends = await apiGet(`/api/v1/trends?source_namespace=${encodeURIComponent(ns)}&as_of_event_time=${encodeURIComponent(futureIso)}`);
      const prodLookup = new Map((state.catalog?.top_products || []).map((p) => [p.product_id, p.product_name]));
      if (trends.available && trends.items?.length) {
        const hashShort = trends.content_sha256 ? ` · SHA ${trends.content_sha256.slice(0, 8)}` : "";
        $("trend-window-pill").textContent = `Window end ${new Date(trends.window_end).toLocaleTimeString()}${hashShort}`;
        renderBars($("trend-bars"), trends.items.slice(0, 12).map((item) => ({
          key: String(item.product_id),
          label: `#${item.trend_rank} ${prodLookup.get(item.product_id) || `Product #${item.product_id}`}`,
          value: item.trend_score,
          display: `Score ${Number(item.trend_score).toFixed(3)}`,
        })));
      } else {
        $("trend-window-pill").textContent = `Status: ${trends.status}`;
        $("trend-bars").innerHTML = `<p class="muted">No active sliding-window bundle in MongoDB (${esc(trends.reason || trends.status)}).</p>`;
      }
    } catch (err) {
      $("stream-dispatch-log").textContent = `Telemetry refresh warning: ${err.message}`;
    } finally {
      state.streamInFlight = false;
    }
  }

  async function dispatchStreamScenario(scenario) {
    const log = $("stream-dispatch-log");
    log.textContent = `Dispatching ${scenario} events to Kafka…`;
    try {
      const resp = await fetch("/api/v1/stream/trigger", {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: "application/json" },
        body: JSON.stringify({ scenario, count: 600 }),
      });
      const data = await resp.json();
      if (!resp.ok) throw new Error(data?.error?.message || `HTTP ${resp.status}`);
      state.lastDispatchedText = `${fmtNum(data.events_sent)} sent`;
      state.lastDispatchedSub = `${data.late_events} late · ${data.duplicate_events} dup (${scenario})`;
      log.textContent = `Dispatched ${data.events_sent} events (${data.late_events} late, ${data.duplicate_events} dup) to Kafka topic ${data.topic} at ${new Date(data.dispatched_at).toLocaleTimeString()}.`;
      [2500, 5500, 9000, 14000].forEach((ms) => setTimeout(refreshStreaming, ms));
    } catch (err) {
      log.textContent = `Scenario trigger: ${err.message}`;
    }
  }

  async function loadGraphNeighbors(productId) {
    state.activeProductId = productId;
    document.querySelectorAll(".rec-item").forEach((el) => el.classList.toggle("active", Number(el.dataset.pid) === productId));
    try {
      const data = await apiGet(`/api/v1/graph/neighbors/${productId}`);
      $("graph-focus-title").textContent = `${data.product_name} (#${data.product_id})${data.department ? ` · ${data.department}` : ""}`;
      $("graph-metrics-pill").textContent = `PageRank ${data.pagerank.toFixed(3)} · ${data.neighbor_count} edges`;
      drawRadialGraph(data);
    } catch (err) {
      $("graph-focus-title").textContent = `Product #${productId}: outside Top-2,500 PageRank graph slice`;
      $("graph-metrics-pill").textContent = "Tail item";
      $("graph-svg-wrap").innerHTML = `<p class="muted" style="padding:1rem;text-align:center">This tail product is below the Top-2,500 co-purchase degree cutoff kept in MongoDB.<br/>Click any Top-2,500 product or orange TREND SPIKE item to inspect its GraphFrames neighborhood.</p>`;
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
      ? nbrs.map((n) => `<button type="button" class="nbr-chip" data-pid="${n.product_id}">${esc(n.product_name)} (co-bought ${fmtNum(n.weight)}×)</button>`).join("")
      : `<span class="muted">No outgoing edges above threshold.</span>`;
    list.querySelectorAll(".nbr-chip").forEach((chip) => {
      chip.addEventListener("click", () => loadGraphNeighbors(Number(chip.dataset.pid)));
    });
  }

  function scheduleHybridServe() {
    clearTimeout(state.hybridDebounce);
    state.hybridDebounce = setTimeout(serveHybridUser, 140);
  }

  async function serveHybridUser() {
    const uid = Number($("shopper-select").value);
    if (!uid || state.hybridInFlight) return;
    state.hybridInFlight = true;
    const ns = $("stream-namespace").value || state.catalog?.trend_namespaces?.[0] || "default";
    const wm = $("w-model").value, wg = $("w-graph").value, wt = $("w-trend").value;
    const list = $("hybrid-recs-list");
    try {
      const data = await apiGet(`/api/v1/hybrid/serve/${uid}?source_namespace=${encodeURIComponent(ns)}&w_model=${wm}&w_graph=${wg}&w_trend=${wt}`);
      const tPill = $("hybrid-trend-pill");
      if (tPill) {
        tPill.textContent = data.trend_available
          ? `Kafka Surge Active (${data.trend_window_end ? new Date(data.trend_window_end).toLocaleTimeString() : ns})`
          : "Kafka Surge: Idle (trigger in Tab 2)";
      }
      list.innerHTML = "";
      data.items.forEach((item, idx) => {
        const cad = item.cadence_component || 0;
        const als = item.als_component || 0;
        const gr = Math.max(item.graph_component || 0, item.pagerank_norm || 0);
        const tr = Math.max(item.trend_score || 0, item.global_component || 0);
        const total = Math.max(cad + als + gr + tr, 1e-6);
        const card = document.createElement("div");
        card.className = "rec-item" + (item.product_id === state.activeProductId ? " active" : "");
        card.dataset.pid = String(item.product_id);
        card.innerHTML = `
          <div class="rec-top">
            <span class="rec-title">#${item.rank} · ${esc(item.product_name)}</span>
            <span class="rec-badges">
              ${item.department ? `<span class="tag-pill">${esc(item.department)}</span>` : ""}
              ${item.from_trend ? `<span class="tag-pill tag-spike">TREND SPIKE</span>` : ""}
              <strong>${item.final_score.toFixed(3)}</strong>
            </span>
          </div>
          <div class="stack-bar" title="Cadence ${cad.toFixed(2)} | ALS ${als.toFixed(2)} | Graph ${gr.toFixed(2)} | Trend/Global ${tr.toFixed(2)}">
            <div class="seg-cadence" style="width:${((cad / total) * 100).toFixed(1)}%"></div>
            <div class="seg-als" style="width:${((als / total) * 100).toFixed(1)}%"></div>
            <div class="seg-graph" style="width:${((gr / total) * 100).toFixed(1)}%"></div>
            <div class="seg-trend" style="width:${((tr / total) * 100).toFixed(1)}%"></div>
          </div>`;
        card.addEventListener("click", () => loadGraphNeighbors(item.product_id));
        list.appendChild(card);
        if (idx === 0 && !state.activeProductId) loadGraphNeighbors(item.product_id);
      });
    } catch (err) {
      const firstValid = state.catalog?.sample_user_ids?.[0];
      const hint = firstValid ? ` Select a sampled shopper from the Active Shopper dropdown (e.g. #${firstValid}) — this live slice indexes 2,000 sampled shoppers.` : "";
      list.innerHTML = `<p class="muted">Shopper #${esc(uid)}: ${esc(err.message)}${esc(hint)}</p>`;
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

  async function init() {
    renderTabs();
    $("btn-live-bench")?.addEventListener("click", triggerParallelBenchmark);
    $("btn-stream-refresh").addEventListener("click", refreshStreaming);
    $("btn-serve-user").addEventListener("click", serveHybridUser);
    $("btn-random-user")?.addEventListener("click", pickRandomShopper);
    $("shopper-select").addEventListener("change", () => {
      state.activeProductId = null;
      serveHybridUser();
    });

    [["w-model", "lbl-w-model"], ["w-graph", "lbl-w-graph"], ["w-trend", "lbl-w-trend"]].forEach(([sid, lid]) => {
      $(sid).addEventListener("input", () => { $(lid).textContent = Number($(sid).value).toFixed(2); });
      $(sid).addEventListener("change", scheduleHybridServe);
    });

    document.querySelectorAll(".stream-trigger").forEach((btn) => {
      btn.addEventListener("click", () => dispatchStreamScenario(btn.dataset.scenario));
    });

    state.streamTimer = setInterval(() => {
      if ($("tab-streaming").classList.contains("active") && $("stream-autopoll").checked) {
        refreshStreaming();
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
      $("model-pill").textContent = `Model: ${cat.active_model_version || "pending"}`;
      $("graph-pill").textContent = `Graph: ${cat.active_graph_version || "pending"}`;

      const nsSel = $("stream-namespace");
      nsSel.innerHTML = cat.trend_namespaces.map((ns) => `<option value="${ns}">${ns}</option>`).join("");

      const uSel = $("shopper-select");
      uSel.innerHTML = cat.sample_user_ids.length
        ? cat.sample_user_ids.map((u) => `<option value="${u}">Shopper #${u}</option>`).join("")
        : `<option value="">None published</option>`;

      document.querySelectorAll(".stream-trigger").forEach((btn) => {
        btn.disabled = !cat.kafka_trigger_enabled;
      });
      if (!cat.kafka_trigger_enabled) {
        $("stream-dispatch-log").textContent = "Live scenario trigger disabled (isolated read-only deployment without MODULE4D_KAFKA_BOOTSTRAP).";
      }

      const sparkLink = $("spark-ui-link");
      if (sparkLink && cat.spark_master_ui_url) {
        sparkLink.href = cat.spark_master_ui_url;
        sparkLink.classList.remove("hidden");
      }

      renderArchitecture();
      renderCatalogTable(cat.top_products);
      apiGet("/api/v1/benchmark/parallel").then((snap) => {
        renderParallelBenchmark(snap);
        if (snap.running) {
          const btn = $("btn-live-bench");
          if (btn) { btn.disabled = true; btn.textContent = "Running Both Engines Live…"; }
          pollParallelBenchmark(btn);
        }
      }).catch(() => {});
      if (cat.sample_user_ids.length) serveHybridUser();
      else if (cat.top_products.length) loadGraphNeighbors(cat.top_products[0].product_id);
    } catch (err) {
      showBanner(`Control Room initialization error: ${err.message}`);
    }

    try {
      const dist = await apiGet("/api/v1/analytics/orders-distribution");
      $("orders-total-badge").textContent = `${fmtNum(dist.total_orders)} orders`;
      renderHoursSvg($("orders-hour-chart"), dist.orders_by_hour);
    } catch {
      $("orders-hour-chart").innerHTML = `<p class="muted">Orders hourly distribution artifact unavailable.</p>`;
    }
  }

  init();
})();
