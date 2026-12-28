(() => {
  "use strict";

  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;", "'": "&#39;"
  }[c]));
  const num = (v) => {
    const n = Number(v);
    return Number.isFinite(n) ? n : 0;
  };
  const safeId = (v) => {
    const n = Number.parseInt(String(v ?? ""), 10);
    return Number.isFinite(n) && n >= 0 ? n : 0;
  };

  const linkifyEpisodes = (txt) => esc(txt).replace(/\[ep:(\d+)\]/g, (_, id) => {
    const sid = esc(safeId(id));
    return `<button type="button" class="ep-pill" data-ep="${sid}">ep:${sid}</button>`;
  });

  const state = {
    view: "overview",
    overview: null,
    curation: null,
    curTab: "candidates",
    radar: null,
    ttData: null,
    ttTab: "snapshot",
    ttBounds: { minTs: 0, maxTs: 0 },
    graph: {
      nodes: [],
      links: [],
      selectedId: null,
      hoverId: null,
      camX: 0,
      camY: 0,
      zoom: 1,
      dragNode: null,
      panning: false,
      lastMouse: null,
      animId: 0
    }
  };

  function showToast(msg, isError = false) {
    const el = $("toast");
    el.textContent = msg;
    el.style.borderColor = isError ? "var(--danger)" : "var(--border-strong)";
    el.classList.remove("hidden");
    clearTimeout(showToast._t);
    showToast._t = setTimeout(() => el.classList.add("hidden"), 3200);
  }

  async function api(path, opts = {}) {
    const method = (opts.method || "GET").toUpperCase();
    const headers = { ...(opts.headers || {}) };
    if (method !== "GET" && method !== "HEAD") {
      headers["X-Requested-With"] = "VivaMemStudio";
      if (!headers["Content-Type"] && opts.body) headers["Content-Type"] = "application/json";
    }
    const resp = await fetch(path, {
      credentials: "same-origin",
      ...opts,
      method,
      headers
    });
    if (resp.status === 401 && path !== "/api/auth/login") {
      enterLogin();
      throw new Error("Session expired. Please sign in again.");
    }
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      throw new Error(data.error || `HTTP ${resp.status}`);
    }
    return data;
  }

  function applyTheme(theme) {
    const t = theme === "light" ? "light" : "dark";
    document.documentElement.setAttribute("data-theme", t);
    localStorage.setItem("vivamem_studio_theme", t);
    $("theme-toggle").textContent = t === "light" ? "Dark Theme" : "Light Theme";
    drawGraph();
  }

  function enterLogin() {
    $("app-shell").classList.add("hidden");
    $("login-view").classList.remove("hidden");
    $("login-token").focus();
  }

  function enterApp() {
    $("login-view").classList.add("hidden");
    $("app-shell").classList.remove("hidden");
    loadOverview();
    loadCuration(true);
    loadRadar(true);
  }

  function switchView(view) {
    state.view = view;
    document.querySelectorAll(".view").forEach((el) => el.classList.add("hidden"));
    const target = $(`view-${view}`);
    if (target) target.classList.remove("hidden");
    document.querySelectorAll(".nav-btn").forEach((b) => {
      b.classList.toggle("active", b.dataset.view === view);
    });
    $("sidebar").classList.remove("open");
    $("sidebar-backdrop").classList.remove("open");

    if (view === "overview") loadOverview();
    if (view === "timetravel" && !state.ttData) loadTimeline();
    if (view === "graph") {
      if (!state.graph.nodes.length) loadGraph();
      else resizeCanvasAndDraw();
    }
    if (view === "curation") loadCuration();
    if (view === "radar") loadRadar();
  }

  /* -------- Episode Drawer -------- */
  async function openEpisode(eid) {
    const id = parseInt(eid, 10);
    if (!id) return;
    $("ep-drawer-backdrop").classList.remove("hidden");
    $("drawer-title").textContent = `ep:${id}`;
    $("drawer-badges").innerHTML = "";
    $("drawer-body").innerHTML = `<div class="empty-state">Loading episode ${id}...</div>`;
    try {
      const data = await api(`/api/episodes/${id}`);
      const ep = data.episode || {};
      $("drawer-badges").innerHTML = [
        `<span class="badge">${esc(ep.agent)}</span>`,
        `<span class="badge badge-info">${esc(ep.kind)}</span>`,
        `<span class="badge">${esc(ep.tier)}</span>`,
        ep.source_kind ? `<span class="badge">${esc(ep.source_kind)} (t${esc(ep.trust)})</span>` : ""
      ].join("");

      const edgesHtml = (data.edges || []).length
        ? (data.edges || []).map((e) => `
          <div class="item-row" style="padding:8px 10px;">
            <div class="row-meta">
              <strong>${esc(e.source_name)}</strong>
              <span class="badge">${esc(e.relation)}</span>
              <span>${esc(e.value || e.target_name || "")}</span>
              <span class="num" style="margin-left:auto;">conf ${Number(e.confidence || 0).toFixed(2)}</span>
            </div>
          </div>`).join("")
        : `<div class="empty-state" style="padding:12px;">No graph facts extracted from this episode.</div>`;

      const tl = data.timeline || {};
      const adjRows = [...(tl.before || []), ...(tl.after || [])];
      const tlHtml = adjRows.length
        ? adjRows.map((x) => `
          <div style="display:flex;gap:8px;align-items:baseline;margin:4px 0;font-size:12px;">
            <button type="button" class="ep-pill" data-ep="${esc(safeId(x.id))}">ep:${esc(safeId(x.id))}</button>
            <span class="badge">${esc(x.kind)}</span>
            <span style="color:var(--text-muted);">${esc(x.text)}</span>
          </div>`).join("")
        : `<div style="font-size:12px;color:var(--text-dim);">No adjacent session context.</div>`;

      $("drawer-body").innerHTML = `
        <div class="row-meta" style="margin-bottom:10px;">
          <span class="num">${esc(ep.ts_iso)}</span>
          <span class="num">importance ${Number(ep.importance || 0).toFixed(2)}</span>
          <span class="num">accesses ${esc(ep.access_count || 0)}</span>
          ${ep.session_id ? `<span class="mono">session: ${esc(ep.session_id)}</span>` : ""}
        </div>
        <div class="drawer-content">${esc(ep.content)}</div>
        <h3 style="margin:16px 0 8px 0;font-size:13px;">Extracted Facts (${(data.edges || []).length})</h3>
        <div class="item-list">${edgesHtml}</div>
        <h3 style="margin:16px 0 8px 0;font-size:13px;">Adjacent Timeline (${esc(tl.basis || "session")})</h3>
        <div>${tlHtml}</div>
      `;
    } catch (err) {
      $("drawer-body").innerHTML = `<div class="login-err">${esc(err.message)}</div>`;
    }
  }

  function closeDrawer() {
    $("ep-drawer-backdrop").classList.add("hidden");
  }

  /* -------- View 1: Overview -------- */
  async function loadOverview() {
    try {
      const data = await api("/api/overview");
      state.overview = data;
      const st = data.stats || {};
      const cur = data.curation_counts || {};
      const rad = data.radar_counts || {};
      const h = data.health || {};
      const emb = data.embed || {};

      $("schema-badge").textContent = `Studio v4 | s${st.schema_version || 9}`;
      $("overview-subtitle").textContent = `${st.db_path || ""} (${st.db_size_kb || 0} KB) | ${data.briefs_cached || 0} cached briefs`;

      const alertCount = (h.alerts || []).length;
      const statusText = alertCount ? `${alertCount} ${alertCount === 1 ? "alert" : "alerts"}` : "ok";
      const hp = $("health-pill");
      hp.textContent = `Health: ${statusText}`;
      hp.className = `badge ${alertCount === 0 ? "badge-ok" : "badge-warn"}`;

      $("embed-dot").className = `dot ${emb.daemon_alive ? "ok" : (emb.enabled ? "warn" : "")}`;
      $("embed-label").textContent = emb.daemon_alive
        ? `Embed: online (${emb.indexed || 0})`
        : (emb.enabled ? `Embed: fallback (${emb.indexed || 0})` : "Embed: off");

      $("nav-badge-curation").textContent = String(cur.total || 0);
      $("nav-badge-radar").textContent = String(rad.total_open || 0);
      $("mobile-radar-pill").textContent = `${rad.total_open || 0} open`;

      const kpis = [
        { label: "Curated Episodes", val: st.episodes_curated || 0, note: `${(st.agents || []).length} ${(st.agents || []).length === 1 ? "agent" : "agents"}` },
        { label: "Bulk Archive", val: st.episodes_bulk || 0, note: `${data.distill?.distilled || 0} distilled` },
        { label: "Active Facts", val: st.facts_active || 0, note: `${st.facts_historical || 0} historical` },
        { label: "Active Lessons", val: st.lessons_active || 0, note: `${cur.lesson_candidates || 0} candidate` },
        { label: "Pending Curation", val: cur.total || 0, note: `${cur.lesson_merges || 0} ${(cur.lesson_merges || 0) === 1 ? "merge" : "merges"}, ${cur.fact_proposals || 0} ${(cur.fact_proposals || 0) === 1 ? "prop" : "props"}` },
        { label: "Open Radar Loops", val: rad.total_open || 0, note: `${rad.overdue || 0} overdue, ${rad.contradictions || 0} ${(rad.contradictions || 0) === 1 ? "conflict" : "conflicts"}` }
      ];
      $("kpi-grid").innerHTML = kpis.map((k) => `
        <div class="kpi-cell">
          <div class="kpi-label">${esc(k.label)}</div>
          <div class="kpi-val">${Number(k.val).toLocaleString()}</div>
          <div class="kpi-note">${esc(k.note)}</div>
        </div>
      `).join("");

      const eps = data.recent_episodes || [];
      $("recent-episodes-body").innerHTML = eps.length
        ? eps.map((e) => `
          <tr class="clickable" data-ep="${esc(safeId(e.id))}">
            <td class="mono num">#${esc(safeId(e.id))}</td>
            <td><span class="badge">${esc(e.agent)}</span></td>
            <td><span class="badge badge-info">${esc(e.kind)}</span></td>
            <td>${esc(e.preview)}</td>
            <td class="num" style="white-space:nowrap;color:var(--text-muted);">${esc((e.ts_iso || "").slice(5))}</td>
          </tr>
        `).join("")
        : `<tr><td colspan="5" style="color:var(--text-muted);text-align:center;">No curated episodes recorded yet.</td></tr>`;

      const tel = data.recall_telemetry || {};
      const rCalls = st.recall_calls || 0;
      $("avg-recall-badge").textContent = `Avg ${tel.avg_ms || 0} ms (${rCalls} ${rCalls === 1 ? "call" : "calls"})`;
      $("hygiene-summary").innerHTML = [
        `<span class="badge">Noise skipped: ${data.distill?.noise_skipped || 0}</span>`,
        `<span class="badge">Pending embed: ${emb.pending || 0}</span>`,
        `<span class="badge ${(h.writes_unknown_agent || 0) > 0 ? "badge-warn" : "badge-ok"}">Unknown writes: ${h.writes_unknown_agent || 0}</span>`,
        `<span class="badge">Stale lessons: ${cur.stale_lessons || 0}</span>`
      ].join("");

      const logs = tel.recent || [];
      $("recall-telemetry-body").innerHTML = logs.length
        ? logs.map((r) => `
          <tr>
            <td>${esc(r.query)}</td>
            <td><span class="badge">${esc(r.mode || "or")}</span></td>
            <td class="num">${esc(r.hits)}/${esc(r.k)}</td>
            <td class="num">${esc(r.ms)} ms</td>
          </tr>
        `).join("")
        : `<tr><td colspan="4" style="color:var(--text-muted);text-align:center;">No recall calls logged yet.</td></tr>`;

      // Seed dynamic domain-neutral sample query if simulator preset lacks prompt
      const sampleBtn = $("sim-preset-entity");
      if (sampleBtn && !sampleBtn.dataset.prompt && eps.length) {
        const words = String(eps[0].preview || "").split(/\s+/).filter((w) => w.length >= 4).slice(0, 3);
        if (words.length) {
          sampleBtn.dataset.prompt = words.join(" ");
        }
      }
    } catch (err) {
      showToast(`Overview load error: ${err.message}`, true);
    }
  }

  async function runAutoRecallSim() {
    const prompt = $("sim-prompt").value;
    const agent = $("sim-agent").value;
    const out = $("sim-result");
    out.classList.remove("hidden");
    out.innerHTML = `<div style="color:var(--text-muted);font-size:12px;">Evaluating auto-recall gate...</div>`;
    try {
      const res = await api("/api/auto-recall/preview", {
        method: "POST",
        body: JSON.stringify({ prompt, agent, max_chars: 1100 })
      });
      const inj = !!res.injected;
      out.innerHTML = `
        <div class="row-meta" style="margin-bottom:0;">
          <span class="badge ${inj ? "badge-ok" : "badge-warn"}">${inj ? "INJECTED" : "0 TOKENS / SKIPPED"}</span>
          <span class="badge">${esc(res.reason || "ok")}</span>
          <span class="badge num">${esc(res.latency_ms)} ms</span>
          <span class="num" style="margin-left:auto;color:var(--text-muted);">
            ${(res.facts || []).length} facts | ${(res.lessons || []).length} lessons | ${(res.briefs || []).length} briefs | ${(res.loops || []).length} loops
          </span>
        </div>
        ${inj ? `<pre class="sim-pre">${esc(res.text)}</pre>` : ""}
      `;
    } catch (err) {
      out.innerHTML = `<div class="login-err">${esc(err.message)}</div>`;
    }
  }

  /* -------- View 2: Search & X-Ray -------- */
  async function runSearch(ev) {
    if (ev) ev.preventDefault();
    const q = $("recall-q").value.trim();
    if (!q) {
      $("recall-results").innerHTML = `<div class="empty-state">Enter a search query first.</div>`;
      return;
    }
    const params = new URLSearchParams({
      q,
      k: $("recall-k").value || "12",
      tier: $("recall-tier").value || "curated",
      kind: $("recall-kind").value || "",
      agent: $("recall-agent").value.trim(),
      since_days: $("recall-since").value.trim()
    });
    $("recall-results").innerHTML = `<div class="empty-state">Searching across lexical, recency, entity, and semantic branches...</div>`;
    try {
      const data = await api(`/api/recall?${params.toString()}`);
      const meta = $("recall-meta-strip");
      meta.classList.remove("hidden");
      const confBadge = data.confidence === "alta" ? "badge-ok" : (data.confidence === "media" ? "badge-warn" : "badge-danger");
      meta.innerHTML = `
        <span class="badge ${confBadge}">Confidence: ${esc(data.confidence)}</span>
        <span class="badge num">Max coverage: ${Math.round((data.coverage || 0) * 100)}%</span>
        <span class="badge num">Latency: ${esc(data.ms)} ms</span>
        <span class="badge num">${(data.results || []).length} hits</span>
      `;

      const ctxBand = $("recall-context-band");
      const hasCtx = (data.facts || []).length || (data.lessons || []).length || data.brief;
      if (hasCtx) {
        ctxBand.classList.remove("hidden");
        const factsHtml = (data.facts || []).map((f) =>
          `<div style="font-size:12.5px;margin:4px 0;"><strong>${esc(f.subject)}</strong> ${esc(f.relation)} <code>${esc(f.object)}</code>${f.source_episode_id ? ` <button type="button" class="ep-pill" data-ep="${esc(safeId(f.source_episode_id))}">ep:${esc(safeId(f.source_episode_id))}</button>` : ""}</div>`
        ).join("") || `<div style="font-size:12px;color:var(--text-dim);">No active matching facts.</div>`;

        const lessonsHtml = (data.lessons || []).map((l) =>
          `<div style="font-size:12.5px;margin:5px 0;"><span class="badge">${esc(l.scope)}</span> ${esc(l.lesson)}</div>`
        ).join("") || `<div style="font-size:12px;color:var(--text-dim);">No matching active lessons.</div>`;

        ctxBand.innerHTML = `
          <div class="panel">
            <div class="panel-title"><span>Relevant Graph Facts</span><span class="badge num">${(data.facts || []).length}</span></div>
            ${factsHtml}
            ${data.brief ? `<div style="margin-top:10px;padding-top:10px;border-top:1px solid var(--border);"><strong>Entity Brief: ${esc(data.brief.name)}</strong><div class="brief-line">${linkifyEpisodes(String(data.brief.brief_md || "").slice(0, 320))}</div></div>` : ""}
          </div>
          <div class="panel">
            <div class="panel-title"><span>Applicable Lessons</span><span class="badge num">${(data.lessons || []).length}</span></div>
            ${lessonsHtml}
          </div>
        `;
      } else {
        ctxBand.classList.add("hidden");
      }

      const rows = data.results || [];
      $("recall-results").innerHTML = rows.length
        ? rows.map((r) => {
          const sh = r.xray?.shares || {};
          const rk = r.xray?.ranks || {};
          const fmtRank = (k) => rk[k] ? `#${rk[k]}` : "--";
          return `
            <article class="item-row interactive" data-ep="${esc(safeId(r.id))}">
              <div class="row-meta">
                <button type="button" class="ep-pill" data-ep="${esc(safeId(r.id))}">ep:${esc(safeId(r.id))}</button>
                <span class="badge">${esc(r.agent)}</span>
                <span class="badge badge-info">${esc(r.kind)}</span>
                ${r.source_kind ? `<span class="badge">${esc(r.source_kind)}</span>` : ""}
                <span class="num" style="margin-left:auto;">cov ${Math.round((r.coverage || 0) * 100)}% | RRF ${Number(r.score || 0).toFixed(4)} | ${esc(r.ts_iso)}</span>
              </div>
              <div style="font-size:13px;line-height:1.5;">${esc(r.preview)}</div>
              <div class="xray-wrap">
                <div class="xray-bar" title="Branch shares: Lexical ${esc(num(sh.lexical))}%, Recency ${esc(num(sh.recency))}%, Entity ${esc(num(sh.entity))}%, Semantic ${esc(num(sh.semantic))}%">
                  <div class="xray-seg-lex" style="width:${num(sh.lexical)}%"></div>
                  <div class="xray-seg-rec" style="width:${num(sh.recency)}%"></div>
                  <div class="xray-seg-ent" style="width:${num(sh.entity)}%"></div>
                  <div class="xray-seg-sem" style="width:${num(sh.semantic)}%"></div>
                </div>
                <div class="xray-legend">
                  <span><span class="xray-swatch" style="background:var(--accent);"></span>Lexical ${fmtRank("lexical")} (${sh.lexical || 0}%)</span>
                  <span><span class="xray-swatch" style="background:var(--info);"></span>Recency ${fmtRank("recency")} (${sh.recency || 0}%)</span>
                  <span><span class="xray-swatch" style="background:var(--ok);"></span>Entity ${fmtRank("entity")} (${sh.entity || 0}%)</span>
                  <span><span class="xray-swatch" style="background:var(--sem);"></span>Semantic ${fmtRank("semantic")} (${sh.semantic || 0}%)</span>
                </div>
              </div>
            </article>
          `;
        }).join("")
        : `<div class="empty-state">No episodes matched those query filters. Try clearing agent/kind filters or broadening terms.</div>`;
    } catch (err) {
      $("recall-results").innerHTML = `<div class="login-err">${esc(err.message)}</div>`;
    }
  }

  /* -------- View 3: Time Travel -------- */
  function tsToIsoDate(ts) {
    const d = new Date(ts * 1000);
    const y = d.getFullYear();
    const m = String(d.getMonth() + 1).padStart(2, "0");
    const day = String(d.getDate()).padStart(2, "0");
    return `${y}-${m}-${day}`;
  }

  function bindSliderToDate(sliderEl, dateEl, readoutEl) {
    const { minTs, maxTs } = state.ttBounds;
    if (!maxTs || maxTs <= minTs) return;
    const pct = Number(sliderEl.value) / 100;
    if (pct >= 0.999) {
      dateEl.value = "";
      readoutEl.textContent = "Now";
    } else {
      const ts = minTs + pct * (maxTs - minTs);
      const iso = tsToIsoDate(ts);
      dateEl.value = iso;
      readoutEl.textContent = iso;
    }
  }

  async function loadTimeline() {
    const vDate = $("tt-valid-date").value.trim();
    const kDate = $("tt-known-date").value.trim();
    const ent = $("tt-entity").value.trim();
    const params = new URLSearchParams();
    if (vDate) params.set("valid_at", vDate);
    if (kDate) params.set("known_at", kDate);
    if (ent) params.set("entity", ent);

    try {
      const data = await api(`/api/timeline?${params.toString()}`);
      state.ttData = data;
      if (data.bounds) {
        state.ttBounds = { minTs: data.bounds.min_ts, maxTs: data.bounds.max_ts };
        const span = Math.max(1, data.bounds.max_ts - data.bounds.min_ts);
        if (!vDate) { $("tt-valid-slider").value = "100"; $("tt-valid-readout").textContent = "Now"; }
        else { $("tt-valid-readout").textContent = vDate; $("tt-valid-slider").value = String(Math.round(((data.valid_at - data.bounds.min_ts) / span) * 100)); }
        if (!kDate) { $("tt-known-slider").value = "100"; $("tt-known-readout").textContent = "Now"; }
        else { $("tt-known-readout").textContent = kDate; $("tt-known-slider").value = String(Math.round(((data.known_at - data.bounds.min_ts) / span) * 100)); }
      }

      const sum = data.summary || {};
      $("tt-delta-badges").innerHTML = `
        <span class="badge num">${sum.snapshot_count || 0} in snapshot</span>
        <span class="badge num">${sum.current_count || 0} active now</span>
        <span class="badge badge-ok num">+${sum.added_since || 0} added since</span>
        <span class="badge badge-warn num">${sum.closed_since || 0} closed since</span>
      `;
      renderTimelineTable();
    } catch (err) {
      showToast(`Timeline error: ${err.message}`, true);
    }
  }

  function renderTimelineTable() {
    const data = state.ttData || {};
    const list = state.ttTab === "added"
      ? (data.added_since_facts || [])
      : (state.ttTab === "closed" ? (data.closed_since_facts || []) : (data.facts || []));
    $("tt-table-body").innerHTML = list.length
      ? list.map((f) => `
        <tr>
          <td><strong>${esc(f.source_name || f.source_id)}</strong></td>
          <td><span class="badge">${esc(f.relation)}</span></td>
          <td>${esc(f.value || f.target_name || "")}</td>
          <td class="num" style="white-space:nowrap;">${esc((f.valid_at_iso || "").slice(0, 10))}</td>
          <td class="num" style="white-space:nowrap;">${esc((f.created_at_iso || "").slice(0, 10))}</td>
          <td>${f.source_episode_id ? `<button type="button" class="ep-pill" data-ep="${esc(safeId(f.source_episode_id))}">ep:${esc(safeId(f.source_episode_id))}</button>` : `<span class="badge">${esc(f.provenance_kind || "fact")}</span>`}</td>
        </tr>
      `).join("")
      : `<tr><td colspan="6" style="text-align:center;color:var(--text-muted);padding:20px;">No facts in this temporal slice.</td></tr>`;
  }

  /* -------- View 4: Graph & Living Briefs -------- */
  function nodeColor(type) {
    const t = String(type || "").toLowerCase();
    if (/person|client|user|contact|team|org|company|vendor|partner/.test(t)) return "#D99B52";
    if (/project|system|service|tool|app|repo|platform|server/.test(t)) return "#5CA8A6";
    if (/sku|order|product|asset|invoice|doc|contract/.test(t)) return "#5FA777";
    return "#8B93D8";
  }

  async function loadGraph(query = "") {
    const q = (query || $("graph-q").value || "").trim();
    const hops = $("graph-hops").value || "2";
    const params = new URLSearchParams({ hops, limit: "65" });
    if (q) params.set("q", q);
    try {
      const data = await api(`/api/graph?${params.toString()}`);
      const dl = $("graph-entities-datalist");
      dl.innerHTML = (data.top_entities || []).map((e) => `<option value="${esc(e.name)}"></option>`).join("");

      const rawNodes = data.nodes || [];
      const nCount = Math.max(1, rawNodes.length);
      const nodes = rawNodes.map((n, idx) => {
        const angle = (idx / nCount) * Math.PI * 2;
        const rad = n.id === data.center ? 0 : 90 + (idx % 4) * 48;
        return {
          ...n,
          x: Math.cos(angle) * rad,
          y: Math.sin(angle) * rad,
          vx: 0,
          vy: 0,
          r: Math.min(20, 7 + Math.sqrt((n.degree || 0) + (n.fact_count || 0) * 0.4) * 2.1)
        };
      });
      state.graph.nodes = nodes;
      state.graph.links = (data.links || []).map((l) => ({ ...l }));
      state.graph.selectedId = data.center || (nodes[0]?.id ?? null);
      state.graph.camX = 0;
      state.graph.camY = 0;
      state.graph.zoom = 1;

      if (data.center_brief) {
        renderBriefPayload({ brief: data.center_brief, entity: { id: data.center_brief.entity_id, name: data.center_brief.name, type: data.center_brief.type }, scalar_facts: [], relations: [], open_loops: [] });
        if (state.graph.selectedId) loadBrief(state.graph.selectedId);
      } else if (state.graph.selectedId) {
        loadBrief(state.graph.selectedId);
      }
      runGraphLayout();
    } catch (err) {
      showToast(`Graph load error: ${err.message}`, true);
    }
  }

  async function loadBrief(entityIdOrName) {
    if (!entityIdOrName) return;
    $("brief-body").innerHTML = `<div class="empty-state">Loading brief...</div>`;
    try {
      const data = await api(`/api/briefs/${encodeURIComponent(String(entityIdOrName))}`);
      renderBriefPayload(data);
    } catch (err) {
      $("brief-body").innerHTML = `<div class="login-err">${esc(err.message)}</div>`;
    }
  }

  function renderBriefPayload(data) {
    const b = data.brief || {};
    const ent = data.entity || {};
    $("brief-title").textContent = ent.name || b.name || "Living Brief";
    const fc = b.fact_count || 0;
    const rc = b.rel_count || 0;
    $("brief-meta").textContent = `${ent.type || b.type || "entity"} | ${fc} ${fc === 1 ? "fact" : "facts"}, ${rc} ${rc === 1 ? "rel" : "rels"}`;

    const lines = String(b.brief_md || "").split("\n").filter((l) => l.trim());
    const briefHtml = lines.map((l) => `<div class="brief-line">${linkifyEpisodes(l)}</div>`).join("");

    const relHtml = (data.relations || []).map((r) => {
      const otherName = r.source_id === ent.id ? r.target_name : r.source_name;
      const otherId = r.source_id === ent.id ? r.target_id : r.source_id;
      return `
        <div style="display:flex;align-items:center;gap:6px;margin:5px 0;font-size:12px;">
          <span class="badge">${esc(r.relation)}</span>
          <button type="button" class="btn btn-sm graph-jump" data-entity="${esc(safeId(otherId))}" style="height:24px;padding:0 8px;">${esc(otherName)}</button>
          ${r.source_episode_id ? `<button type="button" class="ep-pill" data-ep="${esc(safeId(r.source_episode_id))}">ep:${esc(safeId(r.source_episode_id))}</button>` : ""}
        </div>
      `;
    }).join("");

    const factsHtml = (data.scalar_facts || []).slice(0, 12).map((f) => `
      <div style="font-size:12px;margin:4px 0;">
        <span class="badge">${esc(f.relation)}</span> ${esc(f.value)}
        ${f.source_episode_id ? `<button type="button" class="ep-pill" data-ep="${esc(safeId(f.source_episode_id))}">ep:${esc(safeId(f.source_episode_id))}</button>` : ""}
      </div>
    `).join("");

    const loopsHtml = (data.open_loops || []).map((lp) => `
      <div style="font-size:12px;margin:4px 0;">
        <span class="badge badge-warn">${esc(lp.kind)}</span> ${esc(lp.title)}
      </div>
    `).join("");

    $("brief-body").innerHTML = `
      <div>${briefHtml || `<div style="color:var(--text-muted);font-size:12.5px;">No synthesized lines yet.</div>`}</div>
      ${relHtml ? `<h4 style="margin:14px 0 6px 0;font-size:12px;color:var(--text-muted);">Connected Entities</h4>${relHtml}` : ""}
      ${factsHtml ? `<h4 style="margin:14px 0 6px 0;font-size:12px;color:var(--text-muted);">Active Claims</h4>${factsHtml}` : ""}
      ${loopsHtml ? `<h4 style="margin:14px 0 6px 0;font-size:12px;color:var(--text-muted);">Open Radar Loops</h4>${loopsHtml}` : ""}
    `;
  }

  function runGraphLayout() {
    cancelAnimationFrame(state.graph.animId);
    const { nodes, links } = state.graph;
    if (!nodes.length) { resizeCanvasAndDraw(); return; }
    const byId = new Map(nodes.map((n) => [n.id, n]));
    let step = 0;

    function tick() {
      const kRepel = 2600;
      const kSpring = 0.045;
      const targetLen = 115;
      for (let i = 0; i < nodes.length; i++) {
        const a = nodes[i];
        a.vx *= 0.82;
        a.vy *= 0.82;
        a.vx += -a.x * 0.012;
        a.vy += -a.y * 0.012;
        for (let j = i + 1; j < nodes.length; j++) {
          const b = nodes[j];
          const dx = a.x - b.x || 0.5;
          const dy = a.y - b.y || 0.5;
          const d2 = Math.max(80, dx * dx + dy * dy);
          const f = kRepel / d2;
          const dist = Math.sqrt(d2);
          const fx = (dx / dist) * f;
          const fy = (dy / dist) * f;
          a.vx += fx; a.vy += fy;
          b.vx -= fx; b.vy -= fy;
        }
      }
      for (const l of links) {
        const s = byId.get(l.source);
        const t = byId.get(l.target);
        if (!s || !t) continue;
        const dx = t.x - s.x;
        const dy = t.y - s.y;
        const dist = Math.max(1, Math.sqrt(dx * dx + dy * dy));
        const f = (dist - targetLen) * kSpring;
        const fx = (dx / dist) * f;
        const fy = (dy / dist) * f;
        s.vx += fx; s.vy += fy;
        t.vx -= fx; t.vy -= fy;
      }
      for (const n of nodes) {
        if (state.graph.dragNode && state.graph.dragNode.id === n.id) continue;
        n.x += Math.max(-14, Math.min(14, n.vx));
        n.y += Math.max(-14, Math.min(14, n.vy));
      }
      resizeCanvasAndDraw();
      step += 1;
      if (step < 110) state.graph.animId = requestAnimationFrame(tick);
    }
    state.graph.animId = requestAnimationFrame(tick);
  }

  function resizeCanvasAndDraw() {
    const wrap = $("graph-canvas-wrap");
    const canvas = $("graph-canvas");
    if (!wrap || !canvas || state.view !== "graph") return;
    const rect = wrap.getBoundingClientRect();
    const dpr = window.devicePixelRatio || 1;
    const w = Math.max(200, Math.floor(rect.width));
    const h = Math.max(200, Math.floor(rect.height));
    if (canvas.width !== Math.floor(w * dpr) || canvas.height !== Math.floor(h * dpr)) {
      canvas.width = Math.floor(w * dpr);
      canvas.height = Math.floor(h * dpr);
    }
    drawGraph();
  }

  function drawGraph() {
    const canvas = $("graph-canvas");
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    const dpr = window.devicePixelRatio || 1;
    const w = canvas.width / dpr;
    const h = canvas.height / dpr;
    ctx.save();
    ctx.scale(dpr, dpr);
    ctx.clearRect(0, 0, w, h);

    const cs = getComputedStyle(document.documentElement);
    const textCol = cs.getPropertyValue("--text").trim() || "#F4EFEA";
    const mutedCol = cs.getPropertyValue("--text-dim").trim() || "#7C736A";
    const borderCol = cs.getPropertyValue("--border-strong").trim() || "#413B35";

    const { nodes, links, camX, camY, zoom, selectedId, hoverId } = state.graph;
    if (!nodes.length) {
      ctx.fillStyle = mutedCol;
      ctx.font = "13px -apple-system, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText("No graph nodes to display.", w / 2, h / 2);
      ctx.restore();
      return;
    }

    ctx.translate(w / 2 + camX, h / 2 + camY);
    ctx.scale(zoom, zoom);

    const byId = new Map(nodes.map((n) => [n.id, n]));
    ctx.lineWidth = 1 / zoom;
    for (const l of links) {
      const s = byId.get(l.source);
      const t = byId.get(l.target);
      if (!s || !t) continue;
      const hi = selectedId && (s.id === selectedId || t.id === selectedId);
      ctx.strokeStyle = hi ? "#D99B52" : borderCol;
      ctx.globalAlpha = hi ? 0.85 : 0.45;
      ctx.beginPath();
      ctx.moveTo(s.x, s.y);
      ctx.lineTo(t.x, t.y);
      ctx.stroke();
      if (zoom > 0.7 && hi) {
        ctx.globalAlpha = 0.85;
        ctx.fillStyle = mutedCol;
        ctx.font = `${Math.max(9, 10 / zoom)}px -apple-system, sans-serif`;
        ctx.textAlign = "center";
        ctx.fillText(l.relation, (s.x + t.x) / 2, (s.y + t.y) / 2 - 4);
      }
    }

    ctx.globalAlpha = 1;
    for (const n of nodes) {
      const sel = n.id === selectedId;
      const hov = n.id === hoverId;
      ctx.fillStyle = nodeColor(n.type);
      ctx.beginPath();
      ctx.arc(n.x, n.y, n.r + (sel ? 2.5 : 0), 0, Math.PI * 2);
      ctx.fill();
      if (sel || hov) {
        ctx.strokeStyle = textCol;
        ctx.lineWidth = 2 / zoom;
        ctx.stroke();
      }
      ctx.fillStyle = textCol;
      ctx.font = `${sel ? "600 " : ""}${Math.max(10, 11.5 / zoom)}px -apple-system, sans-serif`;
      ctx.textAlign = "center";
      ctx.fillText(String(n.name || "").slice(0, 26), n.x, n.y + n.r + 13 / zoom);
    }
    ctx.restore();
  }

  function canvasToWorld(clientX, clientY) {
    const canvas = $("graph-canvas");
    const rect = canvas.getBoundingClientRect();
    const sx = clientX - rect.left;
    const sy = clientY - rect.top;
    return {
      x: (sx - rect.width / 2 - state.graph.camX) / state.graph.zoom,
      y: (sy - rect.height / 2 - state.graph.camY) / state.graph.zoom
    };
  }

  function findNodeAt(wx, wy) {
    for (let i = state.graph.nodes.length - 1; i >= 0; i--) {
      const n = state.graph.nodes[i];
      const dx = n.x - wx;
      const dy = n.y - wy;
      if (dx * dx + dy * dy <= (n.r + 6) * (n.r + 6)) return n;
    }
    return null;
  }

  /* -------- View 5: Curation -------- */
  async function loadCuration(quiet = false) {
    try {
      const data = await api("/api/curation");
      state.curation = data;
      const cCnt = (data.candidates || []).length;
      const lmCnt = (data.lesson_merges || []).length;
      const fpCnt = (data.fact_proposals || []).length;
      const emCnt = (data.entity_merges || []).length;
      const stCnt = (data.stale_lessons || []).length;

      $("cur-cnt-candidates").textContent = String(cCnt);
      $("cur-cnt-lmerge").textContent = String(lmCnt);
      $("cur-cnt-fprop").textContent = String(fpCnt);
      $("cur-cnt-emerge").textContent = String(emCnt);
      $("cur-cnt-stale").textContent = String(stCnt);
      $("nav-badge-curation").textContent = String(cCnt + lmCnt + fpCnt + emCnt);
      if (!quiet || state.view === "curation") renderCurationList();
    } catch (err) {
      if (!quiet) showToast(`Curation error: ${err.message}`, true);
    }
  }

  function renderCurationList() {
    const d = state.curation || {};
    const wrap = $("curation-list");
    const tab = state.curTab;

    if (tab === "candidates") {
      const rows = d.candidates || [];
      wrap.innerHTML = rows.length ? rows.map((c) => `
        <div class="item-row">
          <div class="row-meta">
            <span class="badge">${esc(c.scope)}</span>
            <span class="badge ${c.score >= 0.7 ? "badge-ok" : "badge-warn"} num">quality ${(c.score * 100).toFixed(0)}%</span>
            <span class="num">dup ${Math.round((c.max_similarity_existing || 0) * 100)}%</span>
            ${c.source_episode_id ? `<button type="button" class="ep-pill" data-ep="${esc(safeId(c.source_episode_id))}">ep:${esc(safeId(c.source_episode_id))}</button>` : ""}
            <span class="num" style="margin-left:auto;">${esc(c.ts_iso || "")}</span>
          </div>
          <div style="font-size:13px;">${esc(c.lesson)}</div>
          <div class="action-row">
            <button type="button" class="btn btn-ok btn-sm cur-act" data-kind="candidate" data-id="${esc(safeId(c.id))}" data-dec="promote">Promote</button>
            <button type="button" class="btn btn-danger btn-sm cur-act" data-kind="candidate" data-id="${esc(safeId(c.id))}" data-dec="retire">Retire</button>
          </div>
        </div>
      `).join("") : `<div class="empty-state">No candidate lessons awaiting review.</div>`;
      return;
    }

    if (tab === "lesson_merges") {
      const rows = d.lesson_merges || [];
      wrap.innerHTML = rows.length ? rows.map((m) => `
        <div class="item-row">
          <div class="row-meta">
            <span class="badge">${esc(m.scope_norm)}</span>
            <span class="badge badge-info num">sim ${Math.round((m.similarity || 0) * 100)}%</span>
            <span class="num">merge #${esc(safeId(m.id))}</span>
          </div>
          <div class="diff-grid">
            <div class="diff-box">
              <div class="diff-label">Survivor (L${esc(safeId(m.survivor_id))})</div>
              <div>${esc(m.merged_lesson)}</div>
            </div>
            <div class="diff-box">
              <div class="diff-label">Duplicates to Retire (${(m.merged_lessons || []).length})</div>
              ${(m.merged_lessons || []).map((ml) => `<div style="margin-bottom:5px;"><code>L${esc(safeId(ml.id))}</code> ${esc(ml.lesson)}</div>`).join("")}
            </div>
          </div>
          <div class="action-row">
            <button type="button" class="btn btn-ok btn-sm cur-act" data-kind="lmerge" data-id="${esc(safeId(m.id))}" data-dec="accept">Accept Merge</button>
            <button type="button" class="btn btn-danger btn-sm cur-act" data-kind="lmerge" data-id="${esc(safeId(m.id))}" data-dec="reject">Reject</button>
          </div>
        </div>
      `).join("") : `<div class="empty-state">No pending lesson merge clusters.</div>`;
      return;
    }

    if (tab === "fact_proposals") {
      const rows = d.fact_proposals || [];
      wrap.innerHTML = rows.length ? rows.map((p) => `
        <div class="item-row">
          <div class="row-meta">
            <strong>${esc(p.source)}</strong>
            <span class="badge">${esc(p.relation)}</span>
            <span class="badge badge-warn num">conf ${Number(p.confidence || 0).toFixed(2)}</span>
            ${p.source_episode_id ? `<button type="button" class="ep-pill" data-ep="${esc(safeId(p.source_episode_id))}">ep:${esc(safeId(p.source_episode_id))}</button>` : ""}
          </div>
          <div class="diff-grid">
            <div class="diff-box">
              <div class="diff-label">Current Active Claim</div>
              <div>${p.existing_fact ? esc(p.existing_fact.value || p.existing_fact.fact) : "No direct slot conflict found"}</div>
            </div>
            <div class="diff-box">
              <div class="diff-label">Proposed Claim</div>
              <div>${esc(p.value || p.target || "")}</div>
              ${p.reason ? `<div style="margin-top:4px;font-size:11.5px;color:var(--text-muted);">${esc(p.reason)}</div>` : ""}
            </div>
          </div>
          <div class="action-row">
            <button type="button" class="btn btn-ok btn-sm cur-act" data-kind="fprop" data-id="${esc(safeId(p.id))}" data-dec="accept">Accept Proposal</button>
            <button type="button" class="btn btn-danger btn-sm cur-act" data-kind="fprop" data-id="${esc(safeId(p.id))}" data-dec="reject">Reject</button>
          </div>
        </div>
      `).join("") : `<div class="empty-state">Quarantine queue is empty. No conflicting LLM proposals.</div>`;
      return;
    }

    if (tab === "entity_merges") {
      const rows = d.entity_merges || [];
      wrap.innerHTML = rows.length ? rows.map((em) => `
        <div class="item-row">
          <div class="row-meta">
            <span class="badge badge-info num">score ${Number(em.score || 0).toFixed(2)}</span>
            <span class="badge">${esc(em.reason || "similarity")}</span>
          </div>
          <div class="diff-grid">
            <div class="diff-box">
              <div class="diff-label">Entity A (${esc(em.type_a || "entity")})</div>
              <strong>${esc(em.name_a)}</strong> <span class="num" style="color:var(--text-muted);">(${em.edges_a || 0} edges)</span>
            </div>
            <div class="diff-box">
              <div class="diff-label">Entity B (${esc(em.type_b || "entity")})</div>
              <strong>${esc(em.name_b)}</strong> <span class="num" style="color:var(--text-muted);">(${em.edges_b || 0} edges)</span>
            </div>
          </div>
          <div class="action-row">
            <button type="button" class="btn btn-ok btn-sm cur-act" data-kind="emerge" data-id="${esc(safeId(em.id))}" data-dec="accept">Accept Merge</button>
            <button type="button" class="btn btn-sm cur-act" data-kind="emerge" data-id="${esc(safeId(em.id))}" data-dec="reject">Reject</button>
            <button type="button" class="btn btn-danger btn-sm cur-act" data-kind="emerge" data-id="${esc(safeId(em.id))}" data-dec="distinct">Mark Distinct</button>
          </div>
        </div>
      `).join("") : `<div class="empty-state">No entity merges queued.</div>`;
      return;
    }

    const rows = d.stale_lessons || [];
    wrap.innerHTML = rows.length ? rows.map((s) => `
      <div class="item-row">
        <div class="row-meta">
          <span class="badge">${esc(s.scope)}</span>
          <span class="badge badge-warn num">shown ${esc(num(s.shown_count))} | used 0</span>
          <span class="num">${esc(s.age_days)} days old</span>
        </div>
        <div>${esc(s.lesson)}</div>
        <div class="action-row">
          <button type="button" class="btn btn-danger btn-sm cur-act" data-kind="candidate" data-id="${esc(safeId(s.id))}" data-dec="retire">Retire Stale</button>
        </div>
      </div>
    `).join("") : `<div class="empty-state">No stale high-exposure zero-use lessons found.</div>`;
  }

  async function handleCurationAction(btn) {
    const kind = btn.dataset.kind;
    const id = safeId(btn.dataset.id);
    if (!id) return;
    const dec = btn.dataset.dec;
    btn.disabled = true;
    try {
      const endpointMap = {
        candidate: `/api/curation/lesson-candidate/${id}`,
        lmerge: `/api/curation/lesson-merge/${id}`,
        fprop: `/api/curation/fact-proposal/${id}`,
        emerge: `/api/curation/entity-merge/${id}`
      };
      await api(endpointMap[kind], {
        method: "POST",
        body: JSON.stringify({ decision: dec, agent: "studio" })
      });
      showToast(`Action '${dec}' applied.`);
      await loadCuration(false);
      await loadOverview();
    } catch (err) {
      btn.disabled = false;
      showToast(`Action failed: ${err.message}`, true);
    }
  }

  /* -------- View 6: Radar -------- */
  async function loadRadar(quiet = false) {
    const inc = $("radar-include-closed").checked ? "1" : "0";
    try {
      const data = await api(`/api/radar?include_closed=${inc}&limit=120`);
      state.radar = data;
      const c = data.counts || {};
      $("nav-badge-radar").textContent = String(c.total_open || 0);
      $("mobile-radar-pill").textContent = `${c.total_open || 0} open`;
      if (!quiet || state.view === "radar") renderRadar();
    } catch (err) {
      if (!quiet) showToast(`Radar error: ${err.message}`, true);
    }
  }

  function renderRadar() {
    const data = state.radar || {};
    const c = data.counts || {};
    const summary = [
      { label: "Overdue", val: c.overdue || 0 },
      { label: "Due Soon (7d)", val: c.due_soon || 0 },
      { label: "Contradictions", val: c.contradictions || 0 },
      { label: "Follow-ups", val: c.followups || 0 },
      { label: "Total Open", val: c.total_open || 0 }
    ];
    $("radar-counts").innerHTML = summary.map((s) => `
      <div class="kpi-cell">
        <div class="kpi-label">${esc(s.label)}</div>
        <div class="kpi-val">${Number(s.val).toLocaleString()}</div>
      </div>
    `).join("");

    const items = data.items || [];
    $("radar-list").innerHTML = items.length ? items.map((it) => {
      const tagClass = it.overdue ? "badge-danger" : (it.kind === "contradiction" ? "badge-warn" : (it.status !== "open" ? "badge-ok" : "badge-info"));
      const label = it.overdue ? "OVERDUE" : (it.due_date ? it.due_date.slice(0, 10) : it.kind);
      return `
        <div class="item-row">
          <div class="row-meta">
            <span class="badge ${tagClass}">${esc(label)}</span>
            <span class="badge">${esc(it.kind)}</span>
            ${it.entity_name ? `<strong>${esc(it.entity_name)}</strong>` : ""}
            ${it.source_episode_id ? `<button type="button" class="ep-pill" data-ep="${esc(safeId(it.source_episode_id))}">ep:${esc(safeId(it.source_episode_id))}</button>` : ""}
            <span class="badge" style="margin-left:auto;">${esc(it.status)}</span>
          </div>
          <div style="font-size:13px;">${esc(it.title)}</div>
          ${it.status === "open" ? `
            <div class="action-row">
              <button type="button" class="btn btn-ok btn-sm radar-close" data-id="${esc(safeId(it.id))}" data-st="done">Mark Done</button>
              <button type="button" class="btn btn-sm radar-close" data-id="${esc(safeId(it.id))}" data-st="dismissed">Dismiss</button>
            </div>
          ` : `<div style="margin-top:6px;font-size:12px;color:var(--text-dim);">Closed: ${esc(it.close_reason || it.status)}</div>`}
        </div>
      `;
    }).join("") : `<div class="empty-state">No open deadlines, contradictions, or follow-ups detected.</div>`;
  }

  /* -------- Event Wiring -------- */
  function bindEvents() {
    applyTheme(localStorage.getItem("vivamem_studio_theme") || "dark");

    $("toggle-token-vis").addEventListener("click", () => {
      const inp = $("login-token");
      inp.type = inp.type === "password" ? "text" : "password";
    });

    $("login-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const errBox = $("login-error");
      errBox.classList.add("hidden");
      const token = $("login-token").value.trim();
      $("login-submit").disabled = true;
      try {
        await api("/api/auth/login", { method: "POST", body: JSON.stringify({ token }) });
        $("login-token").value = "";
        enterApp();
      } catch (err) {
        errBox.textContent = err.message;
        errBox.classList.remove("hidden");
      } finally {
        $("login-submit").disabled = false;
      }
    });

    $("logout-btn").addEventListener("click", async () => {
      await api("/api/auth/logout", { method: "POST" }).catch(() => {});
      enterLogin();
    });

    $("theme-toggle").addEventListener("click", () => {
      const cur = document.documentElement.getAttribute("data-theme");
      applyTheme(cur === "light" ? "dark" : "light");
    });

    document.querySelectorAll(".nav-btn").forEach((b) => {
      b.addEventListener("click", () => switchView(b.dataset.view));
    });

    $("mobile-menu-btn").addEventListener("click", () => {
      $("sidebar").classList.toggle("open");
      $("sidebar-backdrop").classList.toggle("open");
    });
    $("sidebar-backdrop").addEventListener("click", () => {
      $("sidebar").classList.remove("open");
      $("sidebar-backdrop").classList.remove("open");
    });

    $("overview-refresh").addEventListener("click", loadOverview);
    $("sim-run").addEventListener("click", runAutoRecallSim);
    document.querySelectorAll(".sim-preset").forEach((b) => {
      b.addEventListener("click", () => {
        $("sim-prompt").value = b.dataset.prompt || "how does auto recall work?";
        runAutoRecallSim();
      });
    });

    $("recall-form").addEventListener("submit", runSearch);
    $("tt-valid-slider").addEventListener("input", () => bindSliderToDate($("tt-valid-slider"), $("tt-valid-date"), $("tt-valid-readout")));
    $("tt-known-slider").addEventListener("input", () => bindSliderToDate($("tt-known-slider"), $("tt-known-date"), $("tt-known-readout")));
    $("tt-apply").addEventListener("click", loadTimeline);

    document.querySelectorAll(".tt-preset").forEach((b) => {
      b.addEventListener("click", () => {
        const d = parseInt(b.dataset.days, 10);
        if (!d) {
          $("tt-valid-date").value = "";
          $("tt-known-date").value = "";
        } else {
          const iso = tsToIsoDate(Date.now() / 1000 - d * 86400);
          $("tt-valid-date").value = iso;
          $("tt-known-date").value = iso;
        }
        loadTimeline();
      });
    });

    document.querySelectorAll(".tt-tab").forEach((b) => {
      b.addEventListener("click", () => {
        state.ttTab = b.dataset.tab;
        document.querySelectorAll(".tt-tab").forEach((t) => t.classList.toggle("active", t === b));
        renderTimelineTable();
      });
    });

    $("graph-load").addEventListener("click", () => loadGraph());
    $("graph-reset").addEventListener("click", () => { $("graph-q").value = ""; loadGraph(""); });
    $("graph-fit").addEventListener("click", () => { state.graph.camX = 0; state.graph.camY = 0; state.graph.zoom = 1; drawGraph(); });

    const canvas = $("graph-canvas");
    canvas.addEventListener("mousedown", (e) => {
      const w = canvasToWorld(e.clientX, e.clientY);
      const hit = findNodeAt(w.x, w.y);
      state.graph.lastMouse = { x: e.clientX, y: e.clientY, moved: false };
      if (hit) {
        state.graph.dragNode = hit;
      } else {
        state.graph.panning = true;
      }
    });
    window.addEventListener("mousemove", (e) => {
      if (state.view !== "graph") return;
      if (state.graph.dragNode) {
        const w = canvasToWorld(e.clientX, e.clientY);
        state.graph.dragNode.x = w.x;
        state.graph.dragNode.y = w.y;
        state.graph.lastMouse.moved = true;
        drawGraph();
      } else if (state.graph.panning && state.graph.lastMouse) {
        state.graph.camX += e.clientX - state.graph.lastMouse.x;
        state.graph.camY += e.clientY - state.graph.lastMouse.y;
        state.graph.lastMouse = { x: e.clientX, y: e.clientY, moved: true };
        drawGraph();
      } else {
        const rect = canvas.getBoundingClientRect();
        if (e.clientX >= rect.left && e.clientX <= rect.right && e.clientY >= rect.top && e.clientY <= rect.bottom) {
          const w = canvasToWorld(e.clientX, e.clientY);
          const hit = findNodeAt(w.x, w.y);
          const nextHover = hit ? hit.id : null;
          if (nextHover !== state.graph.hoverId) {
            state.graph.hoverId = nextHover;
            canvas.style.cursor = hit ? "pointer" : "grab";
            drawGraph();
          }
        }
      }
    });
    window.addEventListener("mouseup", (e) => {
      if (state.graph.dragNode && state.graph.lastMouse && !state.graph.lastMouse.moved) {
        state.graph.selectedId = state.graph.dragNode.id;
        drawGraph();
        loadBrief(state.graph.selectedId);
      }
      state.graph.dragNode = null;
      state.graph.panning = false;
    });
    canvas.addEventListener("wheel", (e) => {
      e.preventDefault();
      const factor = e.deltaY < 0 ? 1.1 : 0.9;
      state.graph.zoom = Math.max(0.35, Math.min(2.8, state.graph.zoom * factor));
      drawGraph();
    }, { passive: false });

    $("curation-refresh").addEventListener("click", () => loadCuration(false));
    document.querySelectorAll(".cur-tab").forEach((b) => {
      b.addEventListener("click", () => {
        state.curTab = b.dataset.tab;
        document.querySelectorAll(".cur-tab").forEach((t) => t.classList.toggle("active", t === b));
        renderCurationList();
      });
    });

    $("radar-include-closed").addEventListener("change", () => loadRadar(false));
    $("radar-scan-btn").addEventListener("click", async () => {
      $("radar-scan-btn").disabled = true;
      try {
        const res = await api("/api/radar/scan", { method: "POST" });
        state.radar = res.radar;
        renderRadar();
        showToast(`Radar scan complete (${res.scan?.total_open || 0} open).`);
      } catch (err) {
        showToast(`Scan failed: ${err.message}`, true);
      } finally {
        $("radar-scan-btn").disabled = false;
      }
    });

    // Global delegated clicks for episodes, graph navigation, curation, radar
    document.addEventListener("click", async (e) => {
      const epTrigger = e.target.closest("[data-ep]");
      if (epTrigger) {
        e.stopPropagation();
        openEpisode(epTrigger.dataset.ep);
        return;
      }
      const graphJump = e.target.closest(".graph-jump");
      if (graphJump) {
        loadGraph(graphJump.dataset.entity);
        return;
      }
      const curBtn = e.target.closest(".cur-act");
      if (curBtn) {
        handleCurationAction(curBtn);
        return;
      }
      const radBtn = e.target.closest(".radar-close");
      if (radBtn) {
        const rid = safeId(radBtn.dataset.id);
        if (!rid) return;
        radBtn.disabled = true;
        try {
          await api(`/api/radar/${rid}/close`, {
            method: "POST",
            body: JSON.stringify({ status: radBtn.dataset.st, agent: "studio" })
          });
          showToast(`Loop marked ${radBtn.dataset.st}.`);
          await loadRadar(false);
          await loadOverview();
        } catch (err) {
          radBtn.disabled = false;
          showToast(`Radar update failed: ${err.message}`, true);
        }
      }
    });

    $("drawer-close").addEventListener("click", closeDrawer);
    $("ep-drawer-backdrop").addEventListener("click", (e) => {
      if (e.target === $("ep-drawer-backdrop")) closeDrawer();
    });

    window.addEventListener("resize", resizeCanvasAndDraw);
    window.addEventListener("keydown", (e) => {
      if (e.key === "Escape") { closeDrawer(); return; }
      const tag = (document.activeElement?.tagName || "").toLowerCase();
      if (tag === "input" || tag === "textarea" || tag === "select") return;
      if (e.key === "/") {
        e.preventDefault();
        switchView("recall");
        $("recall-q").focus();
      } else if (["1", "2", "3", "4", "5", "6"].includes(e.key)) {
        const order = ["overview", "recall", "timetravel", "graph", "curation", "radar"];
        switchView(order[Number(e.key) - 1]);
      }
    });
  }

  async function boot() {
    bindEvents();
    try {
      const s = await api("/api/auth/session");
      if (s.authenticated) enterApp();
      else enterLogin();
    } catch {
      enterLogin();
    }
  }

  boot();
})();
