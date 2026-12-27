/* ============================================================================
 * CIU WATCH — Enterprise Political Intelligence Operating System UI (v9)
 * Bloomberg / Security Operations Center (SOC) Modular Dashboard (Modules 1-10)
 * Strictly XSS-safe: all strings escaped via osEsc(), zero inline JS strings.
 * ============================================================================ */
(function () {
  "use strict";

  const OS_TABS = [
    { id: "narratives",    perm: "OS_NARRATIVES",    num: "01", icon: "🧭", label: "Narrative Intelligence" },
    { id: "war-room",      perm: "OS_WAR_ROOM",      num: "02", icon: "⚔️", label: "Political War Room" },
    { id: "early-warning", perm: "OS_EARLY_WARNING", num: "03", icon: "🚨", label: "Early Warning System" },
    { id: "influencers",   perm: "OS_INFLUENCERS",   num: "04", icon: "🕸️", label: "Influencer Intelligence" },
    { id: "ads",           perm: "OS_ADS",           num: "05", icon: "📢", label: "Political Ads 2.0" },
    { id: "claims",        perm: "OS_CLAIMS",        num: "06", icon: "⚖️", label: "Fact Verification" },
    { id: "schemes",       perm: "OS_SCHEMES",       num: "07", icon: "🏛️", label: "Scheme Intelligence" },
    { id: "memory",        perm: "OS_MEMORY",        num: "08", icon: "🧠", label: "Historical Intelligence" },
    { id: "reliability",   perm: "OS_RELIABILITY",   num: "09", icon: "🛡️", label: "Source Reliability" },
    { id: "alerts",        perm: "OS_ALERTS",        num: "10", icon: "🔔", label: "Autonomous Alerts" },
  ];
  function osIsHidden(key) {
    if (osIsAdmin()) return false;
    return typeof window._isTabHiddenForUser === "function" ? Boolean(window._isTabHiddenForUser(key)) : false;
  }
  function osVisibleTabs() {
    if (osIsHidden("POLITICAL_INTEL")) return [];
    return OS_TABS.filter(t => !osIsHidden(t.perm));
  }

  let _activeMod = "narratives";
  let _osCharts = {};
  let _osCache = {};
  let _osBusy = false;

  function osEsc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, c => ({
      "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
    }[c]));
  }
  function osSafeUrl(u) {
    return /^https?:\/\//i.test(String(u || "").trim()) ? String(u).trim() : "";
  }
  function osToken() {
    return localStorage.getItem("ciuwatch_token") || "";
  }
  function osIsAdmin() {
    return Boolean(window.currentUser && window.currentUser.is_admin);
  }
  function osToast(msg, tone) {
    if (typeof window.showToast === "function") window.showToast(msg, tone || "sky");
  }
  async function osApi(path, opts) {
    const o = Object.assign({}, opts || {});
    o.headers = Object.assign({}, o.headers || {}, { "X-Session-Token": osToken() });
    const r = await fetch(path, o);
    const data = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error(data.detail || ("HTTP " + r.status));
    return data;
  }

  function destroyChart(key) {
    if (_osCharts[key]) {
      try { _osCharts[key].destroy(); } catch (_) {}
      delete _osCharts[key];
    }
  }

  function renderThreeAxisBadges(conf) {
    if (!conf) return "";
    const sr = conf.source_reliability || {};
    const ec = conf.evidence_confidence || {};
    const dc = conf.data_coverage || {};
    const cls = lvl => lvl === "HIGH"
      ? "bg-emerald-500/20 text-emerald-300 border-emerald-500/45"
      : (lvl === "MODERATE" ? "bg-sky-500/20 text-sky-200 border-sky-500/45"
      : (lvl === "LIMITED" ? "bg-amber-500/20 text-amber-200 border-amber-500/45"
      : "bg-slate-800 text-slate-300 border-slate-700"));
    const miss = (conf.missing_information || []).slice(0, 2).map(m => `<div class="text-[10px] text-amber-300/90">⚠ Missing: ${osEsc(m)}</div>`).join("");
    return `<div class="space-y-1 pt-1.5 border-t border-slate-800/80">
      <div class="flex flex-wrap gap-1.5 text-[10px]">
        <span title="${osEsc(sr.explanation || "")}" class="px-2 py-0.5 rounded border font-bold ${cls(sr.level)}">1. Reliability: ${osEsc(sr.level || "N/A")} (${sr.score || 0})</span>
        <span title="${osEsc(ec.explanation || "")}" class="px-2 py-0.5 rounded border font-bold ${cls(ec.level)}">2. Evidence: ${osEsc(ec.level || "N/A")} (${ec.score || 0})</span>
        <span title="${osEsc(dc.explanation || "")}" class="px-2 py-0.5 rounded border font-bold ${cls(dc.level)}">3. Coverage: ${osEsc(dc.level || "N/A")} (${dc.score || 0})</span>
      </div>
      ${miss}
    </div>`;
  }

  function renderGuardrailBanner(text) {
    return `<div class="rounded-xl px-3 py-2 bg-slate-900/90 border border-sky-500/35 text-[11px] text-sky-200/95 flex items-start gap-2">
      <span class="text-sky-400 font-black">ℹ</span><span>${osEsc(text)}</span>
    </div>`;
  }

  function renderSubNav() {
    const nav = document.getElementById("intelOsSubNav");
    if (!nav) return;
    const vis = osVisibleTabs();
    nav.innerHTML = vis.map(t => {
      const active = t.id === _activeMod;
      return `<button type="button" data-os-tab="${t.id}" class="px-2.5 py-1.5 rounded-lg text-[11px] font-bold transition flex items-center gap-1.5 border ${
        active
          ? "bg-gradient-to-r from-cyan-600 to-indigo-600 text-white border-cyan-400 shadow"
          : "bg-slate-900/90 hover:bg-slate-800 text-slate-300 border-slate-700/80"
      }">
        <span class="text-[9px] font-mono opacity-75">${t.num}</span>
        <span>${t.icon}</span>
        <span>${osEsc(t.label)}</span>
      </button>`;
    }).join("");
  }

  async function downloadOsCsv(mod) {
    try {
      const r = await fetch(`/api/intel-os/export.csv?module=${encodeURIComponent(mod)}`, {
        headers: { "X-Session-Token": osToken() }
      });
      if (!r.ok) throw new Error("Export HTTP " + r.status);
      const blob = await r.blob();
      const a = document.createElement("a");
      a.href = URL.createObjectURL(blob);
      a.download = `CIU_OS_${mod}.csv`;
      a.click();
      setTimeout(() => URL.revokeObjectURL(a.href), 5000);
      osToast(`Exported ${mod} intelligence CSV!`, "emerald");
    } catch (e) {
      osToast("Export failed: " + e.message, "amber");
    }
  }

  // ==========================================================================
  // MODULE RENDERERS (1 TO 10)
  // ==========================================================================
  async function loadModule(modId, opts) {
    if (!osToken()) return;
    const vis = osVisibleTabs();
    const host = document.getElementById("intelOsBody");
    if (!vis.length) { renderSubNav(); if (host) host.innerHTML = ""; return; }
    const want = modId || _activeMod;
    const allowed = vis.find(t => t.id === want) || vis[0];
    _activeMod = allowed.id;
    renderSubNav();
    if (!host) return;
    host.innerHTML = `<div class="glass rounded-xl p-10 text-center text-xs text-slate-400 animate-pulse">Loading ${osEsc(_activeMod.toUpperCase())} Intelligence Engine...</div>`;
    try {
      if (_activeMod === "narratives") await renderM1Narratives(host, opts || {});
      else if (_activeMod === "war-room") await renderM2WarRoom(host, opts || {});
      else if (_activeMod === "early-warning") await renderM3EarlyWarning(host, opts || {});
      else if (_activeMod === "influencers") await renderM4Influencers(host, opts || {});
      else if (_activeMod === "ads") await renderM5Ads(host, opts || {});
      else if (_activeMod === "claims") await renderM6Claims(host, opts || {});
      else if (_activeMod === "schemes") await renderM7Schemes(host, opts || {});
      else if (_activeMod === "memory") await renderM8Memory(host, opts || {});
      else if (_activeMod === "reliability") await renderM9Reliability(host, opts || {});
      else if (_activeMod === "alerts") await renderM10Alerts(host, opts || {});
    } catch (e) {
      host.innerHTML = `<div class="glass rounded-xl p-6 text-xs text-rose-300 border border-rose-500/40">Unable to load module: ${osEsc(e.message)}</div>`;
    }
  }

  // ---- M1: NARRATIVE INTELLIGENCE ----
  async function renderM1Narratives(host, opts) {
    const q = opts.q || "";
    const days = opts.days || 7;
    const sent = opts.sentiment || "";
    const d = await osApi(`/api/intel-os/narratives?days=${encodeURIComponent(days)}&q=${encodeURIComponent(q)}&sentiment=${encodeURIComponent(sent)}&page_size=24`);
    _osCache.narratives = d;
    const cards = (d.narratives || []).map(n => {
      const s = n.sentiment || {};
      const vc = n.voice_comparison || {};
      const momCls = n.momentum === "SURGING" ? "bg-rose-500/25 text-rose-200 border-rose-400/60" : (n.momentum === "RISING" ? "bg-amber-500/25 text-amber-200 border-amber-400/60" : "bg-slate-800 text-slate-300 border-slate-700");
      const dists = (n.affected_districts || []).slice(0, 4).map(x => `<span class="px-1.5 py-0.5 rounded bg-slate-800 text-amber-200 text-[10px]">📍 ${osEsc(x.name)} (${x.count})</span>`).join("");
      const srcs = (n.major_sources || []).slice(0, 4).map(x => `<span class="px-1.5 py-0.5 rounded bg-sky-950/80 border border-sky-500/35 text-sky-200 text-[10px]">${osEsc(x.name)}: ${x.count}</span>`).join("");
      const evHtml = (n.evidence || []).slice(0, 3).map(ev => {
        const u = osSafeUrl(ev.url);
        return `<div class="p-2 rounded-lg bg-slate-950/90 border border-slate-800 text-[11px] flex items-start justify-between gap-2">
          <div class="min-w-0">
            <span class="font-bold text-sky-300">[${osEsc(ev.source)}] ${osEsc(ev.author)}</span>
            <span class="ml-1 text-[9px] px-1 py-0.5 rounded bg-slate-800 text-slate-300">${osEsc(ev.epistemic_type || "REPORTED")}</span>
            <div class="text-slate-300 mt-0.5 break-words">${osEsc(ev.text)}</div>
          </div>
          ${u ? `<a href="${osEsc(u)}" target="_blank" rel="noopener noreferrer" class="text-cyan-400 hover:underline font-bold shrink-0">Source ↗</a>` : ""}
        </div>`;
      }).join("");
      const orig = n.earliest_origin || {};
      return `<div class="glass rounded-xl p-3.5 space-y-2.5 border border-slate-700/80">
        <div class="flex flex-wrap items-start justify-between gap-2">
          <div>
            <div class="flex flex-wrap items-center gap-1.5">
              <span class="text-sm font-extrabold text-white">${osEsc(n.name)}</span>
              <span class="px-2 py-0.5 rounded-full text-[9px] font-extrabold border ${momCls}">${osEsc(n.momentum)} (${n.growth_rate_pct >= 0 ? "+" : ""}${n.growth_rate_pct}%)</span>
              ${n.ads_contributing > 0 ? `<span class="px-1.5 py-0.5 rounded bg-fuchsia-500/25 border border-fuchsia-400/50 text-fuchsia-200 text-[9px] font-bold">📢 ${n.ads_contributing} Ads</span>` : ""}
            </div>
            <div class="text-[10px] text-slate-400 mt-0.5">First detected: <b class="text-slate-200">${osEsc(n.first_detected_ist)}</b> · Origin: <span class="text-sky-300">${osEsc(orig.author || "-")} (${osEsc(orig.source || "-")})</span></div>
          </div>
          <div class="text-right">
            <div class="text-base font-black text-white">${n.total_mentions} <span class="text-[10px] font-normal text-slate-400">mentions (${n.near_duplicates} similar)</span></div>
            <div class="text-[10px] font-bold"><span class="text-emerald-400">+${s.pos_pct || 0}%</span> · <span class="text-rose-400">-${s.neg_pct || 0}%</span> · <span class="text-slate-400">○${s.neu_pct || 0}%</span></div>
          </div>
        </div>
        <div class="grid grid-cols-4 gap-1.5 text-center text-[10px]">
          <div class="rounded-lg bg-slate-900/90 border border-orange-500/30 p-1.5"><div class="text-orange-300 font-bold">Govt / BJP</div><div class="text-sm font-black text-white">${vc.government_bjp || 0}</div></div>
          <div class="rounded-lg bg-slate-900/90 border border-blue-500/30 p-1.5"><div class="text-blue-300 font-bold">Opposition</div><div class="text-sm font-black text-white">${vc.opposition || 0}</div></div>
          <div class="rounded-lg bg-slate-900/90 border border-emerald-500/30 p-1.5"><div class="text-emerald-300 font-bold">Media</div><div class="text-sm font-black text-white">${vc.media || 0}</div></div>
          <div class="rounded-lg bg-slate-900/90 border border-slate-700 p-1.5"><div class="text-slate-300 font-bold">Public</div><div class="text-sm font-black text-white">${vc.public || 0}</div></div>
        </div>
        <div class="flex flex-wrap gap-1">${srcs} ${dists}</div>
        <div class="space-y-1.5">${evHtml}</div>
        ${renderThreeAxisBadges(n.confidence)}
      </div>`;
    }).join("") || '<div class="glass rounded-xl p-8 text-center text-xs text-slate-400">No narratives detected for current filter. Ingest live posts or widen days window.</div>';

    host.innerHTML = `<div class="space-y-3">
      ${renderGuardrailBanner(d.guardrail)}
      <div class="glass rounded-xl p-3 flex flex-wrap items-center justify-between gap-2 text-xs">
        <div class="flex flex-wrap items-center gap-1.5">
          <input id="osM1Q" value="${osEsc(q)}" placeholder="Search narratives, topics..." class="bg-slate-950 border border-slate-700 rounded-lg px-2.5 py-1 text-xs text-white w-48" />
          <select id="osM1Days" class="bg-slate-900 border border-slate-700 rounded-lg px-2 py-1 text-xs text-slate-200">
            <option value="1" ${days == 1 ? "selected" : ""}>24 Hours</option>
            <option value="7" ${days == 7 ? "selected" : ""}>7 Days</option>
            <option value="30" ${days == 30 ? "selected" : ""}>30 Days</option>
            <option value="90" ${days == 90 ? "selected" : ""}>90 Days</option>
          </select>
          <select id="osM1Sent" class="bg-slate-900 border border-slate-700 rounded-lg px-2 py-1 text-xs text-slate-200">
            <option value="">All Sentiments</option>
            <option value="negative" ${sent === "negative" ? "selected" : ""}>Negative</option>
            <option value="positive" ${sent === "positive" ? "selected" : ""}>Positive</option>
            <option value="neutral" ${sent === "neutral" ? "selected" : ""}>Neutral</option>
          </select>
          <button type="button" data-os-act="m1_filter" class="px-3 py-1 rounded-lg bg-cyan-600 hover:bg-cyan-500 text-white font-bold">Apply</button>
        </div>
        <div class="flex items-center gap-2">
          <span class="text-slate-400 font-semibold">${d.total || 0} active narratives</span>
          <button type="button" data-os-export="narratives" class="px-2.5 py-1 rounded-lg bg-emerald-600/25 border border-emerald-500/45 text-emerald-200 font-bold">📥 Export CSV</button>
        </div>
      </div>
      <div class="grid grid-cols-1 xl:grid-cols-2 gap-3">${cards}</div>
    </div>`;
  }

  // ---- M2: POLITICAL NARRATIVE WAR ROOM ----
  async function renderM2WarRoom(host, opts) {
    const tf = opts.timeframe || "24h";
    const f = {
      party: opts.party || "", leader: opts.leader || "", department: opts.department || "",
      district: opts.district || "", topic: opts.topic || "", source: opts.source || "",
      date: opts.date || "", sentiment: opts.sentiment || "",
    };
    const qs = new URLSearchParams(Object.assign({ timeframe: tf }, f)).toString();
    const d = await osApi(`/api/intel-os/war-room?${qs}`);
    _osCache.warRoom = d;

    const voiceCards = (d.voices || []).map(v => {
      const tops = (v.top_topics || []).map(t => `<span class="px-1.5 py-0.5 rounded bg-slate-800 text-slate-200 text-[10px]">${osEsc(t.name)} (${t.count})</span>`).join("");
      return `<div class="glass rounded-xl p-3 space-y-1.5 border border-slate-700/80">
        <div class="flex items-center justify-between">
          <div class="text-xs font-extrabold text-white">${osEsc(v.label)}</div>
          <span class="text-base font-black text-cyan-300">${v.total}</span>
        </div>
        <div class="text-[10px] font-bold"><span class="text-emerald-400">+${v.pos_pct}% Pos</span> · <span class="text-rose-400">-${v.neg_pct}% Neg</span></div>
        <div class="flex flex-wrap gap-1 pt-1">${tops || '<span class="text-[10px] text-slate-500">No activity in window</span>'}</div>
      </div>`;
    }).join("");

    const gapRows = (d.government_communication_gaps || []).map(g => `<div class="p-2.5 rounded-lg bg-amber-950/35 border border-amber-500/45 text-xs">
      <div class="font-extrabold text-amber-200">⚠ ${osEsc(g.topic)}</div>
      <div class="text-[11px] text-slate-300 mt-0.5">Public/Media/Opp mentions: <b>${g.public_media_opp_mentions}</b> · Govt/BJP mentions: <b class="text-rose-400">0</b> · Neg: ${g.neg_pct}%</div>
    </div>`).join("") || '<div class="text-xs text-slate-400">No unaddressed communication gaps detected in this timeframe.</div>';

    const confRows = (d.conflicting_narratives || []).map(c => `<div class="p-2.5 rounded-lg bg-rose-950/30 border border-rose-500/40 text-xs">
      <div class="flex justify-between font-extrabold text-rose-200"><span>⚔️ ${osEsc(c.topic)}</span><span>Conflict Index: ${c.conflict_index}%</span></div>
      <div class="text-[11px] text-slate-300 mt-0.5">Govt/BJP: <b>${c.govt_bjp_mentions}</b> vs Opposition: <b>${c.opposition_mentions}</b> (+${c.positive} / -${c.negative})</div>
    </div>`).join("") || '<div class="text-xs text-slate-400">No active conflicting topic narratives in this window.</div>';

    const topicTable = (d.topic_comparison || []).map(t => `<tr class="hover:bg-slate-800/45">
      <td class="py-1.5 px-2 font-bold text-white">${osEsc(t.topic)}</td>
      <td class="py-1.5 px-2 text-right font-bold">${t.total}</td>
      <td class="py-1.5 px-2 text-right text-orange-300">${t.govt_bjp}</td>
      <td class="py-1.5 px-2 text-right text-blue-300">${t.opposition}</td>
      <td class="py-1.5 px-2 text-right text-emerald-300">${t.media}</td>
      <td class="py-1.5 px-2 text-right text-slate-300">${t.public}</td>
      <td class="py-1.5 px-2 text-right text-rose-400">-${t.negative}</td>
    </tr>`).join("") || '<tr><td colspan="7" class="py-6 text-center text-slate-400">No matching records.</td></tr>';

    host.innerHTML = `<div class="space-y-3">
      ${renderGuardrailBanner(d.guardrail)}
      <div class="glass rounded-xl p-3 space-y-2 text-xs">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex items-center gap-1">
            ${["24h", "7d", "30d", "90d"].map(w => `<button type="button" data-os-wr-tf="${w}" class="px-2.5 py-1 rounded-lg font-bold ${tf === w ? "bg-cyan-600 text-white" : "bg-slate-800 text-slate-300"}">${w}</button>`).join("")}
          </div>
          <span class="text-[11px] text-slate-400">Records analyzed: <b class="text-white">${d.total_records_analyzed || 0}</b></span>
        </div>
        <div class="grid grid-cols-2 sm:grid-cols-4 lg:grid-cols-8 gap-1.5">
          <select id="wrParty" class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-[11px] text-slate-200">
            <option value="">All Voices</option>
            <option value="RJ_GOVT" ${f.party === "RJ_GOVT" ? "selected" : ""}>RJ Govt</option>
            <option value="BJP_RJ" ${f.party === "BJP_RJ" ? "selected" : ""}>BJP RJ</option>
            <option value="CONGRESS_RJ" ${f.party === "CONGRESS_RJ" ? "selected" : ""}>Congress RJ</option>
            <option value="OPPOSITION" ${f.party === "OPPOSITION" ? "selected" : ""}>Opposition</option>
            <option value="MEDIA" ${f.party === "MEDIA" ? "selected" : ""}>Media</option>
            <option value="PUBLIC" ${f.party === "PUBLIC" ? "selected" : ""}>Public</option>
          </select>
          <input id="wrLeader" value="${osEsc(f.leader)}" placeholder="Leader..." class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-[11px] text-white" />
          <input id="wrDept" value="${osEsc(f.department)}" placeholder="Department..." class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-[11px] text-white" />
          <input id="wrDistrict" value="${osEsc(f.district)}" placeholder="District..." class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-[11px] text-white" />
          <input id="wrTopic" value="${osEsc(f.topic)}" placeholder="Topic..." class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-[11px] text-white" />
          <select id="wrSource" class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-[11px] text-slate-200">
            <option value="">All Sources</option>
            <option value="X" ${f.source === "X" ? "selected" : ""}>X</option>
            <option value="NEWS" ${f.source === "NEWS" ? "selected" : ""}>Web News</option>
            <option value="NEWSPAPER" ${f.source === "NEWSPAPER" ? "selected" : ""}>Papers</option>
            <option value="YOUTUBE" ${f.source === "YOUTUBE" ? "selected" : ""}>YouTube</option>
            <option value="FACEBOOK" ${f.source === "FACEBOOK" ? "selected" : ""}>Facebook</option>
          </select>
          <input id="wrDate" type="date" value="${osEsc(f.date)}" class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-[11px] text-white" />
          <div class="flex gap-1">
            <select id="wrSent" class="bg-slate-950 border border-slate-700 rounded-lg px-1.5 py-1 text-[11px] text-slate-200 flex-1">
              <option value="">Sent.</option>
              <option value="positive" ${f.sentiment === "positive" ? "selected" : ""}>Pos</option>
              <option value="negative" ${f.sentiment === "negative" ? "selected" : ""}>Neg</option>
              <option value="neutral" ${f.sentiment === "neutral" ? "selected" : ""}>Neu</option>
            </select>
            <button type="button" data-os-act="m2_filter" class="px-2.5 py-1 rounded-lg bg-cyan-600 hover:bg-cyan-500 text-white font-bold">Go</button>
          </div>
        </div>
      </div>
      <div class="grid grid-cols-2 md:grid-cols-3 xl:grid-cols-6 gap-2.5">${voiceCards}</div>
      <div class="glass rounded-xl p-3.5 chart-card">
        <div class="text-xs font-extrabold text-white mb-2">📊 6-Voice Messaging Distribution (${osEsc(tf)})</div>
        <div class="h-48"><canvas id="osWarRoomChart"></canvas></div>
      </div>
      <div class="grid grid-cols-1 lg:grid-cols-2 gap-3">
        <div class="glass rounded-xl p-3.5 space-y-2"><div class="text-xs font-extrabold text-amber-300">📣 Government Communication Gaps</div>${gapRows}</div>
        <div class="glass rounded-xl p-3.5 space-y-2"><div class="text-xs font-extrabold text-rose-300">⚔️ Conflicting Political Narratives</div>${confRows}</div>
      </div>
      <div class="glass rounded-xl p-3.5">
        <div class="text-xs font-extrabold text-white mb-2">Topic-Wise Voice Comparison Matrix</div>
        <div class="overflow-x-auto"><table class="w-full text-left text-[11px]">
          <thead class="border-b border-slate-700 text-slate-400"><tr><th class="py-1.5 px-2">Topic</th><th class="py-1.5 px-2 text-right">Total</th><th class="py-1.5 px-2 text-right">Govt/BJP</th><th class="py-1.5 px-2 text-right">Opposition</th><th class="py-1.5 px-2 text-right">Media</th><th class="py-1.5 px-2 text-right">Public</th><th class="py-1.5 px-2 text-right">Neg</th></tr></thead>
          <tbody class="divide-y divide-slate-800/80">${topicTable}</tbody>
        </table></div>
      </div>
    </div>`;

    destroyChart("warRoom");
    const cv = document.getElementById("osWarRoomChart");
    if (cv && window.Chart) {
      _osCharts.warRoom = new Chart(cv.getContext("2d"), {
        type: "bar",
        data: {
          labels: (d.voices || []).map(v => v.label),
          datasets: [
            { label: "Positive", data: (d.voices || []).map(v => v.positive), backgroundColor: "rgba(16,185,129,0.8)", stack: "v" },
            { label: "Neutral", data: (d.voices || []).map(v => v.neutral), backgroundColor: "rgba(148,163,184,0.5)", stack: "v" },
            { label: "Negative", data: (d.voices || []).map(v => v.negative), backgroundColor: "rgba(244,63,94,0.8)", stack: "v" },
          ],
        },
        options: {
          responsive: true, maintainAspectRatio: false, animation: false,
          plugins: { legend: { labels: { color: "#cbd5e1", font: { size: 10 } } } },
          scales: {
            x: { stacked: true, ticks: { color: "#cbd5e1", font: { size: 10 } } },
            y: { stacked: true, ticks: { color: "#94a3b8", font: { size: 10 } } },
          },
        },
      });
    }
  }

  // ---- M3: EARLY WARNING & CRISIS PREDICTION ----
  async function renderM3EarlyWarning(host) {
    const d = await osApi("/api/intel-os/early-warning?include_history=true");
    const c = d.counts || {};
    const th = d.thresholds || {};
    const lvlCls = l => l === "CRITICAL" ? "bg-red-600 text-white" : (l === "HIGH" ? "bg-orange-500 text-slate-950" : (l === "MEDIUM" ? "bg-amber-400 text-slate-950" : "bg-sky-500/30 text-sky-200"));

    const cards = (d.alerts || []).map(a => {
      const hc = a.historical_comparison || {};
      const past = (hc.similar_past_incidents || []).map(p => `<div class="text-[10px] text-cyan-200">• [${osEsc(p.date)}] ${osEsc(p.title)} (${p.similarity_pct}% match)</div>`).join("") || '<div class="text-[10px] text-slate-500">No closely matching past incident in memory yet.</div>';
      const evs = (a.evidence || []).slice(0, 3).map(e => {
        const u = osSafeUrl(e.url);
        return `<div class="text-[11px] text-slate-300 flex justify-between gap-2"><span class="truncate">[${osEsc(e.source)}] ${osEsc(e.author)}: ${osEsc(e.text)}</span>${u ? `<a href="${osEsc(u)}" target="_blank" rel="noopener noreferrer" class="text-cyan-400 shrink-0 font-bold">↗</a>` : ""}</div>`;
      }).join("");
      return `<div class="glass rounded-xl p-3.5 space-y-2 border border-slate-700/80">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex items-center gap-2">
            <span class="px-2 py-0.5 rounded font-black text-[10px] ${lvlCls(a.level)}">${osEsc(a.level)}</span>
            <span class="text-xs font-extrabold text-white">${osEsc(a.topic)} · 📍 ${osEsc(a.district)}</span>
          </div>
          <span class="text-[10px] text-amber-300 font-bold">z=${a.z_score} · ${osEsc(a.spread_velocity)}</span>
        </div>
        <div class="text-xs text-slate-200 font-semibold">${osEsc(a.what_happened)}</div>
        <div class="grid grid-cols-1 md:grid-cols-2 gap-2 text-[11px] bg-slate-950/80 rounded-lg p-2.5 border border-slate-800">
          <div><span class="text-slate-400">First detected:</span> <b class="text-white">${osEsc(a.first_detected_ist)}</b></div>
          <div><span class="text-slate-400">Sources:</span> <b class="text-sky-300">${osEsc((a.sources || []).join(", "))}</b> (${a.mentions_count} posts)</div>
          <div><span class="text-slate-400">Signals:</span> ${a.complaints_count} complaints · ${a.allegations_count} allegations · ${a.neg_pct}% neg</div>
          <div><span class="text-slate-400">Historical Baseline:</span> ${osEsc(hc.baseline_note || "-")}</div>
        </div>
        <div class="space-y-0.5"><div class="text-[10px] font-bold text-cyan-300 uppercase">Historical Comparison (Module 8):</div>${past}</div>
        <div class="space-y-1">${evs}</div>
        ${renderThreeAxisBadges(a.confidence)}
      </div>`;
    }).join("") || '<div class="glass rounded-xl p-8 text-center text-xs text-emerald-300">✅ No multi-signal anomalies above threshold right now.</div>';

    const adminForm = osIsAdmin() ? `<div class="glass rounded-xl p-3 border border-amber-500/35 space-y-2 text-xs">
      <div class="font-extrabold text-amber-300">⚙ Admin: Early Warning Threshold Configuration</div>
      <div class="grid grid-cols-2 sm:grid-cols-6 gap-2">
        <label class="text-[10px] text-slate-400">Min Mentions<input id="thMinM" type="number" value="${th.min_mentions || 4}" class="field mt-0.5" /></label>
        <label class="text-[10px] text-slate-400">Z Medium<input id="thZMed" type="number" step="0.1" value="${th.zscore_medium || 1.6}" class="field mt-0.5" /></label>
        <label class="text-[10px] text-slate-400">Z High<input id="thZHigh" type="number" step="0.1" value="${th.zscore_high || 2.4}" class="field mt-0.5" /></label>
        <label class="text-[10px] text-slate-400">Z Critical<input id="thZCrit" type="number" step="0.1" value="${th.zscore_critical || 3.2}" class="field mt-0.5" /></label>
        <label class="text-[10px] text-slate-400">Min Sources<input id="thMinSrc" type="number" value="${th.min_cross_sources || 2}" class="field mt-0.5" /></label>
        <div class="flex items-end"><button type="button" data-os-act="m3_save_th" class="w-full py-1.5 rounded-lg bg-amber-500 hover:bg-amber-400 text-slate-950 font-extrabold">Save Thresholds</button></div>
      </div>
    </div>` : "";

    host.innerHTML = `<div class="space-y-3">
      ${renderGuardrailBanner(d.policy_note)}
      <div class="grid grid-cols-4 gap-2 text-center">
        <div class="glass rounded-xl p-2.5 border-red-500/50"><div class="text-[10px] text-red-400 font-bold">CRITICAL</div><div class="text-xl font-black text-red-400">${c.CRITICAL || 0}</div></div>
        <div class="glass rounded-xl p-2.5 border-orange-500/45"><div class="text-[10px] text-orange-300 font-bold">HIGH</div><div class="text-xl font-black text-orange-300">${c.HIGH || 0}</div></div>
        <div class="glass rounded-xl p-2.5 border-amber-500/45"><div class="text-[10px] text-amber-300 font-bold">MEDIUM</div><div class="text-xl font-black text-amber-300">${c.MEDIUM || 0}</div></div>
        <div class="glass rounded-xl p-2.5 border-sky-500/40"><div class="text-[10px] text-sky-300 font-bold">LOW</div><div class="text-xl font-black text-sky-300">${c.LOW || 0}</div></div>
      </div>
      ${adminForm}
      <div class="space-y-3">${cards}</div>
    </div>`;
  }

  // ---- M4: INFLUENCER & MEDIA NETWORK ----
  async function renderM4Influencers(host, opts) {
    const q = opts.q || "", plat = opts.platform || "";
    const d = await osApi(`/api/intel-os/influencers?q=${encodeURIComponent(q)}&platform=${encodeURIComponent(plat)}&page_size=30`);
    const rows = (d.accounts || []).map(a => {
      const tops = (a.topic_associations || []).map(t => `${osEsc(t.topic)} (${t.count})`).join(", ");
      const conns = (a.observable_connections || []).slice(0, 3).map(c => `${osEsc(c.target)} ×${c.count}`).join(", ");
      return `<tr class="hover:bg-slate-800/45">
        <td class="py-2 px-2"><div class="font-bold text-white">${osEsc(a.account_name)}</div><div class="text-[10px] text-slate-400">${osEsc(a.handle || a.voice)}</div></td>
        <td class="py-2 px-2"><span class="px-1.5 py-0.5 rounded bg-slate-800 text-sky-300 text-[10px] font-bold">${osEsc(a.platform)}</span></td>
        <td class="py-2 px-2 text-right font-extrabold text-white">${a.mention_frequency}</td>
        <td class="py-2 px-2 text-right text-amber-300">${a.public_engagement.total}</td>
        <td class="py-2 px-2 text-[10px] text-slate-300 max-w-xs truncate">${tops || "-"}</td>
        <td class="py-2 px-2 text-[10px] text-cyan-300">${conns || "—"}</td>
        <td class="py-2 px-2 text-[10px] text-emerald-300 font-bold">${osEsc((a.source_reliability || {}).grade || "-")}</td>
      </tr>`;
    }).join("") || '<tr><td colspan="7" class="py-6 text-center text-slate-400">No public accounts indexed yet.</td></tr>';

    const edges = (d.observable_amplification_edges || []).slice(0, 12).map(e => `<div class="px-2.5 py-1.5 rounded-lg bg-slate-950/90 border border-slate-800 text-[11px] flex items-center justify-between gap-2">
      <span class="truncate"><b class="text-sky-300">${osEsc(e.from)}</b> → <b class="text-cyan-300">${osEsc(e.to)}</b> <span class="text-slate-400">(${osEsc(e.relation)})</span></span>
      <span class="px-1.5 py-0.5 rounded bg-slate-800 text-amber-200 font-bold shrink-0">×${e.weight}</span>
    </div>`).join("") || '<div class="text-xs text-slate-400">Observable connections populate as multi-account discussions are ingested.</div>';

    host.innerHTML = `<div class="space-y-3">
      ${renderGuardrailBanner(d.guardrail)}
      <div class="glass rounded-xl p-3 flex flex-wrap items-center justify-between gap-2 text-xs">
        <div class="flex flex-wrap gap-1.5">
          <input id="osM4Q" value="${osEsc(q)}" placeholder="Search account, handle, outlet..." class="bg-slate-950 border border-slate-700 rounded-lg px-2.5 py-1 text-xs text-white w-52" />
          <select id="osM4Plat" class="bg-slate-900 border border-slate-700 rounded-lg px-2 py-1 text-xs text-slate-200">
            <option value="">All Platforms</option>
            <option value="X" ${plat === "X" ? "selected" : ""}>X (Twitter)</option>
            <option value="NEWS" ${plat === "NEWS" ? "selected" : ""}>Web News</option>
            <option value="NEWSPAPER" ${plat === "NEWSPAPER" ? "selected" : ""}>Papers</option>
            <option value="YOUTUBE" ${plat === "YOUTUBE" ? "selected" : ""}>YouTube</option>
            <option value="FACEBOOK" ${plat === "FACEBOOK" ? "selected" : ""}>Facebook</option>
          </select>
          <button type="button" data-os-act="m4_filter" class="px-3 py-1 rounded-lg bg-cyan-600 text-white font-bold">Filter</button>
        </div>
        <button type="button" data-os-export="influencers" class="px-2.5 py-1 rounded-lg bg-emerald-600/25 border border-emerald-500/45 text-emerald-200 font-bold">📥 Export CSV</button>
      </div>
      <div class="glass rounded-xl p-3.5 overflow-x-auto">
        <table class="w-full text-left text-[11px]">
          <thead class="border-b border-slate-700 text-slate-400"><tr><th class="py-1.5 px-2">Public Account / Outlet</th><th class="py-1.5 px-2">Platform</th><th class="py-1.5 px-2 text-right">Mentions</th><th class="py-1.5 px-2 text-right">Engagement</th><th class="py-1.5 px-2">Topic Association</th><th class="py-1.5 px-2">Observable Links</th><th class="py-1.5 px-2">Reliability</th></tr></thead>
          <tbody class="divide-y divide-slate-800/80">${rows}</tbody>
        </table>
      </div>
      <div class="glass rounded-xl p-3.5 space-y-2">
        <div class="text-xs font-extrabold text-cyan-300">🕸️ Observable Public Amplification Connections</div>
        <div class="grid grid-cols-1 md:grid-cols-2 gap-1.5">${edges}</div>
      </div>
    </div>`;
  }

  // ---- M5: POLITICAL ADS 2.0 ----
  async function renderM5Ads(host, opts) {
    const q = opts.q || "", plat = opts.platform || "";
    const d = await osApi(`/api/intel-os/ads?q=${encodeURIComponent(q)}&platform=${encodeURIComponent(plat)}&page_size=24`);
    const portals = (d.transparency_portals || []).map(p => `<a href="${osEsc(osSafeUrl(p.url))}" target="_blank" rel="noopener noreferrer" class="px-2.5 py-1 rounded-lg bg-slate-800 hover:bg-slate-700 border border-slate-600 text-sky-300 text-[11px] font-bold">🔗 ${osEsc(p.platform)} ↗</a>`).join("");
    const cards = (d.ads || []).map(a => {
      const pd = a.platform_disclosed || {};
      const u = osSafeUrl(a.source_url);
      const isActual = pd.data_type === "ACTUAL_PLATFORM_DATA";
      return `<div class="glass rounded-xl p-3.5 space-y-2 border border-fuchsia-500/30">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <span class="px-1.5 py-0.5 rounded bg-fuchsia-500/20 text-fuchsia-200 border border-fuchsia-400/45 text-[10px] font-bold">${osEsc(a.platform)}</span>
            <b class="text-xs text-white ml-1.5">${osEsc(a.advertiser)}</b>
            ${a.repeated_creative_count > 1 ? `<span class="ml-1 px-1.5 py-0.5 rounded bg-amber-500/20 text-amber-200 text-[9px] font-bold">♻ Repeated ×${a.repeated_creative_count}</span>` : ""}
          </div>
          <span class="text-[10px] text-slate-400">First: ${osEsc(a.first_seen_date)} · Last: ${osEsc(a.last_seen_date)}</span>
        </div>
        <p class="text-xs text-slate-200 leading-relaxed break-words">${osEsc(a.extracted_text)}</p>
        <div class="flex flex-wrap items-center gap-1.5 text-[10px]">
          <span class="px-1.5 py-0.5 rounded bg-indigo-500/20 text-indigo-200 border border-indigo-400/40 font-bold">🧭 ${osEsc(a.narrative_category)}</span>
          <span class="px-1.5 py-0.5 rounded bg-slate-800 text-cyan-200">OCR: ${osEsc(a.ocr_method)} (${Math.round((a.ocr_confidence || 0) * 100)}%)</span>
          <span class="px-1.5 py-0.5 rounded ${isActual ? "bg-emerald-500/20 text-emerald-300 border border-emerald-500/40" : "bg-slate-800 text-slate-400"} font-bold">Spend: ${osEsc(pd.spend || "Not Disclosed")}</span>
          <span class="px-1.5 py-0.5 rounded bg-slate-800 text-slate-300">Impressions: ${osEsc(pd.impressions || "Not Disclosed")}</span>
          ${u ? `<a href="${osEsc(u)}" target="_blank" rel="noopener noreferrer" class="ml-auto text-sky-400 hover:underline font-bold">View Source ↗</a>` : ""}
        </div>
      </div>`;
    }).join("") || '<div class="glass rounded-xl p-8 text-center text-xs text-slate-400">No political ads archived yet. Click "Sync Transparency Feeds" or submit a Newspaper/E-Paper/Social Ad below.</div>';

    host.innerHTML = `<div class="space-y-3">
      ${renderGuardrailBanner(d.guardrail)}
      <div class="glass rounded-xl p-3 flex flex-wrap items-center justify-between gap-2 text-xs">
        <div class="flex flex-wrap items-center gap-1.5">
          <input id="osM5Q" value="${osEsc(q)}" placeholder="Search advertiser, ad text..." class="bg-slate-950 border border-slate-700 rounded-lg px-2.5 py-1 text-xs text-white w-48" />
          <button type="button" data-os-act="m5_filter" class="px-3 py-1 rounded-lg bg-cyan-600 text-white font-bold">Search</button>
          <button type="button" data-os-act="m5_sync" class="px-3 py-1 rounded-lg bg-fuchsia-600 hover:bg-fuchsia-500 text-white font-bold">↻ Sync Transparency Feeds</button>
        </div>
        <div class="flex flex-wrap items-center gap-1.5">${portals}<button type="button" data-os-export="ads" class="px-2.5 py-1 rounded-lg bg-emerald-600/25 border border-emerald-500/45 text-emerald-200 font-bold">📥 CSV</button></div>
      </div>
      <div class="glass rounded-xl p-3.5 border border-fuchsia-500/35 space-y-2 text-xs">
        <div class="font-extrabold text-fuchsia-300">➕ Archive Political Ad &amp; Run OCR (Meta / Google / YouTube / X / Newspaper / E-Paper)</div>
        <div class="grid grid-cols-1 sm:grid-cols-4 gap-2">
          <select id="adPlatIn" class="field">
            <option value="Newspaper / E-Paper Ad">Newspaper / E-Paper Ad</option>
            <option value="Google Ads Transparency">Google Ads Transparency</option>
            <option value="YouTube Ad">YouTube Political Ad</option>
            <option value="Meta (FB/IG)">Meta (FB/IG)</option>
            <option value="X Ad">X (Twitter) Ad</option>
          </select>
          <input id="adAdvIn" placeholder="Advertiser / Party / Dept *" class="field" />
          <input id="adImgUrlIn" placeholder="Creative Image URL (for OCR)" class="field" />
          <input id="adSrcUrlIn" placeholder="Source / Library URL" class="field" />
        </div>
        <div class="flex flex-wrap gap-2">
          <input id="adTextIn" placeholder="Ad caption or text (optional if Image URL given for OCR)..." class="field flex-1" />
          <button type="button" data-os-act="m5_ingest" class="px-4 py-1.5 rounded-lg bg-gradient-to-r from-fuchsia-600 to-indigo-600 text-white font-extrabold">🔍 Extract OCR &amp; Archive</button>
        </div>
      </div>
      <div class="grid grid-cols-1 xl:grid-cols-2 gap-3">${cards}</div>
    </div>`;
  }

  // ---- M6: FACT VERIFICATION & CLAIM TRACKING ----
  async function renderM6Claims(host, opts) {
    const st = opts.status || "", q = opts.q || "";
    const d = await osApi(`/api/intel-os/claims?status=${encodeURIComponent(st)}&q=${encodeURIComponent(q)}&page_size=24`);
    const cnt = d.counts || {};
    const stCls = s => s === "VERIFIED" ? "bg-emerald-600 text-white" : (s === "PARTIALLY VERIFIED" ? "bg-sky-600 text-white" : (s === "CONTRADICTED" ? "bg-red-600 text-white" : "bg-slate-700 text-slate-200"));

    const cards = (d.claims || []).map(cl => {
      const sup = (cl.supporting_evidence || []).map(e => {
        const u = osSafeUrl(e.url);
        return `<div class="text-[11px] text-emerald-200">✓ <b>${osEsc(e.source)}</b>: ${osEsc(e.snippet)} ${u ? `<a href="${osEsc(u)}" target="_blank" rel="noopener noreferrer" class="underline text-cyan-300">Link ↗</a>` : ""}</div>`;
      }).join("") || '<div class="text-[10px] text-slate-500">No supporting primary evidence verified yet.</div>';
      const con = (cl.contradictory_evidence || []).map(e => {
        const u = osSafeUrl(e.url);
        return `<div class="text-[11px] text-rose-200">✕ <b>${osEsc(e.source)}</b>: ${osEsc(e.snippet)} ${u ? `<a href="${osEsc(u)}" target="_blank" rel="noopener noreferrer" class="underline text-cyan-300">Link ↗</a>` : ""}</div>`;
      }).join("");
      return `<div class="glass rounded-xl p-3.5 space-y-2 border border-slate-700/80">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex items-center gap-1.5">
            <span class="px-2 py-0.5 rounded font-black text-[10px] ${stCls(cl.status)}">${osEsc(cl.status)}</span>
            <span class="text-[10px] text-amber-300 font-bold">Repeated ×${cl.repeat_count || 1}</span>
            <span class="text-[10px] text-slate-400">Speaker: <b class="text-sky-300">${osEsc(cl.speaker)}</b></span>
          </div>
          <button type="button" data-os-verify-id="${osEsc(cl.claim_id)}" class="px-2.5 py-1 rounded-lg bg-violet-600/35 hover:bg-violet-600/55 border border-violet-400/55 text-violet-100 text-[10px] font-extrabold">⚖️ Verify with AI &amp; Evidence</button>
        </div>
        <div class="text-xs font-bold text-white leading-snug">“${osEsc(cl.claim_text)}”</div>
        <div class="text-[11px] text-slate-300 bg-slate-950/80 rounded-lg p-2 border border-slate-800">${osEsc(cl.ai_explanation || "")}</div>
        <div class="space-y-1">${sup}${con}</div>
        ${renderThreeAxisBadges(cl.confidence)}
      </div>`;
    }).join("") || '<div class="glass rounded-xl p-8 text-center text-xs text-slate-400">No claims recorded yet. Submit a political claim above to verify.</div>';

    host.innerHTML = `<div class="space-y-3">
      ${renderGuardrailBanner(d.policy_note)}
      <div class="grid grid-cols-2 sm:grid-cols-4 gap-2 text-center">
        <div class="glass rounded-xl p-2 border-emerald-500/45"><div class="text-[10px] text-emerald-400 font-bold">VERIFIED</div><div class="text-lg font-black text-emerald-400">${cnt["VERIFIED"] || 0}</div></div>
        <div class="glass rounded-xl p-2 border-sky-500/45"><div class="text-[10px] text-sky-300 font-bold">PARTIALLY VERIFIED</div><div class="text-lg font-black text-sky-300">${cnt["PARTIALLY VERIFIED"] || 0}</div></div>
        <div class="glass rounded-xl p-2 border-red-500/45"><div class="text-[10px] text-red-400 font-bold">CONTRADICTED</div><div class="text-lg font-black text-red-400">${cnt["CONTRADICTED"] || 0}</div></div>
        <div class="glass rounded-xl p-2 border-slate-600"><div class="text-[10px] text-slate-300 font-bold">INSUFFICIENT EVIDENCE</div><div class="text-lg font-black text-slate-200">${cnt["INSUFFICIENT EVIDENCE"] || 0}</div></div>
      </div>
      <div class="glass rounded-xl p-3.5 border border-violet-500/35 space-y-2 text-xs">
        <div class="font-extrabold text-violet-300">⚖️ Submit Political Claim for Evidence-Backed Verification</div>
        <div class="grid grid-cols-1 sm:grid-cols-4 gap-2">
          <input id="clmTextIn" placeholder="Enter exact factual claim to verify..." class="field sm:col-span-2" />
          <input id="clmSpeakerIn" placeholder="Speaker / Source (e.g. Leader / Outlet)" class="field" />
          <button type="button" data-os-act="m6_submit" class="py-1.5 rounded-lg bg-gradient-to-r from-violet-600 to-cyan-600 text-white font-extrabold">⚖️ Verify Claim</button>
        </div>
      </div>
      <div class="flex flex-wrap items-center justify-between gap-2 text-xs">
        <div class="flex gap-1.5">
          <input id="osM6Q" value="${osEsc(q)}" placeholder="Filter claims..." class="bg-slate-950 border border-slate-700 rounded-lg px-2.5 py-1 text-xs text-white w-48" />
          <button type="button" data-os-act="m6_filter" class="px-3 py-1 rounded-lg bg-cyan-600 text-white font-bold">Search</button>
        </div>
        <button type="button" data-os-export="claims" class="px-2.5 py-1 rounded-lg bg-emerald-600/25 border border-emerald-500/45 text-emerald-200 font-bold">📥 Export CSV</button>
      </div>
      <div class="space-y-3">${cards}</div>
    </div>`;
  }

  // ---- M7: GOVERNMENT SCHEME IMPACT INTELLIGENCE ----
  async function renderM7Schemes(host, opts) {
    const cat = opts.category || "", dist = opts.district || "", q = opts.q || "";
    const d = await osApi(`/api/intel-os/schemes?category=${encodeURIComponent(cat)}&district=${encodeURIComponent(dist)}&q=${encodeURIComponent(q)}`);
    const cards = (d.schemes || []).map(sc => {
      const comps = (sc.recurring_complaints || []).map(c => `<div class="text-[10px] text-rose-200">• [${osEsc(c.district)}] ${osEsc(c.text)}</div>`).join("");
      const dChips = (sc.top_districts || []).map(x => `<span class="px-1.5 py-0.5 rounded bg-slate-800 text-sky-200 text-[10px]">📍 ${osEsc(x.name)} (${x.count})</span>`).join("");
      return `<div class="glass rounded-xl p-3.5 space-y-2 border border-slate-700/80">
        <div class="flex items-start justify-between gap-2">
          <div>
            <div class="text-xs font-extrabold text-white">${osEsc(sc.name)}</div>
            <div class="text-[10px] text-slate-400">${osEsc(sc.category)} · ${osEsc(sc.department)}</div>
          </div>
          <div class="text-right"><div class="text-base font-black text-cyan-300">${sc.total_mentions}</div><div class="text-[9px] text-slate-400">mentions</div></div>
        </div>
        <div class="flex items-center justify-between text-[10px] font-bold">
          <span class="text-emerald-400">+${sc.pos_pct}% Pos</span>
          <span class="text-rose-400">-${sc.neg_pct}% Neg</span>
          <span class="text-slate-400">○${sc.neu_pct}% Neu</span>
          <span class="text-amber-300">⚠ ${sc.public_complaints} Complaints</span>
        </div>
        <div class="text-[10px] text-sky-200">Official vs Public: <b>${osEsc(sc.announcement_vs_public_gap)}</b> (Official: ${sc.official_announcements})</div>
        ${dChips ? `<div class="flex flex-wrap gap-1">${dChips}</div>` : ""}
        ${comps ? `<div class="p-2 rounded-lg bg-rose-950/30 border border-rose-500/30 space-y-0.5">${comps}</div>` : ""}
      </div>`;
    }).join("");

    host.innerHTML = `<div class="space-y-3">
      ${renderGuardrailBanner(d.guardrail)}
      <div class="glass rounded-xl p-3 flex flex-wrap items-center justify-between gap-2 text-xs">
        <div class="flex flex-wrap gap-1.5">
          <select id="osM7Cat" class="bg-slate-900 border border-slate-700 rounded-lg px-2 py-1 text-xs text-slate-200">
            <option value="">All 8 Categories</option>
            ${["Women Empowerment", "Farmer Welfare", "Employment", "Education", "Healthcare", "Infrastructure", "Social Security", "Youth Development"].map(c => `<option value="${c}" ${cat === c ? "selected" : ""}>${c}</option>`).join("")}
          </select>
          <input id="osM7Dist" value="${osEsc(dist)}" placeholder="District..." class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-xs text-white w-36" />
          <input id="osM7Q" value="${osEsc(q)}" placeholder="Search scheme..." class="bg-slate-950 border border-slate-700 rounded-lg px-2 py-1 text-xs text-white w-44" />
          <button type="button" data-os-act="m7_filter" class="px-3 py-1 rounded-lg bg-cyan-600 text-white font-bold">Filter</button>
        </div>
        <button type="button" data-os-export="schemes" class="px-2.5 py-1 rounded-lg bg-emerald-600/25 border border-emerald-500/45 text-emerald-200 font-bold">📥 Export CSV</button>
      </div>
      <div class="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-3">${cards}</div>
    </div>`;
  }

  // ---- M8: AI INTELLIGENCE MEMORY & HISTORICAL COMPARISON ----
  async function renderM8Memory(host, opts) {
    const q = opts.q || "", aiBrief = Boolean(opts.ai_brief);
    const d = await osApi(`/api/intel-os/memory?q=${encodeURIComponent(q)}&days=90&ai_brief=${aiBrief}`);
    const wc = d.window_comparisons || {};
    const winCards = ["24h", "7d", "30d", "90d"].map(w => {
      const x = wc[w] || {};
      return `<div class="glass rounded-xl p-3">
        <div class="text-[10px] uppercase font-bold text-slate-400">Window: ${w}</div>
        <div class="text-xl font-black text-white mt-0.5">${Number(x.total || 0).toLocaleString()}</div>
        <div class="text-[10px] text-slate-300 mt-0.5">Avg ${x.avg_per_day || 0}/day · Net Mood <b class="${(x.net_mood || 0) >= 0 ? "text-emerald-400" : "text-rose-400"}">${(x.net_mood || 0) >= 0 ? "+" : ""}${x.net_mood || 0}</b></div>
      </div>`;
    }).join("");

    const simHtml = (d.similar_historical_incidents || []).map(p => `<div class="p-2.5 rounded-lg bg-slate-950/90 border border-slate-800 flex items-center justify-between gap-2 text-xs">
      <div class="min-w-0">
        <div class="font-bold text-white">${osEsc(p.title)}</div>
        <div class="text-[10px] text-slate-400">📅 ${osEsc(p.date)} · 📍 ${osEsc(p.district || "Statewide")} · ${p.mentions || 0} mentions · Neg ${p.neg_pct || 0}%</div>
      </div>
      ${p.similarity_pct ? `<span class="px-2 py-0.5 rounded bg-cyan-500/20 text-cyan-200 font-bold text-[10px] shrink-0">${p.similarity_pct}% match</span>` : ""}
    </div>`).join("") || '<div class="text-xs text-slate-400">Enter a topic or controversy above to retrieve related historical incidents.</div>';

    const recHtml = (d.recurring_narratives || []).slice(0, 8).map(r => `<div class="flex justify-between text-xs py-1 border-b border-slate-800/70">
      <span class="font-semibold text-slate-200 truncate">${osEsc(r.name)}</span>
      <span class="text-[10px] text-amber-300 font-bold shrink-0">${r.active_days}d · ${r.total_mentions} posts</span>
    </div>`).join("") || '<div class="text-xs text-slate-400">Building recurring narrative index...</div>';

    host.innerHTML = `<div class="space-y-3">
      <div class="glass rounded-xl p-3 flex flex-wrap items-center justify-between gap-2 text-xs">
        <div class="flex flex-wrap gap-1.5 flex-1">
          <input id="osM8Q" value="${osEsc(q)}" placeholder="Search historical memory (e.g. paper leak, ERCP, water crisis)..." class="bg-slate-950 border border-slate-700 rounded-lg px-2.5 py-1 text-xs text-white flex-1 min-w-[220px]" />
          <button type="button" data-os-act="m8_search" class="px-3 py-1 rounded-lg bg-cyan-600 text-white font-bold">🔎 Compare History</button>
          <button type="button" data-os-act="m8_ai_brief" class="px-3 py-1 rounded-lg bg-gradient-to-r from-violet-600 to-fuchsia-600 text-white font-extrabold">✨ AI Historical Brief</button>
        </div>
        <span class="text-[10px] text-slate-400">Indexed days: <b class="text-white">${d.days_indexed || 0}</b> · Sheet Archive: <b class="text-emerald-300">${Number(d.sheet_archive_rows || 0).toLocaleString()}</b></span>
      </div>
      <div class="grid grid-cols-2 md:grid-cols-4 gap-2.5">${winCards}</div>
      ${d.ai_brief ? `<div class="glass rounded-xl p-3.5 border border-violet-500/45 space-y-1.5"><div class="text-xs font-extrabold text-violet-300">🤖 AI Historical Comparison Brief (${osEsc(d.ai_brief.generated_at_ist)})</div><div class="text-xs text-slate-200 whitespace-pre-line leading-relaxed">${osEsc(d.ai_brief.text)}</div></div>` : ""}
      <div class="glass rounded-xl p-3.5 chart-card"><div class="text-xs font-extrabold text-white mb-2">📈 Historical Net Mood &amp; Volume Timeline</div><div class="h-48"><canvas id="osMemChart"></canvas></div></div>
      <div class="grid grid-cols-1 lg:grid-cols-2 gap-3">
        <div class="glass rounded-xl p-3.5 space-y-2"><div class="text-xs font-extrabold text-cyan-300">🕰️ Similar Historical Incidents</div>${simHtml}</div>
        <div class="glass rounded-xl p-3.5 space-y-1"><div class="text-xs font-extrabold text-amber-300 mb-1">🔁 Recurring Political Narratives</div>${recHtml}</div>
      </div>
    </div>`;

    destroyChart("memory");
    const cv = document.getElementById("osMemChart");
    const tl = d.timeline || [];
    if (cv && window.Chart && tl.length) {
      _osCharts.memory = new Chart(cv.getContext("2d"), {
        type: "line",
        data: {
          labels: tl.map(x => x.date),
          datasets: [
            { label: "Total Volume", data: tl.map(x => x.total), borderColor: "#38bdf8", backgroundColor: "rgba(56,189,248,0.15)", fill: true, tension: 0.25 },
            { label: "Net Mood", data: tl.map(x => x.net_mood), borderColor: "#e879f9", backgroundColor: "transparent", tension: 0.25 },
          ],
        },
        options: {
          responsive: true, maintainAspectRatio: false, animation: false,
          plugins: { legend: { labels: { color: "#cbd5e1", font: { size: 10 } } } },
          scales: { x: { ticks: { color: "#94a3b8", font: { size: 10 }, maxTicksLimit: 10 } }, y: { ticks: { color: "#94a3b8", font: { size: 10 } } } },
        },
      });
    }
  }

  // ---- M9: SOURCE RELIABILITY & 3-AXIS CONFIDENCE ----
  async function renderM9Reliability(host, opts) {
    const q = opts.q || "";
    const d = await osApi(`/api/intel-os/reliability?q=${encodeURIComponent(q)}&page_size=35`);
    const ep = d.epistemic_breakdown || {};
    const rows = (d.sources || []).map(s => {
      const sr = s.source_reliability || {}, ec = s.evidence_confidence || {}, dc = s.data_coverage || {};
      const admBtn = osIsAdmin() ? `<button type="button" data-os-review-src="${osEsc(s.source_key)}" data-os-review-score="${sr.score || 60}" class="px-2 py-0.5 rounded bg-amber-500/20 border border-amber-400/50 text-amber-200 text-[10px] font-bold">Review</button>` : "—";
      return `<tr class="hover:bg-slate-800/45">
        <td class="py-2 px-2"><div class="font-bold text-white">${osEsc(s.source_name)}</div><div class="text-[10px] text-slate-400">${osEsc(s.authenticity)} ${s.overridden_by ? `· <span class="text-amber-300">Admin Reviewed</span>` : ""}</div></td>
        <td class="py-2 px-2 text-center font-bold text-emerald-300">${osEsc(sr.level)} (${sr.score})</td>
        <td class="py-2 px-2 text-center font-bold text-sky-300">${osEsc(ec.level)} (${ec.score})</td>
        <td class="py-2 px-2 text-center font-bold text-violet-300">${osEsc(dc.level)} (${dc.score})</td>
        <td class="py-2 px-2 text-right">${s.records_72h}</td>
        <td class="py-2 px-2 text-right">${admBtn}</td>
      </tr>`;
    }).join("") || '<tr><td colspan="6" class="py-6 text-center text-slate-400">No sources evaluated yet.</td></tr>';

    host.innerHTML = `<div class="space-y-3">
      ${renderGuardrailBanner(d.policy_note)}
      <div class="grid grid-cols-2 sm:grid-cols-4 gap-2 text-center">
        <div class="glass rounded-xl p-2"><div class="text-[10px] text-emerald-400 font-bold">CONFIRMED FACTS</div><div class="text-lg font-black text-white">${ep.CONFIRMED_FACT || 0}</div></div>
        <div class="glass rounded-xl p-2"><div class="text-[10px] text-sky-300 font-bold">REPORTED CLAIMS</div><div class="text-lg font-black text-white">${ep.REPORTED_CLAIM || 0}</div></div>
        <div class="glass rounded-xl p-2"><div class="text-[10px] text-amber-300 font-bold">ALLEGATIONS</div><div class="text-lg font-black text-white">${ep.ALLEGATION || 0}</div></div>
        <div class="glass rounded-xl p-2"><div class="text-[10px] text-violet-300 font-bold">AI INTERPRETATIONS</div><div class="text-lg font-black text-white">${ep.AI_INTERPRETATION || 0}</div></div>
      </div>
      <div class="glass rounded-xl p-3 flex items-center gap-2 text-xs">
        <input id="osM9Q" value="${osEsc(q)}" placeholder="Filter source, domain, handle..." class="bg-slate-950 border border-slate-700 rounded-lg px-2.5 py-1 text-xs text-white w-60" />
        <button type="button" data-os-act="m9_filter" class="px-3 py-1 rounded-lg bg-cyan-600 text-white font-bold">Search</button>
      </div>
      <div class="glass rounded-xl p-3.5 overflow-x-auto">
        <table class="w-full text-left text-[11px]">
          <thead class="border-b border-slate-700 text-slate-400"><tr><th class="py-1.5 px-2">Source &amp; Authenticity</th><th class="py-1.5 px-2 text-center">1. Source Reliability</th><th class="py-1.5 px-2 text-center">2. Evidence Confidence</th><th class="py-1.5 px-2 text-center">3. Data Coverage</th><th class="py-1.5 px-2 text-right">72h Vol</th><th class="py-1.5 px-2 text-right">Admin</th></tr></thead>
          <tbody class="divide-y divide-slate-800/80">${rows}</tbody>
        </table>
      </div>
    </div>`;
  }

  // ---- M10: AUTONOMOUS INTELLIGENCE ALERTS ----
  async function renderM10Alerts(host, opts) {
    const lvl = opts.level || "", rev = opts.reviewed || "";
    const d = await osApi(`/api/intel-os/alerts?level=${encodeURIComponent(lvl)}&reviewed=${encodeURIComponent(rev)}`);
    updateUnreadBadge(d.unread_count || 0);
    const prefs = d.user_preferences || {};
    const lvlCls = l => l === "CRITICAL" ? "bg-red-600 text-white" : (l === "HIGH" ? "bg-orange-500 text-slate-950" : (l === "MEDIUM" ? "bg-amber-400 text-slate-950" : "bg-sky-600/40 text-sky-200"));

    const cards = (d.alerts || []).map(a => {
      const evs = (a.evidence || []).slice(0, 3).map(e => {
        const u = osSafeUrl(e.url);
        return `<div class="text-[11px] text-slate-300 flex justify-between gap-2"><span class="truncate">[${osEsc(e.source)}] ${osEsc(e.author)}: ${osEsc(e.text)}</span>${u ? `<a href="${osEsc(u)}" target="_blank" rel="noopener noreferrer" class="text-cyan-400 shrink-0 font-bold">↗</a>` : ""}</div>`;
      }).join("");
      return `<div class="glass rounded-xl p-3.5 space-y-2 border ${a.reviewed ? "border-slate-800 opacity-75" : "border-rose-500/45"}">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex items-center gap-1.5">
            <span class="px-2 py-0.5 rounded font-black text-[10px] ${lvlCls(a.level)}">${osEsc(a.level)}</span>
            <span class="text-xs font-extrabold text-white">${osEsc(a.topic)} · 📍 ${osEsc(a.district)}</span>
            <span class="px-1.5 py-0.5 rounded bg-slate-800 text-slate-300 text-[10px]">Consolidated ${a.consolidated_posts || a.mentions_count} posts → 1 alert</span>
          </div>
          <div class="flex items-center gap-1.5">
            <button type="button" data-os-alert-brief="${osEsc(a.alert_id)}" class="px-2 py-0.5 rounded bg-violet-600/35 hover:bg-violet-600/55 border border-violet-400/50 text-violet-100 text-[10px] font-bold">✨ AI Brief</button>
            <button type="button" data-os-alert-rev="${osEsc(a.alert_id)}" data-os-rev-next="${a.reviewed ? "0" : "1"}" class="px-2 py-0.5 rounded ${a.reviewed ? "bg-slate-800 text-slate-300" : "bg-emerald-600/30 border border-emerald-400/50 text-emerald-200"} text-[10px] font-bold">${a.reviewed ? "✓ Reviewed" : "Mark Reviewed"}</button>
          </div>
        </div>
        <div class="text-xs text-slate-200">${osEsc(a.what_happened)}</div>
        ${a.ai_brief ? `<div class="p-2.5 rounded-lg bg-violet-950/35 border border-violet-500/40 text-[11px] text-violet-100 whitespace-pre-line">${osEsc(a.ai_brief)}</div>` : ""}
        <div class="space-y-1">${evs}</div>
        ${renderThreeAxisBadges(a.confidence)}
      </div>`;
    }).join("") || '<div class="glass rounded-xl p-8 text-center text-xs text-slate-400">No consolidated incident alerts yet. Click "Run 10-Stage Autonomous Scan" above.</div>';

    host.innerHTML = `<div class="space-y-3">
      <div class="glass rounded-xl p-3 flex flex-wrap items-center justify-between gap-2 text-xs">
        <div class="flex flex-wrap items-center gap-1.5">
          <button type="button" data-os-act="m10_run" class="px-3 py-1.5 rounded-lg bg-gradient-to-r from-rose-600 to-amber-600 text-white font-extrabold shadow">⚡ Run 10-Stage Autonomous Pipeline</button>
          <select id="osM10Lvl" class="bg-slate-900 border border-slate-700 rounded-lg px-2 py-1 text-xs text-slate-200">
            <option value="">All Levels</option>
            <option value="CRITICAL" ${lvl === "CRITICAL" ? "selected" : ""}>CRITICAL</option>
            <option value="HIGH" ${lvl === "HIGH" ? "selected" : ""}>HIGH</option>
            <option value="MEDIUM" ${lvl === "MEDIUM" ? "selected" : ""}>MEDIUM</option>
            <option value="LOW" ${lvl === "LOW" ? "selected" : ""}>LOW</option>
          </select>
          <select id="osM10Rev" class="bg-slate-900 border border-slate-700 rounded-lg px-2 py-1 text-xs text-slate-200">
            <option value="">All Status</option>
            <option value="unreviewed" ${rev === "unreviewed" ? "selected" : ""}>Unreviewed Only</option>
            <option value="reviewed" ${rev === "reviewed" ? "selected" : ""}>Reviewed Only</option>
          </select>
          <button type="button" data-os-act="m10_filter" class="px-2.5 py-1 rounded-lg bg-cyan-600 text-white font-bold">Filter</button>
        </div>
        <div class="flex items-center gap-2">
          <span class="text-[11px] text-rose-300 font-bold">Unread: ${d.unread_count || 0}</span>
          <button type="button" data-os-export="alerts" class="px-2.5 py-1 rounded-lg bg-emerald-600/25 border border-emerald-500/45 text-emerald-200 font-bold">📥 CSV</button>
        </div>
      </div>
      <div class="glass rounded-xl p-3 border border-slate-700/80 flex flex-wrap items-center justify-between gap-2 text-xs">
        <div class="flex flex-wrap items-center gap-2">
          <span class="font-bold text-slate-300">Notification Prefs:</span>
          <select id="osPrefMinLvl" class="bg-slate-950 border border-slate-700 rounded px-2 py-0.5 text-[11px] text-slate-200">
            ${["LOW", "MEDIUM", "HIGH", "CRITICAL"].map(x => `<option value="${x}" ${prefs.min_level === x ? "selected" : ""}>Min: ${x}</option>`).join("")}
          </select>
          <label class="inline-flex items-center gap-1 text-[11px] text-slate-300"><input id="osPrefSound" type="checkbox" ${prefs.sound !== false ? "checked" : ""} /> Sound</label>
          <label class="inline-flex items-center gap-1 text-[11px] text-slate-300"><input id="osPrefPush" type="checkbox" ${prefs.desktop_push !== false ? "checked" : ""} /> Desktop Push</label>
        </div>
        <button type="button" data-os-act="m10_save_prefs" class="px-2.5 py-1 rounded-lg bg-slate-800 hover:bg-slate-700 border border-slate-600 text-sky-300 font-bold text-[11px]">Save Prefs</button>
      </div>
      <div class="space-y-3">${cards}</div>
    </div>`;
  }

  function updateUnreadBadge(n) {
    const b = document.getElementById("intelOsAlertBadge");
    if (!b) return;
    if (n > 0) {
      b.textContent = String(n);
      b.classList.remove("hidden");
    } else {
      b.classList.add("hidden");
    }
  }

  // ==========================================================================
  // SINGLE DELEGATED CLICK HANDLER (ZERO INLINE ONCLICK XSS RISK)
  // ==========================================================================
  document.addEventListener("click", async function (ev) {
    const tabBtn = ev.target.closest("[data-os-tab]");
    if (tabBtn) {
      loadModule(tabBtn.getAttribute("data-os-tab"), {});
      return;
    }
    const expBtn = ev.target.closest("[data-os-export]");
    if (expBtn) {
      downloadOsCsv(expBtn.getAttribute("data-os-export"));
      return;
    }
    const wrTf = ev.target.closest("[data-os-wr-tf]");
    if (wrTf) {
      loadModule("war-room", { timeframe: wrTf.getAttribute("data-os-wr-tf") });
      return;
    }
    const verBtn = ev.target.closest("[data-os-verify-id]");
    if (verBtn) {
      const cid = verBtn.getAttribute("data-os-verify-id");
      verBtn.disabled = true;
      verBtn.textContent = "Verifying...";
      try {
        await osApi("/api/intel-os/claims/verify", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ claim_id: cid, use_ai: true }),
        });
        osToast("Claim verification complete!", "emerald");
        loadModule("claims", {});
      } catch (e) {
        osToast("Verify failed: " + e.message, "amber");
        verBtn.disabled = false;
        verBtn.textContent = "⚖️ Verify with AI & Evidence";
      }
      return;
    }
    const revSrc = ev.target.closest("[data-os-review-src]");
    if (revSrc) {
      const sk = revSrc.getAttribute("data-os-review-src");
      const cur = revSrc.getAttribute("data-os-review-score") || "60";
      const val = prompt(`Admin Review for ${sk}\nEnter Source Reliability score (5-100):`, cur);
      if (val === null) return;
      const sc = parseInt(val, 10);
      if (isNaN(sc) || sc < 5 || sc > 100) return osToast("Enter a score between 5 and 100.", "amber");
      const auth = prompt("Authenticity classification (e.g. Official Source, Credible Media, Unverified):", "Admin Reviewed") || "Admin Reviewed";
      const notes = prompt("Review notes (optional):", "") || "";
      try {
        await osApi("/api/intel-os/reliability/override", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ source_key: sk, score: sc, authenticity: auth, notes }),
        });
        osToast("Source reliability review saved!", "emerald");
        loadModule("reliability", {});
      } catch (e) {
        osToast("Override failed: " + e.message, "amber");
      }
      return;
    }
    const revAl = ev.target.closest("[data-os-alert-rev]");
    if (revAl) {
      try {
        await osApi("/api/intel-os/alerts/review", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            alert_id: revAl.getAttribute("data-os-alert-rev"),
            reviewed: revAl.getAttribute("data-os-rev-next") === "1",
          }),
        });
        loadModule("alerts", {});
      } catch (e) { osToast("Review failed: " + e.message, "amber"); }
      return;
    }
    const brAl = ev.target.closest("[data-os-alert-brief]");
    if (brAl) {
      brAl.disabled = true; brAl.textContent = "Generating...";
      try {
        await osApi("/api/intel-os/alerts/brief", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ alert_id: brAl.getAttribute("data-os-alert-brief") }),
        });
        loadModule("alerts", {});
      } catch (e) {
        osToast("Brief failed: " + e.message, "amber");
        brAl.disabled = false; brAl.textContent = "✨ AI Brief";
      }
      return;
    }

    const actBtn = ev.target.closest("[data-os-act]");
    if (!actBtn) return;
    const act = actBtn.getAttribute("data-os-act");
    if (act === "m1_filter") {
      loadModule("narratives", {
        q: (document.getElementById("osM1Q") || {}).value || "",
        days: (document.getElementById("osM1Days") || {}).value || 7,
        sentiment: (document.getElementById("osM1Sent") || {}).value || "",
      });
    } else if (act === "m2_filter") {
      loadModule("war-room", {
        timeframe: (_osCache.warRoom && _osCache.warRoom.timeframe) || "24h",
        party: (document.getElementById("wrParty") || {}).value || "",
        leader: (document.getElementById("wrLeader") || {}).value || "",
        department: (document.getElementById("wrDept") || {}).value || "",
        district: (document.getElementById("wrDistrict") || {}).value || "",
        topic: (document.getElementById("wrTopic") || {}).value || "",
        source: (document.getElementById("wrSource") || {}).value || "",
        date: (document.getElementById("wrDate") || {}).value || "",
        sentiment: (document.getElementById("wrSent") || {}).value || "",
      });
    } else if (act === "m3_save_th") {
      try {
        await osApi("/api/intel-os/early-warning/thresholds", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            min_mentions: parseInt((document.getElementById("thMinM") || {}).value || "4", 10),
            zscore_medium: parseFloat((document.getElementById("thZMed") || {}).value || "1.6"),
            zscore_high: parseFloat((document.getElementById("thZHigh") || {}).value || "2.4"),
            zscore_critical: parseFloat((document.getElementById("thZCrit") || {}).value || "3.2"),
            min_cross_sources: parseInt((document.getElementById("thMinSrc") || {}).value || "2", 10),
          }),
        });
        osToast("Early Warning thresholds updated!", "emerald");
        loadModule("early-warning", {});
      } catch (e) { osToast("Save failed: " + e.message, "amber"); }
    } else if (act === "m4_filter") {
      loadModule("influencers", {
        q: (document.getElementById("osM4Q") || {}).value || "",
        platform: (document.getElementById("osM4Plat") || {}).value || "",
      });
    } else if (act === "m5_filter") {
      loadModule("ads", { q: (document.getElementById("osM5Q") || {}).value || "" });
    } else if (act === "m5_sync") {
      actBtn.disabled = true; actBtn.textContent = "Syncing...";
      try {
        const r = await osApi("/api/intel-os/ads/sync?force=true", { method: "POST" });
        osToast(`Ads synced: +${r.newly_archived || 0} new (${r.total_archived || 0} total).`, "emerald");
        loadModule("ads", {});
      } catch (e) { osToast("Sync failed: " + e.message, "amber"); }
    } else if (act === "m5_ingest") {
      const payload = {
        platform: (document.getElementById("adPlatIn") || {}).value || "Newspaper / E-Paper Ad",
        advertiser: ((document.getElementById("adAdvIn") || {}).value || "").trim(),
        image_url: ((document.getElementById("adImgUrlIn") || {}).value || "").trim(),
        source_url: ((document.getElementById("adSrcUrlIn") || {}).value || "").trim(),
        text: ((document.getElementById("adTextIn") || {}).value || "").trim(),
      };
      if (!payload.advertiser) return osToast("Please enter Advertiser name.", "amber");
      actBtn.disabled = true; actBtn.textContent = "Running OCR...";
      try {
        await osApi("/api/intel-os/ads/ingest", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        osToast("Political Ad archived & linked to Narrative Engine!", "emerald");
        loadModule("ads", {});
      } catch (e) {
        osToast("Ad ingest failed: " + e.message, "amber");
        actBtn.disabled = false; actBtn.textContent = "🔍 Extract OCR & Archive";
      }
    } else if (act === "m6_submit") {
      const txt = ((document.getElementById("clmTextIn") || {}).value || "").trim();
      const spk = ((document.getElementById("clmSpeakerIn") || {}).value || "").trim() || "Public Statement";
      if (txt.length < 12) return osToast("Enter at least 12 characters for the claim.", "amber");
      actBtn.disabled = true; actBtn.textContent = "Verifying...";
      try {
        await osApi("/api/intel-os/claims/verify", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ claim_text: txt, speaker: spk, use_ai: true }),
        });
        osToast("Claim verified & archived!", "emerald");
        loadModule("claims", {});
      } catch (e) {
        osToast("Verify failed: " + e.message, "amber");
        actBtn.disabled = false; actBtn.textContent = "⚖️ Verify Claim";
      }
    } else if (act === "m6_filter") {
      loadModule("claims", { q: (document.getElementById("osM6Q") || {}).value || "" });
    } else if (act === "m7_filter") {
      loadModule("schemes", {
        category: (document.getElementById("osM7Cat") || {}).value || "",
        district: (document.getElementById("osM7Dist") || {}).value || "",
        q: (document.getElementById("osM7Q") || {}).value || "",
      });
    } else if (act === "m8_search") {
      loadModule("memory", { q: (document.getElementById("osM8Q") || {}).value || "", ai_brief: false });
    } else if (act === "m8_ai_brief") {
      loadModule("memory", { q: (document.getElementById("osM8Q") || {}).value || "", ai_brief: true });
    } else if (act === "m9_filter") {
      loadModule("reliability", { q: (document.getElementById("osM9Q") || {}).value || "" });
    } else if (act === "m10_run") {
      actBtn.disabled = true; actBtn.textContent = "Running Pipeline...";
      try {
        const r = await osApi("/api/intel-os/alerts/run", { method: "POST" });
        osToast(`10-Stage Pipeline complete (${r.active_warnings || 0} consolidated alerts).`, "emerald");
        loadModule("alerts", {});
      } catch (e) { osToast("Pipeline failed: " + e.message, "amber"); }
    } else if (act === "m10_filter") {
      loadModule("alerts", {
        level: (document.getElementById("osM10Lvl") || {}).value || "",
        reviewed: (document.getElementById("osM10Rev") || {}).value || "",
      });
    } else if (act === "m10_save_prefs") {
      try {
        await osApi("/api/intel-os/alerts/preferences", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            min_level: (document.getElementById("osPrefMinLvl") || {}).value || "MEDIUM",
            sound: Boolean((document.getElementById("osPrefSound") || {}).checked),
            desktop_push: Boolean((document.getElementById("osPrefPush") || {}).checked),
          }),
        });
        osToast("Alert preferences saved!", "emerald");
      } catch (e) { osToast("Save failed: " + e.message, "amber"); }
    }
  });

  // Expose entry point for CIU WATCH main tab switcher
  window.openIntelOsHub = function (initialMod) {
    loadModule(initialMod || _activeMod, {});
  };

  // Gentle unread alert badge poll (ZERO requests if POLITICAL_INTEL or OS_ALERTS is hidden for this user!)
  setTimeout(async function pollOsBadge() {
    try {
      if (osToken() && !document.hidden && window._isTabVisReady && !osIsHidden("POLITICAL_INTEL") && !osIsHidden("OS_ALERTS")) {
        const ov = await osApi("/api/intel-os/overview");
        updateUnreadBadge(ov.unread_alerts || 0);
      } else {
        updateUnreadBadge(0);
      }
    } catch (_) {}
    setTimeout(pollOsBadge, 120000);
  }, 4500);
})();
