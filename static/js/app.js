/* ============================================================
   Rule-Based Multi-Cluster Orchestrator — read-only trace viewer
   Trazabilidad (acciones/alertas, con el porqué en sub-fila) y Latido, ambos
   con filtro por rango de fechas + selector de tamaño (20/50/100) + paginación.
   Resumen agrupado por SITUACIÓN (misma firma afectado->reglas); click en una
   fila lleva a Acciones/Latidos con ese periodo exacto (filtros con hora).

   DOS MODOS, gobernados por auto.loop_enabled (lo publica /api/state):
   - loop_enabled=false (visor): foto estática — los datos cargan al entrar y al
     pulsar Buscar. Para ANALIZAR periodos pasados.
   - loop_enabled=true (bucle activo): EN DIRECTO — la vista sigue el día en
     curso y se refresca sola cada ciclo (en silencio, sin overlay). Cualquier
     navegación (Buscar, paginar, click en un episodio) PAUSA el directo para
     no pisar lo que estás mirando; "Volver al directo" lo reactiva.
   ============================================================ */

"use strict";

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

const EXPANDED = new Set();                        // claves de filas "porqué" abiertas

/* Overlay de carga (contador: soporta varias cargas en paralelo) */
let LOADING = 0;
function loadStart() {
  LOADING += 1;
  if (LOADING === 1) $("#loading-overlay").hidden = false;
}
function loadEnd() {
  LOADING = Math.max(0, LOADING - 1);
  if (LOADING === 0) $("#loading-overlay").hidden = true;
}
const PAGE = { hb: 1, act: 1, al: 1, sum: 1 };     // página actual por lista
const SIG = { hb: null, act: null, al: null, sum: null };
let DATES_INIT = false;

/* Modo EN DIRECTO: activo solo si el bucle corre (auto.loop_enabled=true).
   following=true -> la vista está "pegada" a hoy/página 1 y se refresca sola;
   navegar lo pone a false (pausa) sin parar los timers (el pulso de estado
   de la cabecera sigue vivo también en pausa). */
const LIVE = { enabled: false, following: false, ms: 10000, busy: false, timer: null, stateTimer: null };

/* ---------------- helpers ---------------- */

function toast(message, isError = false) {
  const el = $("#toast");
  el.textContent = message;
  el.classList.toggle("error", isError);
  el.hidden = false;
  clearTimeout(el._timer);
  el._timer = setTimeout(() => { el.hidden = true; }, 3500);
}

async function api(path) {
  const response = await fetch(path, { headers: { "Content-Type": "application/json" } });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error((data && data.error) || `HTTP ${response.status}`);
  return data;
}

function fmtValue(value) {
  if (value === null || value === undefined || value === "") return "—";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "number") return Number.isInteger(value) ? String(value) : value.toFixed(3);
  return String(value);
}

function fmtTimestamp(ts) { return (ts || "").replace("T", " ").slice(0, 19); }

function escapeHtml(text) {
  return String(text)
    .replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;").replaceAll("'", "&#39;");
}

function todayLocal() {
  const d = new Date();
  const p = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}`;
}

function setupTabs(containerSel) {
  $$(containerSel + " .tab").forEach((tab) => {
    tab.addEventListener("click", () => {
      const card = tab.closest(".card");
      card.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
      card.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
      tab.classList.add("active");
      card.querySelector("#" + tab.dataset.tab).classList.add("active");
    });
  });
}

function matchedEv(evidence) { return (evidence || []).filter((e) => e && e.matched !== false); }

/* Query string común: from, to, page, page_size */
function qs(fromSel, toSel, sizeSel, page) {
  const p = new URLSearchParams();
  const from = $(fromSel).value, to = $(toSel).value;
  if (from) p.set("from", from);
  if (to) p.set("to", to);
  p.set("page", page);
  p.set("page_size", $(sizeSel).value);
  return p.toString();
}

/* Paginador: ‹ Anterior | Página X de Y · N total | Siguiente › */
function pagerHtml(env, kind) {
  return `<div class="pager" data-kind="${kind}">
    <button class="btn btn-ghost" data-page="${env.page - 1}" ${env.page <= 1 ? "disabled" : ""}>‹ Anterior</button>
    <span class="muted">Página ${env.page} de ${env.total_pages} · ${env.total} en total</span>
    <button class="btn btn-ghost" data-page="${env.page + 1}" ${env.page >= env.total_pages ? "disabled" : ""}>Siguiente ›</button>
  </div>`;
}

/* El PORQUÉ, a todo el ancho (sub-fila con colspan). */
function evidenceBox(evidence) {
  const ev = matchedEv(evidence);
  if (!ev.length) return `<div class="ev-box"><span class="muted">Sin evidencia registrada.</span></div>`;
  return `<div class="ev-box">
    <div class="ev-title">Métricas que dispararon la decisión</div>
    <table class="ev-table">
      <thead><tr><th>Métrica</th><th class="num">Valor real</th><th>Operador</th><th class="num">Umbral</th></tr></thead>
      <tbody>${ev.map((e) => `
        <tr>
          <td class="metric-name">${escapeHtml(e.metric || e.metric_ref || "")}</td>
          <td class="num">${escapeHtml(fmtValue(e.actual_value))}</td>
          <td>${escapeHtml(e.operator || "")}</td>
          <td class="num">${escapeHtml(fmtValue(e.expected_value))}</td>
        </tr>`).join("")}
      </tbody>
    </table>
  </div>`;
}

function evKey(e) {
  return (e.timestamp || "") + "|" + (e.rule_id || "") + "|" + ((e.action || {}).type || e.action_type || "");
}

function logRowsHtml(entries, cols, renderMain) {
  // Separador de CICLO: las entradas de un mismo ciclo se escriben en <3s;
  // un salto mayor entre filas consecutivas marca el cambio de ciclo.
  let prevT = null;
  return entries.map((e) => {
    const k = evKey(e);
    const open = EXPANDED.has(k);
    const nEv = matchedEv(e.evidence).length;
    const why = nEv
      ? `<span class="why-toggle">${open ? "▾" : "▸"} ${nEv} métrica(s)</span>`
      : `<span class="muted">—</span>`;
    const t = Date.parse(e.timestamp || "");
    const sep = (prevT !== null && Math.abs(prevT - t) > 3000) ? " cycle-sep" : "";
    prevT = t;
    return `<tr class="log-row${sep} ${open ? "open" : ""}" data-key="${escapeHtml(k)}">${renderMain(e, why)}</tr>
      <tr class="ev-row" data-key="${escapeHtml(k)}" ${open ? "" : "hidden"}>
        <td colspan="${cols}">${evidenceBox(e.evidence)}</td>
      </tr>`;
  }).join("");
}

/* Alterna la sub-fila "porqué" y recuerda el estado. */
function toggleWhy(row) {
  const evrow = row.nextElementSibling;
  if (!evrow || !evrow.classList.contains("ev-row")) return;
  const willOpen = evrow.hidden;
  evrow.hidden = !willOpen;
  row.classList.toggle("open", willOpen);
  if (willOpen) EXPANDED.add(row.dataset.key); else EXPANDED.delete(row.dataset.key);
  const t = row.querySelector(".why-toggle");
  if (t) t.textContent = (willOpen ? "▾" : "▸") + t.textContent.slice(1);
}

/* Click en una fila del Resumen -> Acciones + Latido con ESE periodo exacto. */
function gotoRange(start, end) {
  pauseLive();
  $("#tz-from").value = start;
  $("#tz-to").value = end;
  $("#hb-from").value = start;
  $("#hb-to").value = end;
  PAGE.sum = 1; PAGE.act = 1; PAGE.al = 1; PAGE.hb = 1;
  document.querySelector('#history-tabs .tab[data-tab="tab-history-actions"]').click();
  loadSummary(true); loadActions(true); loadAlerts(true); loadHeartbeat(true);
}

/* Delegación por panel: clic en fila -> toggle porqué (o navegar, en el Resumen);
   clic en paginador -> cambiar de página. */
function bindPanel(panelSel, kind, reload) {
  $(panelSel).addEventListener("click", (evt) => {
    const pageBtn = evt.target.closest(".pager button[data-page]");
    if (pageBtn && !pageBtn.disabled) {
      pauseLive();
      PAGE[kind] = parseInt(pageBtn.dataset.page, 10) || 1;
      reload(true);
      return;
    }
    const epRow = evt.target.closest(".ep-row");
    if (epRow) {
      gotoRange(epRow.dataset.start, epRow.dataset.end);
      return;
    }
    const row = evt.target.closest(".log-row");
    if (row) toggleWhy(row);
  });
}

/* ---------------- estado / pills ---------------- */

async function loadState() {
  try {
    const s = await api("/api/state");
    LIVE.enabled = !!s.loop_enabled;
    LIVE.ms = Math.max((s.interval_seconds || 10) * 1000, 5000);
    $("#pill-prometheus").textContent = `Prometheus: ${s.prometheus_url || "—"}`;
    const act = $("#pill-actuation");
    act.textContent = `Actuación: ${s.actuation_enabled ? "REAL" : "SOMBRA"}`;
    act.className = "pill " + (s.actuation_enabled ? "pill-bad" : "pill-ok");
    $("#pill-interval").textContent = `Interval: ${s.interval_seconds}s`;
    const loop = s.loop || {};
    const pl = $("#pill-loop");
    if (loop.running) {
      // Pulso del bucle: último ciclo (hace cuánto + duración + decisiones).
      const lc = loop.last_cycle || {};
      let pulse = "";
      const t = Date.parse(lc.timestamp || "");
      if (!Number.isNaN(t)) {
        const age = Math.max(0, Math.round((Date.now() - t) / 1000));
        pulse = ` · hace ${age}s · ${Math.round(lc.duration_ms || 0)}ms` +
                (lc.decision_count ? ` · ${lc.decision_count} decisión(es)` : "");
      }
      pl.textContent = `Bucle: ● ciclo #${loop.cycle || 0}${pulse}`;
      pl.className = "pill pill-ok";
    } else if (s.loop_enabled === false) {
      pl.textContent = "Bucle: ○ desactivado (solo visor)";
      pl.className = "pill";
    } else {
      pl.textContent = "Bucle: ○ detenido";
      pl.className = "pill";
    }
  } catch (err) {
    $("#pill-loop").textContent = "Bucle: error al leer estado";
  }
}

/* ---------------- modo EN DIRECTO ---------------- */

function setLivePill() {
  const pill = $("#pill-live"), btn = $("#btn-live");
  if (!LIVE.enabled) { pill.hidden = true; btn.hidden = true; return; }
  pill.hidden = false;
  if (LIVE.following) {
    pill.textContent = "● EN DIRECTO";
    pill.className = "pill live-on";
    btn.hidden = true;
  } else {
    pill.textContent = "⏸ EN PAUSA";
    pill.className = "pill live-paused";
    btn.hidden = false;
  }
}

/* Navegar pausa el directo (no pisa lo que estás mirando). Los timers siguen:
   el pulso de estado continúa y "Volver al directo" reengancha. */
function pauseLive() {
  if (!LIVE.enabled || !LIVE.following) return;
  LIVE.following = false;
  setLivePill();
}

/* Vuelve a hoy (página 1 en todo) y reactiva el seguimiento. */
function resumeLive() {
  if (!LIVE.enabled) return;
  const today = todayLocal();
  $("#tz-from").value = dayStart(today);
  $("#tz-to").value = dayEnd(today);
  $("#hb-from").value = dayStart(today);
  $("#hb-to").value = dayEnd(today);
  PAGE.sum = 1; PAGE.act = 1; PAGE.al = 1; PAGE.hb = 1;
  LIVE.following = true;
  setLivePill();
  loadSummary(true); loadActions(true); loadAlerts(true); loadHeartbeat(true);
}

function activeHistoryLoader() {
  const active = $("#history-tabs .tab.active");
  const id = active ? active.dataset.tab : "tab-history-summary";
  return {
    "tab-history-summary": loadSummary,
    "tab-history-actions": loadActions,
    "tab-history-alerts": loadAlerts,
  }[id] || loadSummary;
}

/* Un tick del directo: refresca EN SILENCIO (sin overlay) la pestaña activa de
   trazabilidad + el latido, re-anclando los filtros a hoy (cubre el cambio de
   día a medianoche). Se salta el tick si la pestaña del navegador está oculta,
   si hay una carga manual en curso o si el tick anterior no terminó. */
async function liveTick() {
  if (!LIVE.enabled || !LIVE.following || document.hidden || LIVE.busy || LOADING > 0) return;
  LIVE.busy = true;
  try {
    const today = todayLocal();
    $("#tz-from").value = dayStart(today);
    $("#tz-to").value = dayEnd(today);
    $("#hb-from").value = dayStart(today);
    $("#hb-to").value = dayEnd(today);
    await Promise.all([activeHistoryLoader()(false, true), loadHeartbeat(false, true)]);
  } catch (err) {
    /* el siguiente tick reintenta; los paneles ya muestran su propio error */
  } finally {
    LIVE.busy = false;
  }
}

/* ---------------- resumen (episodios) ---------------- */

function tgtName(t) {
  return { client: "Client", target: "Target", edge: "Edge", fog: "Fog", cloud: "Cloud" }[t] || t;
}

/* Color por familia de regla: A=entorno (ámbar), B=salud (rojo), E/C/D/H=info, G=neutro */
function ruleClass(ruleId) {
  const fam = (ruleId || "")[0];
  return { A: "warn", B: "bad", C: "info", D: "info", E: "info", G: "neutral", H: "info" }[fam] || "neutral";
}

function fmtDuration(seconds) {
  if (seconds >= 7200) return `${(seconds / 3600).toFixed(1)} h`;
  if (seconds >= 120) return `${(seconds / 60).toFixed(1)} min`;
  return `${Math.round(seconds)} s`;
}

async function loadSummary(force = false, silent = false) {
  const panel = $("#tab-history-summary");
  if (!silent) loadStart();
  try {
    const env = await api("/api/summary?" + qs("#tz-from", "#tz-to", "#tz-size", PAGE.sum));
    PAGE.sum = env.page;
    const s = JSON.stringify([env.page, env.page_size, env.total, (env.items[0] || {}).end, $("#tz-from").value, $("#tz-to").value]);
    if (!force && s === SIG.sum) return;
    SIG.sum = s;
    if (!env.items.length) {
      panel.innerHTML = `<div class="empty">Sin episodios en este rango — periodo sano (ninguna regla disparó).</div>`;
      return;
    }
    let lastDay = null;
    const rows = env.items.map((ep) => {
      const dayRow = ep.date !== lastDay
        ? `<tr class="day-row"><td colspan="5">${escapeHtml(ep.date)}</td></tr>` : "";
      lastDay = ep.date;
      const targets = (ep.targets || []).map((t) => {
        const badges = (t.rules || []).map((r) =>
          `<span class="badge ${ruleClass(r)}" title="${escapeHtml(r)}">${escapeHtml(r.split("_")[0])}</span>`
        ).join(" ");
        return `<div class="ep-target"><span class="metric-name">${escapeHtml(tgtName(t.target))}</span> → ${badges}</div>`;
      }).join("");
      // Episodios multi-día: cada día muestra su segmento, con marcas de continuación.
      const from = ep.continues_from
        ? `<span class="badge neutral" title="Este episodio empezó un día anterior">⟵ viene</span> ` : "";
      const to = ep.continues_to
        ? ` <span class="badge neutral" title="Este episodio sigue al día siguiente">sigue ⟶</span>` : "";
      const isMultiDay = ep.continues_from || ep.continues_to;
      const totalNote = (isMultiDay && ep.episode_total_seconds > ep.duration_seconds)
        ? `<br><span class="muted" style="font-size:11px">episodio completo: ${escapeHtml(fmtDuration(ep.episode_total_seconds))}</span>` : "";
      return dayRow + `<tr class="log-row ep-row" data-start="${escapeHtml(ep.start.slice(0, 19))}"
            data-end="${escapeHtml(ep.end.slice(0, 19))}"
            title="Click: ver las Acciones y Latidos de este periodo exacto">
          <td class="muted">${from}${escapeHtml(ep.start.slice(11, 19))} – ${escapeHtml(ep.end.slice(11, 19))}${to}</td>
          <td class="num">${escapeHtml(fmtDuration(ep.duration_seconds))}${totalNote}</td>
          <td class="num">×${escapeHtml(ep.cycles)}</td>
          <td>${targets}</td>
          <td class="muted">${escapeHtml(ep.actions_executed)} exec · ${escapeHtml(ep.actions_blocked)} bloq</td>
        </tr>`;
    }).join("");
    panel.innerHTML = `
      <div class="table-wrap"><table>
        <thead><tr>
          <th>Episodio</th><th class="num">Duración</th><th class="num">Ciclos</th>
          <th>Afectado → reglas</th><th>Acciones</th>
        </tr></thead>
        <tbody>${rows}</tbody>
      </table></div>
      ${pagerHtml(env, "sum")}`;
  } catch (err) {
    panel.innerHTML = `<div class="empty">Error: ${escapeHtml(err.message)}</div>`;
  } finally {
    if (!silent) loadEnd();
  }
}

/* ---------------- acciones / alertas ---------------- */

function actionBadge(r) {
  r = r || {};
  if (r.blocked) return `<span class="badge warn">BLOQUEADA</span>`;
  if (!r.executed) return r.success ? `<span class="badge neutral">DRY-RUN</span>` : `<span class="badge bad">NO EJECUTADA</span>`;
  return r.success ? `<span class="badge ok">ÉXITO</span>` : `<span class="badge bad">FALLO</span>`;
}

async function loadActions(force = false, silent = false) {
  const panel = $("#tab-history-actions");
  if (!silent) loadStart();
  try {
    const env = await api("/api/logs/actions?" + qs("#tz-from", "#tz-to", "#tz-size", PAGE.act));
    PAGE.act = env.page;
    const s = JSON.stringify([env.page, env.page_size, env.total, (env.items[0] || {}).timestamp, $("#tz-from").value, $("#tz-to").value]);
    if (!force && s === SIG.act) return;   // sin cambios -> no re-render (no colapsa el porqué)
    SIG.act = s;
    if (!env.items.length) { panel.innerHTML = `<div class="empty">No hay acciones en este rango.</div>`; return; }
    const cols = 7;
    panel.innerHTML = `
      <div class="table-wrap"><table class="log-table">
        <thead><tr>
          <th>Timestamp</th><th>Regla</th><th>Objetivo</th><th>Acción</th>
          <th>Resultado</th><th>Por qué</th><th>Mensaje</th>
        </tr></thead>
        <tbody>
          ${logRowsHtml(env.items, cols, (e, why) => {
            const r = e.result || {};
            const target = e.workload_id || e.cluster_id || "global";
            return `
              <td class="muted">${escapeHtml(fmtTimestamp(e.timestamp))}</td>
              <td class="metric-name">${escapeHtml(e.rule_id || "")}</td>
              <td class="metric-name">${escapeHtml(target)}</td>
              <td>${escapeHtml((e.action || {}).type || r.action_type || "")}</td>
              <td>${actionBadge(r)}</td>
              <td class="why-cell">${why}</td>
              <td class="muted">${escapeHtml(r.message || "")}</td>`;
          })}
        </tbody>
      </table></div>
      ${pagerHtml(env, "act")}`;
  } catch (err) {
    panel.innerHTML = `<div class="empty">Error: ${escapeHtml(err.message)}</div>`;
  } finally {
    if (!silent) loadEnd();
  }
}

async function loadAlerts(force = false, silent = false) {
  const panel = $("#tab-history-alerts");
  if (!silent) loadStart();
  try {
    const env = await api("/api/logs/alerts?" + qs("#tz-from", "#tz-to", "#tz-size", PAGE.al));
    PAGE.al = env.page;
    const s = JSON.stringify([env.page, env.page_size, env.total, (env.items[0] || {}).timestamp, $("#tz-from").value, $("#tz-to").value]);
    if (!force && s === SIG.al) return;
    SIG.al = s;
    if (!env.items.length) { panel.innerHTML = `<div class="empty">No hay alertas en este rango.</div>`; return; }
    const cols = 6;
    panel.innerHTML = `
      <div class="table-wrap"><table class="log-table">
        <thead><tr>
          <th>Timestamp</th><th>Severidad</th><th>Familia</th><th>Objetivo</th><th>Motivo</th><th>Por qué</th>
        </tr></thead>
        <tbody>
          ${logRowsHtml(env.items, cols, (e) => {
            const sevClass = { critical: "bad", warning: "warn", info: "info" }[e.severity] || "neutral";
            const target = e.workload_id || e.cluster_id || "global";
            const nEv = matchedEv(e.evidence).length;
            const open = EXPANDED.has(evKey(e));
            const why = nEv ? `<span class="why-toggle">${open ? "▾" : "▸"} ${nEv} métrica(s)</span>` : `<span class="muted">—</span>`;
            return `
              <td class="muted">${escapeHtml(fmtTimestamp(e.timestamp))}</td>
              <td><span class="badge ${sevClass}">${escapeHtml((e.severity || "?").toUpperCase())}</span></td>
              <td>${escapeHtml(e.family || "")}</td>
              <td class="metric-name">${escapeHtml(target)}</td>
              <td class="muted">${escapeHtml(e.reason || "")}</td>
              <td class="why-cell">${why}</td>`;
          })}
        </tbody>
      </table></div>
      ${pagerHtml(env, "al")}`;
  } catch (err) {
    panel.innerHTML = `<div class="empty">Error: ${escapeHtml(err.message)}</div>`;
  } finally {
    if (!silent) loadEnd();
  }
}

/* ---------------- latido ---------------- */

async function loadHeartbeat(force = false, silent = false) {
  const panel = $("#heartbeat-panel");
  if (!silent) loadStart();
  const meta = $("#heartbeat-meta");
  try {
    const env = await api("/api/heartbeat?" + qs("#hb-from", "#hb-to", "#hb-size", PAGE.hb));
    PAGE.hb = env.page;
    const s = JSON.stringify([env.page, env.page_size, env.total, (env.items[0] || {}).timestamp, $("#hb-from").value, $("#hb-to").value]);
    if (!force && s === SIG.hb) return;
    SIG.hb = s;
    meta.textContent = `${env.total} ciclo(s) en el rango`;
    if (!env.items.length) { panel.innerHTML = `<div class="empty">No hay latidos en este rango.</div>`; return; }
    panel.innerHTML = `
      <div class="table-wrap"><table>
        <thead><tr>
          <th>Hora</th><th class="num">Ciclo</th><th>Decisiones</th>
          <th class="num">Exec</th><th class="num">Bloq</th><th class="num">Duración</th><th>Estado</th>
        </tr></thead>
        <tbody>
          ${env.items.map((c) => {
            const rules = c.rule_ids || [];
            const decCell = c.decision_count
              ? `<span class="badge grad">${c.decision_count}</span> ${escapeHtml(rules.join(", "))}`
              : `<span class="muted">0</span>`;
            let state;
            if (c.error) state = `<span class="badge bad">ERROR</span>`;
            else if (c.actions_executed) state = `<span class="badge ok">actuó</span>`;
            else if (c.actions_blocked) state = `<span class="badge warn">bloqueada</span>`;
            else state = `<span class="badge neutral">sano</span>`;
            return `<tr>
              <td class="muted">${escapeHtml(fmtTimestamp(c.timestamp))}</td>
              <td class="num">${escapeHtml(c.cycle)}</td>
              <td>${decCell}</td>
              <td class="num">${escapeHtml(c.actions_executed || 0)}</td>
              <td class="num">${escapeHtml(c.actions_blocked || 0)}</td>
              <td class="num">${escapeHtml(fmtValue(c.duration_ms))} ms</td>
              <td>${state}</td>
            </tr>`;
          }).join("")}
        </tbody>
      </table></div>
      ${pagerHtml(env, "hb")}`;
  } catch (err) {
    panel.innerHTML = `<div class="empty">Error: ${escapeHtml(err.message)}</div>`;
  } finally {
    if (!silent) loadEnd();
  }
}

/* Cambio de filtro de trazabilidad -> vuelta a página 1 y recarga. */
function reloadTraza() {
  PAGE.sum = 1; PAGE.act = 1; PAGE.al = 1;
  loadSummary(true); loadActions(true); loadAlerts(true);
}

/* ---------------- init ----------------
   Flujo: seleccionar periodo -> leer el Resumen -> click en una situación para
   navegar a sus Acciones/Latidos. Los datos cargan al entrar y al cambiar
   filtros; sin auto-refresco (los logs se ANALIZAN, no se "siguen" en vivo). */

function dayStart(d) { return d + "T00:00:00"; }
function dayEnd(d) { return d + "T23:59:59"; }

document.addEventListener("DOMContentLoaded", () => {
  const today = todayLocal();
  $("#tz-from").value = dayStart(today);
  $("#tz-to").value = dayEnd(today);
  $("#hb-from").value = dayStart(today);
  $("#hb-to").value = dayEnd(today);

  setupTabs("#history-tabs");
  bindPanel("#tab-history-summary", "sum", loadSummary);
  bindPanel("#tab-history-actions", "act", loadActions);
  bindPanel("#tab-history-alerts", "al", loadAlerts);
  bindPanel("#heartbeat-panel", "hb", loadHeartbeat);

  // El rango de fechas SOLO se aplica al pulsar Buscar (cambiar los inputs no
  // dispara nada). El tamaño de página sí se aplica al momento (y no pausa el
  // directo: sigues en hoy/página 1). Buscar y paginar SÍ pausan el directo.
  $("#btn-tz-search").addEventListener("click", () => { pauseLive(); reloadTraza(); });
  $("#btn-hb-search").addEventListener("click", () => { pauseLive(); PAGE.hb = 1; loadHeartbeat(true); });
  $("#tz-size").addEventListener("change", reloadTraza);
  $("#hb-size").addEventListener("change", () => { PAGE.hb = 1; loadHeartbeat(true); });
  $("#btn-live").addEventListener("click", resumeLive);

  loadSummary(true);
  loadActions(true);
  loadAlerts(true);
  loadHeartbeat(true);

  // Con el bucle activo (/api/state -> loop_enabled), la web entra EN DIRECTO:
  // tick de datos cada ciclo + pulso de estado cada 5s (memoria, sin logs).
  // Con loop_enabled=false no se arranca ningún timer de datos: visor puro.
  loadState().then(() => {
    if (LIVE.enabled) {
      LIVE.following = true;
      LIVE.timer = setInterval(liveTick, LIVE.ms);
      LIVE.stateTimer = setInterval(loadState, 5000);
    }
    setLivePill();
  });
});
