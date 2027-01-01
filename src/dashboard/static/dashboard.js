"use strict";
// Read-only dashboard: polls the local API and redraws. No order is ever sent from here.

const state = { overview: null, trades: [], strategy: [], filter: "current", lastUpdate: null };
const $ = (id) => document.getElementById(id);
const nf = (d) => new Intl.NumberFormat("en-US", { minimumFractionDigits: d, maximumFractionDigits: d });
const fmt = (v, d = 2) => (v === null || v === undefined || Number.isNaN(v) ? "—" : nf(d).format(v));
const priceDigits = (p) => (p >= 1000 ? 1 : p >= 10 ? 2 : 4);
const fmtPrice = (p) => fmt(p, priceDigits(Math.abs(p || 0)));
const signed = (v, d = 2) => {
  if (v === null || v === undefined) return "—";
  const r = Number(v.toFixed(d));            // no "−0,00" for a tiny loss
  return (r > 0 ? "+" : r < 0 ? "−" : "") + nf(d).format(Math.abs(r));
};
const pnlClass = (v) => (v >= 0.005 ? "gain" : v <= -0.005 ? "loss" : "");
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const dateFmt = new Intl.DateTimeFormat("en-US", { day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit" });
const fmtDate = (v) => (v ? dateFmt.format(new Date(v)) : "—");
const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const STRAT_LABEL = { trend_breakout: "4h trend", lstm: "LSTM (legacy)", inconnue: "Unknown" };

function ago(iso) {
  if (!iso) return "never";
  const s = Math.max(0, (Date.now() - new Date(iso).getTime()) / 1000);
  if (s < 60) return `${Math.round(s)}s ago`;
  if (s < 3600) return `${Math.round(s / 60)} min ago`;
  if (s < 86400) return `${(s / 3600).toFixed(1)} h ago`;
  return `${Math.round(s / 86400)} d ago`;
}
function until(ms) {
  const s = Math.max(0, (ms - Date.now()) / 1000);
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60);
  return h ? `in ${h} h ${String(m).padStart(2, "0")} min` : `in ${m} min`;
}

// ------------------------------------------------------------------ data loading
async function getJSON(url) {
  const r = await fetch(url, { cache: "no-store" });
  if (!r.ok) throw new Error(`${url}: ${r.status}`);
  return r.json();
}
async function refreshFast() {
  try {
    const [overview, trades] = await Promise.all([getJSON("/api/overview"), getJSON("/api/trades")]);
    state.overview = overview; state.trades = trades; state.lastUpdate = new Date();
    renderAll();
  } catch (e) {
    showBanner(`Cannot reach the dashboard server (${esc(e.message)}).`);
  }
}
async function refreshStrategy() {
  try {
    const s = await getJSON("/api/strategy");
    if (!s.error) { state.strategy = s; renderSymbols(); renderTick(); }
  } catch (e) { /* shown by the next fast refresh if the server is down */ }
}

// ------------------------------------------------------------------ helpers on data
function currentStrategy() { return state.overview?.config?.strategy || "trend_breakout"; }
function filteredTrades() {
  return state.filter === "all" ? state.trades : state.trades.filter((t) => t.strategy === currentStrategy());
}
function closedSorted(trades) {
  return trades.filter((t) => t.status === "closed" && t.pnl !== null)
    .sort((a, b) => new Date(a.closed || a.opened) - new Date(b.closed || b.opened));
}
function statsOf(closed) {
  const pnl = closed.map((t) => t.pnl);
  const wins = pnl.filter((v) => v > 0), losses = pnl.filter((v) => v <= 0);
  const sum = (a) => a.reduce((x, y) => x + y, 0);
  let peak = 0, cum = 0, maxDD = 0;
  for (const v of pnl) { cum += v; peak = Math.max(peak, cum); maxDD = Math.max(maxDD, peak - cum); }
  return {
    n: pnl.length, total: sum(pnl), winRate: pnl.length ? wins.length / pnl.length : null,
    avgWin: wins.length ? sum(wins) / wins.length : null, avgLoss: losses.length ? sum(losses) / losses.length : null,
    pf: losses.length && sum(losses) < 0 ? sum(wins) / -sum(losses) : null,
    best: pnl.length ? Math.max(...pnl) : null, worst: pnl.length ? Math.min(...pnl) : null, maxDD,
  };
}

// ------------------------------------------------------------------ rendering
function showBanner(html) { const b = $("banner"); b.innerHTML = html; b.hidden = !html; }

function renderAll() {
  const o = state.overview;
  if (!o) return;
  const net = $("network"), live = o.network === "live";
  net.textContent = live ? "⚠ LIVE ACCOUNT" : "Testnet";
  net.className = "badge " + (live ? "live" : "acc");
  net.hidden = false;
  $("sub").textContent = `${STRAT_LABEL[o.config.strategy] || o.config.strategy} · ${live ? "real money" : "paper money"}`;
  $("sub").title = `Database: ${o.database}`;
  renderTick();

  const problems = [];
  if (o.account_error) problems.push(`Cannot read the Binance account: ${esc(o.account_error)}`);
  if (o.health.halted) problems.push(`Drawdown guard triggered: ${fmt((o.guard?.drawdown || 0) * 100, 1)}% below the peak, the bot no longer opens positions. ` +
    `Open positions keep their stop. Resume after review: <code>python -m src.risk.resume --db ${esc(o.database)} --reason "..."</code>`);
  showBanner(problems.map((p) => `✕ ${p}`).join("<br>"));

  renderKpis(); renderHealth(); renderPositions(); renderResults(); renderFeeds();
  if (state.strategy.length) renderSymbols();
}

function renderTick() {
  const next = state.strategy.length ? Math.min(...state.strategy.map((s) => s.next_close_time)) + 1 : null;
  $("tick").innerHTML = state.strategy.map((s) => `<span>${esc(s.symbol.replace("USDT", ""))}<b>${fmtPrice(s.price)}</b></span>`).join("") +
    (next ? `<span>Next candle<b>${until(next)}</b></span>` : "") +
    (state.lastUpdate ? `<span>Updated<b>${state.lastUpdate.toLocaleTimeString("en-GB")}</b></span>` : "");
}

function kpi(label, value, sub = "", cls = "", extra = "", hero = false) {
  return `<div class="kpi${hero ? " hero" : ""}"><div class="label">${label}</div><div class="value ${cls}">${value}</div>` +
    (sub ? `<div class="sub">${sub}</div>` : "") + extra + `</div>`;
}

function renderKpis() {
  const o = state.overview, a = o.account || {}, c = o.config;
  const mine = closedSorted(state.trades.filter((t) => t.strategy === c.strategy));
  const all = closedSorted(state.trades);
  const st = statsOf(mine);
  // Drawdown guard (persistent, from the equity peak): tier, distance to the next threshold.
  const g = o.guard;
  let guardKpi;
  if (!g) {
    guardKpi = kpi("Drawdown guard", "–", "not evaluated yet (starts with the bot)");
  } else {
    const dd = g.drawdown || 0, used = Math.min(1, dd / g.halt_at);
    const tierTxt = g.halted ? "halted" : `${fmt((g.tier === "reduced" ? g.reduced_risk : g.risk) * 100, 1)}% risk`;
    const cut = `${fmt((g.reduce_at - dd) * g.peak)} USDT before risk is cut`, stop = `${fmt((g.halt_at - dd) * g.peak)} USDT before the bot halts`;
    const next = g.halted ? "resume command required" : g.tier === "reduced" ? stop : cut;
    guardKpi = kpi("Drawdown guard", `${dd > 0.0005 ? "−" : ""}${fmt(dd * 100, 1)}%<small>${tierTxt}</small>`, next, g.halted ? "loss" : "",
      `<div class="meter" role="meter" aria-label="Drawdown, full at the halt level" aria-valuenow="${Math.round(used * 100)}" aria-valuemin="0" aria-valuemax="100"
        title="From the ${fmt(g.peak)} USDT peak: ${fmt(g.reduced_risk * 100, 1)}% risk at −${fmt(g.reduce_at * 100, 0)}%, halt at −${fmt(g.halt_at * 100, 0)}%"><span style="width:${used * 100}%"></span></div>`);
  }
  const openRisk = (a.positions || []).reduce((s, p) => s + Math.min(0, p.pnl_at_stop ?? 0), 0);

  const naked = (a.positions || []).some((p) => p.stop === null);
  const riskKpi = naked ? kpi("Open risk", "No stop", "a position is unprotected", "loss")
    : o.account ? kpi("Open risk", `${fmt(Math.abs(openRisk))}<small>USDT</small>`, "if every stop is hit") : kpi("Open risk", "–", "account not readable");
  $("kpis").innerHTML = [
    kpi("Account balance", `${fmt(a.wallet)}<small>USDT</small>`, `Available: ${fmt(a.available)} USDT`, "", "", true),
    kpi("Unrealized PnL", signed(a.unrealized), `${(a.positions || []).length} open position(s)`, pnlClass(a.unrealized)),
    kpi("Realized PnL", signed(st.total), `${STRAT_LABEL[c.strategy] || c.strategy} · all: ${signed(statsOf(all).total)}`, pnlClass(st.total)),
    kpi("Closed trades", `${st.n}`, st.winRate === null ? "none yet" : `${fmt(st.winRate * 100, 0)}% winners`),
    riskKpi,
    guardKpi,
  ].join("");
}

function chip(level, label, detail) {
  const icon = { good: "✓", warning: "!", critical: "✕" }[level];
  return `<span class="chip"><span class="dot ${level}" aria-hidden="true">${icon}</span><span><b>${label}</b> ${detail}</span></span>`;
}
function ageLevel(iso, okSec, warnSec) {
  if (!iso) return "critical";
  const s = (Date.now() - new Date(iso).getTime()) / 1000;
  return s <= okSec ? "good" : s <= warnSec ? "warning" : "critical";
}
function renderHealth() {
  const h = state.overview.health;
  const candleIso = Object.values(h.candles).sort().pop();
  $("health").innerHTML = [
    chip(ageLevel(h.bot_last_log, 90, 600), "Bot", `last heartbeat ${ago(h.bot_last_log)}`),
    h.kafka === null ? "" : chip(h.kafka ? "good" : "critical", "Kafka", h.kafka ? "connected" : "unreachable"),
    chip(ageLevel(candleIso, 180, 900), "Candles", `last received ${ago(candleIso)}`),
    chip(ageLevel(h.last_eval, 4.5 * 3600, 9 * 3600), "Strategy", `last evaluation ${ago(h.last_eval)}`),
    (() => { const g = state.overview.guard; if (!g) return chip("warning", "Drawdown guard", "not evaluated yet");
      return g.halted ? chip("critical", "Drawdown guard", "HALTED - resume command required")
        : g.tier === "reduced" ? chip("warning", "Drawdown guard", `risk reduced to ${fmt(g.reduced_risk * 100, 1)}%`)
        : chip("good", "Drawdown guard", `normal, ${fmt(g.risk * 100, 1)}% risk`); })(),
  ].join("");
}

function renderPositions() {
  if (state.overview && !state.overview.account) {
    $("positions").innerHTML = `<div class="card muted">Positions cannot be read from Binance right now. Check them in the Binance app.</div>`;
    return;
  }
  const positions = state.overview?.account?.positions || [];
  if (!positions.length) {
    $("positions").innerHTML = `<div class="card muted">No open position. The bot is waiting for a breakout on a closed 4h candle.</div>`;
    return;
  }
  $("positions").innerHTML = positions.map((p) => {
    const covered = p.stops.filter((s) => s.bot).reduce((s, x) => s + x.qty, 0);
    const cover = p.stop === null ? `<span class="badge live">✕ No stop</span>`
      : covered + 1e-12 < p.qty ? `<span class="badge live">! Partial stop (${fmt(covered, 3)})</span>` : `<span class="badge up">✓ Stop covers all</span>`;
    const tile = (k, v, cls = "", sub = "") => `<div><span>${k}</span><b class="${cls}">${v}</b>${sub ? `<small>${sub}</small>` : ""}</div>`;
    const long = p.side === "long", pct = (p.mark / p.entry - 1) * (long ? 100 : -100);
    // where the price stands between the stop and the entry (the far end once in profit)
    let track = "";
    if (p.stop !== null) {
      const win = p.upnl > 0, far = win ? p.mark : p.entry, at = Math.max(0, Math.min(1, (p.mark - p.stop) / (far - p.stop || 1)));
      track = `<div class="track" role="img" aria-label="Price is ${fmt(Math.abs(p.mark / p.stop - 1) * 100, 2)}% away from the stop"><i class="${win ? "win" : ""}" style="width:${at * 100}%"></i><u style="left:${at * 100}%"></u></div>
        <div class="ends"><span>Stop ${fmtPrice(p.stop)}</span><span>${fmt(Math.abs(p.mark / p.stop - 1) * 100, 2)}% from the stop</span><span>${win ? "Now" : "Entry"} ${fmtPrice(far)}</span></div>`;
    }
    return `<div class="card"><h3><span>${esc(p.symbol)} <span class="badge ${long ? "up" : "down"}">${long ? "▲ Long" : "▼ Short"}</span></span>${cover}</h3>
      <div class="tiles big">${[
        tile("Unrealized PnL", signed(p.upnl), pnlClass(p.upnl), `${signed(pct)}% on price`),
        tile("Entry", fmtPrice(p.entry), "", `${fmt(p.qty, 3)} ${esc(p.symbol.replace("USDT", ""))}`),
        tile("Mark price", fmtPrice(p.mark)),
        tile("Stop", p.stop === null ? "—" : fmtPrice(p.stop)),
        tile("PnL at stop", p.pnl_at_stop === null ? "—" : signed(p.pnl_at_stop), pnlClass(p.pnl_at_stop), p.pnl_at_stop > 0 ? "profit locked in" : "risk still open"),
        tile("Exposure", fmt(p.notional), "", "USDT"),
      ].join("")}</div>${track}</div>`;
  }).join("");
}

function renderSymbols() {
  if (!state.strategy.length) return;
  const positions = state.overview?.account?.positions || [];
  const container = $("symbols");
  if (container.children.length !== state.strategy.length) {
    container.innerHTML = state.strategy.map((s) => `
      <article class="card" id="card-${s.symbol}">
        <h3><span data-role="title"></span><span class="badges" data-role="pills"></span></h3>
        <div class="price" data-role="price"></div>
        <div class="tiles" data-role="facts"></div>
        <div class="legend">
          <span><i class="sw-up"></i>Up candle</span><span><i class="sw-down"></i>Down candle</span>
          <span><i class="sw-ema"></i>EMA ${state.overview?.config?.params?.ema_len ?? 200}</span>
          <span><i class="sw-band"></i>Channel (${state.overview?.config?.params?.donchian ?? 20}-bar high / low)</span>
          <span><i class="sw-level"></i>Entry / stop</span>
        </div>
        <div class="chart-wrap"><canvas height="300" data-role="chart" role="img" aria-label="${s.symbol} 4h chart"></canvas>
          <div class="tooltip" data-role="tip" hidden></div></div>
      </article>`).join("");
  }
  for (const s of state.strategy) {
    const card = $(`card-${s.symbol}`);
    const pos = positions.find((p) => p.symbol === s.symbol);
    const up = s.regime === "up";
    const ema = state.overview?.config?.params?.ema_len ?? 200;
    card.querySelector('[data-role="title"]').textContent = s.symbol;
    card.querySelector('[data-role="price"]').innerHTML = `${fmtPrice(s.price)}<small>USDT · 4h candles</small>`;
    card.querySelector('[data-role="pills"]').innerHTML =
      `<span class="badge ${up ? "up" : "down"}">${up ? "▲ Above EMA: longs only" : "▼ Below EMA: shorts only"}</span>` +
      (pos ? `<span class="badge acc">In position</span>` : "");
    card.querySelector('[data-role="facts"]').innerHTML = [
      [up ? "Long if close above" : "Short if close below", pos ? "—" : fmtPrice(up ? s.next_hi : s.next_lo), pos ? "position open" : `${fmt(Math.abs(s.distance_pct), 2)}% ${s.distance_pct < 0 ? "beyond" : "away"}`],
      [`EMA ${ema}`, fmtPrice(s.ema), "trend filter"],
      ["ATR", fmtPrice(s.atr), "4h volatility"],
      ["Candle closes", until(s.next_close_time + 1), fmtDate(s.next_close_time + 1)],
    ].map(([k, v, d]) => `<div><span>${k}</span><b>${v}</b><small>${d}</small></div>`).join("");
    drawCandles(card.querySelector('[data-role="chart"]'), card.querySelector('[data-role="tip"]'), s, pos);
  }
}

function renderResults() {
  const trades = filteredTrades();
  const closed = closedSorted(trades);
  const st = statsOf(closed);
  const label = state.filter === "all" ? "all trades" : (STRAT_LABEL[currentStrategy()] || currentStrategy());
  $("equity-sub").textContent = `${label} · ${st.n} closed trade(s), in USDT`;
  $("stats").innerHTML = [
    ["Total PnL", `<span class="${pnlClass(st.total)}">${signed(st.total)}</span>`],
    ["Closed trades", st.n],
    ["Win rate", st.winRate === null ? "—" : `${fmt(st.winRate * 100, 0)}%`],
    ["Average win", st.avgWin === null ? "—" : signed(st.avgWin)],
    ["Average loss", st.avgLoss === null ? "—" : signed(st.avgLoss)],
    ["Profit factor", st.pf === null ? "—" : fmt(st.pf, 2)],
    ["Best trade", st.best === null ? "—" : signed(st.best)],
    ["Worst trade", st.worst === null ? "—" : signed(st.worst)],
    ["Max drawdown", fmt(st.maxDD)],
  ].map(([k, v]) => `<div><span>${k}</span><span>${v}</span></div>`).join("");
  drawEquity(closed);

  $("trades-sub").textContent = `${trades.length} trade(s) · ${label}`;
  if (!trades.length) {
    $("trades").innerHTML = `<p class="muted">No trades yet with this strategy.</p>`;
    return;
  }
  $("trades").innerHTML = `<table><thead><tr><th>Opened</th><th>Closed</th><th>Symbol</th><th>Side</th><th>Strategy</th>
    <th class="r">Quantity</th><th class="r">Entry</th><th class="r">Exit</th><th class="r">PnL</th><th>Status</th></tr></thead><tbody>` +
    trades.slice(0, 200).map((t) => `<tr>
      <td>${fmtDate(t.opened)}</td><td>${fmtDate(t.closed)}</td><td class="t"><b>${esc(t.symbol)}</b></td>
      <td class="t">${t.side === "long" ? "▲ Long" : "▼ Short"}</td><td class="t">${esc(STRAT_LABEL[t.strategy] || t.strategy)}</td>
      <td class="r">${fmt(t.qty, 3)}</td><td class="r">${fmtPrice(t.entry)}</td><td class="r">${t.exit ? fmtPrice(t.exit) : "—"}</td>
      <td class="r ${pnlClass(t.pnl)}">${t.status === "closed" ? signed(t.pnl) : "—"}</td>
      <td class="t">${t.status === "closed" ? "Closed" : `<span class="badge acc">Open</span>`}</td></tr>`).join("") + `</tbody></table>`;
}

const EVENT_LABEL = { signal: "Signal", entry: "Entry", exit: "Exit", trail: "Stop moved", risk: "Risk guard",
  crash: "Crash", emergency: "Emergency", start: "Start", restore: "Restore", eval: "4h candle" };
function renderFeeds() {
  const o = state.overview;
  $("events").innerHTML = o.events.length ? o.events.map((e) =>
    `<li><span class="when">${esc(e.time.slice(5, 16))}</span><span class="what"><span class="tag">${EVENT_LABEL[e.kind] || e.kind}</span>${esc(e.text.replace(/^\[[^\]]+\]\s*/, ""))}</span></li>`).join("")
    : `<li><span class="when"></span><span class="what muted">No recent events in the log.</span></li>`;
  $("problems").innerHTML = o.problems.length ? o.problems.map((p) =>
    `<li class="lvl-${p.level}"><span class="when">${esc(p.time.slice(5, 16))}</span><span class="what"><span class="tag">${p.level === "WARNING" ? "! Warning" : "✕ " + (p.level === "ERROR" ? "Error" : "Critical")}</span>${esc(p.text)}</span></li>`).join("")
    : `<li><span class="when"></span><span class="what muted">✓ No recent alerts.</span></li>`;
}

// ------------------------------------------------------------------ canvas charts
function setupCanvas(canvas) {
  const dpr = window.devicePixelRatio || 1;
  // canvas.height is rewritten in device pixels below: keep the CSS height from the markup
  if (!canvas.dataset.h) canvas.dataset.h = canvas.getAttribute("height");
  const w = canvas.clientWidth, h = Number(canvas.dataset.h);
  canvas.style.height = h + "px";
  if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
    canvas.width = Math.round(w * dpr); canvas.height = Math.round(h * dpr);
  }
  const ctx = canvas.getContext("2d");
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  ctx.clearRect(0, 0, w, h);
  return { ctx, w, h };
}
function niceTicks(min, max, count = 5) {
  const span = max - min || 1, step0 = span / count, mag = 10 ** Math.floor(Math.log10(step0));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * mag).find((s) => span / s <= count) || mag * 10;
  const out = [];
  for (let v = Math.ceil(min / step) * step; v <= max + 1e-9; v += step) out.push(v);
  return out;
}
function placeTip(tip, wrap, x, y, html) {
  tip.innerHTML = html; tip.hidden = false;
  const W = wrap.clientWidth, tw = tip.offsetWidth;
  tip.style.left = Math.min(Math.max(0, x + 14), W - tw) + "px";
  const th = tip.offsetHeight, H = wrap.clientHeight;
  tip.style.top = (y + th > H ? Math.max(0, y - th - 12) : Math.max(0, y - 10)) + "px";
}

function drawCandles(canvas, tip, s, pos) {
  const { ctx, w, h } = setupCanvas(canvas);
  const bars = w < 520 ? s.bars.slice(-60) : s.bars;  // readable candles on a phone
  const pad = { l: 4, r: 84, t: 10, b: 24 };
  const levels = [];
  if (pos) {
    levels.push({ v: pos.entry, label: `Entry ${fmtPrice(pos.entry)}` });
    if (pos.stop !== null) levels.push({ v: pos.stop, label: `Stop ${fmtPrice(pos.stop)}` });
  }
  let lo = Infinity, hi = -Infinity;
  // the EMA is the regime filter: keep it on screen even when price is far from it
  for (const b of bars) { lo = Math.min(lo, b.l, b.ema ?? Infinity); hi = Math.max(hi, b.h, b.ema ?? -Infinity); }
  for (const L of levels) { lo = Math.min(lo, L.v); hi = Math.max(hi, L.v); }
  const m = (hi - lo) * 0.06; lo -= m; hi += m;
  const pw = w - pad.l - pad.r, ph = h - pad.t - pad.b;
  const step = pw / bars.length;
  const X = (i) => pad.l + step * (i + 0.5);
  const Y = (v) => pad.t + (hi - v) / (hi - lo) * ph;

  // right-axis labels for levels and the EMA, de-collided; tick labels give way to them
  const labels = levels.map((L) => ({ y: Y(L.v), text: L.label }));
  const lastEmaBar = [...bars].reverse().find((b) => b.ema !== null);
  if (lastEmaBar) labels.push({ y: Y(lastEmaBar.ema), text: "EMA" });
  labels.sort((a, b) => a.y - b.y);
  for (let i = 1; i < labels.length; i++) if (labels[i].y - labels[i - 1].y < 16) labels[i].y = labels[i - 1].y + 16;

  // grid + y labels
  ctx.font = "11px Inter, system-ui, sans-serif"; ctx.textBaseline = "middle";
  for (const v of niceTicks(lo, hi, 5)) {
    ctx.strokeStyle = css("--line"); ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(pad.l, Math.round(Y(v)) + 0.5); ctx.lineTo(w - pad.r, Math.round(Y(v)) + 0.5); ctx.stroke();
    if (labels.some((L) => Math.abs(L.y - Y(v)) < 14)) continue;
    ctx.fillStyle = css("--mute"); ctx.fillText(fmtPrice(v), w - pad.r + 6, Y(v));
  }
  // x labels: one per day boundary, spaced
  ctx.textBaseline = "top"; ctx.textAlign = "center";
  let lastX = -1e9;
  bars.forEach((b, i) => {
    const d = new Date(b.t);
    if (d.getHours() === 0 || i === 0) {
      if (X(i) - lastX > 70 && X(i) - 24 >= pad.l) {
        ctx.fillStyle = css("--mute");
        ctx.fillText(d.toLocaleDateString("en-US", { day: "2-digit", month: "short" }), X(i), h - pad.b + 7);
        lastX = X(i);
      }
    }
  });
  ctx.textAlign = "left";
  // baseline
  ctx.strokeStyle = css("--axis"); ctx.beginPath(); ctx.moveTo(pad.l, h - pad.b + 0.5); ctx.lineTo(w - pad.r, h - pad.b + 0.5); ctx.stroke();

  // Donchian band (thin, neutral)
  for (const key of ["hi", "lo"]) {
    ctx.strokeStyle = css("--mute"); ctx.lineWidth = 1; ctx.beginPath();
    let started = false;
    bars.forEach((b, i) => {
      if (b[key] === null) { started = false; return; }
      const x0 = pad.l + step * i, x1 = x0 + step, y = Y(b[key]);
      if (!started) { ctx.moveTo(x0, y); started = true; } else ctx.lineTo(x0, y);
      ctx.lineTo(x1, y);
    });
    ctx.stroke();
  }
  // candles: up = hollow green, down = filled red (shape + color)
  const bw = Math.max(2, Math.min(10, step * 0.62));
  bars.forEach((b, i) => {
    const upc = b.c >= b.o, col = upc ? css("--up") : css("--down");
    ctx.globalAlpha = b.forming ? 0.45 : 1;
    ctx.strokeStyle = col; ctx.fillStyle = col; ctx.lineWidth = 1;
    const x = Math.round(X(i)) + 0.5;
    const yo = Y(b.o), yc = Y(b.c), top = Math.min(yo, yc), bot = Math.max(yo, yc);
    ctx.beginPath(); ctx.moveTo(x, Y(b.h)); ctx.lineTo(x, top); ctx.moveTo(x, bot); ctx.lineTo(x, Y(b.l)); ctx.stroke();
    const bh = Math.max(1, bot - top);
    if (upc) { ctx.lineWidth = 1.5; ctx.strokeRect(x - bw / 2, top, bw, bh); }
    else ctx.fillRect(x - bw / 2, top, bw, bh);
  });
  ctx.globalAlpha = 1;
  // EMA (2px) + direct label
  ctx.strokeStyle = css("--acc"); ctx.lineWidth = 2; ctx.beginPath();
  let started = false;
  bars.forEach((b, i) => { if (b.ema === null) return; started ? ctx.lineTo(X(i), Y(b.ema)) : ctx.moveTo(X(i), Y(b.ema)); started = true; });
  ctx.stroke();
  // levels (entry / stop): dashed neutral ink with direct label
  for (const L of levels) {
    ctx.strokeStyle = css("--ink"); ctx.lineWidth = 1.5; ctx.setLineDash([5, 4]);
    ctx.beginPath(); ctx.moveTo(pad.l, Y(L.v)); ctx.lineTo(w - pad.r, Y(L.v)); ctx.stroke(); ctx.setLineDash([]);
  }
  ctx.textBaseline = "middle"; ctx.font = "600 11px Inter, system-ui, sans-serif";
  for (const L of labels) {
    const tw = ctx.measureText(L.text).width;
    ctx.fillStyle = css("--p2"); ctx.fillRect(w - pad.r + 2, L.y - 8, Math.min(tw + 8, pad.r - 2), 16);
    ctx.fillStyle = css("--ink"); ctx.fillText(L.text, w - pad.r + 6, L.y, pad.r - 10);
  }

  // hover: crosshair + tooltip
  const wrap = canvas.parentElement;
  canvas.onmousemove = (ev) => {
    const r = canvas.getBoundingClientRect(), mx = ev.clientX - r.left;
    const i = Math.min(bars.length - 1, Math.max(0, Math.floor((mx - pad.l) / step)));
    const b = bars[i];
    drawCandles(canvas, tip, s, pos);
    const c2 = canvas.getContext("2d");
    c2.strokeStyle = css("--axis"); c2.lineWidth = 1;
    c2.beginPath(); c2.moveTo(Math.round(X(i)) + 0.5, pad.t); c2.lineTo(Math.round(X(i)) + 0.5, h - pad.b); c2.stroke();
    const row = (k, v) => `<div class="row"><span>${k}</span><b class="num">${v}</b></div>`;
    placeTip(tip, wrap, X(i), ev.clientY - r.top,
      `<div class="t-title">${new Date(b.t).toLocaleString("en-US", { weekday: "short", day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit" })}${b.forming ? " · forming" : ""}</div>` +
      row("Open", fmtPrice(b.o)) + row("High", fmtPrice(b.h)) + row("Low", fmtPrice(b.l)) + row("Close", fmtPrice(b.c)) +
      (b.ema !== null ? row("EMA", fmtPrice(b.ema)) : "") +
      (b.hi !== null ? row("Channel high", fmtPrice(b.hi)) + row("Channel low", fmtPrice(b.lo)) : ""));
  };
  canvas.onmouseleave = () => { tip.hidden = true; drawCandles(canvas, tip, s, pos); };
}

function drawEquity(closed) {
  const canvas = $("equity"), tip = $("equity-tip"), empty = $("equity-empty");
  const { ctx, w, h } = setupCanvas(canvas);
  if (!closed.length) {
    empty.hidden = false;
    empty.textContent = "No closed trades yet. The curve appears after the first exit.";
    canvas.onmousemove = null; tip.hidden = true;
    return;
  }
  empty.hidden = true;
  const pts = [{ x: 0, v: 0, t: null }];
  let cum = 0;
  closed.forEach((t, i) => { cum += t.pnl; pts.push({ x: i + 1, v: cum, t }); });
  const pad = { l: 56, r: 16, t: 12, b: 26 };
  let lo = Math.min(0, ...pts.map((p) => p.v)), hi = Math.max(0, ...pts.map((p) => p.v));
  const m = (hi - lo) * 0.1 || 1; lo -= m; hi += m;
  const pw = w - pad.l - pad.r, ph = h - pad.t - pad.b;
  const X = (x) => pad.l + (pts.length > 1 ? x / (pts.length - 1) : 0.5) * pw;
  const Y = (v) => pad.t + (hi - v) / (hi - lo) * ph;
  ctx.font = "11px Inter, system-ui, sans-serif"; ctx.textBaseline = "middle"; ctx.textAlign = "right";
  for (const v of niceTicks(lo, hi, 4)) {
    ctx.strokeStyle = css("--line"); ctx.lineWidth = 1;
    ctx.beginPath(); ctx.moveTo(pad.l, Math.round(Y(v)) + 0.5); ctx.lineTo(w - pad.r, Math.round(Y(v)) + 0.5); ctx.stroke();
    ctx.fillStyle = css("--mute"); ctx.fillText(signed(v, Math.abs(hi - lo) < 10 ? 1 : 0), pad.l - 8, Y(v));
  }
  ctx.strokeStyle = css("--axis"); ctx.beginPath(); ctx.moveTo(pad.l, Math.round(Y(0)) + 0.5); ctx.lineTo(w - pad.r, Math.round(Y(0)) + 0.5); ctx.stroke();
  ctx.textAlign = "center"; ctx.textBaseline = "top"; ctx.fillStyle = css("--mute");
  const every = Math.max(1, Math.ceil((pts.length - 1) / 8));
  pts.forEach((p) => { if (p.x && (p.x % every === 0 || p.x === pts.length - 1)) ctx.fillText(`#${p.x}`, X(p.x), h - pad.b + 7); });
  const fill = ctx.createLinearGradient(0, pad.t, 0, h - pad.b);
  fill.addColorStop(0, css("--acc2") + "40"); fill.addColorStop(1, css("--acc2") + "0a");
  ctx.fillStyle = fill; ctx.beginPath(); ctx.moveTo(X(0), Y(0));
  pts.forEach((p) => ctx.lineTo(X(p.x), Y(p.v)));
  ctx.lineTo(X(pts[pts.length - 1].x), Y(0)); ctx.fill();
  ctx.strokeStyle = css("--acc2"); ctx.lineWidth = 2; ctx.lineJoin = "round"; ctx.beginPath();
  pts.forEach((p, i) => (i ? ctx.lineTo(X(p.x), Y(p.v)) : ctx.moveTo(X(p.x), Y(p.v))));
  ctx.stroke();
  const last = pts[pts.length - 1];
  ctx.fillStyle = css("--acc2"); ctx.strokeStyle = css("--p1"); ctx.lineWidth = 2;
  ctx.beginPath(); ctx.arc(X(last.x), Y(last.v), 4.5, 0, Math.PI * 2); ctx.fill(); ctx.stroke();

  const wrap = canvas.parentElement;
  canvas.onmousemove = (ev) => {
    const r = canvas.getBoundingClientRect(), mx = ev.clientX - r.left;
    let best = pts[0];
    for (const p of pts) if (Math.abs(X(p.x) - mx) < Math.abs(X(best.x) - mx)) best = p;
    if (!best.t) { tip.hidden = true; return; }
    drawEquity(closed);
    const c2 = canvas.getContext("2d");
    c2.strokeStyle = css("--axis"); c2.lineWidth = 1;
    c2.beginPath(); c2.moveTo(X(best.x), pad.t); c2.lineTo(X(best.x), h - pad.b); c2.stroke();
    c2.fillStyle = css("--acc2"); c2.strokeStyle = css("--p1"); c2.lineWidth = 2;
    c2.beginPath(); c2.arc(X(best.x), Y(best.v), 5, 0, Math.PI * 2); c2.fill(); c2.stroke();
    const t = best.t, row = (k, v) => `<div class="row"><span>${k}</span><b class="num">${v}</b></div>`;
    placeTip(tip, wrap, X(best.x), Y(best.v),
      `<div class="t-title">Trade #${best.x} · ${esc(t.symbol)}</div>` +
      row("Side", t.side === "long" ? "Long" : "Short") + row("PnL", signed(t.pnl)) +
      row("Cumulative", signed(best.v)) + row("Closed", fmtDate(t.closed || t.opened)));
  };
  canvas.onmouseleave = () => { tip.hidden = true; drawEquity(closed); };
}

// ------------------------------------------------------------------ controls
function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  $("theme").textContent = theme === "light" ? "Dark mode" : "Light mode";
  localStorage.setItem("dash-theme", theme);
  if (state.overview) { renderAll(); renderSymbols(); }
}
$("theme").addEventListener("click", () => applyTheme(document.documentElement.dataset.theme === "light" ? "dark" : "light"));
document.querySelectorAll(".tab").forEach((b) => b.addEventListener("click", () => {
  state.filter = b.dataset.filter;
  document.querySelectorAll(".tab").forEach((x) => { x.classList.toggle("on", x === b); x.setAttribute("aria-pressed", x === b); });
  renderResults();
}));
window.addEventListener("resize", () => { if (state.overview) { renderSymbols(); renderResults(); } });

applyTheme(localStorage.getItem("dash-theme") || "dark");
document.fonts?.ready.then(() => { if (state.overview) { renderSymbols(); renderResults(); } });  // canvas text in the final font
refreshFast().then(refreshStrategy);
setInterval(refreshFast, 10000);
setInterval(refreshStrategy, 60000);
setInterval(() => { if (state.overview) { renderHealth(); renderTick(); } }, 1000 * 15);
