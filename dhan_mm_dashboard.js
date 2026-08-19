const connectForm = document.getElementById("connectForm");
const clientIdInput = document.getElementById("clientIdInput");
const accessTokenInput = document.getElementById("accessTokenInput");
const connectState = document.getElementById("connectState");
const profileBox = document.getElementById("profileBox");
const masterStatusBox = document.getElementById("masterStatusBox");
const statusMessage = document.getElementById("statusMessage");
const marketStatusTag = document.getElementById("marketStatusTag");
const masterPathInput = document.getElementById("masterPathInput");
const loadMasterButton = document.getElementById("loadMasterButton");
const symbolSelect = document.getElementById("symbolSelect");
const expirySelect = document.getElementById("expirySelect");
const autoRefreshSelect = document.getElementById("autoRefreshSelect");
const analyzeButton = document.getElementById("analyzeButton");
const refreshUniverseButton = document.getElementById("refreshUniverseButton");
const universeRows = document.getElementById("universeRows");
const universeMeta = document.getElementById("universeMeta");
const universeFeedTag = document.getElementById("universeFeedTag");
const analyzeMeta = document.getElementById("analyzeMeta");
const liquidityTag = document.getElementById("liquidityTag");

const stateValue = document.getElementById("stateValue");
const biasValue = document.getElementById("biasValue");
const flowValue = document.getElementById("flowValue");
const atrValue = document.getElementById("atrValue");
const vwapValue = document.getElementById("vwapValue");
const rvolValue = document.getElementById("rvolValue");
const supportValue = document.getElementById("supportValue");
const resistanceValue = document.getElementById("resistanceValue");
const pressureScoreValue = document.getElementById("pressureScoreValue");
const pressureShiftValue = document.getElementById("pressureShiftValue");
const pressureTrapScoreValue = document.getElementById("pressureTrapScoreValue");
const pressureTrapStateValue = document.getElementById("pressureTrapStateValue");
const pressureBreadthValue = document.getElementById("pressureBreadthValue");
const pressureLabelValue = document.getElementById("pressureLabelValue");
const pressureTrapHintValue = document.getElementById("pressureTrapHintValue");
const spotValue = document.getElementById("spotValue");
const pcrValue = document.getElementById("pcrValue");
const peSupportValue = document.getElementById("peSupportValue");
const ceResistanceValue = document.getElementById("ceResistanceValue");
const combinedIvValue = document.getElementById("combinedIvValue");
const ivBiasValue = document.getElementById("ivBiasValue");
const trapRiskValue = document.getElementById("trapRiskValue");
const trapHintValue = document.getElementById("trapHintValue");
const deepFillScoreValue = document.getElementById("deepFillScoreValue");
const deepFillZoneValue = document.getElementById("deepFillZoneValue");
const deepFillStateValue = document.getElementById("deepFillStateValue");
const deepFillHintValue = document.getElementById("deepFillHintValue");
const setupValue = document.getElementById("setupValue");
const slValue = document.getElementById("slValue");
const ceRows = document.getElementById("ceRows");
const peRows = document.getElementById("peRows");
const ceWallRows = document.getElementById("ceWallRows");
const peWallRows = document.getElementById("peWallRows");

// ── Backfill DOM refs ───────────────────────────────────────────────────────
const backfillTag      = document.getElementById("backfillTag");
const backfillRows     = document.getElementById("backfillRows");
const backfillScanBtn  = document.getElementById("backfillScanButton");
const bfTotal          = document.getElementById("bfTotal");
const bfStrong         = document.getElementById("bfStrong");
const bfCe             = document.getElementById("bfCe");
const bfPe             = document.getElementById("bfPe");
const bfCeScore        = document.getElementById("bfCeScore");
const bfPeScore        = document.getElementById("bfPeScore");
const bfBias           = document.getElementById("bfBias");
const bfTopHint        = document.getElementById("bfTopHint");

// ── ATM Volume Profile DOM refs ─────────────────────────────────────────────
const atmVolTag      = document.getElementById("atmVolTag");
const atmVolAtm      = document.getElementById("atmVolAtm");
const atmVolTotalCe  = document.getElementById("atmVolTotalCe");
const atmVolCanvas   = document.getElementById("atmVolChart");
const atmVolTotalPe  = document.getElementById("atmVolTotalPe");

// ── ATM±2 Volume Profile DOM refs ──────────────────────────────────────────
const atmVolTag2     = document.getElementById("atmVolTag2");
const atmVolCanvas2  = document.getElementById("atmVolChart2");
const atmVolAtm2     = document.getElementById("atmVolAtm2");
const atmVolTotalCe2 = document.getElementById("atmVolTotalCe2");
const atmVolTotalPe2 = document.getElementById("atmVolTotalPe2");

// ── CE/PE Volume Profile DOM refs ────────────────────────────────────────────
const cePeVolTag     = document.getElementById("cePeVolTag");
const cePeVolCanvas  = document.getElementById("cePeVolChart");
let cePeChartInstance = null;

// ── WebSocket live feed state ────────────────────────────────────────────────
let ws = null;
let wsReconnectTimer = null;
const universeData = new Map();  // symbol -> row data (updated by WS ticks)

function connectWs() {
  if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) return;
  if (wsReconnectTimer) { clearTimeout(wsReconnectTimer); wsReconnectTimer = null; }
  try {
    ws = new WebSocket(`ws://${location.hostname}:8988/`);
    ws.onopen = () => {
      universeFeedTag.textContent = "Dhan WS Live";
      universeMeta.textContent = "Live feed connected via WebSocket.";
    };
    ws.onmessage = (event) => {
      try {
        const msg = JSON.parse(event.data);
        if (msg.type === "tick" && msg.symbol) {
          const existing = universeData.get(msg.symbol) || {};
          existing.lastPrice = msg.ltp;
          existing.changePct = msg.changePct;
          existing.asOf = msg.asOf;
          if (msg.high != null) existing.high = msg.high;
          if (msg.low != null) existing.low = msg.low;
          universeData.set(msg.symbol, existing);
          updateUniverseRow(msg.symbol);
        }
      } catch (_) { /* ignore parse errors */ }
    };
    ws.onclose = () => {
      ws = null;
      universeFeedTag.textContent = "WS Disconnected";
      wsReconnectTimer = setTimeout(connectWs, 3000);
    };
    ws.onerror = () => { ws?.close(); };
  } catch (_) {
    wsReconnectTimer = setTimeout(connectWs, 5000);
  }
}

function updateUniverseRow(symbol) {
  const row = universeData.get(symbol);
  if (!row) return;
  const tr = universeRows.querySelector(`tr[data-symbol="${symbol}"]`);
  if (!tr) return;
  const cells = tr.querySelectorAll("td");
  if (cells.length < 6) return;
  // cells: 0=rank, 1=symbol, 2=name, 3=ltp, 4=prevClose, 5=changePct, 6=status, 7=hint
  if (row.lastPrice != null) cells[3].textContent = row.lastPrice;
  if (row.changePct != null) cells[5].textContent = row.changePct;
  if (row.status != null) cells[6].textContent = row.status;
}

// ── Backfill sort state ──────────────────────────────────────────────────────
let backfillSortCol = null;
let backfillSortDir = "asc";
let lastBackfills = null;
let lastBackfillSummary = null;

const BF_COLUMNS = [
  { key: "optType",      numeric: false },
  { key: "strike",       numeric: true  },
  { key: "ltp",          numeric: true  },
  { key: "gravLevel",    numeric: true  },
  { key: "distPct",      numeric: true  },
  { key: "volOiRatio",   numeric: true  },
  { key: "spreadPct",    numeric: true  },
  { key: "iv",           numeric: true  },
  { key: "delta",        numeric: true  },
  { key: "fillType",     numeric: false },
  { key: "state",        numeric: false },
  { key: "score",        numeric: true  },
  { key: "absorbQty",    numeric: true  },
  { key: "buySellRatio", numeric: true  },
  { key: "oiFlow",       numeric: false },
  { key: "barConfirmed", numeric: true  },
  { key: "signals",      numeric: false },
];

function bfSortValue(b, col) {
  if (col.key === "buySellRatio") {
    const t = (b.buyVolEst || 0) + (b.sellVolEst || 0);
    return t > 0 ? (b.buyVolEst || 0) / t : 0.5;
  }
  if (col.key === "barConfirmed") return b.backfillConfirmed ? 1 : 0;
  if (col.key === "distPct")       return b.distPct ?? -999;
  if (col.key === "spreadPct")     return b.spreadPct ?? -999;
  if (col.key === "strike")        return b.strike ?? 0;
  const v = b[col.key];
  return v != null ? v : (col.numeric ? -999 : "");
}

let currentSymbol = "";
let currentExpiry = "";
let autoRefreshTimer = null;
let liveUniversePollTimer = null;
let combinedPcrTimer = null;        // combined PCR ka apna slow timer
let combinedPcrFetching = false;    // overlap guard — ek baar mein ek hi fetch
let combinedPcrFetchedOnce = false; // pehli analyze ke baad auto-trigger ke liye
let liveUniverseMode = "snapshot";
let volumePollTimer = null;
let volumeHistoryData = [];
const STORAGE_KEY = "dhan-mm-dashboard-v2";
const COMBINED_PCR_AUTO_MS = 2 * 60 * 1000; // 2 min interval

async function api(path, options = {}) {
  const response = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options
  });
  const payload = await response.json();
  if (!response.ok) {
    throw new Error(payload.error || `Request failed for ${path}`);
  }
  return payload;
}

function setStatus(message, isError = false) {
  statusMessage.textContent = message;
  statusMessage.className = isError ? "subtle pill-bear" : "subtle";
}

function updateMarketStatus(mk) {
  if (!mk) { marketStatusTag.textContent = "Market: --"; return; }
  const color = mk.open ? "#16a34a" : "#b45309";
  const text = mk.open ? `Market Open (${mk.remainingMin}m left)` : `Market ${mk.label}`;
  marketStatusTag.textContent = text;
  marketStatusTag.style.background = color;
  marketStatusTag.style.color = "#fff";
}

function loadPrefs() {
  try {
    return JSON.parse(localStorage.getItem(STORAGE_KEY) || "{}");
  } catch {
    return {};
  }
}

function savePrefs(next) {
  localStorage.setItem(STORAGE_KEY, JSON.stringify(next));
}

function persistInputs() {
  const next = loadPrefs();
  next.clientId = clientIdInput.value.trim();
  // Access token is intentionally NOT persisted to localStorage. It is kept
  // in memory for the current session only and must be re-entered after reload.
  delete next.accessToken;
  next.masterPath = masterPathInput.value.trim();
  next.autoRefresh = autoRefreshSelect.value;
  next.symbol = symbolSelect.value;
  next.expiry = expirySelect.value;
  savePrefs(next);
}

function hydratePrefs() {
  const saved = loadPrefs();
  clientIdInput.value = saved.clientId || "";
  accessTokenInput.value = "";
  masterPathInput.value = saved.masterPath || "";
  autoRefreshSelect.value = saved.autoRefresh || autoRefreshSelect.value;
  return saved;
}

function populateSymbols(symbols) {
  symbolSelect.innerHTML = "";
  symbols.forEach((symbol) => {
    const option = document.createElement("option");
    option.value = symbol;
    option.textContent = symbol;
    symbolSelect.appendChild(option);
  });
  const saved = loadPrefs();
  if (saved.symbol && symbols.includes(saved.symbol)) {
    symbolSelect.value = saved.symbol;
  }
}

function resetExpirySelection() {
  expirySelect.disabled = true;
  expirySelect.innerHTML = '<option value="">Auto after analysis</option>';
  currentExpiry = "";
}

function renderSession(session, profile) {
  connectState.textContent = session.connected ? "Connected" : "Disconnected";
  profileBox.classList.toggle("empty", !session.connected);
  if (!session.connected) {
    profileBox.textContent = "No live session yet.";
    return;
  }
  profileBox.textContent = [
    `Client ID: ${session.clientId}`,
    `Token: ${session.tokenHint || "hidden"}`,
    profile ? `Data Plan: ${profile.dataPlan || "-"}` : "",
    profile ? `Token Validity: ${profile.tokenValidity || "-"}` : "",
    session.connectedAt ? `Connected At: ${session.connectedAt}` : ""
  ].filter(Boolean).join("\n");
}

function renderMasterStatus(instrumentMaster) {
  masterStatusBox.classList.toggle("empty", false);
  const liveUniverse = instrumentMaster?.liveUniverse;
  const liveNote = liveUniverse?.mode === "websocket"
    ? ` Live universe: ${liveUniverse.status || "starting"}`
    : liveUniverse?.status ? ` Live universe fallback: ${liveUniverse.status}` : "";
  if (instrumentMaster?.loaded) {
    masterStatusBox.textContent = `Instrument master loaded from ${instrumentMaster.source || "unknown source"}.${liveNote}`;
    return;
  }
  if (instrumentMaster?.source === "builtin_minimal") {
    masterStatusBox.textContent = `Full instrument master unavailable, but builtin minimal fallback is ready for NIFTY, BANKNIFTY, SENSEX, RELIANCE, and TCS.${liveNote}`;
    return;
  }
  masterStatusBox.textContent = `Preparing instrument master. Remote fetch will try first, then local folders, then builtin minimal fallback.${liveNote}`;
}

function renderUniverse(rows, asOf, feed = {}) {
  if (!rows.length) {
    universeRows.innerHTML = '<tr><td colspan="8">No universe data yet.</td></tr>';
    universeFeedTag.textContent = "Indices + Top Stocks";
    return;
  }
  universeData.clear();
  universeRows.innerHTML = rows.map((row, index) => {
    universeData.set(row.symbol, { ...row });
    const pillClass = row.status?.includes("Bull") ? "pill-bull" : row.status?.includes("Bear") ? "pill-bear" : "pill-neutral";
    return `
      <tr class="clickable-row" data-symbol="${row.symbol}">
        <td>${index + 1}</td>
        <td>${row.symbol}</td>
        <td>${row.displayName ?? row.symbol}</td>
        <td>${row.lastPrice ?? "-"}</td>
        <td>${row.prevClose ?? "-"}</td>
        <td>${row.changePct ?? "-"}</td>
        <td class="${pillClass}">${row.status}</td>
        <td class="hint-cell">${row.hint ?? "-"}</td>
      </tr>
      `;
  }).join("");
  liveUniverseMode = feed.feedMode || "snapshot";
  universeFeedTag.textContent = liveUniverseMode === "websocket" ? "Dhan WS Live" : "Snapshot Fallback";
  const feedPrefix = liveUniverseMode === "websocket" ? "Live universe via Dhan WebSocket" : "Universe snapshot";
  const feedSuffix = feed.feedError ? ` | ${feed.feedError}` : "";
  universeMeta.textContent = asOf ? `${feedPrefix} at ${asOf}${feedSuffix}` : `${feedPrefix}.${feedSuffix}`;
  universeRows.querySelectorAll("[data-symbol]").forEach((row) => {
    row.addEventListener("click", () => {
      symbolSelect.value = row.dataset.symbol;
      analyzeSymbol();
    });
  });
}

function syncLiveUniversePolling() {
  if (liveUniversePollTimer) {
    clearInterval(liveUniversePollTimer);
    liveUniversePollTimer = null;
  }
  // WebSocket now handles live universe updates — no HTTP polling needed
}

function renderStructure(structure) {
  stateValue.textContent = structure?.state ?? "-";
  biasValue.textContent = structure?.bias ?? "-";
  flowValue.textContent = structure?.flow ?? "-";
  atrValue.textContent = structure?.atr ?? "-";
  vwapValue.textContent = structure?.vwap ?? "-";
  rvolValue.textContent = structure?.rvol ?? "-";
  supportValue.textContent = structure?.support ?? "-";
  resistanceValue.textContent = structure?.resistance ?? "-";
}

function renderPressurePulse(pressure) {
  pressureScoreValue.textContent = pressure?.score ?? "-";
  const deltaText = pressure?.delta ? `${pressure.shift} (${pressure.delta > 0 ? "+" : ""}${pressure.delta})` : (pressure?.shift ?? "-");
  pressureShiftValue.textContent = deltaText;
  pressureTrapScoreValue.textContent = pressure?.trapScore ?? "-";
  pressureTrapStateValue.textContent = pressure?.trapState ?? "-";
  pressureBreadthValue.textContent = pressure?.breadth ?? "-";
  pressureLabelValue.textContent = pressure?.label ?? "-";
  pressureTrapHintValue.textContent = pressure?.trapHint ?? "-";
}

function derivePressureFromRows(rows) {
  const validRows = (rows || []).filter((row) => row?.changePct !== null && row?.changePct !== undefined && row?.changePct !== "-");
  if (!validRows.length) {
    return {
      score: 50,
      shift: "Initializing",
      delta: 0,
      breadth: "0 bear / 0 bull / 0 live",
      label: "No breadth yet",
      trapScore: 32,
      trapState: "Low trap risk",
      trapHint: "Universe data aate hi pulse update ho jayega."
    };
  }

  const indexSymbols = new Set(["NIFTY", "BANKNIFTY", "SENSEX"]);
  let weightedMoves = 0;
  let totalWeight = 0;
  let bears = 0;
  let bulls = 0;

  validRows.forEach((row) => {
    const move = Math.max(Math.min(Number(row.changePct || 0), 3), -3);
    const weight = indexSymbols.has(row.symbol) ? 2.5 : 1;
    weightedMoves += move * weight;
    totalWeight += weight;
    if (move < -0.2) {
      bears += 1;
    } else if (move > 0.2) {
      bulls += 1;
    }
  });

  const normalizedMove = totalWeight ? weightedMoves / totalWeight : 0;
  const breadthBias = validRows.length ? (bears - bulls) / validRows.length : 0;
  const score = Math.max(0, Math.min(100, Number((50 + (-normalizedMove * 11) + (breadthBias * 20)).toFixed(1))));
  let label = "Balanced pressure";
  if (score >= 65) {
    label = "Bearish pressure dominant";
  } else if (score >= 56) {
    label = "Bearish pressure building";
  } else if (score <= 35) {
    label = "Bullish pressure dominant";
  } else if (score <= 44) {
    label = "Bullish pressure building";
  }

  return {
    score,
    shift: "Local pulse read",
    delta: 0,
    breadth: `${bears} bear / ${bulls} bull / ${validRows.length} live`,
    label,
    trapScore: score >= 68 ? 62 : score <= 32 ? 62 : 32,
    trapState: score >= 68 ? "Bear trap watch" : score <= 32 ? "Bull trap watch" : "Low trap risk",
    trapHint: score >= 68
      ? "Pressure kaafi bearish hai. Agar yeh soften kare to PE trap aa sakta hai."
      : score <= 32
        ? "Pressure kaafi bullish hai. Agar yeh soften kare to CE trap aa sakta hai."
        : "Pressure stable hai. Trap alert low hai."
  };
}

function renderCandidateRows(target, rows, side) {
  if (!rows.length) {
    target.innerHTML = `<tr><td colspan="6">No ${side.toUpperCase()} data yet.</td></tr>`;
    return;
  }
  target.innerHTML = rows.map((row) => {
    const leg = row[side];
    const score = side === "ce" ? row.ceScore : row.peScore;
    return `<tr><td>${row.strike}</td><td>${leg.ltp}</td><td>${leg.oi}</td><td>${leg.volume}</td><td>${leg.iv}</td><td>${score}</td></tr>`;
  }).join("");
}

function renderWallRows(target, rows, side, deepZone = null) {
  if (!rows.length) {
    target.innerHTML = `<tr><td colspan="4">No ${side.toUpperCase()} wall data yet.</td></tr>`;
    return;
  }
  target.innerHTML = rows.map((row) => {
    const leg = row[side];
    const highlightDeep = side === "pe"
      && deepZone?.zoneTop !== undefined
      && deepZone?.zoneBottom !== undefined
      && Number(row.strike) <= Number(deepZone.zoneTop)
      && Number(row.strike) >= Number(deepZone.zoneBottom);
    const rowClass = highlightDeep ? "zone-row-deep" : "";
    return `<tr class="${rowClass}"><td>${row.strike}</td><td>${leg.oi}</td><td>${leg.volume}</td><td>${leg.spread}</td></tr>`;
  }).join("");
}

function renderOptions(options) {
  liquidityTag.textContent = options?.liquidityState ?? "No data";
  spotValue.textContent = options?.spot ?? "-";
  pcrValue.textContent = options?.putCallOiRatio ?? "-";
  peSupportValue.textContent = options?.supportStrike ?? "-";
  ceResistanceValue.textContent = options?.resistanceStrike ?? "-";
  combinedIvValue.textContent = options?.combinedIv ? `${options.combinedIv.value} (${options.combinedIv.score})` : "-";
  ivBiasValue.textContent = options?.combinedIv ? `${options.combinedIv.bias} | PE-CE ${options.combinedIv.spread}` : "-";
  trapRiskValue.textContent = options?.trapSignal ? `${options.trapSignal.state} (${options.trapSignal.score})` : "-";
  trapHintValue.textContent = options?.trapSignal?.hint ?? "-";
  deepFillScoreValue.textContent = options?.deepSupportZone?.score ?? "-";
  deepFillZoneValue.textContent = options?.deepSupportZone?.zoneBottom && options?.deepSupportZone?.zoneTop
    ? `${options.deepSupportZone.zoneBottom} - ${options.deepSupportZone.zoneTop}`
    : "-";
  deepFillStateValue.textContent = options?.deepSupportZone?.state ?? "-";
  deepFillHintValue.textContent = options?.deepSupportZone?.hint ?? "-";
  setupValue.textContent = options?.suggestedSetup ?? "-";
  const stop = options?.spotStop;
  slValue.textContent = stop?.spotInvalidation
    ? `${stop.mode}: spot invalidation ${stop.spotInvalidation}, premium emergency stop ${stop.premiumEmergencyStopPct}%`
    : stop?.mode ? `${stop.mode}: premium emergency stop ${stop.premiumEmergencyStopPct}%` : "-";
  renderCandidateRows(ceRows, options?.bestCe || [], "ce");
  renderCandidateRows(peRows, options?.bestPe || [], "pe");
  renderWallRows(ceWallRows, options?.ceWalls || [], "ce");
  renderWallRows(peWallRows, options?.peWalls || [], "pe", options?.deepSupportZone || null);
}

function renderExpiryOptions(expiries, selectedExpiry) {
  expirySelect.innerHTML = "";
  if (!expiries?.length) {
    resetExpirySelection();
    return;
  }
  expiries.forEach((expiry) => {
    const option = document.createElement("option");
    option.value = expiry;
    option.textContent = expiry;
    expirySelect.appendChild(option);
  });
  expirySelect.disabled = false;
  // ── Fix: pehle server-returned selectedExpiry set karo,
  //    phir saved expiry override karo agar valid ho.
  const toSelect = selectedExpiry || expiries[0];
  expirySelect.value = toSelect;
  currentExpiry = toSelect;
  const saved = loadPrefs();
  if (saved.expiry && expiries.includes(saved.expiry)) {
    expirySelect.value = saved.expiry;
    currentExpiry = saved.expiry;
  }
}

function stopCombinedPcrTimer() {
  if (combinedPcrTimer) {
    clearInterval(combinedPcrTimer);
    combinedPcrTimer = null;
  }
}

function startCombinedPcrTimer() {
  if (!combinedPcrFeedTag) return; // combined PCR section not in DOM
  stopCombinedPcrTimer();
  combinedPcrTimer = window.setInterval(() => {
    // Sirf tab fetch karo jab symbol analyze ho chuka ho
    if (!combinedPcrFetchedOnce) return;
    fetchCombinedPcrSilent();
  }, COMBINED_PCR_AUTO_MS);
}

function syncAutoRefresh() {
  if (autoRefreshTimer) {
    clearInterval(autoRefreshTimer);
    autoRefreshTimer = null;
  }
  stopCombinedPcrTimer();
  syncLiveUniversePolling();
  const intervalSeconds = Number(autoRefreshSelect.value || 0);
  if (!intervalSeconds) {
    return;
  }
  autoRefreshTimer = window.setInterval(async () => {
    if (!currentSymbol) {
      return;
    }
    try {
      const mk = await api("/api/market/status");
      updateMarketStatus(mk);
      if (!mk.open) {
        return;
      }
    } catch (_) { /* skip */ }
    analyzeSymbol(true);
  }, intervalSeconds * 1000);
  // Combined PCR ka apna 2-min timer (main timer se alag)
  startCombinedPcrTimer();
}

async function bootstrap() {
  try {
    const saved = hydratePrefs();
    const data = await api("/api/bootstrap");
    populateSymbols(data.universe || []);
    renderSession(data.session || { connected: false });
    const masterPrep = await api("/api/instruments/prepare");
    renderMasterStatus(masterPrep.instrumentMaster || data.instrumentMaster);

    // Auto-connect uses ONLY in-memory credentials (never localStorage). After
    // a reload the user must re-enter the token manually.
    if (saved.clientId && window.__sessionToken && !data.session?.connected) {
      setStatus("Credentials in memory — connecting…");
      try {
        const payload = await api("/api/session/connect", {
          method: "POST",
          body: JSON.stringify({ clientId: saved.clientId, accessToken: window.__sessionToken })
        });
        renderSession(payload.session, payload.profile);
        const statusPayload = await api("/api/session/status");
        renderMasterStatus(statusPayload.instrumentMaster);
        setStatus("Connected.");
      } catch (connErr) {
        setStatus(`Connect failed: ${connErr.message} — re-enter token and connect manually.`, true);
      }
    } else {
      setStatus("Dashboard ready. Enter credentials and connect (token is kept in memory only).");
    }

    syncAutoRefresh();
    // ── Market status ────────────────────────────────────────────────────
    try {
      const mk = await api("/api/market/status");
      updateMarketStatus(mk);
    } catch (_) { /* ignore */ }
    await refreshUniverse(true);
    // ── Fix: saved symbol select ho chuka hai (populateSymbols ke andar),
    //    ab auto-analyze karo taaki expiry + analysis bhi restore ho.
    if (saved.symbol && symbolSelect.value === saved.symbol) {
      await analyzeSymbol(true);
    }
  } catch (error) {
    setStatus(error.message, true);
  }
}

async function connectLive(event) {
  if (event) {
    event.preventDefault();
  }
  try {
    setStatus("Connecting to Dhan profile...");
    persistInputs();
    window.__sessionToken = accessTokenInput.value.trim();
    const payload = await api("/api/session/connect", {
      method: "POST",
      body: JSON.stringify({ clientId: clientIdInput.value.trim(), accessToken: window.__sessionToken })
    });
    renderSession(payload.session, payload.profile);
    const statusPayload = await api("/api/session/status");
    renderMasterStatus(statusPayload.instrumentMaster);
    if (payload.warning) {
      setStatus(`Session saved, but profile check warning: ${payload.warning}`, true);
    } else {
      setStatus("Live session connected. Universe live mode start ho raha hai.");
    }
    // ── Fix: connect ke baad fresh symbol list reload karo,
    //    taki newly available symbols appear ho sakein.
    const bootstrapData = await api("/api/bootstrap");
    populateSymbols(bootstrapData.universe || []);
    await refreshUniverse(true);
    // ── Fix: symbol select hone ke baad hi analyze karo
    if (symbolSelect.value) {
      await analyzeSymbol(true);
    }
  } catch (error) {
    setStatus(error.message, true);
  }
}

async function loadLocalMaster() {
  try {
    setStatus("Loading local instrument master CSV...");
    persistInputs();
    const payload = await api("/api/instruments/load-local", {
      method: "POST",
      body: JSON.stringify({ path: masterPathInput.value.trim() })
    });
    renderMasterStatus({ loaded: true, source: payload.result.path });
    setStatus(`Loaded local master CSV with ${payload.result.loaded} rows.`);
  } catch (error) {
    setStatus(error.message, true);
  }
}

async function refreshUniverse(silent = false) {
  try {
    if (!silent) {
      setStatus("Refreshing universe data...");
    }
    const payload = await api("/api/universe/scan", { method: "POST", body: JSON.stringify({}) });
    const rows = payload.rows || [];
    renderUniverse(rows, payload.asOf, payload);
    renderPressurePulse(payload.pressure || derivePressureFromRows(rows));
    syncLiveUniversePolling();
    if (!silent) {
      setStatus(payload.feedMode === "websocket" ? "Universe live feed updated." : "Universe snapshot updated.");
    }
  } catch (error) {
    setStatus(error.message, true);
  }
}

async function analyzeSymbol(silent = false) {
  try {
    const symbol = symbolSelect.value;
    const expiry = expirySelect.value;
    currentSymbol = symbol;
    persistInputs();
    if (!silent) {
      setStatus(`Analyzing ${symbol} using intraday structure + option chain...`);
    }
    const payload = await api("/api/symbol/analyze", {
      method: "POST",
      body: JSON.stringify({ symbol, expiry, withBars: false })
    });
    analyzeMeta.textContent = `${payload.symbol} | ${payload.selectedExpiry} | ${payload.asOf}`;
    renderExpiryOptions(payload.expiries || [], payload.selectedExpiry);
    renderStructure(payload.structure);
    renderOptions(payload.options);
    // Render snapshot-based backfills (no bar confirmation, but instant)
    renderBackfills(
      payload.options?.strikeBackfills || [],
      payload.options?.backfillSummary || {}
    );
    renderLoc(payload.limitOrderClusters || null);
    renderGex(payload.options?.gex || null);
    renderLiquidityVoids(payload.options?.liquidityVoids || null);
    renderMaxPain(payload.options?.maxPain || null);
    renderOiDelta(payload.options?.oiDelta || null);
    renderCePeVolumeProfile(payload.options?.atmVolumeProfile || null);
    if (payload.marketOpen !== undefined) {
      updateMarketStatus({ open: payload.marketOpen, label: payload.marketOpen ? "Open" : "Closed", remainingMin: 0 });
    }
    if (payload.marketOpen) {
      startVolumeTimeTracking(payload.symbol, payload.selectedExpiry);
    }
    if (!silent) {
      setStatus(`${payload.symbol} analysis updated.`);
    }
    // Pehli analyze ke baad background mein combined PCR bhi fetch karo
    if (!combinedPcrFetchedOnce) {
      fetchCombinedPcrSilent();
    }
  } catch (error) {
    setStatus(error.message, true);
  }
}

// ── Limit Order Cluster DOM refs ──────────────────────────────────────────────
const locTag          = document.getElementById("locTag");
const locNearBuy      = document.getElementById("locNearBuy");
const locNearBuyScore = document.getElementById("locNearBuyScore");
const locNearBuyAtr   = document.getElementById("locNearBuyAtr");
const locNearBuyTouch = document.getElementById("locNearBuyTouch");
const locNearBuyHint  = document.getElementById("locNearBuyHint");
const locSummary      = document.getElementById("locSummary");
const locBuyCount     = document.getElementById("locBuyCount");
const locSellCount    = document.getElementById("locSellCount");
const locBuyRows      = document.getElementById("locBuyRows");
const locSellRows     = document.getElementById("locSellRows");
const locSection      = document.getElementById("locSection");

function locScoreClass(score) {
  if (score >= 65) return "loc-score-high";
  if (score >= 42) return "loc-score-mid";
  return "loc-score-low";
}

function locRatingSpan(rating) {
  const r = (rating || "").toUpperCase();
  if (r.includes("A+"))       return `<span class="loc-rating-aplus">${rating}</span>`;
  if (r.startsWith("A "))     return `<span class="loc-rating-a">${rating}</span>`;
  if (r.startsWith("B "))     return `<span class="loc-rating-b">${rating}</span>`;
  return `<span class="loc-rating-c">${rating}</span>`;
}

function renderLocClusterRows(target, clusters, side) {
  if (!clusters || !clusters.length) {
    target.innerHTML = `<tr><td colspan="6">No ${side} walls detected yet.</td></tr>`;
    return;
  }
  const rowClass = side === "buy" ? "loc-buy-row" : "loc-sell-row";
  target.innerHTML = clusters.map(c => {
    const roundLabel = c.nearRound
      ? `<span class="loc-round-yes">●${c.nearestRound}</span>`
      : `<span class="loc-round-no">—</span>`;
    const scoreClass = locScoreClass(c.score);
    return `<tr class="${rowClass}" title="${(c.tradeHint || "").replace(/"/g,"'")}">
      <td>${c.level.toFixed(1)}</td>
      <td>${roundLabel}</td>
      <td>${c.avgVolRatio}x</td>
      <td>${c.touchCount}</td>
      <td class="${scoreClass}">${c.score}</td>
      <td>${locRatingSpan(c.rating)}</td>
    </tr>`;
  }).join("");
}

function renderLoc(loc) {
  if (!loc || !loc.found) {
    locTag.textContent      = "No clusters";
    locNearBuy.textContent  = "—";
    locNearBuyScore.textContent = "—";
    locNearBuyAtr.textContent   = "—";
    locNearBuyTouch.textContent = "—";
    locNearBuyHint.textContent  = loc?.hint ?? "Session mein abhi absorption bars nahi mile.";
    locSummary.textContent      = loc?.hint ?? "—";
    locBuyCount.textContent     = "0";
    locSellCount.textContent    = "0";
    locSection.style.borderColor = "#e2e8f0";
    locSection.style.boxShadow   = "none";
    renderLocClusterRows(locBuyRows,  [], "buy");
    renderLocClusterRows(locSellRows, [], "sell");
    return;
  }

  const nbw = loc.nearestBuyWall;
  const top = loc.topCluster;

  // Border intensity by top score
  if (top && top.score >= 65) {
    locSection.style.borderColor = "#22c55e";
    locSection.style.boxShadow   = "0 0 20px 3px rgba(34,197,94,0.2)";
  } else {
    locSection.style.borderColor = "#86efac";
    locSection.style.boxShadow   = "none";
  }

  const total = (loc.buyClusters?.length || 0) + (loc.sellClusters?.length || 0);
  locTag.textContent = `${total} cluster${total !== 1 ? "s" : ""} detected`;

  // Nearest buy wall
  if (nbw) {
    locNearBuy.textContent      = `${nbw.level.toFixed(0)}`;
    locNearBuyScore.textContent = nbw.score.toFixed(1);
    locNearBuyAtr.textContent   = `${nbw.atrDist}x ATR (${nbw.distFromSpot} pts away)`;
    locNearBuyTouch.textContent = `${nbw.touchCount}x touched`;
    locNearBuyHint.textContent  = nbw.tradeHint || "—";
  } else {
    locNearBuy.textContent      = "None below spot";
    locNearBuyScore.textContent = "—";
    locNearBuyAtr.textContent   = "—";
    locNearBuyTouch.textContent = "—";
    locNearBuyHint.textContent  = "Abhi spot ke neeche koi clear buy wall nahi.";
  }

  locSummary.textContent  = loc.hint || "—";
  locBuyCount.textContent  = loc.buyClusters?.length  || 0;
  locSellCount.textContent = loc.sellClusters?.length || 0;

  renderLocClusterRows(locBuyRows,  loc.buyClusters  || [], "buy");
  renderLocClusterRows(locSellRows, loc.sellClusters || [], "sell");
}



// ── GEX ─────────────────────────────────────────────────────────────────────
const gexSection      = document.getElementById("gexSection");
const gexRegimeTag    = document.getElementById("gexRegimeTag");
const gexPinStrike    = document.getElementById("gexPinStrike");
const gexFlipStrike   = document.getElementById("gexFlipStrike");
const gexNetValue     = document.getElementById("gexNetValue");
const gexHint         = document.getElementById("gexHint");
const gexRows         = document.getElementById("gexRows");

function renderGex(gex) {
  if (!gex || !gex.found) {
    gexRegimeTag.textContent  = "No data";
    gexRegimeTag.className    = "tag";
    gexPinStrike.textContent  = "-";
    gexFlipStrike.textContent = "-";
    gexNetValue.textContent   = "-";
    gexHint.textContent       = gex?.hint || "Run Analyze Symbol.";
    gexRows.innerHTML = '<tr><td colspan="5">No GEX data yet.</td></tr>';
    return;
  }
  const isLong = gex.regime === "long_gamma";
  gexRegimeTag.textContent = gex.regimeLabel;
  gexRegimeTag.className   = isLong ? "tag pill-bull" : "tag pill-bear";
  gexPinStrike.textContent  = gex.topPinStrike ?? "-";
  gexFlipStrike.textContent = gex.flipStrike   ?? "None detected";
  gexNetValue.textContent   = gex.nearNetGex != null ? Number(gex.nearNetGex).toLocaleString() : "-";
  gexHint.textContent       = gex.hint ?? "-";

  const rows = gex.topRows || [];
  if (!rows.length) {
    gexRows.innerHTML = '<tr><td colspan="5">No GEX rows.</td></tr>';
    return;
  }
  const maxAbs = Math.max(...rows.map(r => r.absGex || 0), 1);
  gexRows.innerHTML = rows.map(r => {
    const barW = Math.round((r.absGex / maxAbs) * 60);
    const netClass = r.netGex > 0 ? "pill-bull" : r.netGex < 0 ? "pill-bear" : "";
    return `<tr>
      <td>${r.strike}</td>
      <td>${r.distFromSpot > 0 ? "+" : ""}${r.distFromSpot}</td>
      <td>${Number(r.ceGex).toLocaleString()}</td>
      <td>${Number(r.peGex).toLocaleString()}</td>
      <td class="${netClass}" style="white-space:nowrap">
        <span style="display:inline-block;width:${barW}px;height:8px;background:currentColor;opacity:0.35;border-radius:2px;margin-right:4px;vertical-align:middle"></span>
        ${Number(r.netGex).toLocaleString()}
      </td>
    </tr>`;
  }).join("");
}

// ── Liquidity voids ──────────────────────────────────────────────────────────
const voidsTag        = document.getElementById("voidsTag");
const voidsHint       = document.getElementById("voidsHint");
const voidRows        = document.getElementById("voidRows");

function renderLiquidityVoids(voids) {
  if (!voids || !voids.found) {
    voidsTag.textContent = "No voids";
    voidsTag.className   = "tag";
    voidsHint.textContent = voids?.hint || "Dense OI on both sides — no vacuum zone.";
    voidRows.innerHTML = '<tr><td colspan="6">No liquidity voids detected.</td></tr>';
    return;
  }
  const count = voids.totalVoids || 0;
  const hasCritical = (voids.allVoids || []).some(v => v.severity === "critical");
  voidsTag.textContent = `${count} void${count !== 1 ? "s" : ""} found`;
  voidsTag.className   = hasCritical ? "tag pill-bear" : "tag pill-neutral";
  voidsHint.textContent = voids.hint || "-";
  const all = voids.allVoids || [];
  if (!all.length) {
    voidRows.innerHTML = '<tr><td colspan="6">No voids.</td></tr>';
    return;
  }
  voidRows.innerHTML = all.map(v => {
    const sevClass = v.severity === "critical" ? "pill-bear" : "pill-neutral";
    return `<tr>
      <td>${v.side}</td>
      <td>${v.from} – ${v.to}</td>
      <td>${v.gapPts} pts</td>
      <td>${v.gapAtr}x ATR</td>
      <td class="${sevClass}">${v.severity}</td>
      <td class="hint-cell">${v.hint}</td>
    </tr>`;
  }).join("");
}

// ── Max pain ─────────────────────────────────────────────────────────────────
const maxPainStrikeVal  = document.getElementById("maxPainStrike");
const maxPainDistVal    = document.getElementById("maxPainDist");
const maxPainPullVal    = document.getElementById("maxPainPull");
const maxPainHint       = document.getElementById("maxPainHint");

function renderMaxPain(mp) {
  if (!mp || !mp.found) {
    maxPainStrikeVal.textContent = "-";
    maxPainDistVal.textContent   = "-";
    maxPainPullVal.textContent   = "-";
    maxPainHint.textContent      = mp?.hint || "Run Analyze Symbol.";
    return;
  }
  maxPainStrikeVal.textContent = mp.maxPainStrike ?? "-";
  const sign = mp.distFromSpot > 0 ? "+" : "";
  maxPainDistVal.textContent   = mp.distFromSpot != null ? `${sign}${mp.distFromSpot} pts (${mp.distPct}%)` : "-";
  maxPainPullVal.textContent   = mp.pullStrength ? `${mp.pullDirection} / ${mp.pullStrength}` : "-";
  maxPainHint.textContent      = mp.hint ?? "-";
}

// ── OI Delta ─────────────────────────────────────────────────────────────────
const oiDeltaTag    = document.getElementById("oiDeltaTag");
const oiDeltaHint   = document.getElementById("oiDeltaHint");
const oiDeltaRows   = document.getElementById("oiDeltaRows");

function renderOiDelta(delta) {
  if (!delta || !delta.found) {
    oiDeltaTag.textContent  = delta?.snapshotSize ? "No significant change" : "First scan";
    oiDeltaTag.className    = "tag";
    oiDeltaHint.textContent = delta?.hint || "Next scan se OI change track hoga.";
    oiDeltaRows.innerHTML   = '<tr><td colspan="5">No significant OI changes yet.</td></tr>';
    return;
  }
  const changes = delta.changes || [];
  oiDeltaTag.textContent = `${changes.length} change${changes.length !== 1 ? "s" : ""}`;
  oiDeltaTag.className   = changes.some(c => c.action === "UNWIND" && c.severity === "strong")
    ? "tag pill-bear"
    : "tag pill-neutral";
  oiDeltaHint.textContent = delta.hint || "-";
  if (!changes.length) {
    oiDeltaRows.innerHTML = '<tr><td colspan="5">No significant changes.</td></tr>';
    return;
  }
  oiDeltaRows.innerHTML = changes.slice(0, 12).map(c => {
    const dClass = c.action === "UNWIND" ? "pill-bear" : "pill-bull";
    const dSign  = c.delta > 0 ? "+" : "";
    return `<tr>
      <td>${c.strike}</td>
      <td>${c.side}</td>
      <td class="${dClass}">${c.action}</td>
      <td>${dSign}${Number(c.delta).toLocaleString()}</td>
      <td class="hint-cell">${c.signal}</td>
    </tr>`;
  }).join("");
}

// ── Backfill sort helpers ─────────────────────────────────────────────────────

function sortBackfills(backfills) {
  if (!backfillSortCol) return backfills;
  const col = BF_COLUMNS[backfillSortCol];
  const dir = backfillSortDir === "asc" ? 1 : -1;
  return [...backfills].sort((a, b) => {
    const va = bfSortValue(a, col);
    const vb = bfSortValue(b, col);
    if (col.numeric) return (va - vb) * dir;
    return String(va).localeCompare(String(vb)) * dir;
  });
}

function updateBfSortIndicators() {
  const ths = document.querySelectorAll("#backfillTable thead th");
  ths.forEach((th, i) => {
    th.classList.toggle("sort-active", i === backfillSortCol);
    th.classList.toggle("sort-asc", i === backfillSortCol && backfillSortDir === "asc");
    th.classList.toggle("sort-desc", i === backfillSortCol && backfillSortDir === "desc");
  });
}

function setupBfSortHandlers() {
  const ths = document.querySelectorAll("#backfillTable thead th");
  ths.forEach((th, i) => {
    th.style.cursor = "pointer";
    th.addEventListener("click", () => {
      if (backfillSortCol === i) {
        backfillSortDir = backfillSortDir === "asc" ? "desc" : "asc";
      } else {
        backfillSortCol = i;
        backfillSortDir = "asc";
      }
      if (lastBackfills) {
        renderBackfills(lastBackfills, lastBackfillSummary);
      }
      updateBfSortIndicators();
    });
  });
}

// ── Backfill render functions ─────────────────────────────────────────────────

function renderBackfills(backfills, summary) {
  lastBackfills = backfills;
  lastBackfillSummary = summary;
  // Summary metrics
  bfTotal.textContent    = summary?.totalFound  ?? 0;
  bfStrong.textContent   = summary?.strongCount ?? 0;
  bfCe.textContent       = summary?.ceCount     ?? 0;
  bfPe.textContent       = summary?.peCount     ?? 0;
  bfCeScore.textContent  = summary?.avgCeScore  != null ? summary.avgCeScore.toFixed(1) : "-";
  bfPeScore.textContent  = summary?.avgPeScore  != null ? summary.avgPeScore.toFixed(1) : "-";
  bfBias.textContent     = summary?.bias        ?? "-";
  bfTopHint.textContent  = summary?.hint        ?? "Run Analyze Symbol to detect backfills.";

  backfillTag.textContent = summary?.totalFound
    ? `${summary.totalFound} backfill${summary.totalFound !== 1 ? "s" : ""} found`
    : "No backfills";

  if (!backfills?.length) {
    backfillRows.innerHTML = '<tr><td colspan="17">No backfill spots detected. Try Deep Scan for bar-confirmed results.</td></tr>';
    return;
  }

  const OI_FLOW_ICONS = {
    CE_BUILD: "🟢 CE↑", CE_UNWIND: "🔴 CE↓",
    PE_BUILD: "🔴 PE↑", PE_UNWIND: "🟢 PE↓",
    CE_FLAT: "⚪ CE→", PE_FLAT: "⚪ PE→",
  };

  const sorted = sortBackfills(backfills);
  backfillRows.innerHTML = sorted.map((b) => {
    const confirmClass  = b.backfillConfirmed ? "pill-bull" : "";
    const scoreClass    = b.score >= 70 ? "pill-bull" : b.score >= 50 ? "pill-neutral" : "pill-bear";
    const barsLabel     = b.barsSignal
      ? (b.barsSignal.backfillConfirmed ? "✔ Confirmed" : "✘ Not confirmed")
      : "Snapshot only";

    // Absorb Qty cell
    const absorbHtml = b.absorbQty > 0
      ? `<td style="background:${b.absorbQty > 2000 ? 'rgba(255,215,0,0.2)' : ''}">${b.absorbQty.toLocaleString()}</td>`
      : '<td>-</td>';

    // Buy/Sell visual bar
    let buySellHtml = '<td>-</td>';
    if (b.buyVolEst || b.sellVolEst) {
      const total = (b.buyVolEst || 0) + (b.sellVolEst || 0);
      const bPct = total > 0 ? ((b.buyVolEst / total) * 100).toFixed(0) : "50";
      buySellHtml = `<td><div class="bs-bar"><span class="bs-buy" style="width:${bPct}%">B${bPct}%</span><span class="bs-sell" style="width:${100-bPct}%">S${100-bPct}%</span></div></td>`;
    }

    // OI Flow cell
    const flowHtml = `<td>${OI_FLOW_ICONS[b.oiFlow] || "-"}</td>`;

    return `<tr>
      <td>${b.optType ?? "-"}</td>
      <td>${b.strike ?? "-"}</td>
      <td>${b.ltp ?? "-"}</td>
      <td>${b.gravLevel ?? "-"}</td>
      <td>${b.distPct != null ? b.distPct + "%" : "-"}</td>
      <td>${b.volOiRatio ?? "-"}</td>
      <td>${b.spreadPct != null ? b.spreadPct + "%" : "-"}</td>
      <td>${b.iv ?? "-"}</td>
      <td>${b.delta ?? "-"}</td>
      <td>${b.fillType ?? "-"}</td>
      <td>${b.state ?? "-"}</td>
      <td class="${scoreClass}">${b.score ?? "-"}</td>
      ${absorbHtml}
      ${buySellHtml}
      ${flowHtml}
      <td class="${confirmClass}">${barsLabel}</td>
      <td>${b.signals?.join(", ") ?? b.hint ?? "-"}</td>
    </tr>`;
  }).join("");
}

// ── Volume Time Series (har 1m changes) ────────────────────────────────────

function startVolumeTimeTracking(symbol, expiry) {
  stopVolumeTimeTracking();
  volumeHistoryData = [];
  fetchVolumeHistory(symbol, expiry);
  volumePollTimer = setInterval(() => fetchVolumeHistory(symbol, expiry), 30000);
}

function stopVolumeTimeTracking() {
  if (volumePollTimer) {
    clearInterval(volumePollTimer);
    volumePollTimer = null;
  }
  volumeHistoryData = [];
  if (window.atmVolChartInstance) { window.atmVolChartInstance.destroy(); window.atmVolChartInstance = null; }
  if (window.atmVolChart2Instance) { window.atmVolChart2Instance.destroy(); window.atmVolChart2Instance = null; }
  [atmVolTag, atmVolTag2].forEach(el => { el.textContent = "No data"; });
  [atmVolAtm, atmVolAtm2].forEach(el => { el.textContent = "-"; });
  [atmVolTotalCe, atmVolTotalCe2].forEach(el => { el.textContent = "-"; });
  [atmVolTotalPe, atmVolTotalPe2].forEach(el => { el.textContent = "-"; });
}

async function fetchVolumeHistory(symbol, expiry) {
  try {
    const params = new URLSearchParams({ symbol });
    if (expiry) params.set("expiry", expiry);
    const resp = await api(`/api/volume/history?${params.toString()}`);
    const data = resp.data || [];
    if (!data.length) return;
    volumeHistoryData = data;
    renderVolumeTimeCharts(data);
  } catch (_) { /* silent */ }
}

function renderVolumeTimeCharts(data) {
  renderSingleVolumeChart(data, 5);
  renderSingleVolumeChart(data, 2);
}

function renderSingleVolumeChart(data, range) {
  const canvas = range === 5 ? atmVolCanvas : atmVolCanvas2;
  const chartRef = range === 5 ? "atmVolChartInstance" : "atmVolChart2Instance";
  const totalCeEl = range === 5 ? atmVolTotalCe : atmVolTotalCe2;
  const totalPeEl = range === 5 ? atmVolTotalPe : atmVolTotalPe2;
  const tag = range === 5 ? atmVolTag : atmVolTag2;
  const atmEl = range === 5 ? atmVolAtm : atmVolAtm2;
  const ceKey = `ce${range}`;
  const peKey = `pe${range}`;

  const labels = data.map(d => {
    const t = new Date(d.ts);
    const hh = String(t.getHours()).padStart(2, "0");
    const mm = String(t.getMinutes()).padStart(2, "0");
    return `${hh}:${mm}`;
  });
  const ceData = data.map(d => d[ceKey]);
  const peData = data.map(d => d[peKey]);

  const latest = data[data.length - 1];
  atmEl.textContent = latest.atm;
  totalCeEl.textContent = Number(latest[ceKey]).toLocaleString("en-IN");
  totalPeEl.textContent = Number(latest[peKey]).toLocaleString("en-IN");
  tag.textContent = `CE +${range}: ${Number(latest[ceKey]).toLocaleString("en-IN")}  |  PE −${range}: ${Number(latest[peKey]).toLocaleString("en-IN")}`;

  const chart = window[chartRef];
  if (chart) {
    chart.data.labels = labels;
    chart.data.datasets[0].data = ceData;
    chart.data.datasets[1].data = peData;
    chart.update("none");
    return;
  }

  const ctx = canvas.getContext("2d");
  window[chartRef] = new Chart(ctx, {
    type: "line",
    data: {
      labels,
      datasets: [
        {
          label: `CE +${range}`,
          data: ceData,
          borderColor: "#16a34a",
          backgroundColor: "rgba(22,163,74,0.08)",
          borderWidth: 2,
          pointRadius: 1,
          pointHoverRadius: 4,
          tension: 0.3,
          fill: true,
        },
        {
          label: `PE −${range}`,
          data: peData,
          borderColor: "#dc2626",
          backgroundColor: "rgba(220,38,38,0.08)",
          borderWidth: 2,
          pointRadius: 1,
          pointHoverRadius: 4,
          tension: 0.3,
          fill: true,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      animation: { duration: 0 },
      interaction: { mode: "index", intersect: false },
      plugins: {
        legend: { position: "top", labels: { boxWidth: 12, padding: 12, font: { size: 11 } } },
        tooltip: {
          backgroundColor: "rgba(33, 29, 24, 0.92)",
          padding: 10,
          callbacks: {
            label: (ctx) => `  ${ctx.dataset.label}: ${Number(ctx.parsed.y).toLocaleString("en-IN")}`,
          },
        },
      },
      scales: {
        x: {
          ticks: { font: { size: 9 }, maxRotation: 40 },
          grid: { display: false },
          title: { display: true, text: "Time", color: "#6c6257", font: { size: 10 } },
        },
        y: {
          beginAtZero: true,
          ticks: { font: { size: 9 }, callback: (v) => Number(v).toLocaleString("en-IN") },
          grid: { color: "rgba(0,0,0,0.06)" },
          title: { display: true, text: "Volume", color: "#6c6257", font: { size: 10 } },
        },
      },
    },
  });
}

// ── CE/PE Volume Profile Chart (purana wala) ────────────────────────────────

function renderCePeVolumeProfile(profile) {
  if (!profile || !profile.labels?.length) {
    cePeVolTag.textContent = "No data";
    if (cePeChartInstance) { cePeChartInstance.destroy(); cePeChartInstance = null; }
    return;
  }
  cePeVolTag.textContent = `${profile.labels.length} strikes`;

  const atmIdx = profile.labels.indexOf(String(Math.round(profile.atmStrike)));

  if (cePeChartInstance) { cePeChartInstance.destroy(); }

  cePeChartInstance = new Chart(cePeVolCanvas, {
    type: "line",
    data: {
      labels: profile.labels,
      datasets: [
        {
          label: "CE Volume",
          data: profile.ceVolumes,
          backgroundColor: "rgba(22, 163, 74, 0.12)",
          borderColor: "rgba(22, 163, 74, 0.9)",
          borderWidth: 2,
          pointBackgroundColor: "rgba(22, 163, 74, 0.8)",
          pointRadius: 3,
          pointHoverRadius: 6,
          fill: true,
          tension: 0.4,
        },
        {
          label: "PE Volume",
          data: profile.peVolumes,
          backgroundColor: "rgba(220, 38, 38, 0.12)",
          borderColor: "rgba(220, 38, 38, 0.9)",
          borderWidth: 2,
          pointBackgroundColor: "rgba(220, 38, 38, 0.8)",
          pointRadius: 3,
          pointHoverRadius: 6,
          fill: true,
          tension: 0.4,
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      interaction: { mode: "index", intersect: false },
      plugins: {
        legend: { position: "top", labels: { boxWidth: 12, padding: 12, font: { size: 11 } } },
        tooltip: {
          backgroundColor: "rgba(33, 29, 24, 0.92)",
          titleFont: { size: 12 },
          bodyFont: { size: 12 },
          padding: 10,
          callbacks: {
            label: (ctx) => {
              const val = Number(ctx.parsed.y).toLocaleString("en-IN");
              return `  ${ctx.dataset.label}: ${val}`;
            },
          },
        },
      },
      scales: {
        x: {
          ticks: {
            font: { size: 10, weight: ctx => ctx.index === atmIdx ? "bold" : "normal" },
            maxRotation: 40,
            color: ctx => ctx.index === atmIdx ? "#ff9f40" : "#6c6257",
          },
          grid: { display: false },
        },
        y: {
          beginAtZero: true,
          ticks: {
            font: { size: 10 },
            callback: (v) => Number(v).toLocaleString("en-IN"),
          },
          grid: { color: "rgba(0,0,0,0.06)" },
        },
      },
    },
    plugins: [{
      id: "cePeAtmLine",
      afterDraw(chart) {
        if (atmIdx < 0) return;
        const meta = chart.getDatasetMeta(0);
        const point = meta.data[atmIdx];
        if (!point) return;
        const x = point.x;
        const yScale = chart.scales.y;
        const ctx = chart.ctx;
        ctx.save();
        ctx.setLineDash([4, 3]);
        ctx.strokeStyle = "rgba(255, 159, 64, 0.6)";
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.moveTo(x, yScale.top);
        ctx.lineTo(x, yScale.bottom);
        ctx.stroke();
        ctx.restore();
      },
    }],
  });
}

async function deepScanBackfills() {
  try {
    const symbol = symbolSelect.value;
    const expiry = expirySelect.value;
    if (!symbol) {
      setStatus("Pehle symbol select karo.", true);
      return;
    }
    backfillTag.textContent = "Scanning…";
    backfillRows.innerHTML  = '<tr><td colspan="17">Deep scan chal raha hai — option bars fetch ho rahe hain…</td></tr>';
    setStatus(`Deep scan: ${symbol} ke liye option bars fetch ho rahe hain…`);
    const payload = await api("/api/symbol/strike-backfills", {
      method: "POST",
      body: JSON.stringify({ symbol, expiry, maxStrikes: 10 })
    });
    renderBackfills(payload.backfills || [], payload.summary || {});
    const barsNote = payload.barsFetched ? "Bar-confirmed results." : "Bars unavailable — snapshot results.";
    setStatus(`Deep scan complete. ${barsNote}`);
  } catch (error) {
    backfillTag.textContent = "Scan failed";
    backfillRows.innerHTML  = `<tr><td colspan="17">Error: ${error.message}</td></tr>`;
    setStatus(error.message, true);
  }
}

// ─────────────────────────────────────────────────────────────────────────────

// ── Combined PCR ─────────────────────────────────────────────────────────────
const fetchCombinedPcrButton = document.getElementById("fetchCombinedPcrButton");
const combinedPcrFeedTag     = document.getElementById("combinedPcrFeedTag");
const cPcrCombined           = document.getElementById("cPcrCombined");
const cPcrCombinedLabel      = document.getElementById("cPcrCombinedLabel");
const cPcrNormal             = document.getElementById("cPcrNormal");
const cPcrNormalLabel        = document.getElementById("cPcrNormalLabel");
const cPcrMarketSentiment    = document.getElementById("cPcrMarketSentiment");
const cPcrIndexSentiment     = document.getElementById("cPcrIndexSentiment");
const cPcrTotalCe            = document.getElementById("cPcrTotalCe");
const cPcrTotalPe            = document.getElementById("cPcrTotalPe");
const cPcrFetched            = document.getElementById("cPcrFetched");
const cPcrAsOf               = document.getElementById("cPcrAsOf");
const cPcrBar                = document.getElementById("cPcrBar");
const cPcrBarMarker          = document.getElementById("cPcrBarMarker");
const combinedPcrRows        = document.getElementById("combinedPcrRows");
const combinedPcrErrors      = document.getElementById("combinedPcrErrors");
const cPcrStatus             = document.getElementById("cPcrStatus");

function sentimentColor(sentiment) {
  const s = (sentiment || "").toUpperCase();
  if (s.includes("STRONGLY BULLISH")) return "#14532d";
  if (s.includes("BULLISH"))          return "#166534";
  if (s.includes("NEUTRAL"))          return "#78350f";
  if (s.includes("STRONGLY BEARISH")) return "#7f1d1d";
  if (s.includes("BEARISH"))          return "#b91c1c";
  return "var(--muted)";
}

function pcrToBarPct(pcr) {
  const clamped = Math.max(0.5, Math.min(1.5, pcr));
  return Math.round(((clamped - 0.5) / 1.0) * 100);
}

function fmtOi(val) {
  if (!val && val !== 0) return "—";
  const n = Number(val);
  if (n >= 1e7) return (n / 1e7).toFixed(2) + " Cr";
  if (n >= 1e5) return (n / 1e5).toFixed(2) + " L";
  return n.toLocaleString("en-IN");
}

function renderCombinedPcr(data) {
  const cp = Number(data.combinedPcr || 0);
  const np = Number(data.normalPcr   || 0);

  cPcrCombined.textContent       = cp ? cp.toFixed(4) : "—";
  cPcrCombined.style.color       = sentimentColor(data.marketSentiment);
  cPcrCombinedLabel.textContent  = `${data.fetchedSymbols} / ${data.targetSymbols} symbols`;

  cPcrNormal.textContent         = np ? np.toFixed(4) : "—";
  cPcrNormal.style.color         = sentimentColor(data.indexSentiment);

  cPcrMarketSentiment.textContent = data.marketSentiment || "—";
  cPcrMarketSentiment.style.color = sentimentColor(data.marketSentiment);

  cPcrIndexSentiment.textContent  = data.indexSentiment || "—";
  cPcrIndexSentiment.style.color  = sentimentColor(data.indexSentiment);

  cPcrTotalCe.textContent = fmtOi(data.totalCeOi);
  cPcrTotalPe.textContent = fmtOi(data.totalPeOi);
  cPcrFetched.textContent = `${data.fetchedSymbols} / ${data.targetSymbols}`;
  cPcrAsOf.textContent    = (data.asOf || "").replace("T", " ").substring(0, 19);

  // Visual bar
  const barPct = cp ? pcrToBarPct(cp) : 50;
  cPcrBar.style.width       = barPct + "%";
  cPcrBarMarker.style.left  = barPct + "%";
  cPcrBar.style.background  = cp >= 1.0 ? "#16a34a" : "#dc2626";

  // Feed tag
  combinedPcrFeedTag.textContent = `PCR ${cp.toFixed(2)} | ${data.marketSentiment}`;
  combinedPcrFeedTag.style.color = sentimentColor(data.marketSentiment);

  // Status line inside panel
  if (cPcrStatus) {
    const autoOn = !!combinedPcrTimer;
    cPcrStatus.textContent = autoOn
      ? `Auto-refresh ON — har 2 min mein update hoga`
      : `Manual mode — "Fetch" button dabao ya auto-refresh ON karo`;
    cPcrStatus.style.color = autoOn ? "#166534" : "var(--muted)";
  }

  // Per-symbol table
  const rows = data.perSymbol || [];
  if (!rows.length) {
    combinedPcrRows.innerHTML = `<tr><td colspan="8" style="color:var(--muted)">No data.</td></tr>`;
    return;
  }
  combinedPcrRows.innerHTML = rows.map(row => {
    const pcr     = Number(row.pcr || 0);
    const diff    = row.peOi - row.ceOi;
    const sign    = diff >= 0 ? "+" : "−";
    const diffStr = `${sign}${fmtOi(Math.abs(diff))} ${diff >= 0 ? "PE" : "CE"}`;
    const color   = sentimentColor(row.sentiment);
    const bold    = (pcr >= 1.1 || pcr < 0.9) ? "font-weight:700" : "";
    return `<tr>
      <td><strong>${row.symbol}</strong></td>
      <td style="font-size:11px;color:var(--muted)">${row.isIndex ? "INDEX" : "STOCK"}</td>
      <td>${row.spot ? row.spot.toLocaleString("en-IN") : "—"}</td>
      <td style="color:${color};${bold}">${pcr.toFixed(4)}</td>
      <td>${fmtOi(row.ceOi)}</td>
      <td>${fmtOi(row.peOi)}</td>
      <td style="color:${diff >= 0 ? "#166534" : "#b91c1c"};font-size:12px">${diffStr}</td>
      <td style="color:${color};font-weight:700;font-size:12px">${row.sentiment || "—"}</td>
    </tr>`;
  }).join("");

  const errKeys = Object.keys(data.errors || {});
  if (combinedPcrErrors) {
    combinedPcrErrors.textContent = errKeys.length
      ? `⚠ Failed: ${errKeys.join(", ")}`
      : "";
  }
}

// Silent version — auto-refresh ke liye, button state change nahi karta
async function fetchCombinedPcrSilent() {
  if (!combinedPcrFeedTag) return; // combined PCR section not in DOM
  if (combinedPcrFetching) return; // already running
  combinedPcrFetching = true;
  try {
    if (combinedPcrFeedTag) combinedPcrFeedTag.textContent = "Updating…";
    const data = await api("/api/combined-pcr", {
      method: "POST",
      body: JSON.stringify({})
    });
    renderCombinedPcr(data);
    combinedPcrFetchedOnce = true;
  } catch (err) {
    if (combinedPcrFeedTag) combinedPcrFeedTag.textContent = "Error";
  } finally {
    combinedPcrFetching = false;
  }
}

// Manual button version — status message bhi dikhata hai
async function fetchCombinedPcr() {
  if (!fetchCombinedPcrButton || !combinedPcrFeedTag) return;
  if (combinedPcrFetching) {
    setStatus("Combined PCR already fetch ho raha hai — please wait…");
    return;
  }
  fetchCombinedPcrButton.disabled    = true;
  fetchCombinedPcrButton.textContent = "Fetching…";
  combinedPcrFeedTag.textContent     = "Loading…";
  setStatus("Fetching combined PCR across all F&O symbols — 10-20 sec lag sakte hain…");
  combinedPcrFetching = true;
  try {
    const data = await api("/api/combined-pcr", {
      method: "POST",
      body: JSON.stringify({})
    });
    renderCombinedPcr(data);
    combinedPcrFetchedOnce = true;
    setStatus(`Combined PCR: ${data.combinedPcr} (${data.marketSentiment}) | ${data.fetchedSymbols} symbols | ${data.asOf}`);
  } catch (error) {
    combinedPcrFeedTag.textContent = "Error";
    setStatus(error.message, true);
  } finally {
    combinedPcrFetching            = false;
    fetchCombinedPcrButton.disabled    = false;
    fetchCombinedPcrButton.textContent = "Fetch Combined PCR";
  }
}

connectForm.addEventListener("submit", connectLive);
refreshUniverseButton.addEventListener("click", () => refreshUniverse());
analyzeButton.addEventListener("click", () => analyzeSymbol());
loadMasterButton.addEventListener("click", loadLocalMaster);
backfillScanBtn.addEventListener("click", deepScanBackfills);
if (fetchCombinedPcrButton) fetchCombinedPcrButton.addEventListener("click", fetchCombinedPcr);
expirySelect.addEventListener("change", () => analyzeSymbol());
autoRefreshSelect.addEventListener("change", () => {
  persistInputs();
  syncAutoRefresh();
});
clientIdInput.addEventListener("input", persistInputs);
accessTokenInput.addEventListener("input", persistInputs);
masterPathInput.addEventListener("input", persistInputs);
symbolSelect.addEventListener("change", () => {
  resetExpirySelection();
  persistInputs();
  stopVolumeTimeTracking();
});

setupBfSortHandlers();
// Migration: remove any previously-persisted access token from localStorage.
const _migrationPrefs = loadPrefs();
if (_migrationPrefs.accessToken) {
  delete _migrationPrefs.accessToken;
  savePrefs(_migrationPrefs);
}
connectWs();
bootstrap();

