const STORAGE_KEY = "study-dashboard-state-v2";
const WATCHLIST_KEY = "study-dashboard-watchlist-v1";

const fields = Array.from(document.querySelectorAll("[data-store]"));
const symbolInput = document.getElementById("symbolInput");
const refreshChartsButton = document.getElementById("refreshChartsButton");
const openTvButton = document.getElementById("openTvButton");
const resetButton = document.getElementById("resetButton");
const watchSymbol = document.getElementById("watchSymbol");
const watchSetup = document.getElementById("watchSetup");
const addWatchButton = document.getElementById("addWatchButton");
const watchlistRows = document.getElementById("watchlistRows");
const watchRowTemplate = document.getElementById("watchRowTemplate");
const engineStatus = document.getElementById("engineStatus");
const stateValue = document.getElementById("stateValue");
const biasValue = document.getElementById("biasValue");
const flowValue = document.getElementById("flowValue");
const leadersValue = document.getElementById("leadersValue");
const engineRows = document.getElementById("engineRows");
let widgetScriptPromise;

const LEADERS = [
  { tv: "NSE:HDFCBANK", yahoo: "HDFCBANK.NS", weight: 19.0 },
  { tv: "NSE:ICICIBANK", yahoo: "ICICIBANK.NS", weight: 14.1 },
  { tv: "NSE:AXISBANK", yahoo: "AXISBANK.NS", weight: 10.0 },
  { tv: "NSE:SBIN", yahoo: "SBIN.NS", weight: 9.9 },
  { tv: "NSE:KOTAKBANK", yahoo: "KOTAKBANK.NS", weight: 9.7 },
  { tv: "NSE:FEDERALBNK", yahoo: "FEDERALBNK.NS", weight: 6.18 },
  { tv: "NSE:INDUSINDBK", yahoo: "INDUSINDBK.NS", weight: 4.8 },
  { tv: "NSE:AUBANK", yahoo: "AUBANK.NS", weight: 4.49 },
  { tv: "NSE:BANKBARODA", yahoo: "BANKBARODA.NS", weight: 4.45 },
  { tv: "NSE:CANBK", yahoo: "CANBK.NS", weight: 4.06 }
];

function loadState() {
  try {
    return JSON.parse(localStorage.getItem(STORAGE_KEY) || "{}");
  } catch {
    return {};
  }
}

function saveState(nextState) {
  localStorage.setItem(STORAGE_KEY, JSON.stringify(nextState));
}

function hydrateFields() {
  const state = loadState();
  fields.forEach((field) => {
    const key = field.dataset.store;
    if (!(key in state)) {
      return;
    }
    if (field.type === "checkbox") {
      field.checked = Boolean(state[key]);
      return;
    }
    field.value = state[key];
  });
  symbolInput.value = state.symbol || symbolInput.value;
}

function persistField(field) {
  const state = loadState();
  const key = field.dataset.store;
  state[key] = field.type === "checkbox" ? field.checked : field.value;
  saveState(state);
}

fields.forEach((field) => {
  field.addEventListener("input", () => persistField(field));
  field.addEventListener("change", () => persistField(field));
});

function persistSymbol() {
  const state = loadState();
  state.symbol = symbolInput.value.trim();
  saveState(state);
}

symbolInput.addEventListener("input", persistSymbol);
symbolInput.addEventListener("change", () => {
  persistSymbol();
  renderCharts();
});

refreshChartsButton.addEventListener("click", () => {
  persistSymbol();
  renderCharts();
});

openTvButton.addEventListener("click", () => {
  const symbol = encodeURIComponent(symbolInput.value.trim() || "NSE:BANKNIFTY");
  const url = `https://www.tradingview.com/chart/?symbol=${symbol}`;
  window.open(url, "_blank", "noopener");
});

resetButton.addEventListener("click", () => {
  if (!window.confirm("Clear all local notes and watchlist from this dashboard?")) {
    return;
  }
  localStorage.removeItem(STORAGE_KEY);
  localStorage.removeItem(WATCHLIST_KEY);
  window.location.reload();
});

function loadWatchlist() {
  try {
    return JSON.parse(localStorage.getItem(WATCHLIST_KEY) || "[]");
  } catch {
    return [];
  }
}

function saveWatchlist(items) {
  localStorage.setItem(WATCHLIST_KEY, JSON.stringify(items));
}

function mapToYahooSymbol(tvSymbol) {
  const value = (tvSymbol || "").trim().toUpperCase();
  const known = {
    "NSE:BANKNIFTY": "^NSEBANK",
    "NSE:NIFTY": "^NSEI",
    "NSE:FINNIFTY": "NIFTY_FIN_SERVICE.NS",
    "NSE:HDFCBANK": "HDFCBANK.NS",
    "NSE:ICICIBANK": "ICICIBANK.NS",
    "NSE:AXISBANK": "AXISBANK.NS",
    "NSE:SBIN": "SBIN.NS",
    "NSE:KOTAKBANK": "KOTAKBANK.NS"
  };

  if (known[value]) {
    return known[value];
  }

  if (value.includes(":")) {
    const parts = value.split(":");
    if (parts[0] === "NSE") {
      return `${parts[1]}.NS`;
    }
    return parts[1];
  }

  return value;
}

function safeDiv(a, b) {
  return !b ? 0 : a / b;
}

function sma(values, length) {
  const result = Array(values.length).fill(null);
  let sum = 0;
  for (let i = 0; i < values.length; i += 1) {
    const value = values[i] ?? 0;
    sum += value;
    if (i >= length) {
      sum -= values[i - length] ?? 0;
    }
    if (i >= length - 1) {
      result[i] = sum / length;
    }
  }
  return result;
}

function ema(values, length) {
  const result = Array(values.length).fill(null);
  const alpha = 2 / (length + 1);
  let prev = null;

  for (let i = 0; i < values.length; i += 1) {
    const value = values[i] ?? 0;
    prev = prev === null ? value : value * alpha + prev * (1 - alpha);
    result[i] = prev;
  }

  return result;
}

function computeVwap(bars) {
  let pv = 0;
  let vv = 0;

  return bars.map((bar) => {
    const typical = (bar.high + bar.low + bar.close) / 3;
    const volume = Math.max(bar.volume || 0, 0);
    pv += typical * volume;
    vv += volume;
    return vv > 0 ? pv / vv : bar.close;
  });
}

function aggregateBars(bars, bucketMinutes) {
  if (!bars.length) {
    return [];
  }

  const aggregated = [];
  let current = null;

  bars.forEach((bar) => {
    const bucket = Math.floor(bar.timestamp / (bucketMinutes * 60 * 1000));

    if (!current || current.bucket !== bucket) {
      if (current) {
        aggregated.push(current);
      }
      current = {
        bucket,
        timestamp: bucket * bucketMinutes * 60 * 1000,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
        volume: bar.volume || 0
      };
      return;
    }

    current.high = Math.max(current.high, bar.high);
    current.low = Math.min(current.low, bar.low);
    current.close = bar.close;
    current.volume += bar.volume || 0;
  });

  if (current) {
    aggregated.push(current);
  }

  return aggregated;
}

async function fetchYahooBars(symbol, interval = "5m", range = "7d") {
  const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=${interval}&range=${range}&includePrePost=false&events=div%2Csplits`;
  const response = await fetch(url);
  if (!response.ok) {
    throw new Error(`Data request failed for ${symbol}.`);
  }

  const payload = await response.json();
  const result = payload?.chart?.result?.[0];
  const quote = result?.indicators?.quote?.[0];
  const timestamps = result?.timestamp || [];

  if (!result || !quote || !timestamps.length) {
    throw new Error(`No data returned for ${symbol}.`);
  }

  const bars = [];
  timestamps.forEach((stamp, index) => {
    const open = quote.open?.[index];
    const high = quote.high?.[index];
    const low = quote.low?.[index];
    const close = quote.close?.[index];
    const volume = quote.volume?.[index] ?? 0;

    if ([open, high, low, close].some((value) => value === null || value === undefined)) {
      return;
    }

    bars.push({
      timestamp: stamp * 1000,
      open,
      high,
      low,
      close,
      volume
    });
  });

  return bars;
}

function analyzeTimeframe(bars, label) {
  if (!bars.length) {
    return {
      label,
      trend: "NO DATA",
      rvol: 0,
      effort: 0,
      closeVsVwap: "NA"
    };
  }

  const closes = bars.map((bar) => bar.close);
  const opens = bars.map((bar) => bar.open);
  const highs = bars.map((bar) => bar.high);
  const lows = bars.map((bar) => bar.low);
  const volumes = bars.map((bar) => bar.volume || 0);
  const volumeSma = sma(volumes, 20);
  const vwaps = computeVwap(bars);
  const last = bars[bars.length - 1];
  const lastIndex = bars.length - 1;
  const range = Math.max(highs[lastIndex] - lows[lastIndex], 0.000001);
  const rvol = safeDiv(volumes[lastIndex], volumeSma[lastIndex] || 0);
  const effort = rvol * safeDiv(closes[lastIndex] - opens[lastIndex], range);
  const closeVsVwap = closes[lastIndex] > vwaps[lastIndex] ? "Above" : closes[lastIndex] < vwaps[lastIndex] ? "Below" : "At";
  const trend = closes[lastIndex] > vwaps[lastIndex] && effort > 0.12
    ? "BULL"
    : closes[lastIndex] < vwaps[lastIndex] && effort < -0.12
      ? "BEAR"
      : "MIXED";

  const highest20 = Math.max(...highs.slice(Math.max(0, lastIndex - 19), lastIndex + 1));
  const lowest20 = Math.min(...lows.slice(Math.max(0, lastIndex - 19), lastIndex + 1));
  const rangeMid = (highest20 + lowest20) / 2;
  const balancePct = safeDiv(Math.abs(closes[lastIndex] - rangeMid), Math.max(highest20 - lowest20, 0.000001));
  const state = balancePct < 0.2 ? "BALANCE" : closes[lastIndex] > rangeMid ? "IMBALANCE UP" : "IMBALANCE DOWN";

  return {
    label,
    trend,
    state,
    rvol,
    effort,
    closeVsVwap,
    close: last.close,
    vwap: vwaps[lastIndex]
  };
}

function leaderSignalFromBars(bars) {
  if (bars.length < 25) {
    return 0;
  }

  const closes = bars.map((bar) => bar.close);
  const ema21 = ema(closes, 21);
  const vwaps = computeVwap(bars);
  const last = bars.length - 1;
  return closes[last] > ema21[last] && closes[last] > vwaps[last]
    ? 1
    : closes[last] < ema21[last] && closes[last] < vwaps[last]
      ? -1
      : 0;
}

async function computeLeaderBias() {
  const settled = await Promise.allSettled(
    LEADERS.map(async (leader) => {
      const bars = await fetchYahooBars(leader.yahoo, "15m", "5d");
      return leaderSignalFromBars(aggregateBars(bars, 15)) * leader.weight;
    })
  );

  let weighted = 0;
  let total = 0;

  settled.forEach((entry, index) => {
    total += LEADERS[index].weight;
    if (entry.status === "fulfilled") {
      weighted += entry.value;
    }
  });

  return total ? weighted / total : 0;
}

function paintEngine(summary, rows, leaderBias) {
  stateValue.textContent = summary.state;
  biasValue.textContent = summary.bias;
  flowValue.textContent = summary.flow;
  leadersValue.textContent = leaderBias > 0.2 ? "CONF BULL" : leaderBias < -0.2 ? "CONF BEAR" : "MIXED";

  engineRows.innerHTML = rows.map((row) => `
    <tr>
      <td>${row.label}</td>
      <td>${row.trend}</td>
      <td>${row.rvol.toFixed(2)}</td>
      <td>${row.effort.toFixed(2)}</td>
      <td>${row.closeVsVwap}</td>
    </tr>
  `).join("");
}

function setChartMessage(message) {
  ["tvChart1D", "tvChart4H", "tvChart1H"].forEach((id) => {
    const el = document.getElementById(id);
    if (el) {
      el.innerHTML = `<div style="padding:16px;color:#6f6257;">${message}</div>`;
    }
  });
}

function loadTradingViewScript() {
  if (widgetScriptPromise) {
    return widgetScriptPromise;
  }

  widgetScriptPromise = new Promise((resolve, reject) => {
    if (window.TradingView && window.TradingView.widget) {
      resolve();
      return;
    }

    const script = document.createElement("script");
    script.src = "https://s3.tradingview.com/tv.js";
    script.async = true;
    script.onload = resolve;
    script.onerror = () => reject(new Error("Unable to load TradingView widget script."));
    document.head.appendChild(script);
  });

  return widgetScriptPromise;
}

function renderWidget(containerId, interval, symbol) {
  const container = document.getElementById(containerId);
  if (!container) {
    return;
  }

  container.innerHTML = "";
  const host = document.createElement("div");
  const hostId = `${containerId}-host`;
  host.id = hostId;
  host.style.width = "100%";
  host.style.height = "100%";
  container.appendChild(host);

  new window.TradingView.widget({
    autosize: true,
    symbol,
    interval,
    timezone: "Asia/Kolkata",
    theme: "light",
    style: "1",
    locale: "en",
    enable_publishing: false,
    allow_symbol_change: true,
    hide_side_toolbar: false,
    hide_top_toolbar: false,
    withdateranges: true,
    details: false,
    studies: [],
    container_id: hostId,
    overrides: {
      "paneProperties.background": "#fffdf7",
      "paneProperties.vertGridProperties.color": "#efe4d2",
      "paneProperties.horzGridProperties.color": "#efe4d2",
      "symbolWatermarkProperties.transparency": 92
    }
  });
}

async function renderCharts() {
  const symbol = symbolInput.value.trim() || "NSE:BANKNIFTY";
  setChartMessage("Loading TradingView widgets...");
  engineStatus.textContent = "Loading simplified MMPro engine data...";

  try {
    await loadTradingViewScript();
    renderWidget("tvChart1D", "D", symbol);
    renderWidget("tvChart4H", "240", symbol);
    renderWidget("tvChart1H", "60", symbol);
  } catch (error) {
    const detail = error && error.message ? ` Details: ${error.message}` : "";
    setChartMessage(`Charts could not load here. Check browser internet access and reload the page.${detail}`);
  }

  try {
    const yahooSymbol = mapToYahooSymbol(symbol);
    const intradayBars = await fetchYahooBars(yahooSymbol, "5m", "5d");
    const tf5 = aggregateBars(intradayBars, 5);
    const tf15 = aggregateBars(intradayBars, 15);
    const tf60 = aggregateBars(intradayBars, 60);
    const tf240 = aggregateBars(intradayBars, 240);
    const dailyBars = await fetchYahooBars(yahooSymbol, "1d", "6mo");

    const rows = [
      analyzeTimeframe(tf5, "1m proxy"),
      analyzeTimeframe(tf5, "5m"),
      analyzeTimeframe(tf15, "15m"),
      analyzeTimeframe(tf60, "1H"),
      analyzeTimeframe(tf240, "4H"),
      analyzeTimeframe(dailyBars, "1D")
    ];

    const primary = rows[4] || rows[5];
    const execution = rows[3];
    const leaderBias = await computeLeaderBias();
    const flow = execution.trend === "BULL" && execution.effort > 0.2
      ? "BULL FLOW"
      : execution.trend === "BEAR" && execution.effort < -0.2
        ? "BEAR FLOW"
        : "MIXED FLOW";
    const bias = primary.trend === "BULL" && leaderBias >= 0
      ? "BULL BIAS"
      : primary.trend === "BEAR" && leaderBias <= 0
        ? "BEAR BIAS"
        : leaderBias > 0.3
          ? "REV UP WATCH"
          : leaderBias < -0.3
            ? "REV DN WATCH"
            : "BALANCE";

    paintEngine(
      {
        state: primary.state,
        bias,
        flow
      },
      rows,
      leaderBias
    );

    engineStatus.textContent = `Simplified MMPro data loaded for ${symbol}. This is a JS approximation of your Pine logic, not full script parity.`;
  } catch (error) {
    stateValue.textContent = "-";
    biasValue.textContent = "-";
    flowValue.textContent = "-";
    leadersValue.textContent = "-";
    engineRows.innerHTML = `<tr><td colspan="5">Engine data could not load. ${error.message}</td></tr>`;
    engineStatus.textContent = "Engine fetch failed. Public data may be blocked for this symbol or by the browser. Try a stock like NSE:HDFCBANK first to confirm the engine path works.";
  }
}

function renderWatchlist() {
  const items = loadWatchlist();
  watchlistRows.innerHTML = "";

  if (!items.length) {
    const empty = document.createElement("p");
    empty.className = "subtle";
    empty.textContent = "No symbols added yet. Add setups you want to monitor from your single chart session.";
    watchlistRows.appendChild(empty);
    return;
  }

  items.forEach((item, index) => {
    const row = watchRowTemplate.content.firstElementChild.cloneNode(true);
    row.querySelector(".watch-symbol").textContent = item.symbol;
    row.querySelector(".watch-setup").textContent = item.setup;

    const status = row.querySelector(".watch-status");
    status.value = item.status;
    status.addEventListener("change", () => {
      const nextItems = loadWatchlist();
      nextItems[index].status = status.value;
      saveWatchlist(nextItems);
      renderWatchlist();
    });

    row.querySelector(".delete-watch").addEventListener("click", () => {
      const nextItems = loadWatchlist().filter((_, itemIndex) => itemIndex !== index);
      saveWatchlist(nextItems);
      renderWatchlist();
    });

    watchlistRows.appendChild(row);
  });
}

addWatchButton.addEventListener("click", () => {
  const symbol = watchSymbol.value.trim();
  const setup = watchSetup.value.trim();

  if (!symbol || !setup) {
    window.alert("Add both symbol and setup.");
    return;
  }

  const items = loadWatchlist();
  items.unshift({
    symbol,
    setup,
    status: "Watching"
  });
  saveWatchlist(items);
  watchSymbol.value = "";
  watchSetup.value = "";
  renderWatchlist();
});

hydrateFields();
renderWatchlist();
renderCharts();
