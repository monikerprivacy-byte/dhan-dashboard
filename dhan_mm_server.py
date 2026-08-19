from __future__ import annotations

import asyncio
import concurrent.futures
import csv
import io
import json
import math
import os
import queue
import socket
import statistics
import threading
import time
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qsl, urlparse
from urllib.request import ProxyHandler, Request, build_opener
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

try:
    from dhanhq import DhanContext, MarketFeed
except ImportError:
    DhanContext = None
    MarketFeed = None

try:
    import websockets
    import websockets.sync.server
except ImportError:
    websockets = None  # type: ignore[assignment]


HOST = "127.0.0.1"
PORT = int(os.environ.get("DHAN_MM_PORT", "8987"))
ROOT = Path(__file__).resolve().parent

# ── Dhan API Rate Limiter ──────────────────────────────────────────────────────
# Dhan allows roughly 30 req/min per endpoint category.
# Hum conservative limit use karte hain: max 2 req/sec, max 25 req/min.
class DhanRateLimiter:
    """Token bucket + per-minute sliding window rate limiter.

    Har _request_json call se pehle acquire() call hoti hai.
    Agar limit hit ho to automatically wait karta hai — 429 milne se pehle hi ruk jaata hai.
    """
    def __init__(
        self,
        calls_per_second: float = 2.0,   # max concurrent burst
        calls_per_minute: int   = 25,    # conservative Dhan limit
    ) -> None:
        self._lock          = threading.Lock()
        self._cps           = calls_per_second
        self._cpm           = calls_per_minute
        self._min_interval  = 1.0 / calls_per_second  # seconds between calls
        self._last_call     = 0.0
        self._minute_window: deque[float] = deque()   # timestamps of last N calls

    def acquire(self) -> None:
        with self._lock:
            now = time.monotonic()

            # ── Per-minute window check ──────────────────────────────────────
            # Remove timestamps older than 60 seconds
            while self._minute_window and now - self._minute_window[0] > 60:
                self._minute_window.popleft()

            if len(self._minute_window) >= self._cpm:
                # Kitna wait karna hai jab tak oldest slot expire ho
                wait = 60.0 - (now - self._minute_window[0]) + 0.1
                if wait > 0:
                    time.sleep(wait)
                now = time.monotonic()
                while self._minute_window and now - self._minute_window[0] > 60:
                    self._minute_window.popleft()

            # ── Per-second spacing ───────────────────────────────────────────
            elapsed = now - self._last_call
            if elapsed < self._min_interval:
                time.sleep(self._min_interval - elapsed)
                now = time.monotonic()

            self._last_call = now
            self._minute_window.append(now)

    def on_429(self) -> None:
        """429 milne ke baad extra cooldown."""
        with self._lock:
            self._minute_window.clear()
        time.sleep(8.0)   # 8 sec rest before any new call


# ── Response Cache ─────────────────────────────────────────────────────────────
# Same parameters ke saath baar baar same endpoint call karna waste hai.
# TTL-based in-memory cache — server restart pe reset hota hai.
class _CacheEntry:
    __slots__ = ("value", "expires_at")
    def __init__(self, value: Any, ttl: float) -> None:
        self.value      = value
        self.expires_at = time.monotonic() + ttl

class ResponseCache:
    def __init__(self) -> None:
        self._lock  = threading.Lock()
        self._store: dict[str, _CacheEntry] = {}

    def get(self, key: str) -> Any:
        with self._lock:
            entry = self._store.get(key)
            if entry and time.monotonic() < entry.expires_at:
                return entry.value
            return None

    def set(self, key: str, value: Any, ttl: float) -> None:
        with self._lock:
            self._store[key] = _CacheEntry(value, ttl)

    def invalidate(self, prefix: str = "") -> None:
        with self._lock:
            if prefix:
                keys = [k for k in self._store if k.startswith(prefix)]
                for k in keys:
                    del self._store[k]
            else:
                self._store.clear()


# ── Parquet Data Store ─────────────────────────────────────────────────────────
# Har analysis snapshot ko parquet file mein append karta hai.
# 2-month TTL — purani files auto-delete hoti hain.
# Pyarrow + pandas required; agar available nahi hain to silently skip.

try:
    import pandas as pd
    import pyarrow.parquet as pq
    HAS_PARQUET = True
except ImportError:
    pd = None
    pq = None
    HAS_PARQUET = False


class ParquetStore:
    """Option chain snapshots aur strike backfills ko parquet mein store karta hai.

    Har din ki alag file — append hoti rahegi.
    2-month retention — usse purani files prune ho jayengi.
    """

    def __init__(self, root: Path | None = None, retention_days: int = 60) -> None:
        self.root = (root or ROOT / "data" / "parquet").resolve()
        self.retention_days = retention_days
        self.snapshot_dir = self.root / "option_snapshots"
        self.backfill_dir = self.root / "strike_backfills"
        self.snapshot_dir.mkdir(parents=True, exist_ok=True)
        self.backfill_dir.mkdir(parents=True, exist_ok=True)
        self._prune_old()

    # ── internal helpers ───────────────────────────────────────────────────

    @staticmethod
    def _now() -> datetime:
        """Return timezone-naive datetime (IST). File ops ke liye."""
        return datetime.now(IST).replace(tzinfo=None)

    @staticmethod
    def _date_str(dt: datetime | None = None) -> str:
        return (dt or ParquetStore._now()).strftime("%Y-%m-%d")

    def _read_df(self, directory: Path, date: str) -> pd.DataFrame:
        path = directory / f"{date}.parquet"
        if path.exists() and HAS_PARQUET:
            return pd.read_parquet(path)
        return pd.DataFrame()

    def _write_df(self, directory: Path, date: str, df: pd.DataFrame) -> None:
        if not HAS_PARQUET:
            return
        path = directory / f"{date}.parquet"
        df.to_parquet(path, index=False)

    def _prune_old(self) -> None:
        if not HAS_PARQUET:
            return
        cutoff = self._now() - timedelta(days=self.retention_days)
        for directory in (self.snapshot_dir, self.backfill_dir):
            if not directory.exists():
                continue
            for path in directory.iterdir():
                if path.suffix != ".parquet":
                    continue
                try:
                    file_date = datetime.strptime(path.stem, "%Y-%m-%d")
                    if file_date < cutoff:
                        path.unlink()
                except (ValueError, OSError):
                    continue

    # ── save helpers ───────────────────────────────────────────────────────

    def save_snapshot(self, symbol: str, expiry: str, options: dict[str, Any], structure: dict[str, Any]) -> None:
        """Analyze_option_chain ka result + market_state store karo."""
        if not HAS_PARQUET:
            return
        now = self._now()
        row = {
            "timestamp":         now,
            "symbol":            symbol,
            "expiry":            expiry,
            "spot":              options.get("spot"),
            "pcr":               options.get("putCallOiRatio"),
            "support_strike":    options.get("supportStrike"),
            "resistance_strike": options.get("resistanceStrike"),
            "iv_score":          (options.get("combinedIv") or {}).get("score"),
            "iv_value":          (options.get("combinedIv") or {}).get("value"),
            "iv_bias":           (options.get("combinedIv") or {}).get("bias"),
            "trap_score":        (options.get("trapSignal") or {}).get("score"),
            "trap_state":        (options.get("trapSignal") or {}).get("state"),
            "max_pain_strike":   (options.get("maxPain") or {}).get("strike"),
            "max_pain_strength": (options.get("maxPain") or {}).get("pullStrength"),
            "gex_net":           (options.get("gex") or {}).get("netGex"),
            "gex_regime":        (options.get("gex") or {}).get("regime"),
            "liquidity_state":   options.get("liquidityState"),
            "backfill_total":    (options.get("backfillSummary") or {}).get("totalFound"),
            "backfill_strong":   (options.get("backfillSummary") or {}).get("strongFills"),
            "backfill_active":   (options.get("backfillSummary") or {}).get("activeFills"),
            "backfill_bias":     (options.get("backfillSummary") or {}).get("overallBias"),
            "market_bias":       structure.get("bias"),
            "market_state":      structure.get("state"),
            "market_close":      structure.get("close"),
            "market_atr":        structure.get("atr"),
            "oi_delta_build":    (options.get("oiDelta") or {}).get("totalBuild"),
            "oi_delta_unwind":   (options.get("oiDelta") or {}).get("totalUnwind"),
            "deep_support":      (options.get("deepSupportZone") or {}).get("active"),
            "vab_active":        (options.get("vacuumAbsorptionBottom") or {}).get("active"),
        }
        date = self._date_str(now)
        df_new = pd.DataFrame([row])
        df_existing = self._read_df(self.snapshot_dir, date)
        df_combined = pd.concat([df_existing, df_new], ignore_index=True)
        self._write_df(self.snapshot_dir, date, df_combined)

    def save_backfills(self, symbol: str, expiry: str, backfills: list[dict[str, Any]]) -> None:
        """Per-strike backfill records store karo."""
        if not HAS_PARQUET or not backfills:
            return
        now = self._now()
        rows = []
        for bf in backfills:
            bars = bf.get("barsSignal") or {}
            rows.append({
                "timestamp":     now,
                "symbol":        symbol,
                "expiry":        expiry,
                "opt_type":      bf.get("optType"),
                "strike":        bf.get("strike"),
                "ltp":           bf.get("ltp"),
                "grav_level":    bf.get("gravLevel"),
                "dist_pct":      bf.get("distPct"),
                "vol_oi_ratio":  bf.get("volOiRatio"),
                "spread_pct":    bf.get("spreadPct"),
                "bid_pressure":  bf.get("bidPressure"),
                "oi":            bf.get("oi"),
                "volume":        bf.get("volume"),
                "iv":            bf.get("iv"),
                "delta":         bf.get("delta"),
                "is_atm":        bf.get("isAtm"),
                "is_otm":        bf.get("isOtm"),
                "fill_type":     bf.get("fillType"),
                "state":         bf.get("state"),
                "score":         bf.get("score"),
                "dist_from_spot": bf.get("distFromSpot"),
                "backfill_confirmed": bars.get("backfillConfirmed"),
                "buy_vol_est":   bf.get("buyVolEst"),
                "sell_vol_est":  bf.get("sellVolEst"),
                "resting_liq":   bf.get("restingLiq"),
                "absorb_qty":    bf.get("absorbQty"),
                "oi_chg":        bf.get("oiChg"),
                "oi_flow":       bf.get("oiFlow"),
                "signals":       "; ".join(bf.get("signals") or []),
            })
        date = self._date_str(now)
        df_new = pd.DataFrame(rows)
        df_existing = self._read_df(self.backfill_dir, date)
        df_combined = pd.concat([df_existing, df_new], ignore_index=True)
        self._write_df(self.backfill_dir, date, df_combined)

    # ── query helpers ──────────────────────────────────────────────────────

    def query_snapshots(
        self, symbol: str | None = None, days: int = 30,
    ) -> pd.DataFrame:
        if not HAS_PARQUET:
            return pd.DataFrame()
        cutoff = self._now() - timedelta(days=days)
        frames: list[pd.DataFrame] = []
        for path in sorted(self.snapshot_dir.glob("*.parquet")):
            try:
                file_date = datetime.strptime(path.stem, "%Y-%m-%d")
                if file_date < cutoff:
                    continue
            except ValueError:
                continue
            df = pd.read_parquet(path)
            if symbol:
                df = df[df["symbol"] == symbol]
            if not df.empty:
                frames.append(df)
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    def query_backfills(
        self, symbol: str | None = None, days: int = 30, min_score: float = 0,
    ) -> pd.DataFrame:
        if not HAS_PARQUET:
            return pd.DataFrame()
        cutoff = self._now() - timedelta(days=days)
        frames: list[pd.DataFrame] = []
        for path in sorted(self.backfill_dir.glob("*.parquet")):
            try:
                file_date = datetime.strptime(path.stem, "%Y-%m-%d")
                if file_date < cutoff:
                    continue
            except ValueError:
                continue
            df = pd.read_parquet(path)
            if symbol:
                df = df[df["symbol"] == symbol]
            if min_score:
                df = df[df["score"] >= min_score]
            if not df.empty:
                frames.append(df)
        return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


# Global singletons — DhanClient mein inject honge
_RATE_LIMITER   = DhanRateLimiter(calls_per_second=2.0, calls_per_minute=25)
_RESPONSE_CACHE = ResponseCache()
try:
    IST = ZoneInfo("Asia/Kolkata")
except ZoneInfoNotFoundError:
    IST = timezone(timedelta(hours=5, minutes=30))

_PARQUET_STORE  = ParquetStore()

# Cache TTLs (seconds)
_TTL = {
    "option_chain": 18,   # option chain 18 sec cache
    "expiries":     300,  # expiries 5 min cache — rarely change
    "bars":         20,   # intraday bars
    "ohlc":         12,   # market OHLC
    "combined_pcr": 90,   # combined PCR 90 sec cache
}
INSTRUMENT_MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"
DIRECT_OPENER = build_opener(ProxyHandler({}))

DEFAULT_UNIVERSE = [
    "NIFTY", "BANKNIFTY", "SENSEX",
    "RELIANCE", "HDFCBANK", "ICICIBANK", "SBIN", "TCS",
]

WS_PORT = int(os.environ.get("DHAN_MM_WS_PORT", "8988"))

_WS_RELAY: WSTickRelay | None = None

def get_ws_relay() -> WSTickRelay:
    global _WS_RELAY
    if _WS_RELAY is None:
        _WS_RELAY = WSTickRelay()
    return _WS_RELAY

# ── F&O Universe for Combined PCR ─────────────────────────────────────────────
# Ye sirf woh symbols hain jinke options actively trade hote hain.
# Combined PCR inhi sabke CE+PE OI ka aggregate hai — single-symbol PCR se
# zyada reliable market-wide sentiment signal deta hai.
FNO_UNIVERSE = [
    "NIFTY",
    "BANKNIFTY",
    "SENSEX",
    "RELIANCE",
    "HDFCBANK",
    "ICICIBANK",
    "SBIN",
    "TCS",
    "INFY",
    "AXISBANK",
    "KOTAKBANK",
    "LT",
    "BHARTIARTL",
    "ITC",
    "HCLTECH",
    "BAJFINANCE",
    "MARUTI",
    "SUNPHARMA",
    "ADANIENT",
]

SYMBOL_ALIASES = {
    "NIFTY": {"NIFTY 50", "NIFTY", "NIFTY INDEX"},
    "BANKNIFTY": {"NIFTY BANK", "BANKNIFTY", "BANK NIFTY"},
    "SENSEX": {"SENSEX"},
    "M&M": {"M&M", "M & M", "MAHINDRA & MAHINDRA", "M&M LTD"},
    "LT": {"LT", "L&T", "LARSEN & TOUBRO"},
    "BHARTIARTL": {"BHARTIARTL", "BHARTI AIRTEL"},
    "BAJFINANCE": {"BAJFINANCE", "BAJAJ FINANCE"},
    "HCLTECH": {"HCLTECH", "HCL TECHNOLOGIES"},
    "ASIANPAINT": {"ASIANPAINT", "ASIAN PAINTS"},
    "SUNPHARMA": {"SUNPHARMA", "SUN PHARMACEUTICAL"},
    "ADANIENT": {"ADANIENT", "ADANI ENTERPRISES"},
}

BUILTIN_INSTRUMENT_ROWS = {
    "NIFTY": {
        "SECURITY_ID": "13",
        "SYMBOL_NAME": "NIFTY",
        "DISPLAY_NAME": "Nifty 50",
        "INSTRUMENT": "INDEX",
        "EXCH_ID": "NSE",
        "SEGMENT": "I",
        "UNDERLYING_SYMBOL": "NIFTY",
    },
    "BANKNIFTY": {
        "SECURITY_ID": "25",
        "SYMBOL_NAME": "BANKNIFTY",
        "DISPLAY_NAME": "Nifty Bank",
        "INSTRUMENT": "INDEX",
        "EXCH_ID": "NSE",
        "SEGMENT": "I",
        "UNDERLYING_SYMBOL": "BANKNIFTY",
    },
    "SENSEX": {
        "SECURITY_ID": "51",
        "SYMBOL_NAME": "SENSEX",
        "DISPLAY_NAME": "Sensex",
        "INSTRUMENT": "INDEX",
        "EXCH_ID": "BSE",
        "SEGMENT": "I",
        "UNDERLYING_SYMBOL": "SENSEX",
    },
    "RELIANCE": {
        "SECURITY_ID": "2885",
        "SYMBOL_NAME": "RELIANCE",
        "DISPLAY_NAME": "Reliance Industries Ltd",
        "INSTRUMENT": "EQUITY",
        "EXCH_ID": "NSE",
        "SEGMENT": "E",
        "UNDERLYING_SYMBOL": "RELIANCE",
    },
    "TCS": {
        "SECURITY_ID": "11536",
        "SYMBOL_NAME": "TCS",
        "DISPLAY_NAME": "Tata Consultancy Services Ltd",
        "INSTRUMENT": "EQUITY",
        "EXCH_ID": "NSE",
        "SEGMENT": "E",
        "UNDERLYING_SYMBOL": "TCS",
    },
}


def json_response(handler: BaseHTTPRequestHandler, payload: Any, status: int = 200) -> None:
    body = json.dumps(payload).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json; charset=utf-8")
    handler.send_header("Content-Length", str(len(body)))
    handler.send_header("Access-Control-Allow-Origin", "*")
    handler.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
    handler.send_header("Access-Control-Allow-Headers", "Content-Type")
    handler.end_headers()
    handler.wfile.write(body)


def load_static_file(name: str) -> tuple[bytes, str]:
    path = ROOT / name
    data = path.read_bytes()
    content_type = {
        ".html": "text/html; charset=utf-8",
        ".css": "text/css; charset=utf-8",
        ".js": "application/javascript; charset=utf-8",
    }.get(path.suffix.lower(), "application/octet-stream")
    return data, content_type


@dataclass
class SessionState:
    client_id: str = ""
    access_token: str = ""
    last_connected_at: str = ""

    def connected(self) -> bool:
        return bool(self.client_id and self.access_token)

    def public_payload(self) -> dict[str, Any]:
        return {
            "connected": self.connected(),
            "clientId": self.client_id,
            "connectedAt": self.last_connected_at,
            "tokenHint": mask_token(self.access_token),
        }


def mask_token(token: str) -> str:
    if len(token) < 8:
        return ""
    return f"{token[:4]}...{token[-4:]}"


def normalize_symbol(value: str) -> str:
    return "".join(ch for ch in value.upper() if ch.isalnum())


def canonical_symbol_from_row(row: dict[str, str]) -> str:
    raw = (row.get("SYMBOL_NAME") or row.get("DISPLAY_NAME") or "").upper()
    if "NIFTY BANK" in raw:
        return "BANKNIFTY"
    if "NIFTY 50" in raw or raw == "NIFTY":
        return "NIFTY"
    if "SENSEX" in raw:
        return "SENSEX"
    return raw.replace(" ", "")


def map_underlying_segment(row: dict[str, str]) -> str:
    instrument = (row.get("INSTRUMENT") or "").upper()
    exchange = (row.get("EXCH_ID") or "").upper()
    if instrument == "INDEX":
        return "IDX_I"
    if exchange == "BSE":
        return "BSE_EQ"
    return "NSE_EQ"


def map_quote_segment(row: dict[str, str]) -> str:
    return map_underlying_segment(row)


def map_instrument_type(row: dict[str, str]) -> str:
    instrument = (row.get("INSTRUMENT") or "").upper()
    return "INDEX" if instrument == "INDEX" else "EQUITY"


def safe_div(a: float, b: float) -> float:
    return 0.0 if not b else a / b


def _pcr_label(pcr: float) -> str:
    """PCR value ko human-readable market sentiment label mein convert karo.

    PCR > 1.3  → Strongly Bullish (heavy put writing = floor support)
    PCR 1.1–1.3 → Bullish
    PCR 0.9–1.1 → Neutral
    PCR 0.7–0.9 → Bearish
    PCR < 0.7   → Strongly Bearish (heavy call writing = ceiling pressure)
    """
    if pcr <= 0:
        return "NO DATA"
    if pcr >= 1.3:
        return "STRONGLY BULLISH"
    if pcr >= 1.1:
        return "BULLISH"
    if pcr >= 0.9:
        return "NEUTRAL"
    if pcr >= 0.7:
        return "BEARISH"
    return "STRONGLY BEARISH"


def instrument_master_candidates() -> list[Path]:
    names = [
        "api-scrip-master-detailed.csv",
        "api-scrip-master.csv",
        "dhan-scrip-master.csv",
    ]
    bases = [
        ROOT,
        ROOT / "data",
        ROOT / "cache",
        Path.home() / "Downloads",
        Path.home() / "Desktop",
        Path.home() / "Documents",
    ]
    candidates: list[Path] = []
    for base in bases:
        for name in names:
            candidates.append(base / name)
    return candidates


def tcp_check(host: str, port: int) -> dict[str, Any]:
    try:
        sock = socket.create_connection((host, port), timeout=8)
        sock.close()
        return {"ok": True, "host": host, "port": port}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "host": host, "port": port, "detail": str(exc)}


def builtin_row_for_symbol(symbol: str) -> dict[str, str] | None:
    alias_set = SYMBOL_ALIASES.get(symbol.upper(), {symbol})
    for alias in alias_set:
      normalized = normalize_symbol(alias)
      for key, row in BUILTIN_INSTRUMENT_ROWS.items():
          if normalize_symbol(key) == normalized or normalize_symbol(row.get("SYMBOL_NAME", "")) == normalized:
              return dict(row)
    row = BUILTIN_INSTRUMENT_ROWS.get(symbol.upper())
    return dict(row) if row else None


def is_cash_underlying_row(row: dict[str, str]) -> bool:
    instrument = (row.get("INSTRUMENT") or "").upper()
    segment = (row.get("SEGMENT") or "").upper()
    series = (row.get("SERIES") or "").upper()
    if instrument == "INDEX":
        return segment == "I"
    if instrument != "EQUITY" or segment != "E":
        return False
    return series in {"EQ", "A"}


def row_preference_score(row: dict[str, str]) -> int:
    instrument = (row.get("INSTRUMENT") or "").upper()
    exchange = (row.get("EXCH_ID") or "").upper()
    series = (row.get("SERIES") or "").upper()
    score = 0
    if instrument == "INDEX":
        score += 1000
    elif instrument == "EQUITY":
        score += 800
    if exchange == "NSE":
        score += 200
    elif exchange == "BSE":
        score += 100
    if series == "EQ":
        score += 50
    elif series == "A":
        score += 25
    return score


def within_live_market_window(now: datetime | None = None) -> bool:
    current = now or datetime.now(IST)
    if current.weekday() >= 5:
        return False
    minute_of_day = current.hour * 60 + current.minute
    return 9 * 60 + 15 <= minute_of_day <= 15 * 60 + 30


FNO_START_MIN = 9 * 60 + 15   # 9:15 AM IST
FNO_END_MIN   = 15 * 60 + 30  # 3:30 PM IST


def within_fno_hours(now: datetime | None = None) -> bool:
    current = now or datetime.now(IST)
    if current.weekday() >= 5:
        return False
    m = current.hour * 60 + current.minute
    return FNO_START_MIN <= m <= FNO_END_MIN


def market_status_payload() -> dict[str, Any]:
    now = datetime.now(IST)
    m = now.hour * 60 + now.minute
    is_weekend = now.weekday() >= 5
    if is_weekend:
        return {"open": False, "label": "Weekend", "nextOpen": "Mon 9:15 AM"}
    if m < FNO_START_MIN:
        return {"open": False, "label": "Pre-market", "nextOpen": "Today 9:15 AM"}
    if m > FNO_END_MIN:
        return {"open": False, "label": "Market closed", "nextOpen": "Next trading day 9:15 AM"}
    remaining = FNO_END_MIN - m
    return {"open": True, "label": "Open", "remainingMin": remaining}


def iso_now() -> str:
    return datetime.now(IST).isoformat(timespec="seconds")


def map_marketfeed_exchange(row: dict[str, str]) -> int | None:
    if MarketFeed is None:
        return None
    segment = map_underlying_segment(row)
    if segment == "IDX_I":
        return MarketFeed.IDX
    if segment == "NSE_EQ":
        return MarketFeed.NSE
    if segment == "BSE_EQ":
        return MarketFeed.BSE
    if segment == "NSE_FNO":
        return MarketFeed.NSE_FNO
    if segment == "BSE_FNO":
        return MarketFeed.BSE_FNO
    return None


def configure_dhan_ws_proxy_bypass() -> None:
    bypass_hosts = {"api-feed.dhan.co", "depth-api-feed.dhan.co"}
    for env_name in ("NO_PROXY", "no_proxy"):
        current = os.environ.get(env_name, "")
        current_hosts = {item.strip() for item in current.split(",") if item.strip()}
        merged = sorted(current_hosts | bypass_hosts)
        os.environ[env_name] = ",".join(merged)


# ── WebSocket tick relay (browser clients) ────────────────────────────────────

class WSTickRelay:
    """Broadcasts live ticks from Dhan WebSocket to browser clients via WS."""

    def __init__(self) -> None:
        self._clients: set[Any] = set()
        self._queue: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self._thread: threading.Thread | None = None
        self._server: Any = None

    @property
    def client_count(self) -> int:
        return len(self._clients)

    def start(self) -> None:
        if websockets is None:
            print("websockets library not available — WS relay disabled")
            return
        if self._thread and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._run, daemon=True, name="ws-relay")
        self._thread.start()
        print(f"WS tick relay listening on ws://0.0.0.0:{WS_PORT}")

    def stop(self) -> None:
        self._queue.put_nowait(None)

    def enqueue_tick(self, symbol: str, tick: dict[str, Any]) -> None:
        try:
            self._queue.put_nowait({"symbol": symbol} | tick)
        except queue.Full:
            pass

    def _run(self) -> None:
        async def handler(websocket: Any) -> None:
            self._clients.add(websocket)
            try:
                async for _message in websocket:
                    pass  # keep connection open
            finally:
                self._clients.discard(websocket)

        async def broadcaster() -> None:
            while True:
                item = await asyncio.get_event_loop().run_in_executor(None, self._queue.get)
                if item is None:
                    break
                if not self._clients:
                    continue
                msg = json.dumps(item, default=str)
                websockets.broadcast(self._clients, msg)  # type: ignore[arg-type]

        async def main() -> None:
            async with websockets.serve(handler, "0.0.0.0", WS_PORT):  # type: ignore[arg-type]
                await broadcaster()

        asyncio.run(main())

    def broadcast_payload(self, payload: dict[str, Any]) -> None:
        """Push a full universe payload (e.g. from REST fallback) to all clients."""
        self.enqueue_tick("_payload", payload)


class LiveUniverseFeed:
    def __init__(self, owner: "DhanClient") -> None:
        self.owner = owner
        self._lock = threading.Lock()
        self._feed: Any = None
        self._feed_thread: threading.Thread | None = None
        self._quotes: dict[str, dict[str, Any]] = {}
        self._rest_cache: dict[str, Any] = {}
        self._rest_fetched_at: datetime | None = None
        self._rest_as_of = ""
        self._symbol_by_feed_key: dict[tuple[int, str], str] = {}
        self._status = "idle"
        self._mode = "snapshot"
        self._last_error = ""
        self._last_started_at = ""
        self._last_message_at = ""
        self._retry_after: datetime | None = None
        self._last_pressure_score: float | None = None
        self._last_pressure_at = ""

    def status_payload(self) -> dict[str, Any]:
        with self._lock:
            return {
                "mode": self._mode,
                "status": self._status,
                "lastError": self._last_error,
                "lastStartedAt": self._last_started_at,
                "lastMessageAt": self._last_message_at,
                "restAsOf": self._rest_as_of,
                "retryAfter": self._retry_after.isoformat(timespec="seconds") if self._retry_after else "",
                "wsEnabled": MarketFeed is not None and DhanContext is not None,
            }

    def stop(self) -> None:
        with self._lock:
            feed = self._feed
            self._feed = None
            self._feed_thread = None
            self._symbol_by_feed_key = {}
            self._mode = "snapshot"
            self._status = "stopped"
            self._retry_after = None
        if feed is not None:
            try:
                feed.close_connection()
            except Exception:
                pass

    def ensure_running(self) -> bool:
        if MarketFeed is None or DhanContext is None:
            with self._lock:
                self._mode = "snapshot"
                self._status = "library_missing"
                self._last_error = "Install dhanhq to enable live WebSocket mode."
            return False
        if not self.owner.session.connected():
            with self._lock:
                self._mode = "snapshot"
                self._status = "no_session"
            return False
        if not within_live_market_window():
            with self._lock:
                self._mode = "snapshot"
                self._status = "outside_live_window"
            return False
        with self._lock:
            if self._retry_after and datetime.now(IST) < self._retry_after:
                self._mode = "snapshot"
                self._status = "ws_cooldown"
                return False
            running = bool(self._feed_thread and self._feed_thread.is_alive() and self._feed is not None)
        if running:
            return True
        return self._start_feed()

    def universe_payload(self) -> dict[str, Any]:
        live_ready = self.ensure_running()
        if live_ready:
            quotes = self._merged_quotes()
            rows = build_universe_scan(quotes)
            status = self.status_payload()
            return self._build_payload(rows, status["lastMessageAt"] or status["restAsOf"] or iso_now(), status)
        if not self.owner.session.connected():
            status = self.status_payload()
            rows = build_universe_scan({})
            return self._build_payload(rows, status["restAsOf"] or iso_now(), status)
        quotes = self._refresh_rest_cache(force=True)
        rows = build_universe_scan(quotes)
        status = self.status_payload()
        return self._build_payload(rows, status["restAsOf"] or iso_now(), status)

    def _build_payload(self, rows: list[dict[str, Any]], as_of: str, status: dict[str, Any]) -> dict[str, Any]:
        pressure = summarize_universe_pressure(rows)
        shift = self._observe_pressure_shift(pressure["score"], as_of)
        return {
            "rows": rows,
            "pressure": pressure | shift | evaluate_universe_trap_risk(pressure | shift),
            "asOf": as_of,
            "feedMode": status["mode"],
            "feedStatus": status["status"],
            "feedError": status["lastError"],
        }

    def _observe_pressure_shift(self, next_score: float, as_of: str) -> dict[str, Any]:
        with self._lock:
            previous = self._last_pressure_score
            previous_at = self._last_pressure_at
            self._last_pressure_score = next_score
            self._last_pressure_at = as_of
        if previous is None:
            return {"delta": 0.0, "shift": "Initializing"}
        delta = round(next_score - previous, 2)
        if delta >= 4:
            shift = "Bear pressure rising"
        elif delta <= -4:
            shift = "Bear pressure fading"
        else:
            shift = "Pressure mostly steady"
        return {"delta": delta, "shift": shift, "previousAsOf": previous_at}

    def _start_feed(self) -> bool:
        try:
            rows = [self.owner.resolve_symbol(symbol) for symbol in DEFAULT_UNIVERSE]
            symbol_map: dict[tuple[int, str], str] = {}
            instruments: list[tuple[int, str, int]] = []
            for symbol, row in zip(DEFAULT_UNIVERSE, rows, strict=False):
                exchange_code = map_marketfeed_exchange(row)
                if exchange_code is None:
                    continue
                security_id = str(row["SECURITY_ID"])
                symbol_map[(exchange_code, security_id)] = symbol
                instruments.append((exchange_code, security_id, MarketFeed.Quote))

            if not instruments:
                raise ValueError("No universe instruments available for live feed subscription.")

            configure_dhan_ws_proxy_bypass()
            ctx = DhanContext(self.owner.session.client_id, self.owner.session.access_token)
            feed = MarketFeed(
                ctx,
                instruments,
                version="v2",
                on_message=self._handle_tick,
                on_error=self._handle_error,
                on_close=self._handle_close,
            )
            thread = feed.start()
            self._refresh_rest_cache(force=True)
            with self._lock:
                self._feed = feed
                self._feed_thread = thread
                self._symbol_by_feed_key = symbol_map
                self._mode = "websocket"
                self._status = "connecting"
                self._last_error = ""
                self._last_started_at = iso_now()
                self._retry_after = None
            return True
        except Exception as exc:  # noqa: BLE001
            with self._lock:
                self._mode = "snapshot"
                self._status = "start_failed"
                self._last_error = str(exc)
                self._retry_after = datetime.now(IST) + timedelta(minutes=2)
            return False

    def _handle_tick(self, _feed: Any, data: Any) -> None:
        if not isinstance(data, dict):
            return
        security_id = str(data.get("security_id") or "")
        exchange_segment = data.get("exchange_segment")
        if exchange_segment is None or not security_id:
            return
        with self._lock:
            symbol = self._symbol_by_feed_key.get((int(exchange_segment), security_id))
            if not symbol:
                return
            current = self._quotes.get(symbol, {})
            current["symbol"] = symbol
            if data.get("LTP") not in {None, ""}:
                current["lastPrice"] = float(data["LTP"])
            current["ohlc"] = {
                "open": float(data.get("open") or current.get("ohlc", {}).get("open") or 0.0),
                "close": float(data.get("close") or current.get("ohlc", {}).get("close") or 0.0),
                "high": float(data.get("high") or current.get("ohlc", {}).get("high") or 0.0),
                "low": float(data.get("low") or current.get("ohlc", {}).get("low") or 0.0),
            }
            current["lastTradeTime"] = data.get("LTT") or current.get("lastTradeTime")
            self._quotes[symbol] = current
            self._status = "live"
            self._mode = "websocket"
            self._last_message_at = iso_now()
            self._last_error = ""
        # Push live tick to browser WS clients
        relay = get_ws_relay()
        if relay.client_count:
            prev_close = current.get("ohlc", {}).get("close") or 0
            ltp = current.get("lastPrice") or 0
            change_pct = round((ltp - prev_close) / prev_close * 100, 2) if prev_close else 0
            relay.enqueue_tick(symbol, {
                "type": "tick",
                "ltp": ltp,
                "changePct": change_pct,
                "high": current.get("ohlc", {}).get("high"),
                "low": current.get("ohlc", {}).get("low"),
                "asOf": iso_now(),
            })

    def _handle_error(self, _feed: Any, error: Any) -> None:
        with self._lock:
            detail = str(error)
            self._status = "ws_error"
            self._last_error = detail
            self._mode = "snapshot"
            self._retry_after = datetime.now(IST) + timedelta(minutes=2)
            self._feed = None
            self._feed_thread = None

    def _handle_close(self, _feed: Any) -> None:
        with self._lock:
            self._status = "closed"
            self._mode = "snapshot"
            self._feed = None
            self._feed_thread = None

    def _refresh_rest_cache(self, *, force: bool = False) -> dict[str, Any]:
        now = datetime.now(IST)
        with self._lock:
            cache_is_fresh = self._rest_fetched_at is not None and (now - self._rest_fetched_at).total_seconds() < 15
            if self._rest_cache and cache_is_fresh and not force:
                return dict(self._rest_cache)
        quotes = self.owner.fetch_market_ohlc(DEFAULT_UNIVERSE)
        with self._lock:
            self._rest_cache = dict(quotes)
            self._rest_fetched_at = now
            self._rest_as_of = iso_now()
            return dict(self._rest_cache)

    def _merged_quotes(self) -> dict[str, Any]:
        merged = self._refresh_rest_cache(force=False)
        with self._lock:
            live_quotes = json.loads(json.dumps(self._quotes))
        for symbol, live in live_quotes.items():
            row = merged.get(symbol, {"symbol": symbol, "displayName": symbol, "ohlc": {}})
            row["lastPrice"] = live.get("lastPrice", row.get("lastPrice"))
            row["ohlc"] = {
                "open": live.get("ohlc", {}).get("open") or row.get("ohlc", {}).get("open"),
                "close": live.get("ohlc", {}).get("close") or row.get("ohlc", {}).get("close"),
                "high": live.get("ohlc", {}).get("high") or row.get("ohlc", {}).get("high"),
                "low": live.get("ohlc", {}).get("low") or row.get("ohlc", {}).get("low"),
            }
            merged[symbol] = row
        return merged


class DhanClient:
    def __init__(self) -> None:
        self._session = SessionState()
        self._instrument_cache: list[dict[str, str]] | None = None
        self._instrument_index: dict[str, dict[str, str]] = {}
        self._lock = threading.Lock()
        self._instrument_source = "unloaded"
        self._live_universe = LiveUniverseFeed(self)
        # ── OI delta cache: symbol+expiry -> {strike -> {ce_oi, pe_oi, ts}} ──
        self._oi_snapshot: dict[str, dict[str, dict[str, Any]]] = {}

    @property
    def session(self) -> SessionState:
        return self._session

    def connect(self, client_id: str, access_token: str) -> dict[str, Any]:
        self._live_universe.stop()
        self._session = SessionState(
            client_id=client_id.strip(),
            access_token=access_token.strip(),
            last_connected_at=datetime.now(IST).isoformat(timespec="seconds"),
        )
        # Feed lazily start hogi jab scan_universe() ya universe_payload() call hoga
        return self._session.public_payload()

    def get_oi_snapshot(self, symbol: str, expiry: str) -> dict[str, dict[str, Any]]:
        """Return stored OI snapshot for symbol+expiry (empty dict if none)."""
        with self._lock:
            return dict(self._oi_snapshot.get(f"{symbol}:{expiry}", {}))

    def store_oi_snapshot(self, symbol: str, expiry: str, strikes: list[dict[str, Any]]) -> None:
        """Store current OI values as next scan's baseline."""
        key = f"{symbol}:{expiry}"
        snapshot: dict[str, dict[str, Any]] = {}
        for row in strikes:
            k = str(int(row["strike"]))
            snapshot[k] = {
                "ce_oi": float(row["ce"]["oi"]),
                "pe_oi": float(row["pe"]["oi"]),
                "ts": datetime.now(IST).isoformat(timespec="seconds"),
            }
        with self._lock:
            self._oi_snapshot[key] = snapshot

    def ensure_connected(self) -> None:
        if not self._session.connected():
            raise ValueError("Dhan client is not connected yet. Enter Client ID and Access Token first.")

    def _request_json(self, url: str, *, method: str = "GET", payload: dict[str, Any] | None = None, include_client_id: bool = True) -> Any:
        self.ensure_connected()
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "access-token": self._session.access_token,
        }
        if include_client_id:
            headers["client-id"] = self._session.client_id
        data = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")

        max_retries = 3
        for attempt in range(max_retries):
            # Rate limiter — har call se pehle
            _RATE_LIMITER.acquire()
            request = Request(url, data=data, headers=headers, method=method)
            try:
                with DIRECT_OPENER.open(request, timeout=30) as response:
                    charset = response.headers.get_content_charset() or "utf-8"
                    return json.loads(response.read().decode(charset))
            except HTTPError as exc:
                if exc.code == 429:
                    # Rate limit hit — extra cooldown + retry
                    _RATE_LIMITER.on_429()
                    if attempt < max_retries - 1:
                        continue   # retry
                    detail = exc.read().decode("utf-8", errors="replace")
                    raise ValueError(f"Dhan API 429 (rate limit): {detail}") from exc
                detail = exc.read().decode("utf-8", errors="replace")
                raise ValueError(f"Dhan API error {exc.code}: {detail}") from exc
            except URLError as exc:
                raise ValueError(f"Network error while calling Dhan: {exc.reason}") from exc
        raise ValueError("Max retries exhausted for Dhan API call")

    def fetch_profile(self) -> dict[str, Any]:
        return self._request_json("https://api.dhan.co/v2/profile", include_client_id=False)

    def test_connectivity(self) -> dict[str, Any]:
        checks = {
            "apiTcp": tcp_check("api.dhan.co", 443),
            "imagesTcp": tcp_check("images.dhan.co", 443),
            "profileHttp": self._probe_profile_http(),
        }
        return checks

    def _probe_profile_http(self) -> dict[str, Any]:
        if not self._session.connected():
            return {"ok": False, "detail": "No session"}
        request = Request(
            "https://api.dhan.co/v2/profile",
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "access-token": self._session.access_token,
            },
            method="GET",
        )
        try:
            with DIRECT_OPENER.open(request, timeout=20) as response:
                return {"ok": True, "status": response.status}
        except HTTPError as exc:
            return {"ok": False, "status": exc.code, "detail": exc.read().decode("utf-8", errors="replace")}
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "detail": str(exc)}

    def fetch_instrument_master(self, *, force: bool = False) -> list[dict[str, str]]:
        with self._lock:
            if self._instrument_cache is not None and not force:
                return self._instrument_cache
            request = Request(INSTRUMENT_MASTER_URL, headers={"Accept": "text/csv"})
            try:
                with DIRECT_OPENER.open(request, timeout=60) as response:
                    csv_text = response.read().decode("utf-8", errors="replace")
            except URLError as exc:
                auto_loaded = self._try_autoload_local_master()
                if auto_loaded is not None:
                    return auto_loaded
                raise ValueError(f"Unable to fetch Dhan instrument master: {exc.reason}") from exc

            rows = list(csv.DictReader(io.StringIO(csv_text)))
            self._instrument_cache = rows
            self._instrument_index = self._build_instrument_index(rows)
            self._instrument_source = "remote"
            return rows

    def load_instrument_master_from_file(self, path_value: str) -> dict[str, Any]:
        path = Path(path_value).expanduser()
        if not path.is_absolute():
            path = (ROOT / path).resolve()
        if not path.exists():
            raise ValueError(f"Instrument master file not found: {path}")
        rows = list(csv.DictReader(path.read_text(encoding="utf-8", errors="replace").splitlines()))
        if not rows:
            raise ValueError("Instrument master file is empty or invalid.")
        with self._lock:
            self._instrument_cache = rows
            self._instrument_index = self._build_instrument_index(rows)
            self._instrument_source = f"local:{path}"
        return {"loaded": len(rows), "path": str(path)}

    def instrument_status(self) -> dict[str, Any]:
        return {
            "loaded": self._instrument_cache is not None,
            "source": self._instrument_source,
            "builtinReady": True,
            "liveUniverse": self._live_universe.status_payload(),
        }

    def prepare_instrument_master(self) -> dict[str, Any]:
        try:
            self.fetch_instrument_master()
        except ValueError:
            if self._instrument_cache is None:
                self._instrument_source = "builtin_minimal"
        return self.instrument_status()

    def _try_autoload_local_master(self) -> list[dict[str, str]] | None:
        for candidate in instrument_master_candidates():
            if not candidate.exists() or not candidate.is_file():
                continue
            rows = list(csv.DictReader(candidate.read_text(encoding="utf-8", errors="replace").splitlines()))
            if not rows:
                continue
            self._instrument_cache = rows
            self._instrument_index = self._build_instrument_index(rows)
            self._instrument_source = f"local:{candidate}"
            return rows
        return None

    def _build_instrument_index(self, rows: list[dict[str, str]]) -> dict[str, dict[str, str]]:
        index: dict[str, dict[str, str]] = {}
        for row in rows:
            if not is_cash_underlying_row(row):
                continue
            candidates = {
                normalize_symbol(row.get("SYMBOL_NAME", "")),
                normalize_symbol(row.get("DISPLAY_NAME", "")),
                normalize_symbol(row.get("UNDERLYING_SYMBOL", "")),
            }
            for candidate in candidates:
                if candidate:
                    existing = index.get(candidate)
                    if existing is None or row_preference_score(row) > row_preference_score(existing):
                        index[candidate] = row
        return index

    def resolve_symbol(self, symbol: str) -> dict[str, str]:
        try:
            self.fetch_instrument_master()
        except ValueError:
            builtin = builtin_row_for_symbol(symbol)
            if builtin:
                self._instrument_source = self._instrument_source if self._instrument_cache is not None else "builtin_minimal"
                return builtin
            raise
        alias_set = SYMBOL_ALIASES.get(symbol.upper(), {symbol})
        for alias in alias_set:
            row = self._instrument_index.get(normalize_symbol(alias))
            if row:
                return row
        row = self._instrument_index.get(normalize_symbol(symbol))
        if row:
            return row
        builtin = builtin_row_for_symbol(symbol)
        if builtin:
            self._instrument_source = self._instrument_source if self._instrument_cache is not None else "builtin_minimal"
            return builtin
        raise ValueError(f"Unable to resolve symbol `{symbol}` from Dhan instrument master.")

    def fetch_market_ohlc(self, symbols: list[str]) -> dict[str, Any]:
        request_body: dict[str, list[int]] = {}
        symbol_map: dict[str, dict[str, str]] = {}
        for symbol in symbols:
            try:
                row = self.resolve_symbol(symbol)
            except ValueError:
                continue
            segment = map_quote_segment(row)
            security_id = int(row["SECURITY_ID"])
            request_body.setdefault(segment, []).append(security_id)
            symbol_map[f"{segment}:{security_id}"] = row

        if not request_body:
            return {}

        payload = self._request_json("https://api.dhan.co/v2/marketfeed/ohlc", method="POST", payload=request_body)
        data = payload.get("data", {})
        results: dict[str, Any] = {}
        for segment, segment_map in data.items():
            for security_id, values in segment_map.items():
                row = symbol_map.get(f"{segment}:{security_id}")
                if not row:
                    continue
                symbol = canonical_symbol_from_row(row)
                results[symbol] = {
                    "symbol": symbol,
                    "displayName": row.get("DISPLAY_NAME") or row.get("SYMBOL_NAME") or symbol,
                    "securityId": row.get("SECURITY_ID"),
                    "exchangeSegment": map_underlying_segment(row),
                    "instrumentType": map_instrument_type(row),
                    "lastPrice": values.get("last_price"),
                    "ohlc": values.get("ohlc", {}),
                }
        return results

    def _fetch_bars_for_interval(self, row: dict[str, str], interval: str, date_offset_days: int = 0) -> list[dict[str, Any]]:
        """Fetch intraday OHLCV bars from Dhan. date_offset_days=0 => today, 1 => yesterday."""
        from datetime import timedelta
        now = datetime.now(IST)
        target_date = (now - timedelta(days=date_offset_days)).date()
        from_dt = datetime(target_date.year, target_date.month, target_date.day,
                           9, 15, 0, tzinfo=IST)
        to_dt = (datetime(target_date.year, target_date.month, target_date.day,
                          15, 30, 0, tzinfo=IST)
                 if date_offset_days > 0 else now)
        payload = {
            "securityId": row["SECURITY_ID"],
            "exchangeSegment": map_underlying_segment(row),
            "instrument": map_instrument_type(row),
            "interval": interval,
            "oi": False,
            "fromDate": from_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "toDate": to_dt.strftime("%Y-%m-%d %H:%M:%S"),
        }
        raw = self._request_json(
            "https://api.dhan.co/v2/charts/intraday",
            method="POST",
            payload=payload,
            include_client_id=False,
        )
        timestamps = raw.get("timestamp", [])
        bars: list[dict[str, Any]] = []
        for idx, stamp in enumerate(timestamps):
            try:
                bars.append(
                    {
                        "timestamp": int(stamp) * 1000,
                        "open": float(raw["open"][idx]),
                        "high": float(raw["high"][idx]),
                        "low": float(raw["low"][idx]),
                        "close": float(raw["close"][idx]),
                        "volume": float(raw["volume"][idx]),
                    }
                )
            except (KeyError, ValueError, TypeError, IndexError):
                continue
        return bars

    def fetch_intraday_bars(self, row: dict[str, str], interval: str = "5") -> list[dict[str, Any]]:
        """Fetch bars; if today bars too few (early session / off-market), fall back chain:
        5-min today → 1-min today → 5-min yesterday → 1-min yesterday.
        """
        bars = self._fetch_bars_for_interval(row, interval, date_offset_days=0)
        # Early in session (e.g. 9:17 AM) — try 1-min bars first
        if len(bars) < 5 and interval != "1":
            bars_1min = self._fetch_bars_for_interval(row, "1", date_offset_days=0)
            if len(bars_1min) >= len(bars):
                bars = bars_1min
        # Off-market (pre-open, night, weekend) — use previous trading day
        if len(bars) < 5:
            bars = self._fetch_bars_for_interval(row, interval, date_offset_days=1)
            if len(bars) < 5 and interval != "1":
                bars_1min = self._fetch_bars_for_interval(row, "1", date_offset_days=1)
                if len(bars_1min) >= len(bars):
                    bars = bars_1min
            # Weekend: go back 2 more days (Sat → Fri, Sun → Fri)
            if len(bars) < 5:
                bars = self._fetch_bars_for_interval(row, interval, date_offset_days=3)
        return bars

    def fetch_expiries(self, row: dict[str, str]) -> list[str]:
        sec_id    = row["SECURITY_ID"]
        cache_key = f"expiries:{sec_id}"
        cached = _RESPONSE_CACHE.get(cache_key)
        if cached is not None:
            return cached
        payload = {
            "UnderlyingScrip": int(sec_id),
            "UnderlyingSeg": map_underlying_segment(row),
        }
        data   = self._request_json("https://api.dhan.co/v2/optionchain/expirylist", method="POST", payload=payload)
        result = data.get("data", [])
        _RESPONSE_CACHE.set(cache_key, result, _TTL["expiries"])
        return result

    def fetch_option_chain(self, row: dict[str, str], expiry: str) -> dict[str, Any]:
        sec_id    = row["SECURITY_ID"]
        cache_key = f"chain:{sec_id}:{expiry}"
        cached = _RESPONSE_CACHE.get(cache_key)
        if cached is not None:
            return cached
        payload = {
            "UnderlyingScrip": int(sec_id),
            "UnderlyingSeg": map_underlying_segment(row),
            "Expiry": expiry,
        }
        result = self._request_json("https://api.dhan.co/v2/optionchain", method="POST", payload=payload)
        _RESPONSE_CACHE.set(cache_key, result, _TTL["option_chain"])
        return result

    def fetch_option_bars(
        self,
        security_id: str,
        exchange_segment: str = "NSE_FNO",
        interval: str = "1",
    ) -> list[dict[str, Any]]:
        """
        Ek specific option contract ke intraday bars fetch karo.
        Used for OHLC-based backfill confirmation.
        exchange_segment: NSE_FNO (NIFTY/BANKNIFTY), BSE_FNO (SENSEX)
        """
        now = datetime.now(IST)
        from_dt = now.replace(hour=9, minute=15, second=0, microsecond=0)
        payload = {
            "securityId":      security_id,
            "exchangeSegment": exchange_segment,
            "instrument":      "OPTIDX",
            "interval":        interval,
            "oi":              False,
            "fromDate":        from_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "toDate":          now.strftime("%Y-%m-%d %H:%M:%S"),
        }
        raw = self._request_json(
            "https://api.dhan.co/v2/charts/intraday",
            method="POST",
            payload=payload,
            include_client_id=False,
        )
        timestamps = raw.get("timestamp", [])
        bars: list[dict[str, Any]] = []
        for idx, stamp in enumerate(timestamps):
            try:
                bars.append({
                    "timestamp": int(stamp) * 1000,
                    "open":      float(raw["open"][idx]),
                    "high":      float(raw["high"][idx]),
                    "low":       float(raw["low"][idx]),
                    "close":     float(raw["close"][idx]),
                    "volume":    float(raw["volume"][idx]),
                })
            except (KeyError, ValueError, TypeError, IndexError):
                continue
        return bars

    def fetch_atm_option_bars_cache(
        self,
        strikes:          list[dict[str, Any]],
        spot:             float,
        atr:              float,
        exchange_segment: str = "NSE_FNO",
        max_strikes:      int = 6,
    ) -> dict[str, list[dict[str, Any]]]:
        """
        ATM ke aas-paas ke top strikes ke liye bars fetch karo.
        API calls limit karne ke liye sirf max_strikes strikes handle karo.
        Returns: {securityId_str: [bars...]}
        """
        # ATM ke nearest strikes sort karo
        atm_rows = sorted(strikes, key=lambda r: abs(float(r["strike"]) - spot))
        selected = atm_rows[:max_strikes]
        cache: dict[str, list[dict[str, Any]]] = {}
        for row in selected:
            for opt_type in ("ce", "pe"):
                leg    = row[opt_type]
                sec_id = leg.get("securityId")
                ltp    = float(leg.get("ltp") or 0.0)
                if not sec_id or ltp <= 0.5:
                    continue
                try:
                    bars = self.fetch_option_bars(
                        str(sec_id), exchange_segment=exchange_segment
                    )
                    if bars:
                        cache[str(sec_id)] = bars
                except Exception:  # noqa: BLE001
                    pass
        return cache

    def scan_universe(self) -> dict[str, Any]:
        return self._live_universe.universe_payload()

    def fetch_combined_pcr(self, symbols: list[str] | None = None) -> dict[str, Any]:
        """
        Multiple symbols ke option chains fetch karo aur ek combined/aggregate
        PCR compute karo.

        Rate-limit safe: max 2 parallel workers (rate limiter internally spaces calls).
        Full result 90 sec cache — baar baar call karne pe fresh fetch nahi hoga.
        """
        targets = symbols if symbols else FNO_UNIVERSE

        # ── Full result cache (90 sec) ─────────────────────────────────────────
        cache_key = "combined_pcr:" + ",".join(targets)
        cached = _RESPONSE_CACHE.get(cache_key)
        if cached is not None:
            cached["fromCache"] = True
            return cached

        # ── Sequential fetch with rate limiter (2 workers max) ────────────────
        # 19 symbols * ~0.5s spacing = ~10-12 seconds — acceptable, no 429 risk
        def _fetch_one(sym: str) -> tuple[str, dict[str, Any] | None, str]:
            try:
                row      = self.resolve_symbol(sym)
                expiries = self.fetch_expiries(row)   # cached 5 min
                if not expiries:
                    return sym, None, "No expiries found"
                chain = self.fetch_option_chain(row, expiries[0])  # cached 18s
                return sym, chain, ""
            except Exception as exc:  # noqa: BLE001
                return sym, None, str(exc)

        per_symbol: list[dict[str, Any]] = []
        errors: dict[str, str] = {}
        total_ce_oi = 0.0
        total_pe_oi = 0.0
        index_ce_oi = 0.0
        index_pe_oi = 0.0
        index_symbols = {"NIFTY", "BANKNIFTY", "SENSEX"}

        # max_workers=2 — rate limiter already spaces calls; 2 threads = slight parallelism
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            futures = {pool.submit(_fetch_one, sym): sym for sym in targets}
            for future in concurrent.futures.as_completed(futures):
                sym, chain, err = future.result()
                if err or chain is None:
                    errors[sym] = err or "No data"
                    continue

                oc = (chain.get("data") or {}).get("oc") or {}
                sym_ce = 0.0
                sym_pe = 0.0
                for _strike_key, pair in oc.items():
                    ce = pair.get("ce") or {}
                    pe = pair.get("pe") or {}
                    sym_ce += float(ce.get("oi") or 0.0)
                    sym_pe += float(pe.get("oi") or 0.0)

                if sym_ce == 0.0 and sym_pe == 0.0:
                    errors[sym] = "Zero OI — chain empty or off-market"
                    continue

                sym_pcr = round(safe_div(sym_pe, sym_ce), 4)
                spot    = float((chain.get("data") or {}).get("last_price") or 0.0)
                per_symbol.append({
                    "symbol":    sym,
                    "pcr":       sym_pcr,
                    "ceOi":      round(sym_ce),
                    "peOi":      round(sym_pe),
                    "spot":      round(spot, 2),
                    "isIndex":   sym in index_symbols,
                    "sentiment": _pcr_label(sym_pcr),
                })
                total_ce_oi += sym_ce
                total_pe_oi += sym_pe
                if sym in index_symbols:
                    index_ce_oi += sym_ce
                    index_pe_oi += sym_pe

        per_symbol.sort(key=lambda r: r["peOi"], reverse=True)
        combined_pcr  = round(safe_div(total_pe_oi, total_ce_oi), 4)
        index_pcr     = round(safe_div(index_pe_oi, index_ce_oi), 4)

        result = {
            "combinedPcr":     combined_pcr,
            "normalPcr":       index_pcr,
            "perSymbol":       per_symbol,
            "totalCeOi":       round(total_ce_oi),
            "totalPeOi":       round(total_pe_oi),
            "indexCeOi":       round(index_ce_oi),
            "indexPeOi":       round(index_pe_oi),
            "marketSentiment": _pcr_label(combined_pcr),
            "indexSentiment":  _pcr_label(index_pcr),
            "fetchedSymbols":  len(per_symbol),
            "targetSymbols":   len(targets),
            "errors":          errors,
            "fromCache":       False,
            "asOf":            datetime.now(IST).isoformat(timespec="seconds"),
        }
        # Cache result for 90 seconds
        _RESPONSE_CACHE.set(cache_key, result, _TTL["combined_pcr"])
        return result

def compute_vwap(bars: list[dict[str, Any]]) -> list[float]:
    result: list[float] = []
    pv = 0.0
    vv = 0.0
    for bar in bars:
        typical = (bar["high"] + bar["low"] + bar["close"]) / 3
        volume = max(float(bar.get("volume") or 0), 0.0)
        pv += typical * volume
        vv += volume
        result.append(pv / vv if vv else bar["close"])
    return result


def average_true_range(bars: list[dict[str, Any]], length: int = 14) -> float:
    if len(bars) < 2:
        return 0.0
    trs = []
    prev_close = bars[0]["close"]
    for bar in bars[1:]:
        tr = max(
            bar["high"] - bar["low"],
            abs(bar["high"] - prev_close),
            abs(bar["low"] - prev_close),
        )
        trs.append(tr)
        prev_close = bar["close"]
    sample = trs[-length:]
    return sum(sample) / len(sample) if sample else 0.0


def classify_market_mechanics(bars: list[dict[str, Any]]) -> dict[str, Any]:
    if len(bars) < 2:
        raise ValueError("Not enough intraday bars returned to compute structure.")
    # Pad with repeated last bar if < 5 (edge case: very early session or off-market)
    while len(bars) < 5:
        bars = [bars[0]] + bars

    latest = bars[-1]
    last20 = bars[-min(20, len(bars)):]
    vwap = compute_vwap(bars)[-1]
    atr = average_true_range(bars, 14)
    highs = [bar["high"] for bar in last20]
    lows = [bar["low"] for bar in last20]
    volumes = [bar["volume"] for bar in last20]
    session_range = max(highs) - min(lows)
    body = latest["close"] - latest["open"]
    candle_range = max(latest["high"] - latest["low"], 0.01)
    rvol = safe_div(latest["volume"], statistics.fmean(volumes[:-1] or volumes))
    effort = rvol * safe_div(body, candle_range)
    close_vs_vwap = latest["close"] - vwap
    range_compression = safe_div(session_range, max(latest["close"], 1.0))
    near_high = latest["close"] >= max(highs[:-1] or highs) - atr * 0.2
    near_low = latest["close"] <= min(lows[:-1] or lows) + atr * 0.2

    if close_vs_vwap > 0 and effort > 0.18 and near_high:
        state = "BULL_EDGE"
        bias = "Bullish"
        flow = "Acceptance above value"
    elif close_vs_vwap < 0 and effort < -0.18 and near_low:
        state = "BEAR_EDGE"
        bias = "Bearish"
        flow = "Acceptance below value"
    elif abs(close_vs_vwap) <= atr * 0.15 and range_compression < 0.018:
        state = "WAIT"
        bias = "Neutral"
        flow = "Balance / compression"
    elif effort > 0 and close_vs_vwap > 0:
        state = "RANGE_BO"
        bias = "Bullish"
        flow = "Rotation trying to expand up"
    elif effort < 0 and close_vs_vwap < 0:
        state = "TRAP_RISK"
        bias = "Bearish"
        flow = "Expansion weak / failure risk"
    else:
        state = "RANGE_REV"
        bias = "Neutral"
        flow = "Two-way auction"

    return {
        "state": state,
        "bias": bias,
        "flow": flow,
        "close": round(latest["close"], 2),
        "vwap": round(vwap, 2),
        "atr": round(atr, 2),
        "rvol": round(rvol, 2),
        "effort": round(effort, 2),
        "support": round(min(lows[-min(8, len(lows)):]), 2),
        "resistance": round(max(highs[-min(8, len(highs)):]), 2),
    }


def shape_leg(leg: dict[str, Any]) -> dict[str, Any]:
    bid = float(leg.get("top_bid_price") or 0.0)
    ask = float(leg.get("top_ask_price") or 0.0)
    return {
        "securityId": leg.get("security_id"),
        "ltp": round(float(leg.get("last_price") or 0.0), 2),
        "oi": int(float(leg.get("oi") or 0.0)),
        "volume": int(float(leg.get("volume") or 0.0)),
        "iv": round(float(leg.get("implied_volatility") or 0.0), 2),
        "delta": round(float((leg.get("greeks") or {}).get("delta") or 0.0), 3),
        "theta": round(float((leg.get("greeks") or {}).get("theta") or 0.0), 3),
        "bid": bid,
        "ask": ask,
        "spread": round(max(ask - bid, 0.0), 2),
        "bidQty":     int(float(leg.get("top_bid_quantity") or 0)),
        "askQty":     int(float(leg.get("top_ask_quantity") or 0)),
        "prevOi":     int(float(leg.get("previous_oi") or 0)),
        "prevVolume": int(float(leg.get("previous_volume") or 0)),
        "avgPrice":   round(float(leg.get("average_price") or 0.0), 2),
    }


def option_candidate_score(option_type: str, strike: float, spot: float, leg: dict[str, Any], market_state: dict[str, Any]) -> float:
    oi = float(leg.get("oi") or 0.0)
    volume = float(leg.get("volume") or 0.0)
    bid = float(leg.get("top_bid_price") or 0.0)
    ask = float(leg.get("top_ask_price") or 0.0)
    ltp = float(leg.get("last_price") or 0.0)
    delta = float((leg.get("greeks") or {}).get("delta") or 0.0)
    spread = max(ask - bid, 0.0)
    distance_pct = abs(strike - spot) / max(spot, 1.0)

    liquidity = min(40.0, math.log10(max(oi, 1.0)) * 7 + math.log10(max(volume, 1.0)) * 6)
    spread_penalty = min(20.0, spread * 2.5)
    proximity_bonus = max(0.0, 18.0 - distance_pct * 650)
    if option_type == "CE":
        delta_bonus = max(0.0, 12.0 - abs(delta - 0.45) * 20)
        structure_bonus = 8.0 if market_state["bias"] == "Bullish" else 0.0
    else:
        delta_bonus = max(0.0, 12.0 - abs(abs(delta) - 0.45) * 20)
        structure_bonus = 8.0 if market_state["bias"] == "Bearish" else 0.0
    premium_bonus = 6.0 if 40 <= ltp <= 260 else 2.0 if 20 <= ltp < 40 else 0.0
    return round(liquidity + proximity_bonus + delta_bonus + structure_bonus + premium_bonus - spread_penalty, 2)


# ═══════════════════════════════════════════════════════════════════════════
# PER-STRIKE BACKFILL DETECTION
# ═══════════════════════════════════════════════════════════════════════════

def nearest_gravitational_levels(price: float) -> list[float]:
    """
    Option premium ke liye 'gravitational' round number levels detect karo.
    Premiums 5/10/25/50/100 ke multiples par magnetize hote hain.
    Returns sorted list by proximity to current price.
    """
    if price <= 0:
        return []
    if price < 10:
        steps = [1, 2, 5]
    elif price < 30:
        steps = [5, 10]
    elif price < 100:
        steps = [5, 10, 25]
    elif price < 300:
        steps = [10, 25, 50]
    elif price < 1000:
        steps = [25, 50, 100]
    else:
        steps = [50, 100, 250]
    levels: set[float] = set()
    for step in steps:
        lower = math.floor(price / step) * step
        levels.add(lower)
        levels.add(lower + step)
    return sorted(levels, key=lambda lvl: abs(lvl - price))


def premium_grav_distance(ltp: float) -> tuple[float, float, float]:
    """
    LTP ke nearest gravitational level aur usse distance return karo.
    Returns: (nearest_level, dist_absolute, dist_pct)
    """
    levels = nearest_gravitational_levels(ltp)
    if not levels:
        return ltp, 0.0, 0.0
    nearest = levels[0]
    dist_abs = abs(ltp - nearest)
    dist_pct = safe_div(dist_abs, max(nearest, 0.01)) * 100.0
    return nearest, round(dist_abs, 2), round(dist_pct, 2)


def _detect_backfill_from_bars(
    bars: list[dict[str, Any]],
    current_ltp: float,
    grav_level: float,
) -> dict[str, Any]:
    """
    Intraday bars se actual OHLC backfill pattern detect karo.

    Pattern:
      - Session mein price grav_level ke NEECHE gayi (breach)
      - Ab price wapas grav_level ke UPAR hai (reclaim)
      → Confirmed Backfill: smart money ne us level ko defend kiya
    """
    if len(bars) < 3:
        return {}

    lows   = [b["low"]                       for b in bars]
    highs  = [b["high"]                      for b in bars]
    vols   = [float(b.get("volume") or 0.0)  for b in bars]

    session_low  = min(lows)
    session_high = max(highs)
    low_bar_idx  = lows.index(session_low)

    avg_vol          = statistics.fmean(vols) if vols else 0.0
    vol_at_low       = vols[low_bar_idx] if vols else 0.0
    vol_spike_at_low = vol_at_low >= avg_vol * 1.8

    # Did price breach below gravitational level?
    breached_grav = session_low < grav_level * 0.97   # at least 3% below
    recovered     = current_ltp >= grav_level * 0.98  # back near/above

    total_range  = max(session_high - session_low, 0.01)
    recovery_pct = safe_div(current_ltp - session_low, total_range) * 100.0

    if breached_grav and recovered and vol_spike_at_low:
        return {
            "backfillConfirmed": True,
            "recovering":        False,
            "sessionLow":        round(session_low, 2),
            "sessionHigh":       round(session_high, 2),
            "recoveryPct":       round(recovery_pct, 1),
            "volSpikeAtLow":     True,
            "hint": (
                f"Session low {session_low:.1f} breach ke baad "
                f"\u20b9{grav_level:.0f} reclaim hua — volume spike ke saath. "
                "Strong backfill confirmed."
            ),
        }
    if breached_grav and recovered:
        return {
            "backfillConfirmed": True,
            "recovering":        False,
            "sessionLow":        round(session_low, 2),
            "sessionHigh":       round(session_high, 2),
            "recoveryPct":       round(recovery_pct, 1),
            "volSpikeAtLow":     False,
            "hint": (
                f"Session low {session_low:.1f} se \u20b9{grav_level:.0f} reclaim — "
                "vol spike nahi mila, but reclaim valid hai."
            ),
        }
    if breached_grav and not recovered and recovery_pct >= 40.0:
        return {
            "backfillConfirmed": False,
            "recovering":        True,
            "sessionLow":        round(session_low, 2),
            "sessionHigh":       round(session_high, 2),
            "recoveryPct":       round(recovery_pct, 1),
            "volSpikeAtLow":     vol_spike_at_low,
            "hint": (
                f"Low {session_low:.1f} se {recovery_pct:.0f}% recover hua — "
                f"but \u20b9{grav_level:.0f} abhi reclaim pending hai."
            ),
        }
    return {}


def detect_per_strike_backfill(
    strikes:     list[dict[str, Any]],
    spot:        float,
    market_state: dict[str, Any],
    bars_cache:  dict[str, list[dict[str, Any]]] | None = None,
) -> list[dict[str, Any]]:
    """
    Har CE aur PE strike pe backfill pattern scan karo.

    Backfill kya hai?
      Option premium kisi key round-number level (100, 150, 200 …) ke neeche
      briefly gaya, phir wapas reclaim kiya. Ye smart money accumulation /
      reversal fill signal hai — aise hi jaise chart pe 104 ka bounce tha.

    2 Detection Methods:
      1. Snapshot  — Vol/OI spike + round level proximity (zero extra API calls)
      2. Bars      — Actual OHLC low-reclaim check (agar bars_cache provided ho)

    Returns: Score-sorted list of detected backfill spots.
    """
    atr     = float(market_state.get("atr") or 1.0)
    results: list[dict[str, Any]] = []

    for row in strikes:
        strike           = float(row["strike"])
        distance_from_spot = abs(strike - spot)

        for opt_type in ("ce", "pe"):
            leg    = row[opt_type]
            ltp    = float(leg.get("ltp")    or 0.0)
            oi     = float(leg.get("oi")     or 0.0)
            volume = float(leg.get("volume") or 0.0)
            iv     = float(leg.get("iv")     or 0.0)
            delta  = float(leg.get("delta")  or 0.0)
            bid    = float(leg.get("bid")    or 0.0)
            ask    = float(leg.get("ask")    or 0.0)
            spread = float(leg.get("spread") or 0.0)
            sec_id   = leg.get("securityId")
            bid_qty  = int(leg.get("bidQty") or 0)
            ask_qty  = int(leg.get("askQty") or 0)
            prev_oi  = int(leg.get("prevOi") or 0)
            avg_price = float(leg.get("avgPrice") or 0.0)

            if ltp <= 0.5 or oi <= 0:
                continue

            # ── Round-number gravitational analysis ───────────────
            grav_level, dist_abs, dist_pct = premium_grav_distance(ltp)
            near_grav = dist_pct <= 6.0   # within 6% of round number

            # ── Vol/OI ratio ──────────────────────────────────────
            vol_oi       = safe_div(volume, max(oi, 1.0))
            vol_spike    = vol_oi >= 6.0
            vol_moderate = vol_oi >= 3.5

            # ── Spread tightness ──────────────────────────────────
            spread_pct   = safe_div(spread, max(ltp, 0.01)) * 100.0
            tight_spread = spread_pct <= 4.0

            # ── Buy/Sell volume estimation (Price Position Method) ─
            spread_raw    = max(spread, 0.01)
            buy_ratio     = max(0.0, min(1.0, (ltp - bid) / spread_raw))
            buy_vol_est   = round(volume * buy_ratio)
            sell_vol_est  = volume - buy_vol_est

            # ── Bid pressure: buyers stepping in? ─────────────────
            mid          = (bid + ask) / 2.0 if (bid and ask) else ltp
            bid_pressure = safe_div(bid - mid, max(spread, 0.01))

            # ── Resting liquidity & absorption qty ────────────────
            resting_liq = bid_qty + ask_qty
            absorb_qty  = ask_qty if bid_pressure > 0 else bid_qty

            # ── OI flow classification ────────────────────────────
            oi_chg   = oi - prev_oi
            if opt_type == "ce":
                if oi_chg > 1000:
                    oi_flow = "CE_BUILD"
                elif oi_chg < -1000:
                    oi_flow = "CE_UNWIND"
                else:
                    oi_flow = "CE_FLAT"
            else:
                if oi_chg > 1000:
                    oi_flow = "PE_BUILD"
                elif oi_chg < -1000:
                    oi_flow = "PE_UNWIND"
                else:
                    oi_flow = "PE_FLAT"

            # ── Moneyness ─────────────────────────────────────────
            is_atm = distance_from_spot <= atr * 1.5
            is_otm = (
                (opt_type == "pe" and strike < spot)
                or (opt_type == "ce" and strike > spot)
            )

            # ── Bars-based signal (if cache available) ────────────
            bars_signal: dict[str, Any] = {}
            if bars_cache and sec_id and str(sec_id) in bars_cache:
                bars_signal = _detect_backfill_from_bars(
                    bars_cache[str(sec_id)], ltp, grav_level
                )

            # ── Score computation ─────────────────────────────────
            score    = 0.0
            signals: list[str] = []
            fill_type = "NONE"

            if near_grav and vol_spike:
                score    += 42.0
                fill_type = "ROUND FILL"
                signals.append(
                    f"LTP \u20b9{ltp:.1f} near \u20b9{grav_level:.0f} + Vol/OI {vol_oi:.1f}x"
                )
            elif near_grav and vol_moderate:
                score    += 22.0
                fill_type = "NEAR LEVEL"
                signals.append(f"LTP \u20b9{ltp:.1f} hovering \u20b9{grav_level:.0f}")
            elif near_grav:
                score += 10.0
                signals.append(f"Near \u20b9{grav_level:.0f}")

            if vol_spike and tight_spread:
                score += 20.0
                if fill_type in ("ROUND FILL", "NEAR LEVEL"):
                    fill_type = "ABSORPTION"
                signals.append("Absorption (high vol + tight spread)")
            elif tight_spread and near_grav:
                score += 8.0

            if bid_pressure > 0.25 and near_grav:
                score += 10.0
                signals.append(f"Bid pressure {bid_pressure:.2f}")

            if vol_oi >= 10.0:
                score += 12.0
                signals.append(f"Vol/OI extreme {vol_oi:.1f}x")
            elif vol_spike:
                score += 6.0

            if is_atm:
                score += 10.0
                signals.append("ATM zone")
            elif is_otm and near_grav:
                score += 5.0
                signals.append("OTM fill")

            if iv >= 35.0 and vol_spike:
                score    += 8.0
                fill_type = "CLIMAX FILL" if score >= 50 else fill_type
                signals.append(f"IV {iv:.1f}% climax")

            # ── New data score boosts ─────────────────────────────
            if absorb_qty > 2000 and near_grav:
                score += 10.0
                signals.append(f"Absorb {absorb_qty:,} @ \u20b9{grav_level:.0f}")
            if oi_flow in ("CE_BUILD", "PE_BUILD") and abs(oi_chg) > 5000:
                score += 8.0
                signals.append(f"OI build: {oi_flow} {abs(oi_chg):,}")
            if resting_liq > 10000 and near_grav:
                score += 5.0
                signals.append(f"Deep liq {resting_liq:,}")

            # Bars signals carry the most weight (real OHLC confirmation)
            if bars_signal.get("backfillConfirmed"):
                score    += 28.0
                fill_type = "CONFIRMED BACKFILL"
                signals.append(
                    f"Bar reclaim: low {bars_signal.get('sessionLow'):.1f} "
                    f"\u2192 current {ltp:.1f}"
                )
            elif bars_signal.get("recovering"):
                score    += 14.0
                fill_type = "RECOVERING"
                signals.append(
                    f"Recovering from session low "
                    f"{bars_signal.get('sessionLow'):.1f}"
                )

            score = round(min(score, 99.0), 1)
            if score < 25.0:
                continue

            # ── State label ───────────────────────────────────────
            if score >= 70:
                state = "STRONG FILL"
            elif score >= 50:
                state = "ACTIVE FILL"
            elif score >= 35:
                state = "WATCH FILL"
            else:
                state = "PASSIVE"

            # ── Direction context ─────────────────────────────────
            bias = market_state.get("bias", "Neutral")
            if opt_type == "pe":
                if bias != "Bearish":
                    dir_hint = (
                        "PE accumulation under non-bearish bias → "
                        "reversal fill ya bounce anticipation. "
                        "Spot neeche aaya, PE premium fill → CE reversal check karo."
                    )
                else:
                    dir_hint = (
                        "PE fill under bearish bias → trend continuation ya "
                        "deep support accumulation."
                    )
            else:
                if bias != "Bullish":
                    dir_hint = (
                        "CE accumulation under non-bullish bias → "
                        "breakout anticipation ya short squeeze. "
                    )
                else:
                    dir_hint = (
                        "CE fill under bullish bias → strong uptrend, "
                        "premium catching up with spot."
                    )

            results.append({
                "strike":       strike,
                "optType":      opt_type.upper(),
                "securityId":   sec_id,
                "ltp":          ltp,
                "gravLevel":    grav_level,
                "distFromGrav": dist_abs,
                "distPct":      dist_pct,
                "volOiRatio":   round(vol_oi, 2),
                "spreadPct":    round(spread_pct, 2),
                "bidPressure":  round(bid_pressure, 3),
                "oi":           int(oi),
                "volume":       int(volume),
                "iv":           iv,
                "delta":        delta,
                "isAtm":        is_atm,
                "isOtm":        is_otm,
                "fillType":     fill_type,
                "state":        state,
                "score":        score,
                "signals":      signals,
                "barsSignal":   bars_signal if bars_signal else None,
                "distFromSpot": round(distance_from_spot, 2),
                "buyVolEst":    buy_vol_est,
                "sellVolEst":   sell_vol_est,
                "restingLiq":   resting_liq,
                "absorbQty":    absorb_qty,
                "oiChg":        oi_chg,
                "oiFlow":       oi_flow,
                "hint": (
                    f"{opt_type.upper()} {strike:.0f} | LTP \u20b9{ltp:.1f} "
                    f"(\u20b9{grav_level:.0f} level ke "
                    f"{'paas' if near_grav else 'dur'}) | "
                    f"Vol/OI {vol_oi:.1f}x | {fill_type} | {dir_hint}"
                ),
            })

    results.sort(key=lambda r: (-r["score"], r["distFromSpot"]))
    return results


def compute_backfill_summary(backfills: list[dict[str, Any]]) -> dict[str, Any]:
    """All backfill spots ka ek consolidated summary."""
    if not backfills:
        return {
            "totalFound":  0,
            "strongFills": 0,
            "activeFills": 0,
            "ceFills":     0,
            "peFills":     0,
            "topFill":     None,
            "overallBias": "No fill detected",
            "hint":        "Kisi bhi strike pe meaningful backfill pattern nahin mila.",
        }

    strong   = [r for r in backfills if r["score"] >= 70]
    active   = [r for r in backfills if 50 <= r["score"] < 70]
    ce_fills = [r for r in backfills if r["optType"] == "CE"]
    pe_fills = [r for r in backfills if r["optType"] == "PE"]

    ce_avg = statistics.fmean([r["score"] for r in ce_fills]) if ce_fills else 0.0
    pe_avg = statistics.fmean([r["score"] for r in pe_fills]) if pe_fills else 0.0

    if pe_avg > ce_avg * 1.25:
        bias = "PE dominant fill \u2192 Bearish accumulation ya bounce setup"
    elif ce_avg > pe_avg * 1.25:
        bias = "CE dominant fill \u2192 Bullish accumulation ya breakout setup"
    elif strong:
        bias = "Mixed strong fills \u2192 Two-way auction, direction confirm karo"
    else:
        bias = "Passive fills \u2192 Abhi clear directional conviction nahi"

    return {
        "totalFound":  len(backfills),
        "strongFills": len(strong),
        "activeFills": len(active),
        "ceFills":     len(ce_fills),
        "peFills":     len(pe_fills),
        "ceAvgScore":  round(ce_avg, 1),
        "peAvgScore":  round(pe_avg, 1),
        "topFill":     backfills[0] if backfills else None,
        "overallBias": bias,
        "hint": (
            f"{len(backfills)} backfill spots mile. "
            f"CE: {len(ce_fills)} (avg {ce_avg:.0f}), "
            f"PE: {len(pe_fills)} (avg {pe_avg:.0f}). {bias}."
        ),
    }


def detect_limit_order_clusters(
    bars:         list[dict[str, Any]],
    spot:         float,
    atr:          float,
    vwap:         float,
) -> dict[str, Any]:
    """
    ══════════════════════════════════════════════════════════════════════
    LIMIT ORDER CLUSTER DETECTION  (Underlying intraday bars se)
    ══════════════════════════════════════════════════════════════════════

    Concept:
    ─────────
    Market mein bade players (institutions) apne orders limit orders ke
    roop mein rakhte hain — direct market mein, option chain mein nahi.
    Jab price un levels par aata hai:
      1. Volume spike hota hai (unke orders fill ho rahe hain)
      2. Candle ka body chhota rehta hai (price nahi hila, absorbed hua)
      3. Lower wick banti hai (buyers ne selling absorb ki)
      4. Phir price sharply move karta hai us level se

    Ye bars dekh ke hum samajh sakte hain:
      - Kahan limit buy orders the (absorption bars neeche)
      - Kahan limit sell orders the (absorption bars upar)
      - Ye levels future mein bhi strong S/R bante hain
      - Jab price wapas aaye aur dobara absorb kare → strong signal

    Detection Logic:
    ────────────────
    Har bar ke liye "absorption signature" score karo:
      1. Vol spike   : volume >= 1.8x average
      2. Body ratio  : |close-open| / (high-low) <= 0.35  (small body)
      3. Wick bias   : lower_wick > upper_wick  → buy absorption
                       upper_wick > lower_wick  → sell absorption
      4. Price level : round number ke paas (log aise hi limit order lagate hain)
      5. Multi-touch : agar same level par 2+ bars ne absorb kiya → stronger

    Returns: Top buy/sell absorption clusters sorted by strength
    """
    if len(bars) < 5:
        return {"found": False, "buyClusters": [], "sellClusters": [], "hint": "Not enough bars."}

    # ── Average volume for spike detection ────────────────────────────────
    volumes  = [float(b.get("volume") or 0.0) for b in bars]
    avg_vol  = statistics.fmean(volumes) if volumes else 1.0

    # ── Level tolerance: group nearby price levels together ───────────────
    level_tol = max(atr * 0.15, 5.0)

    # ── Score each bar ────────────────────────────────────────────────────
    absorbed_bars: list[dict[str, Any]] = []

    for i, bar in enumerate(bars):
        o      = float(bar["open"])
        h      = float(bar["high"])
        l      = float(bar["low"])
        c      = float(bar["close"])
        vol    = float(bar.get("volume") or 0.0)
        ts     = bar.get("timestamp", 0)

        rng    = max(h - l, 0.01)
        body   = abs(c - o)
        body_r = safe_div(body, rng)          # 0=doji, 1=full body
        lo_wick = min(o, c) - l               # lower wick size
        up_wick = h - max(o, c)               # upper wick size
        vol_r   = safe_div(vol, max(avg_vol, 1.0))

        # Must be a volume spike
        if vol_r < 1.5:
            continue
        # Must have small body (absorption, not breakout)
        if body_r > 0.42:
            continue

        # Direction: buy or sell absorption?
        is_buy_absorb  = lo_wick >= up_wick * 1.2 or c >= o   # lower wick dom or bullish close
        is_sell_absorb = up_wick >= lo_wick * 1.2 or c < o    # upper wick dom or bearish close

        # Price level = midpoint of the bar (where absorption happened)
        level   = round((h + l) / 2.0, 2)
        grav, gdist, gpct = premium_grav_distance(level) if level < 5000 else (
            round(level / 100) * 100, abs(level - round(level/100)*100), 0.0
        )
        # Round number proximity bonus
        # For underlying levels: 100-point multiples for NIFTY/SENSEX
        step = 100.0 if spot > 10000 else (50.0 if spot > 1000 else 10.0)
        nearest_round = round(level / step) * step
        round_dist_pct = safe_div(abs(level - nearest_round), max(nearest_round, 1.0)) * 100.0
        near_round = round_dist_pct <= 1.5   # within 1.5% of round number

        # Post-bar move: did price actually move after this bar?
        post_move = 0.0
        if i + 1 < len(bars):
            next_bars    = bars[i+1 : min(i+4, len(bars))]
            future_high  = max(b["high"]  for b in next_bars) if next_bars else level
            future_low   = min(b["low"]   for b in next_bars) if next_bars else level
            if is_buy_absorb:
                post_move = safe_div(future_high - c, max(atr, 0.01))
            else:
                post_move = safe_div(c - future_low,  max(atr, 0.01))

        # ── Absorption score ──────────────────────────────────────────────
        score = (
            vol_r          * 22.0   # volume spike — primary signal
            + (1 - body_r) * 18.0   # smaller body = stronger absorption
            + min(max(post_move, 0.0), 3.0) * 14.0   # price moved after
            + (10.0 if near_round else 0.0)           # round level bonus
            + (8.0  if near_round and vol_r >= 2.5 else 0.0)  # strong round fill
        )

        if score < 28.0:
            continue

        absorbed_bars.append({
            "barIdx":       i,
            "timestamp":    ts,
            "open":         o,
            "high":         h,
            "low":          l,
            "close":        c,
            "volume":       int(vol),
            "volRatio":     round(vol_r, 2),
            "bodyRatio":    round(body_r, 3),
            "loWick":       round(lo_wick, 2),
            "upWick":       round(up_wick, 2),
            "level":        level,
            "nearestRound": nearest_round,
            "roundDistPct": round(round_dist_pct, 2),
            "nearRound":    near_round,
            "postMove":     round(post_move, 2),
            "score":        round(score, 1),
            "isBuyAbsorb":  is_buy_absorb,
            "isSellAbsorb": is_sell_absorb,
        })

    if not absorbed_bars:
        return {
            "found":        False,
            "buyClusters":  [],
            "sellClusters": [],
            "hint":         "Session mein koi clear limit order absorption nahi mila abhi tak.",
        }

    # ── Cluster nearby levels ─────────────────────────────────────────────
    def cluster_bars(bar_list: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Group bars within level_tol of each other into clusters."""
        clusters: list[dict[str, Any]] = []
        used = [False] * len(bar_list)
        # Sort by score desc so best bar anchors each cluster
        sorted_bars = sorted(bar_list, key=lambda b: -b["score"])

        for i, anchor in enumerate(sorted_bars):
            if used[i]:
                continue
            cluster_members = [anchor]
            used[i] = True
            for j, other in enumerate(sorted_bars):
                if used[j]:
                    continue
                if abs(other["level"] - anchor["level"]) <= level_tol:
                    cluster_members.append(other)
                    used[j] = True

            # Aggregate cluster
            total_vol   = sum(b["volume"] for b in cluster_members)
            avg_score   = statistics.fmean(b["score"]    for b in cluster_members)
            avg_vol_r   = statistics.fmean(b["volRatio"] for b in cluster_members)
            best        = max(cluster_members, key=lambda b: b["score"])
            touch_count = len(cluster_members)
            # Multi-touch bonus
            if touch_count >= 3:
                avg_score = min(avg_score * 1.35, 99.0)
            elif touch_count == 2:
                avg_score = min(avg_score * 1.15, 99.0)

            dist_from_spot = round(abs(anchor["level"] - spot), 2)
            atr_dist       = round(safe_div(dist_from_spot, max(atr, 0.01)), 2)
            above_spot     = anchor["level"] > spot

            # Rating
            if avg_score >= 72 and touch_count >= 2:
                rating = "A+ — Confirmed Wall"
            elif avg_score >= 55:
                rating = "A — Strong Cluster"
            elif avg_score >= 40:
                rating = "B — Active Level"
            else:
                rating = "C — Watch"

            # Trade hint based on side
            if best["isBuyAbsorb"] and not above_spot:
                trade_hint = (
                    f"Spot agar {anchor['level']:.0f} ke paas aaye: "
                    f"BUY limit wall — {touch_count}x absorption hua. "
                    f"Vol/OI {avg_vol_r:.1f}x. "
                    f"Expected bounce — CE entry ya spot long. "
                    f"SL = bar low {best['low']:.1f} ke neeche."
                )
            elif best["isSellAbsorb"] and above_spot:
                trade_hint = (
                    f"Spot agar {anchor['level']:.0f} ke paas aaye: "
                    f"SELL limit wall — {touch_count}x absorption hua. "
                    f"Vol/OI {avg_vol_r:.1f}x. "
                    f"Expected rejection — PE entry ya short. "
                    f"SL = bar high {best['high']:.1f} ke upar."
                )
            else:
                trade_hint = (
                    f"{anchor['level']:.0f} par {touch_count}x absorption — "
                    f"Vol spike {avg_vol_r:.1f}x. Revisit pe reaction dekhte rehna."
                )

            clusters.append({
                "level":        anchor["level"],
                "nearestRound": anchor["nearestRound"],
                "nearRound":    anchor["nearRound"],
                "touchCount":   touch_count,
                "totalVolume":  total_vol,
                "avgVolRatio":  round(avg_vol_r, 2),
                "score":        round(avg_score, 1),
                "rating":       rating,
                "distFromSpot": dist_from_spot,
                "atrDist":      atr_dist,
                "aboveSpot":    above_spot,
                "isBuyAbsorb":  best["isBuyAbsorb"],
                "isSellAbsorb": best["isSellAbsorb"],
                "bars":         cluster_members,
                "bestBar":      best,
                "tradeHint":    trade_hint,
            })

        clusters.sort(key=lambda c: -c["score"])
        return clusters

    buy_bars  = [b for b in absorbed_bars if b["isBuyAbsorb"]  and b["level"] <= spot + atr]
    sell_bars = [b for b in absorbed_bars if b["isSellAbsorb"] and b["level"] >= spot - atr]

    buy_clusters  = cluster_bars(buy_bars)[:5]
    sell_clusters = cluster_bars(sell_bars)[:5]
    all_clusters  = sorted(buy_clusters + sell_clusters, key=lambda c: -c["score"])

    # ── Top cluster for quick read ────────────────────────────────────────
    top = all_clusters[0] if all_clusters else None

    # ── Nearest below-spot buy wall ───────────────────────────────────────
    below_walls = [c for c in buy_clusters if c["level"] < spot]
    nearest_buy_wall = sorted(below_walls, key=lambda c: c["distFromSpot"])[0] if below_walls else None

    # ── Summary hint ─────────────────────────────────────────────────────
    if top and top["score"] >= 55:
        summary_hint = (
            f"Strongest limit cluster: {top['level']:.0f} "
            f"({'Buy wall' if top['isBuyAbsorb'] else 'Sell wall'}) | "
            f"Score {top['score']:.0f} | {top['rating']} | "
            f"{top['touchCount']}x touched | Vol {top['avgVolRatio']:.1f}x avg"
        )
    elif buy_clusters or sell_clusters:
        summary_hint = (
            f"{len(buy_clusters)} buy walls + {len(sell_clusters)} sell walls detected. "
            "Strongest abhi confirm level tak nahi pahuncha."
        )
    else:
        summary_hint = "Koi meaningful limit order cluster nahi mila."

    return {
        "found":           True,
        "buyClusters":     buy_clusters,
        "sellClusters":    sell_clusters,
        "allClusters":     all_clusters,
        "topCluster":      top,
        "nearestBuyWall":  nearest_buy_wall,
        "totalAbsorbBars": len(absorbed_bars),
        "hint":            summary_hint,
    }


def detect_vacuum_absorption_bottom(
    strikes:      list[dict[str, Any]],
    spot:         float,
    market_state: dict[str, Any],
) -> dict[str, Any]:
    """
    ══════════════════════════════════════════════════════════════
    VACUUM ABSORPTION BOTTOM (VAB)
    ══════════════════════════════════════════════════════════════

    Kya hota hai ye level?
    ─────────────────────
    Option chain mein ek jagah hoti hai jahan:
      1. PE premiums bahut low hain (deep OTM puts)
      2. Lekin wahan Vol/OI spike hota hai — matlab koi bada player
         wahan ACTIVELY absorb kar raha hai
      3. Us level ke NEECHE OI aur volume dono tezi se girte hain
         → "vacuum" — wahan liquidity nahi, market neeche jaane se darta hai

    Ye level kyu powerful hai?
    ─────────────────────────
    • Smart money ne wahan bulk mein PE sell ya CE buy ki hai
      — matlab unhone us level ko "floor" declare kiya hai
    • Vacuum below = koi real seller nahi — agar price wahan jaaye
      to "air move" hoga, tezi se bounce
    • Jab bhi spot us strike ke paas aata hai:
        → PE mein massive absorption dikhta hai (premium gir raha, but vol badh raha)
        → Ye confirm karta hai ki woh level "defended" hai
    • Is level se move: typically fast, high ER (effort vs result ratio),
      aur frequently MTF reversal ka starting point banta hai

    Detection Logic:
    ───────────────
    Step 1: Sirf below-spot PE strikes lo
    Step 2: Har PE ke liye "vacuum score" compute karo:
            = Vol/OI ratio × (1/ltp_normalized) × OI_weight
            High Vol/OI + Low premium = strong absorption signal
    Step 3: "Vacuum cliff" dhundho — jahan OI suddenly drop ho
            (strikes ke beech OI gir jaaye 40%+)
    Step 4: Vacuum cliff ke upar wala strongest absorption point = VAB

    Returns: dict with level, strike, premium, score, vacuumBelow, signals
    """
    empty: dict[str, Any] = {
        "found":         False,
        "strike":        None,
        "ltp":           None,
        "gravLevel":     None,
        "absorbScore":   0.0,
        "vacuumBelow":   False,
        "vacuumDepth":   0,
        "oi":            0,
        "volOiRatio":    0.0,
        "distFromSpot":  None,
        "hint":          "Abhi koi clear vacuum absorption bottom nahi mila.",
        "tradeHint":     "",
        "signals":       [],
    }

    # ── Only below-spot PE strikes ────────────────────────────────────────
    pe_rows = []
    for row in strikes:
        try:
            strike = float(row["strike"])
            if strike >= spot:
                continue
            leg    = row["pe"]
            ltp    = float(leg.get("ltp")    or 0.0)
            oi     = float(leg.get("oi")     or 0.0)
            volume = float(leg.get("volume") or 0.0)
            if ltp <= 0.5 or oi <= 0:
                continue
            pe_rows.append({
                "strike":  strike,
                "ltp":     ltp,
                "oi":      oi,
                "volume":  volume,
                "vol_oi":  safe_div(volume, max(oi, 1.0)),
                "spread":  float(leg.get("spread") or 0.0),
                "iv":      float(leg.get("iv")     or 0.0),
                "secId":   leg.get("securityId"),
            })
        except (TypeError, ValueError, KeyError):
            continue

    if len(pe_rows) < 3:
        return empty

    # Sort descending by strike (spot se neeche jaate hue)
    pe_rows.sort(key=lambda r: -r["strike"])

    # ── Step 1: Find vacuum cliff ─────────────────────────────────────────
    # Jahan OI ek strike se doosre par 40%+ gire
    cliff_idx   = None
    max_oi      = max(r["oi"] for r in pe_rows)

    for i in range(len(pe_rows) - 1):
        curr_oi = pe_rows[i]["oi"]
        next_oi = pe_rows[i + 1]["oi"]
        drop_pct = safe_div(curr_oi - next_oi, max(curr_oi, 1.0)) * 100.0
        if drop_pct >= 38.0:
            cliff_idx = i
            break   # first significant cliff = vacuum starts here

    # ── Step 2: Absorption scoring per row ───────────────────────────────
    # Normalize LTP: kitna cheap hai ye PE (0=cheap, 1=expensive)
    max_ltp = max(r["ltp"] for r in pe_rows) or 1.0
    for r in pe_rows:
        ltp_norm      = safe_div(r["ltp"], max_ltp)          # 0..1
        cheapness     = 1.0 - ltp_norm                        # high = cheap
        oi_weight     = safe_div(r["oi"], max(max_oi, 1.0))  # 0..1
        r["absorb_score"] = round(
            r["vol_oi"] * 18.0          # heavy vol relative to OI
            + cheapness * 22.0          # cheap premium = smart seller
            + oi_weight * 12.0          # high OI = more committed positions
            + (r["iv"] / 100.0) * 8.0  # elevated IV at cheap strike = panic
            , 2
        )

    # ── Step 3: Find best absorption ABOVE the cliff ──────────────────────
    # If no cliff found, use all rows; otherwise only rows above cliff
    eligible = pe_rows[:cliff_idx + 1] if cliff_idx is not None else pe_rows
    eligible.sort(key=lambda r: -r["absorb_score"])
    if not eligible:
        return empty

    best           = eligible[0]
    vacuum_below   = cliff_idx is not None and best in pe_rows[:cliff_idx + 1]
    vacuum_depth   = len(pe_rows) - (cliff_idx + 1) if cliff_idx is not None else 0

    # Minimum score threshold
    if best["absorb_score"] < 12.0:
        return empty

    # ── Gravitational level ───────────────────────────────────────────────
    grav_level, dist_abs, dist_pct = premium_grav_distance(best["ltp"])

    # ── Signals ───────────────────────────────────────────────────────────
    signals: list[str] = []
    vol_oi = best["vol_oi"]
    if vol_oi >= 10.0:
        signals.append(f"Vol/OI {vol_oi:.1f}x — extreme absorption")
    elif vol_oi >= 6.0:
        signals.append(f"Vol/OI {vol_oi:.1f}x — strong absorption")
    elif vol_oi >= 3.5:
        signals.append(f"Vol/OI {vol_oi:.1f}x — moderate absorption")

    if vacuum_below:
        signals.append(
            f"Vacuum below: {vacuum_depth} strikes mein OI sharply gira — "
            "no real supply below this level"
        )
    if dist_pct <= 6.0:
        signals.append(f"Premium ₹{best['ltp']:.1f} near round level ₹{grav_level:.0f}")

    dist_from_spot = round(spot - best["strike"], 2)
    atr            = float(market_state.get("atr") or 1.0)
    atr_dist       = round(safe_div(dist_from_spot, max(atr, 0.01)), 2)

    signals.append(
        f"Strike {best['strike']:.0f} — {atr_dist:.1f}x ATR from spot"
    )

    # ── Rating ───────────────────────────────────────────────────────────
    score = best["absorb_score"]
    if score >= 55 and vacuum_below:
        rating = "A+ — Prime VAB"
    elif score >= 40 and vacuum_below:
        rating = "A — Strong VAB"
    elif score >= 30:
        rating = "B — Valid absorption"
    else:
        rating = "C — Watch level"

    # ── Trade hint ───────────────────────────────────────────────────────
    trade_hint = (
        f"Spot agar {best['strike']:.0f} ke paas aaye "
        f"(~{dist_from_spot:.0f} pts door, {atr_dist:.1f}x ATR): "
    )
    if vacuum_below and score >= 40:
        trade_hint += (
            f"STRONG bounce setup expected. Vacuum below = no real seller. "
            f"PE ₹{best['ltp']:.1f} absorb ho raha hai ₹{grav_level:.0f} level par — "
            f"CE reversal entry consider karo. SL = spot close below {best['strike']:.0f}."
        )
    elif score >= 30:
        trade_hint += (
            f"Absorption dikh raha hai. Confirm karo ki PE premium aur neeche nahi ja raha. "
            f"Volume spike aur spot reclaim pe CE entry."
        )
    else:
        trade_hint += "Abhi sirf watch mode. Confirmation ka intezaar."

    return {
        "found":        True,
        "strike":       best["strike"],
        "ltp":          round(best["ltp"], 2),
        "gravLevel":    grav_level,
        "distFromGrav": dist_abs,
        "absorbScore":  score,
        "rating":       rating,
        "vacuumBelow":  vacuum_below,
        "vacuumDepth":  vacuum_depth,
        "oi":           int(best["oi"]),
        "volume":       int(best["volume"]),
        "volOiRatio":   round(vol_oi, 2),
        "iv":           best["iv"],
        "distFromSpot": dist_from_spot,
        "atrDist":      atr_dist,
        "signals":      signals,
        "hint": (
            f"VAB: PE {best['strike']:.0f} | Premium ₹{best['ltp']:.1f} "
            f"(near ₹{grav_level:.0f}) | Vol/OI {vol_oi:.1f}x | "
            f"{'Vacuum confirmed below' if vacuum_below else 'Absorption zone'} | "
            f"{rating}"
        ),
        "tradeHint":    trade_hint,
    }


def detect_deep_support_zone(
    strikes: list[dict[str, Any]],
    support: float,
    spot: float,
    market_state: dict[str, Any],
) -> dict[str, Any]:
    below_support = [row for row in strikes if row["strike"] < support and float(row["pe"]["oi"] or 0.0) > 0.0]
    if not below_support:
        return {
            "active": False,
            "state": "No deep zone",
            "score": 0.0,
            "zoneTop": None,
            "zoneBottom": None,
            "anchorStrike": None,
            "hint": "Primary PE wall ke neeche abhi meaningful fill cluster nahin dikh raha.",
        }

    strike_steps = []
    for prev, curr in zip(strikes, strikes[1:]):
        step = abs(float(curr["strike"]) - float(prev["strike"]))
        if step > 0:
            strike_steps.append(step)
    strike_step = statistics.median(strike_steps) if strike_steps else max(float(market_state.get("atr") or 1.0), 1.0)
    max_oi = max(float(row["pe"]["oi"] or 0.0) for row in below_support) or 1.0
    max_vol = max(float(row["pe"]["volume"] or 0.0) for row in below_support) or 1.0

    best_row = None
    best_score = -1.0
    for row in below_support:
        pe = row["pe"]
        distance = max(support - float(row["strike"]), 0.0)
        oi_score = safe_div(float(pe["oi"]), max_oi) * 55.0
        vol_score = safe_div(float(pe["volume"]), max_vol) * 22.0
        spread_score = max(0.0, 12.0 - float(pe["spread"]) * 2.0)
        distance_score = max(0.0, 14.0 - safe_div(distance, max(strike_step, 1.0)) * 3.5)
        total_score = oi_score + vol_score + spread_score + distance_score
        if total_score > best_score:
            best_score = total_score
            best_row = row

    if not best_row:
        return {
            "active": False,
            "state": "No deep zone",
            "score": 0.0,
            "zoneTop": None,
            "zoneBottom": None,
            "anchorStrike": None,
            "hint": "Deep fill zone derive nahin ho paya.",
        }

    anchor_strike = float(best_row["strike"])
    anchor_oi = float(best_row["pe"]["oi"] or 0.0)
    cluster = [
        row
        for row in below_support
        if abs(float(row["strike"]) - anchor_strike) <= strike_step * 1.5
        and float(row["pe"]["oi"] or 0.0) >= anchor_oi * 0.45
    ]
    if not cluster:
        cluster = [best_row]

    zone_top = max(float(row["strike"]) for row in cluster)
    zone_bottom = min(float(row["strike"]) for row in cluster)
    atr = float(market_state.get("atr") or 0.0)
    near_zone = spot <= zone_top + max(strike_step * 0.75, atr * 0.35)
    under_support_pressure = market_state.get("bias") == "Bearish" or market_state.get("state") in {"TRAP_RISK", "RANGE_REV"}

    # Reversal fill detection: high Vol/OI ratio at below-support PE strikes
    # signals smart money accumulation even when market bias is bullish.
    anchor_vol = float(best_row["pe"].get("volume") or 0.0)
    vol_oi_ratio = safe_div(anchor_vol, max(anchor_oi, 1.0))
    reversal_fill = near_zone and vol_oi_ratio >= 6.0 and best_score >= 40.0

    active = reversal_fill or (near_zone and best_score >= 55.0)
    state = ""
    hint = ""

    if active or reversal_fill:
        if reversal_fill and not under_support_pressure:
            active = True
            state = "Reversal fill detected"
            hint = (
                f"Zone {zone_bottom}-{zone_top} pe PE Volume/OI ratio spike hai ({vol_oi_ratio:.1f}x). "
                "Market neeche gaya, filling hui, bounce possible. CE bias ke bawajood accumulation signal strong hai."
            )
        else:
            active = True
            state = "Deep fill active"
            hint = (
                f"PE support {support} ke neeche {zone_bottom}-{zone_top} zone me hidden filling dikh rahi hai. "
                "Agar yahin se rejection/reclaim aaye to reversal odds improve ho sakte hain."
            )
    elif near_zone:
        state = "Deep fill watch"
        hint = (
            f"PE support {support} ke neeche {zone_bottom}-{zone_top} zone me hidden filling dikh rahi hai. "
            "Agar yahin se rejection/reclaim aaye to reversal odds improve ho sakte hain."
        )
    else:
        state = "Deep fill parked"
        hint = (
            f"PE support {support} ke neeche {zone_bottom}-{zone_top} zone me hidden filling dikh rahi hai. "
            "Agar yahin se rejection/reclaim aaye to reversal odds improve ho sakte hain."
        )
    return {
        "active": active,
        "state": state,
        "score": round(min(best_score, 99.0), 1),
        "zoneTop": round(zone_top, 2),
        "zoneBottom": round(zone_bottom, 2),
        "anchorStrike": round(anchor_strike, 2),
        "hint": hint,
    }


def liquidity_bucket(ce_best: list[dict[str, Any]], pe_best: list[dict[str, Any]]) -> str:
    top_scores = [row["ceScore"] for row in ce_best[:2]] + [row["peScore"] for row in pe_best[:2]]
    if not top_scores:
        return "NOT_ENOUGH"
    avg_score = statistics.fmean(top_scores)
    if avg_score >= 55:
        return "ENOUGH"
    if avg_score >= 45:
        return "READY"
    if avg_score >= 35:
        return "BORDERLINE"
    return "NOT_ENOUGH"


def describe_setup(bias: str, support: float, resistance: float, pcr: float) -> str:
    if bias == "Bullish" and pcr >= 0.9:
        return f"Call-buyer bias only above {resistance} acceptance. Use {support} as structure invalidation."
    if bias == "Bearish" and pcr <= 1.05:
        return f"Put-buyer bias only below {support} failure. Use {resistance} as structure invalidation."
    return f"Range-first read. Respect {support} support and {resistance} resistance until one side accepts."


def suggest_spot_stop(bias: str, support: float, resistance: float, atr: float) -> dict[str, Any]:
    buffer_size = round(max(atr * 0.2, 0.05), 2)
    if bias == "Bullish":
        return {"mode": "Call buyer", "spotInvalidation": round(support - buffer_size, 2), "premiumEmergencyStopPct": 22}
    if bias == "Bearish":
        return {"mode": "Put buyer", "spotInvalidation": round(resistance + buffer_size, 2), "premiumEmergencyStopPct": 22}
    return {"mode": "Wait / range", "spotInvalidation": None, "premiumEmergencyStopPct": 18}


# ══════════════════════════════════════════════════════════════════════════════
# FEATURE 1: Gamma Exposure (GEX) per strike
# ══════════════════════════════════════════════════════════════════════════════

def compute_gex_per_strike(
    strikes: list[dict[str, Any]],
    spot: float,
) -> list[dict[str, Any]]:
    """
    Har strike ka approximate GEX compute karo.
    GEX = OI x gamma x 100  (contract multiplier)
    Gamma API se nahi milta har baar, isliye Black-Scholes ke
    ATM approximation se estimate karte hain:
        gamma_approx = exp(-0.5 * d1^2) / (spot * iv * sqrt(T))
    Agar IV zero ho to simplified ATM heuristic use karo.
    """
    import math
    result = []
    T = 1 / 252  # ~1 trading day default (intraday use)

    for row in strikes:
        strike = float(row["strike"])
        ce = row.get("ce", {})
        pe = row.get("pe", {})
        ce_oi = float(ce.get("oi") or 0.0)
        pe_oi = float(pe.get("oi") or 0.0)
        ce_iv = float(ce.get("iv") or 0.0) / 100.0  # percent -> decimal
        pe_iv = float(pe.get("iv") or 0.0) / 100.0

        def _gamma(iv: float, is_ce: bool) -> float:
            if iv <= 0 or spot <= 0:
                # Fallback: ATM gaussian peak estimate
                dist = abs(strike - spot) / max(spot * 0.005, 1.0)
                return max(0.0, 0.04 * math.exp(-0.5 * dist * dist))
            try:
                d1 = (math.log(spot / strike) + 0.5 * iv * iv * T) / (iv * math.sqrt(T))
                g = math.exp(-0.5 * d1 * d1) / (spot * iv * math.sqrt(T) * math.sqrt(2 * math.pi))
                return max(0.0, g)
            except (ValueError, ZeroDivisionError):
                return 0.0

        ce_gamma = _gamma(ce_iv, True)
        pe_gamma = _gamma(pe_iv, False)

        # GEX: CE writers are short gamma (negative), PE writers are short gamma (negative)
        # Net GEX sign convention: positive = dealers long gamma (stabilising)
        # negative = dealers short gamma (amplifying)
        ce_gex = round(ce_oi * ce_gamma * 100, 0)
        pe_gex = round(pe_oi * pe_gamma * 100, 0)
        net_gex = round(ce_gex - pe_gex, 0)   # CE OI - PE OI gamma-weighted

        dist_pct = round(safe_div(abs(strike - spot), max(spot, 1.0)) * 100, 2)

        result.append({
            "strike": strike,
            "ceGex": ce_gex,
            "peGex": pe_gex,
            "netGex": net_gex,
            "absGex": round(abs(net_gex), 0),
            "distFromSpot": round(strike - spot, 1),
            "distPct": dist_pct,
        })

    # Sort by absolute GEX descending
    result.sort(key=lambda r: r["absGex"], reverse=True)
    return result


def summarize_gex(
    gex_rows: list[dict[str, Any]],
    spot: float,
    atr: float,
) -> dict[str, Any]:
    """GEX summary: max pin strike, flip zone, regime."""
    if not gex_rows:
        return {"found": False, "hint": "GEX data unavailable."}

    # Highest absolute GEX = strongest pin / flip zone
    top = gex_rows[0]
    near_strikes = [r for r in gex_rows if abs(r["distFromSpot"]) <= atr * 3]

    total_net = sum(r["netGex"] for r in near_strikes)
    regime = "long_gamma" if total_net > 0 else "short_gamma"
    regime_label = "Dealers long gamma (pinning)" if regime == "long_gamma" else "Dealers short gamma (amplifying)"

    # Flip zone: where netGEX crosses zero (changes sign between strikes)
    flip_strike = None
    sorted_near = sorted(near_strikes, key=lambda r: r["strike"])
    for i in range(len(sorted_near) - 1):
        a, b = sorted_near[i], sorted_near[i + 1]
        if a["netGex"] * b["netGex"] < 0:
            flip_strike = round((a["strike"] + b["strike"]) / 2, 0)
            break

    if regime == "short_gamma":
        hint = (
            f"Dealers short gamma — moves will be amplified. "
            f"Spot {top['strike']:.0f} ke pass breach pe fast move likely."
        )
    else:
        hint = (
            f"Dealers long gamma — market stabilising near {top['strike']:.0f}. "
            f"Expiry pin possible agar flip zone breach na ho."
        )

    return {
        "found": True,
        "regime": regime,
        "regimeLabel": regime_label,
        "topPinStrike": top["strike"],
        "topAbsGex": top["absGex"],
        "flipStrike": flip_strike,
        "nearNetGex": round(total_net, 0),
        "topRows": gex_rows[:8],
        "hint": hint,
    }


# ══════════════════════════════════════════════════════════════════════════════
# FEATURE 2: Liquidity void detector
# ══════════════════════════════════════════════════════════════════════════════

def detect_liquidity_voids(
    strikes: list[dict[str, Any]],
    spot: float,
    atr: float,
) -> dict[str, Any]:
    """
    CE aur PE walls ke beech ke gaps scan karo.
    Agar kisi direction mein 2x ATR se bada gap mile aur beech mein
    significant OI nahi hai, to wo vacuum zone hai.
    Price wahan fast move karti hai.
    """
    void_threshold = max(atr * 2.0, spot * 0.005)   # 2x ATR ya 0.5% spot

    # CE side: spot ke upar, ascending order
    ce_with_oi = sorted(
        [r for r in strikes if r["strike"] > spot and r["ce"]["oi"] > 0],
        key=lambda r: r["strike"],
    )
    # PE side: spot ke neeche, descending order (spot se door jaate hue)
    pe_with_oi = sorted(
        [r for r in strikes if r["strike"] < spot and r["pe"]["oi"] > 0],
        key=lambda r: r["strike"], reverse=True,
    )

    def _find_voids(wall_list: list[dict], side: str) -> list[dict]:
        voids = []
        for i in range(len(wall_list) - 1):
            a = wall_list[i]
            b = wall_list[i + 1]
            gap = abs(b["strike"] - a["strike"])
            if gap >= void_threshold:
                oi_key = "ce" if side == "CE" else "pe"
                mid = round((a["strike"] + b["strike"]) / 2, 1)
                severity = "critical" if gap >= atr * 4 else "moderate"
                voids.append({
                    "side": side,
                    "from": a["strike"],
                    "to": b["strike"],
                    "gapPts": round(gap, 1),
                    "gapAtr": round(safe_div(gap, max(atr, 1.0)), 2),
                    "midpoint": mid,
                    "distFromSpot": round(mid - spot, 1),
                    "severity": severity,
                    "hint": (
                        f"{side} vacuum {a['strike']:.0f}–{b['strike']:.0f} "
                        f"({gap:.0f} pts, {safe_div(gap, max(atr,1)):.1f}x ATR). "
                        f"Agar price {a['strike']:.0f} {'breach' if side=='CE' else 'break'} kare "
                        f"to {b['strike']:.0f} tak fast move likely."
                    ),
                })
        return voids

    ce_voids = _find_voids(ce_with_oi, "CE")
    pe_voids = _find_voids(pe_with_oi, "PE")
    all_voids = sorted(ce_voids + pe_voids, key=lambda v: v["gapAtr"], reverse=True)

    nearest_ce_void = next((v for v in all_voids if v["side"] == "CE"), None)
    nearest_pe_void = next((v for v in all_voids if v["side"] == "PE"), None)

    if not all_voids:
        top_hint = "Dono taraf OI walls dense hain. Vacuum zone nahi mila. Slow grind likely."
    elif all_voids[0]["severity"] == "critical":
        top_hint = f"CRITICAL VOID: {all_voids[0]['hint']}"
    else:
        top_hint = all_voids[0]["hint"]

    return {
        "found": bool(all_voids),
        "totalVoids": len(all_voids),
        "ceVoids": ce_voids,
        "peVoids": pe_voids,
        "allVoids": all_voids,
        "nearestCeVoid": nearest_ce_void,
        "nearestPeVoid": nearest_pe_void,
        "hint": top_hint,
    }


# ══════════════════════════════════════════════════════════════════════════════
# FEATURE 3: OI delta (change velocity) — pure function, cache managed by caller
# ══════════════════════════════════════════════════════════════════════════════

def compute_oi_delta(
    strikes: list[dict[str, Any]],
    prev_snapshot: dict[str, dict[str, Any]],
    spot: float,
    atr: float,
) -> dict[str, Any]:
    """
    Current OI vs previous OI snapshot ka diff.
    Sudden large OI exit = backfill vacuum signal.
    Sudden large OI build = wall being reinforced.
    """
    changes: list[dict[str, Any]] = []
    oi_threshold = 50_000  # 50k OI change = notable

    for row in strikes:
        strike_key = str(int(row["strike"]))
        prev = prev_snapshot.get(strike_key, {})
        ce_oi = float(row["ce"]["oi"])
        pe_oi = float(row["pe"]["oi"])
        prev_ce = float(prev.get("ce_oi", ce_oi))
        prev_pe = float(prev.get("pe_oi", pe_oi))
        ce_delta = round(ce_oi - prev_ce, 0)
        pe_delta = round(pe_oi - prev_pe, 0)
        abs_ce = abs(ce_delta)
        abs_pe = abs(pe_delta)

        if abs_ce < oi_threshold and abs_pe < oi_threshold:
            continue

        dist = round(row["strike"] - spot, 1)
        for side, delta, oi in [("CE", ce_delta, ce_oi), ("PE", pe_delta, pe_oi)]:
            if abs(delta) < oi_threshold:
                continue
            action = "BUILD" if delta > 0 else "UNWIND"
            severity = "strong" if abs(delta) >= 200_000 else "moderate"
            if action == "UNWIND" and side == "CE" and row["strike"] > spot:
                signal = "CE wall weakening — resistance reducing"
            elif action == "UNWIND" and side == "PE" and row["strike"] < spot:
                signal = "PE wall weakening — support reducing"
            elif action == "BUILD" and side == "CE" and row["strike"] > spot:
                signal = "CE wall reinforcing — resistance strengthening"
            elif action == "BUILD" and side == "PE" and row["strike"] < spot:
                signal = "PE wall reinforcing — support strengthening"
            else:
                signal = f"{side} OI {action.lower()} at {row['strike']:.0f}"

            changes.append({
                "strike": row["strike"],
                "side": side,
                "action": action,
                "delta": int(delta),
                "currentOi": int(oi),
                "distFromSpot": dist,
                "severity": severity,
                "signal": signal,
            })

    # Sort by absolute delta size
    changes.sort(key=lambda c: abs(c["delta"]), reverse=True)

    # Top unwinds = vacuum signals (most urgent)
    top_unwinds = [c for c in changes if c["action"] == "UNWIND"][:3]
    top_builds  = [c for c in changes if c["action"] == "BUILD"][:3]

    if not changes:
        hint = "OI mein koi significant change nahi (ya pehla scan hai)."
    elif top_unwinds:
        u = top_unwinds[0]
        hint = f"{u['side']} {u['strike']:.0f} pe {abs(u['delta']):,} OI exit — {u['signal']}."
    else:
        b = top_builds[0]
        hint = f"{b['side']} {b['strike']:.0f} pe {b['delta']:,} OI add — {b['signal']}."

    return {
        "found": bool(changes),
        "changes": changes,
        "topUnwinds": top_unwinds,
        "topBuilds": top_builds,
        "hint": hint,
        "snapshotSize": len(prev_snapshot),
    }


# ══════════════════════════════════════════════════════════════════════════════
# FEATURE 4: ATM Volume Profile (ATM +/- 5 strikes for combined volume graph)
# ══════════════════════════════════════════════════════════════════════════════

def _build_atm_volume_profile(
    strikes: list[dict[str, Any]],
    spot: float,
) -> dict[str, Any]:
    if not strikes or spot <= 0:
        return {"atmStrike": 0, "labels": [], "ceVolumes": [], "peVolumes": [], "ceOi": [], "peOi": []}
    sorted_strikes = sorted(strikes, key=lambda s: s["strike"])
    # Find closest strike to spot
    atm_idx = min(range(len(sorted_strikes)), key=lambda i: abs(sorted_strikes[i]["strike"] - spot))
    half_window = 5
    start = max(0, atm_idx - half_window)
    end = min(len(sorted_strikes), atm_idx + half_window + 1)
    window = sorted_strikes[start:end]
    atm_strike = sorted_strikes[atm_idx]["strike"]
    return {
        "atmStrike": atm_strike,
        "labels":      [str(int(s["strike"])) for s in window],
        "ceVolumes":   [s["ce"]["volume"]     for s in window],
        "peVolumes":   [s["pe"]["volume"]     for s in window],
        "ceOi":        [s["ce"]["oi"]          for s in window],
        "peOi":        [s["pe"]["oi"]          for s in window],
    }


# ══════════════════════════════════════════════════════════════════════════════
# Volume time tracker — har ~60s option chain fetch karta hai aur CE/PE volume
# aggregates (ATM ±5, ±2) store karta hai time-series ke taur par.
# ══════════════════════════════════════════════════════════════════════════════

_VOLUME_HISTORY: dict[str, list[dict[str, Any]]] = {}
_VOLUME_HISTORY_LOCK = threading.Lock()
_VOLUME_ACTIVE_TRACKERS: dict[str, threading.Thread] = {}


def _volume_profile_aggregates(profile: dict[str, Any]) -> dict[str, float]:
    labels = profile.get("labels", [])
    if not labels:
        return {"ce5": 0, "pe5": 0, "ce2": 0, "pe2": 0}
    ce_vols = profile.get("ceVolumes", [])
    pe_vols = profile.get("peVolumes", [])
    try:
        atm_idx = labels.index(str(int(profile.get("atmStrike", 0))))
    except ValueError:
        return {"ce5": 0, "pe5": 0, "ce2": 0, "pe2": 0}
    half = len(labels) // 2
    return {
        "ce5": sum(ce_vols[atm_idx:atm_idx + 6]),
        "pe5": sum(pe_vols[max(0, atm_idx - 5):atm_idx + 1]),
        "ce2": sum(ce_vols[atm_idx:atm_idx + 3]),
        "pe2": sum(pe_vols[max(0, atm_idx - 2):atm_idx + 1]),
    }


def start_volume_tracking(
    symbol: str,
    expiry: str,
    profile: dict[str, Any],
    spot: float,
    row: dict[str, str],
    client: "DhanClient",  # noqa: F821
) -> None:
    key = f"{symbol}:{expiry}"
    with _VOLUME_HISTORY_LOCK:
        if key in _VOLUME_ACTIVE_TRACKERS:
            return
        _VOLUME_HISTORY.setdefault(key, [])
        _VOLUME_ACTIVE_TRACKERS[key] = threading.Thread(
            target=_volume_track_loop, args=(key, symbol, expiry, row, spot, profile, client), daemon=True,
        )
        _VOLUME_ACTIVE_TRACKERS[key].start()


def _volume_track_loop(
    key: str,
    symbol: str,
    expiry: str,
    row: dict[str, str],
    initial_spot: float,
    initial_profile: dict[str, Any],
    client: "DhanClient",  # noqa: F821
) -> None:
    agg = _volume_profile_aggregates(initial_profile)
    with _VOLUME_HISTORY_LOCK:
        _VOLUME_HISTORY[key].append({
            "ts": iso_now(),
            "atm": initial_profile.get("atmStrike", 0),
            "spot": initial_spot,
            **agg,
        })
    while True:
        time.sleep(60)
        if not within_fno_hours():
            with _VOLUME_HISTORY_LOCK:
                if not _VOLUME_HISTORY.get(key):
                    continue
                # Market band hai — last entry pe "closed" mark karo
                last = _VOLUME_HISTORY[key][-1]
                if last.get("_market") != "closed":
                    _VOLUME_HISTORY[key].append({**last, "ts": iso_now(), "_market": "closed"})
            continue
        try:
            chain = client.fetch_option_chain(row, expiry)
            chain_data = chain.get("data", {})
            oc = chain_data.get("oc", {})
            spot = float(chain_data.get("last_price") or 0)
            if spot <= 0:
                continue
            strikes: list[dict[str, Any]] = []
            for sk, pair in oc.items():
                try:
                    strikes.append({"strike": float(sk), "ce": shape_leg(pair.get("ce") or {}), "pe": shape_leg(pair.get("pe") or {})})
                except (ValueError, TypeError):
                    pass
            if not strikes:
                continue
            profile = _build_atm_volume_profile(strikes, spot)
            agg = _volume_profile_aggregates(profile)
            entry: dict[str, Any] = {"ts": iso_now(), "atm": profile.get("atmStrike", 0), "spot": spot, **agg}
            with _VOLUME_HISTORY_LOCK:
                _VOLUME_HISTORY[key].append(entry)
                if len(_VOLUME_HISTORY[key]) > 120:
                    _VOLUME_HISTORY[key] = _VOLUME_HISTORY[key][-120:]
        except Exception:
            pass


# ══════════════════════════════════════════════════════════════════════════════
# FEATURE 5: Max pain
# ══════════════════════════════════════════════════════════════════════════════

def compute_max_pain(
    strikes: list[dict[str, Any]],
    spot: float,
) -> dict[str, Any]:
    """
    Max pain = wo strike jahan option writers ka total loss minimum ho.
    Har possible expiry price ke liye total writer loss calculate karo.
    """
    if not strikes:
        return {"found": False, "hint": "Strikes data nahi mila."}

    all_strikes = sorted({row["strike"] for row in strikes})
    if len(all_strikes) < 3:
        return {"found": False, "hint": "Insufficient strikes for max pain."}

    strike_data = {row["strike"]: row for row in strikes}
    pain_map: list[tuple[float, float]] = []

    for expiry_price in all_strikes:
        total_pain = 0.0
        for row in strikes:
            k = row["strike"]
            ce_oi = float(row["ce"]["oi"])
            pe_oi = float(row["pe"]["oi"])
            # CE writers lose when expiry_price > strike
            if expiry_price > k:
                total_pain += ce_oi * (expiry_price - k)
            # PE writers lose when expiry_price < strike
            if expiry_price < k:
                total_pain += pe_oi * (k - expiry_price)
        pain_map.append((expiry_price, total_pain))

    # Max pain = minimum pain for writers
    max_pain_strike, min_pain = min(pain_map, key=lambda x: x[1])

    dist_from_spot = round(max_pain_strike - spot, 1)
    dist_pct = round(safe_div(abs(dist_from_spot), max(spot, 1)) * 100, 2)
    pull_strength = "strong" if dist_pct < 1.0 else "moderate" if dist_pct < 2.0 else "weak"

    if abs(dist_from_spot) <= 50:
        hint = f"Max pain {max_pain_strike:.0f} — spot ke bilkul paas. Pin strong hai."
    elif dist_from_spot > 0:
        hint = (
            f"Max pain {max_pain_strike:.0f} — spot se {dist_from_spot:.0f} pts upar. "
            f"Gravitational pull upward ({pull_strength}). Expiry tak drift possible."
        )
    else:
        hint = (
            f"Max pain {max_pain_strike:.0f} — spot se {abs(dist_from_spot):.0f} pts neeche. "
            f"Gravitational pull downward ({pull_strength}). Expiry tak drift possible."
        )

    return {
        "found": True,
        "maxPainStrike": max_pain_strike,
        "distFromSpot": dist_from_spot,
        "distPct": dist_pct,
        "pullStrength": pull_strength,
        "pullDirection": "up" if dist_from_spot > 0 else "down" if dist_from_spot < 0 else "neutral",
        "hint": hint,
    }



def analyze_option_chain(
    chain_payload:    dict[str, Any],
    market_state:     dict[str, Any],
    bars_cache:       dict[str, list[dict[str, Any]]] | None = None,
    prev_oi_snapshot: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    data = chain_payload.get("data", {})
    _raw_spot = float(data.get("last_price") or 0.0)
    # Off-market mein last_price 0 ya null hota hai — close se fallback lo
    spot = _raw_spot if _raw_spot > 0.0 else float(market_state.get("close") or 0.0)
    oc = data.get("oc", {})
    strikes: list[dict[str, Any]] = []
    total_ce_oi = 0.0
    total_pe_oi = 0.0

    for strike_key, pair in oc.items():
        try:
            strike = float(strike_key)
        except (TypeError, ValueError):
            continue
        ce = pair.get("ce") or {}
        pe = pair.get("pe") or {}
        total_ce_oi += float(ce.get("oi") or 0.0)
        total_pe_oi += float(pe.get("oi") or 0.0)
        strikes.append(
            {
                "strike": strike,
                "distance": round(strike - spot, 2),
                "ce": shape_leg(ce),
                "pe": shape_leg(pe),
                "ceScore": option_candidate_score("CE", strike, spot, ce, market_state),
                "peScore": option_candidate_score("PE", strike, spot, pe, market_state),
            }
        )

    strikes.sort(key=lambda item: item["strike"])
    # ── CE walls: sirf spot ke UPAR, max 10x ATR door ──────────────────────
    # ── PE walls: sirf spot ke NEECHE, max 10x ATR door ─────────────────────
    atr_wall = float(market_state.get("atr") or 1.0)
    max_wall_dist = max(atr_wall * 10.0, spot * 0.08)  # 10x ATR ya 8% spot, jo bhi zyada
    ce_wall_candidates = [
        row for row in strikes
        if row["ce"]["oi"] > 0
        and row["strike"] > spot
        and (row["strike"] - spot) <= max_wall_dist
    ]
    pe_wall_candidates = [
        row for row in strikes
        if row["pe"]["oi"] > 0
        and row["strike"] < spot
        and (spot - row["strike"]) <= max_wall_dist
    ]
    ce_walls = sorted(ce_wall_candidates, key=lambda row: row["ce"]["oi"], reverse=True)[:5]
    pe_walls = sorted(pe_wall_candidates, key=lambda row: row["pe"]["oi"], reverse=True)[:5]
    ce_best = sorted([row for row in strikes if row["ce"]["ltp"] > 0], key=lambda row: row["ceScore"], reverse=True)[:5]
    pe_best = sorted([row for row in strikes if row["pe"]["ltp"] > 0], key=lambda row: row["peScore"], reverse=True)[:5]

    support = pe_walls[0]["strike"] if pe_walls else market_state["support"]
    resistance = ce_walls[0]["strike"] if ce_walls else market_state["resistance"]
    pcr = round(safe_div(total_pe_oi, total_ce_oi), 2)
    combined_iv = summarize_option_iv(strikes)
    trap_signal = evaluate_option_trap_risk(market_state, pcr, combined_iv, ce_best, pe_best)
    deep_support_zone = detect_deep_support_zone(strikes, support, spot, market_state)

    # Per-strike backfill detection
    strike_backfills = detect_per_strike_backfill(strikes, spot, market_state, bars_cache)
    backfill_summary = compute_backfill_summary(strike_backfills)
    vab              = detect_vacuum_absorption_bottom(strikes, spot, market_state)

    suggested_setup = describe_setup(market_state["bias"], support, resistance, pcr)
    if deep_support_zone["active"]:
        suggested_setup = (
            f"Panel bearish/neutral ho to bhi {deep_support_zone['zoneBottom']}-{deep_support_zone['zoneTop']} "
            f"deep fill zone watch karo. Reclaim mile to CE reversal setup ban sakta hai."
        )
    top_bf = backfill_summary.get("topFill")
    if top_bf and top_bf["score"] >= 70 and top_bf["fillType"] == "CONFIRMED BACKFILL":
        suggested_setup = (
            f"{top_bf['optType']} {top_bf['strike']:.0f} pe CONFIRMED BACKFILL (score {top_bf['score']:.0f}). "
            f"LTP ₹{top_bf['ltp']:.1f} ne ₹{top_bf['gravLevel']:.0f} reclaim kiya. "
            + suggested_setup
        )

    # ── New features ────────────────────────────────────────────────────────
    gex_rows   = compute_gex_per_strike(strikes, spot)
    gex        = summarize_gex(gex_rows, spot, atr_wall)
    liq_voids  = detect_liquidity_voids(strikes, spot, atr_wall)
    max_pain   = compute_max_pain(strikes, spot)
    # OI delta uses prev_snapshot passed from caller (None = first scan)
    oi_delta   = compute_oi_delta(strikes, prev_oi_snapshot or {}, spot, atr_wall)

    # ── ATM Volume Profile (ATM +/- 5 strikes) ──────────────────────────────
    atm_vol_profile = _build_atm_volume_profile(strikes, spot)

    return {
        "spot": round(spot, 2),
        "putCallOiRatio": pcr,
        "supportStrike": support,
        "resistanceStrike": resistance,
        "ceWalls": ce_walls,
        "peWalls": pe_walls,
        "bestCe": ce_best,
        "bestPe": pe_best,
        "strikes": strikes,
        "combinedIv": combined_iv,
        "trapSignal": trap_signal,
        "deepSupportZone": deep_support_zone,
        "strikeBackfills": strike_backfills,
        "vacuumAbsorptionBottom": vab,
        "backfillSummary": backfill_summary,
        "liquidityState": liquidity_bucket(ce_best, pe_best),
        "suggestedSetup": suggested_setup,
        "spotStop": suggest_spot_stop(market_state["bias"], support, resistance, market_state["atr"]),
        "gex": gex,
        "liquidityVoids": liq_voids,
        "maxPain": max_pain,
        "oiDelta": oi_delta,
        "atmVolumeProfile": atm_vol_profile,
    }


def build_universe_scan(quotes: dict[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for symbol in DEFAULT_UNIVERSE:
        quote = quotes.get(symbol)
        if not quote:
            rows.append(
                {
                    "symbol": symbol,
                    "displayName": symbol,
                    "status": "Unavailable",
                    "lastPrice": None,
                    "prevClose": None,
                    "changePct": None,
                    "priorityScore": 0,
                    "hint": "No quote returned",
                }
            )
            continue
        ohlc = quote.get("ohlc", {})
        last_price = float(quote.get("lastPrice") or 0.0)
        prev_close = float(ohlc.get("close") or 0.0)
        change_pct = round((safe_div(last_price - prev_close, prev_close) * 100.0), 2) if prev_close else None
        bias_abs = abs(change_pct or 0.0)
        status = "Bull tilt" if (change_pct or 0) > 0.35 else "Bear tilt" if (change_pct or 0) < -0.35 else "Balanced"
        priority_score = round(bias_abs * 10 + (2 if symbol in {"NIFTY", "BANKNIFTY", "SENSEX"} else 0), 2)
        if status == "Bull tilt":
            hint = "Momentum on upside. Check CE quality near spot."
        elif status == "Bear tilt":
            hint = "Pressure on downside. Check PE quality near spot."
        else:
            hint = "Balanced open. Wait for structure acceptance."
        rows.append(
            {
                "symbol": symbol,
                "displayName": quote.get("displayName"),
                "lastPrice": round(last_price, 2),
                "prevClose": round(prev_close, 2) if prev_close else None,
                "changePct": change_pct,
                "status": status,
                "priorityScore": priority_score,
                "hint": hint,
            }
        )
    return sorted(rows, key=lambda row: (row["priorityScore"], abs(row["changePct"] or 0.0)), reverse=True)


def summarize_universe_pressure(rows: list[dict[str, Any]]) -> dict[str, Any]:
    valid_rows = [row for row in rows if row.get("changePct") is not None]
    if not valid_rows:
        return {"score": 50.0, "label": "No breadth yet", "breadth": "0/0"}

    index_symbols = {"NIFTY", "BANKNIFTY", "SENSEX"}
    index_weight = 2.5
    stock_weight = 1.0
    weighted_moves = 0.0
    total_weight = 0.0
    bears = 0
    bulls = 0
    for row in valid_rows:
        weight = index_weight if row["symbol"] in index_symbols else stock_weight
        move = max(min(float(row.get("changePct") or 0.0), 3.0), -3.0)
        weighted_moves += move * weight
        total_weight += weight
        if move < -0.2:
            bears += 1
        elif move > 0.2:
            bulls += 1

    normalized_move = safe_div(weighted_moves, total_weight)
    breadth_bias = safe_div(bears - bulls, max(len(valid_rows), 1))
    raw_score = 50.0 + (-normalized_move * 11.0) + (breadth_bias * 20.0)
    score = round(max(0.0, min(100.0, raw_score)), 1)
    if score >= 65:
        label = "Bearish pressure dominant"
    elif score >= 56:
        label = "Bearish pressure building"
    elif score <= 35:
        label = "Bullish pressure dominant"
    elif score <= 44:
        label = "Bullish pressure building"
    else:
        label = "Balanced pressure"
    return {
        "score": score,
        "label": label,
        "breadth": f"{bears} bear / {bulls} bull / {len(valid_rows)} live",
    }


def summarize_option_iv(strikes: list[dict[str, Any]]) -> dict[str, Any]:
    if not strikes:
        return {"score": 0.0, "value": 0.0, "bias": "No IV data"}

    ce_points: list[tuple[float, float]] = []
    pe_points: list[tuple[float, float]] = []
    for row in strikes:
        ce = row.get("ce", {})
        pe = row.get("pe", {})
        ce_weight = max(float(ce.get("oi") or 0.0), 1.0) + max(float(ce.get("volume") or 0.0), 0.0) * 0.3
        pe_weight = max(float(pe.get("oi") or 0.0), 1.0) + max(float(pe.get("volume") or 0.0), 0.0) * 0.3
        if float(ce.get("iv") or 0.0) > 0:
            ce_points.append((float(ce["iv"]), ce_weight))
        if float(pe.get("iv") or 0.0) > 0:
            pe_points.append((float(pe["iv"]), pe_weight))

    if not ce_points and not pe_points:
        return {"score": 0.0, "value": 0.0, "bias": "No IV data"}

    def weighted_avg(points: list[tuple[float, float]]) -> float:
        numerator = sum(value * weight for value, weight in points)
        denominator = sum(weight for _, weight in points)
        return safe_div(numerator, denominator)

    ce_iv = weighted_avg(ce_points) if ce_points else 0.0
    pe_iv = weighted_avg(pe_points) if pe_points else 0.0
    combined = round((ce_iv + pe_iv) / (2 if ce_points and pe_points else 1), 2)
    score = round(max(0.0, min(100.0, combined * 1.2)), 1)
    diff = round(pe_iv - ce_iv, 2)
    if diff >= 2.0:
        bias = "PE fear premium"
    elif diff <= -2.0:
        bias = "CE squeeze premium"
    else:
        bias = "IV balanced"
    return {
        "score": score,
        "value": combined,
        "peIv": round(pe_iv, 2),
        "ceIv": round(ce_iv, 2),
        "bias": bias,
        "spread": diff,
    }


def evaluate_universe_trap_risk(pressure: dict[str, Any]) -> dict[str, Any]:
    score = float(pressure.get("score") or 0.0)
    delta = float(pressure.get("delta") or 0.0)
    if score >= 68 and delta <= -4:
        return {
            "trapScore": 76.0,
            "trapState": "Bear trap risk rising",
            "trapHint": "Breadth still bearish hai, but pressure fade ho raha hai. Fresh PE chase risky ho sakta hai.",
        }
    if score <= 32 and delta >= 4:
        return {
            "trapScore": 76.0,
            "trapState": "Bull trap risk rising",
            "trapHint": "Breadth abhi bullish dikhta hai, but pressure reverse ho raha hai. Fresh CE chase risky ho sakta hai.",
        }
    if abs(delta) >= 5:
        return {
            "trapScore": 58.0,
            "trapState": "Transition risk",
            "trapHint": "Pressure fast shift kar raha hai. Directional follow-through confirm hone do.",
        }
    return {
        "trapScore": 32.0,
        "trapState": "Low trap risk",
        "trapHint": "Universe pressure abhi stable hai. Trap edge low dikh raha hai.",
    }


def evaluate_option_trap_risk(
    market_state: dict[str, Any],
    pcr: float,
    combined_iv: dict[str, Any],
    ce_best: list[dict[str, Any]],
    pe_best: list[dict[str, Any]],
) -> dict[str, Any]:
    ce_top = ce_best[0]["ceScore"] if ce_best else 0.0
    pe_top = pe_best[0]["peScore"] if pe_best else 0.0
    iv_spread = float(combined_iv.get("spread") or 0.0)
    bias = market_state.get("bias")

    if bias == "Bearish" and pcr < 1.0 and iv_spread <= 1.0 and ce_top >= pe_top - 4:
        return {
            "score": 78.0,
            "state": "PE trap risk",
            "hint": "Bearish read hai, but PE fear premium cool ho raha hai aur CE quality improve kar rahi hai.",
        }
    if bias == "Bullish" and pcr > 1.15 and iv_spread >= -1.0 and pe_top >= ce_top - 4:
        return {
            "score": 78.0,
            "state": "CE trap risk",
            "hint": "Bullish read hai, but CE squeeze premium sustain nahi ho raha aur PE quality catch-up kar rahi hai.",
        }
    if abs(iv_spread) < 1.0 and abs(pe_top - ce_top) < 5:
        return {
            "score": 54.0,
            "state": "Balanced trap watch",
            "hint": "Option leadership mixed hai. Late breakout entries trap ho sakti hain.",
        }
    return {
        "score": 28.0,
        "state": "Low trap risk",
        "hint": "Option side leadership clear hai. Abhi trap signal weak hai.",
    }


client = DhanClient()


class AppHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        if parsed.path in {"/", "/index.html"}:
            return self._serve_static("dhan_mm_dashboard.html", cache_bust=True)
        if parsed.path == "/dhan_mm_dashboard.css":
            return self._serve_static("dhan_mm_dashboard.css", cache_bust=True)
        if parsed.path == "/dhan_mm_dashboard.js":
            return self._serve_static("dhan_mm_dashboard.js", cache_bust=True)
        if parsed.path in {"/decision", "/decision.html", "/decision_cockpit", "/decision_cockpit.html"}:
            return self._serve_static("decision_cockpit.html")
        if parsed.path == "/api/bootstrap":
            return json_response(
                self,
                {
                    "session": client.session.public_payload(),
                    "universe": DEFAULT_UNIVERSE,
                    "saveMode": "client_id_local_only",
                    "instrumentMaster": client.instrument_status(),
                },
            )
        if parsed.path == "/api/session/status":
            return json_response(self, {"session": client.session.public_payload(), "instrumentMaster": client.instrument_status()})
        if parsed.path == "/api/market/status":
            return json_response(self, market_status_payload())
        if parsed.path == "/api/instruments/prepare":
            return json_response(self, {"instrumentMaster": client.prepare_instrument_master()})
        if parsed.path == "/api/diagnostics":
            return json_response(self, {"session": client.session.public_payload(), "instrumentMaster": client.instrument_status(), "checks": client.test_connectivity()})
        if parsed.path == "/api/universe/scan":
            return json_response(self, client.scan_universe())
        if parsed.path == "/api/volume/history":
            params = dict(parse_qsl(parsed.query))
            symbol = str(params.get("symbol") or "").strip().upper()
            expiry = str(params.get("expiry") or "").strip()
            if not symbol:
                return json_response(self, {"data": []})
            key = f"{symbol}:{expiry}" if expiry else symbol
            with _VOLUME_HISTORY_LOCK:
                matched = {k: list(v) for k, v in _VOLUME_HISTORY.items() if k.startswith(symbol)}
                if key in _VOLUME_HISTORY:
                    return json_response(self, {"symbol": symbol, "expiry": expiry, "data": list(_VOLUME_HISTORY[key])})
                elif matched:
                    flat = [e for lst in matched.values() for e in lst]
                    flat.sort(key=lambda x: x["ts"])
                    return json_response(self, {"symbol": symbol, "expiry": "", "data": flat[-120:]})
                return json_response(self, {"symbol": symbol, "expiry": expiry, "data": []})
        if parsed.path == "/api/history":
            params = dict(parse_qsl(parsed.query))
            symbol = (params.get("symbol") or "").strip().upper() or None
            days = int(params.get("days") or 30)
            data_type = params.get("type") or "snapshots"
            min_score = float(params.get("minScore") or 0)
            if data_type == "backfills":
                df = _PARQUET_STORE.query_backfills(symbol=symbol, days=days, min_score=min_score)
            else:
                df = _PARQUET_STORE.query_snapshots(symbol=symbol, days=days)
            if df.empty:
                return json_response(self, {"data": [], "total": 0, "type": data_type, "symbol": symbol, "days": days})
            # Convert timestamps to ISO strings for JSON serialization
            records = json.loads(df.to_json(orient="records", date_format="iso", default_handler=str))
            return json_response(self, {"data": records, "total": len(records), "type": data_type, "symbol": symbol, "days": days})
        return json_response(self, {"error": f"Route not found: {parsed.path}"}, status=404)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        try:
            payload = self._read_json_body()
            if parsed.path == "/api/session/connect":
                client_id = str(payload.get("clientId") or "").strip()
                access_token = str(payload.get("accessToken") or "").strip()
                if not client_id or not access_token:
                    raise ValueError("Client ID and Access Token are required for live Dhan calls.")
                session = client.connect(client_id, access_token)
                profile = None
                warning = None
                try:
                    profile = client.fetch_profile()
                except ValueError as exc:
                    warning = str(exc)
                return json_response(self, {"session": session, "profile": profile, "warning": warning})

            if parsed.path == "/api/instruments/load-local":
                file_path = str(payload.get("path") or "").strip()
                if not file_path:
                    raise ValueError("Local CSV path is required.")
                result = client.load_instrument_master_from_file(file_path)
                return json_response(self, {"result": result})

            if parsed.path == "/api/universe/scan":
                return json_response(self, client.scan_universe())

            if parsed.path == "/api/symbol/analyze":
                symbol = str(payload.get("symbol") or "").strip().upper()
                if not symbol:
                    raise ValueError("Symbol is required.")
                row = client.resolve_symbol(symbol)
                bars = client.fetch_intraday_bars(row, interval="5")
                structure = classify_market_mechanics(bars)
                expiries = client.fetch_expiries(row)
                if not expiries:
                    raise ValueError(f"No active option expiries found for {symbol}.")
                requested_expiry = str(payload.get("expiry") or "").strip()
                expiry = requested_expiry if requested_expiry in expiries else expiries[0]
                chain = client.fetch_option_chain(row, expiry)
                # Fetch option bars for ATM strikes (backfill confirmation)
                # withBars=true bhejo tab hi fetch karo (extra API calls hain)
                with_bars = bool(payload.get("withBars", False))
                bars_cache: dict | None = None
                if with_bars:
                    seg = "BSE_FNO" if map_underlying_segment(row) == "BSE_EQ" else "NSE_FNO"
                    chain_data = chain.get("data", {})
                    raw_strikes_preview: list[dict] = []
                    for sk, pair in (chain_data.get("oc") or {}).items():
                        try:
                            raw_strikes_preview.append({
                                "strike": float(sk),
                                "ce": shape_leg(pair.get("ce") or {}),
                                "pe": shape_leg(pair.get("pe") or {}),
                            })
                        except (ValueError, TypeError):
                            pass
                    spot_preview = float(chain_data.get("last_price") or structure["close"])
                    bars_cache = client.fetch_atm_option_bars_cache(
                        raw_strikes_preview, spot_preview, structure["atr"],
                        exchange_segment=seg, max_strikes=6,
                    )
                prev_snap = client.get_oi_snapshot(symbol, expiry)
                options = analyze_option_chain(chain, structure, bars_cache=bars_cache, prev_oi_snapshot=prev_snap)
                # Store current OI as baseline for next scan
                client.store_oi_snapshot(symbol, expiry, options.get("strikes", []))
                # ── Volume time series tracking ────────────────────────────────
                spot_price = float(chain.get("data", {}).get("last_price") or structure.get("close", 0))
                vol_profile = options.get("atmVolumeProfile")
                market_open = within_fno_hours()
                if vol_profile and spot_price > 0 and market_open:
                    start_volume_tracking(symbol, expiry, vol_profile, spot_price, row, client)
                # ── Parquet persistence (only during market hours) ──────────────
                if market_open:
                    _PARQUET_STORE.save_snapshot(symbol, expiry, options, structure)
                    _PARQUET_STORE.save_backfills(symbol, expiry, options.get("strikeBackfills", []))
                # Limit order cluster detection from underlying bars
                loc_data = detect_limit_order_clusters(
                    bars, structure["close"], structure["atr"], structure["vwap"]
                )
                return json_response(
                    self,
                    {
                        "symbol": symbol,
                        "displayName": row.get("DISPLAY_NAME") or row.get("SYMBOL_NAME") or symbol,
                        "underlying": {
                            "securityId": row.get("SECURITY_ID"),
                            "segment": map_underlying_segment(row),
                            "instrument": map_instrument_type(row),
                        },
                        "expiries": expiries,
                        "selectedExpiry": expiry,
                        "structure": structure,
                        "options": options,
                        "limitOrderClusters": loc_data,
                        "barsFetched": bool(bars_cache),
                        "marketOpen": market_open,
                        "asOf": datetime.now(IST).isoformat(timespec="seconds"),
                    },
                )

            # ── New: per-strike backfill deep scan with option bars ───────
            if parsed.path == "/api/symbol/strike-backfills":
                symbol = str(payload.get("symbol") or "").strip().upper()
                if not symbol:
                    raise ValueError("Symbol is required.")
                row = client.resolve_symbol(symbol)
                bars = client.fetch_intraday_bars(row, interval="5")
                structure = classify_market_mechanics(bars)
                expiries = client.fetch_expiries(row)
                if not expiries:
                    raise ValueError(f"No option expiries found for {symbol}.")
                requested_expiry = str(payload.get("expiry") or "").strip()
                expiry = requested_expiry if requested_expiry in expiries else expiries[0]
                chain = client.fetch_option_chain(row, expiry)
                chain_data = chain.get("data", {})
                spot = float(chain_data.get("last_price") or structure["close"])
                seg = "BSE_FNO" if map_underlying_segment(row) == "BSE_EQ" else "NSE_FNO"
                # Build shaped strikes list
                shaped_strikes: list[dict] = []
                for sk, pair in (chain_data.get("oc") or {}).items():
                    try:
                        shaped_strikes.append({
                            "strike": float(sk),
                            "ce": shape_leg(pair.get("ce") or {}),
                            "pe": shape_leg(pair.get("pe") or {}),
                        })
                    except (ValueError, TypeError):
                        pass
                # max_strikes param (default 10 for deep scan)
                max_s = int(payload.get("maxStrikes") or 10)
                bars_cache = client.fetch_atm_option_bars_cache(
                    shaped_strikes, spot, structure["atr"],
                    exchange_segment=seg, max_strikes=max_s,
                )
                backfills = detect_per_strike_backfill(
                    shaped_strikes, spot, structure, bars_cache
                )
                summary = compute_backfill_summary(backfills)
                vab_deep = detect_vacuum_absorption_bottom(shaped_strikes, spot, structure)
                return json_response(self, {
                    "symbol":                symbol,
                    "expiry":                expiry,
                    "spot":                  round(spot, 2),
                    "structure":             structure,
                    "backfills":             backfills,
                    "summary":               summary,
                    "vacuumAbsorptionBottom": vab_deep,
                    "barsFetched":           bool(bars_cache),
                    "barsCached":            list(bars_cache.keys()),
                    "asOf":                  datetime.now(IST).isoformat(timespec="seconds"),
                })

            # ── Combined PCR: multiple symbols ka aggregate PCR ──────────────
            if parsed.path == "/api/combined-pcr":
                # Optional: frontend se custom symbols list bhej sakte hain
                # e.g. {"symbols": ["NIFTY", "BANKNIFTY", "HDFCBANK"]}
                # Kuch nahi bheja to FNO_UNIVERSE use hoga
                custom_syms = payload.get("symbols") or None
                if custom_syms and not isinstance(custom_syms, list):
                    raise ValueError("'symbols' field must be a JSON array of strings.")
                result = client.fetch_combined_pcr(symbols=custom_syms)
                return json_response(self, result)

            return json_response(self, {"error": f"Route not found: {parsed.path}"}, status=404)
        except ValueError as exc:
            return json_response(self, {"error": str(exc)}, status=400)
        except Exception as exc:  # noqa: BLE001
            return json_response(self, {"error": f"Unexpected server error: {exc}"}, status=500)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A003
        return

    def _serve_static(self, name: str, *, cache_bust: bool = False) -> None:
        data, content_type = load_static_file(name)
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Access-Control-Allow-Origin", "*")
        if cache_bust:
            self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
            self.send_header("Pragma", "no-cache")
            self.send_header("Expires", "0")
        self.end_headers()
        self.wfile.write(data)

    def do_OPTIONS(self) -> None:
        """CORS preflight — file:// se bhi API calls kaam karein."""
        self.send_response(HTTPStatus.NO_CONTENT)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8") if length else "{}"
        return json.loads(raw or "{}")


def main() -> None:
    get_ws_relay().start()
    server = ThreadingHTTPServer((HOST, PORT), AppHandler)
    print(f"Dhan MM dashboard running at http://{HOST}:{PORT}, WS relay on port {WS_PORT}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        get_ws_relay().stop()
        server.server_close()


if __name__ == "__main__":
    main()
