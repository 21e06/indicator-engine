"""
indicator_publisher.py — Supertrend / RSI / WaveTrend from LN Markets, served
over WebSocket in the schema bot_ind.py reads.
=============================================================================
UPSTREAM (LN Markets, https://docs.lnmarkets.com):
  • REST seed   GET https://api.lnmarkets.com/v3/futures/candles?range=<tf>
                — fast history seed for each timeframe.
  • Live stream wss://stream.lnmarkets.com/v1  (JSON-RPC 2.0)
                subscribe to futures/inverse/btc_usd/ohlc/<tf>; each notification
                carries params.data = {time,open,high,low,close,volume} (ms).
                Candles are upserted by `time` (the forming candle updates in
                place until a newer one arrives).

DOWNSTREAM (unchanged): a WebSocket server on PUB_HOST:PUB_PORT (default
127.0.0.1:8787) broadcasts, every POLL_SECS:

    {"ts":..,"symbol":"BTCUSDT","venue":"lnmarkets","base_tf":"5m","status":"ok",
     "indicators":{"5m":{"supertrend":{"dir":-1,"trend":"up","value":..,"flipped":false},
                         "rsi":{"value":..},
                         "wavetrend":{"wt1":..,"wt2":..,"cross":null},
                         "bar_closed":false}, "15m":{...}}}

Indicator parameters (defaults: "ATR 10, factor 3; RSI 7"):
    ST_ATR_PERIOD=10  ST_FACTOR=3        Supertrend (ATR length, multiplier)
    RSI_PERIOD=7                         RSI length
    WT_N1=10  WT_N2=21  WT_SMA=4         WaveTrend (LazyBear) lengths

Other env:
    SYMBOL=BTCUSDT  VENUE=lnmarkets  TFS=5m,15m
    LN_WS_URL=wss://stream.lnmarkets.com/v1
    LN_REST_URL=https://api.lnmarkets.com
    LN_TOPIC_BASE=futures/inverse/btc_usd/ohlc
    KLINES_LIMIT=300  PUB_HOST=127.0.0.1  PUB_PORT=8787  POLL_SECS=2

Run:  python indicator_publisher.py
Dep:  pip install websockets requests python-dotenv
Point the bot at it:  SIGNAL_WS_URL=ws://127.0.0.1:8787  (bot_ind.py default)
"""
import asyncio
import datetime
import json
import logging
import os
import re
import sys
import time

import requests
from dotenv import load_dotenv
import websockets

load_dotenv()

SYMBOL  = os.getenv("SYMBOL", "BTCUSDT").upper()
VENUE   = os.getenv("VENUE", "lnmarkets").lower()
TFS     = [t.strip() for t in os.getenv("TFS", "5m,15m").split(",") if t.strip()]
BASE_TF = TFS[0] if TFS else "5m"

LN_WS_URL     = os.getenv("LN_WS_URL", "wss://stream.lnmarkets.com/v1")
LN_REST_URL   = os.getenv("LN_REST_URL", "https://api.lnmarkets.com").rstrip("/")
LN_TOPIC_BASE = os.getenv("LN_TOPIC_BASE", "futures/inverse/btc_usd/ohlc").strip("/")
KLINES_LIMIT  = int(float(os.getenv("KLINES_LIMIT", "300")))

ST_ATR_PERIOD = int(float(os.getenv("ST_ATR_PERIOD", "10")))
ST_FACTOR     = float(os.getenv("ST_FACTOR", "3"))
RSI_PERIOD    = int(float(os.getenv("RSI_PERIOD", "7")))
WT_N1         = int(float(os.getenv("WT_N1", "10")))
WT_N2         = int(float(os.getenv("WT_N2", "21")))
WT_SMA        = int(float(os.getenv("WT_SMA", "4")))

PUB_HOST       = os.getenv("PUB_HOST", "127.0.0.1")
PUB_PORT       = int(float(os.getenv("PUB_PORT", "8787")))
POLL_SECS      = float(os.getenv("POLL_SECS", "2"))
KEEPALIVE_SECS = float(os.getenv("KEEPALIVE_SECS", "30"))   # < LN 120s idle timeout
RECONNECT_SECS = float(os.getenv("RECONNECT_SECS", "3"))
REFRESH_SECS   = float(os.getenv("REFRESH_SECS", "20"))     # periodic REST re-seed (0=off); keeps the forming candle fresh if the stream only pushes on bar close

logging.basicConfig(level=logging.INFO, format="%(asctime)s  %(levelname)-7s  %(message)s",
                    datefmt="%H:%M:%S", handlers=[logging.StreamHandler(sys.stdout)])
log = logging.getLogger("indicator_publisher")

clients: set = set()
state = {"msg": None}
buffers: dict = {tf: {} for tf in TFS}     # tf -> {time(ms): candle dict}
_stop = False


# ── indicator math (Wilder / TradingView conventions) ───────────────────────
def rma(values, period):
    out = [None] * len(values)
    if len(values) < period:
        return out
    out[period - 1] = sum(values[:period]) / period
    for i in range(period, len(values)):
        out[i] = (out[i - 1] * (period - 1) + values[i]) / period
    return out


def ema(values, period):
    out = [None] * len(values)
    if not values:
        return out
    alpha = 2.0 / (period + 1)
    out[0] = values[0]
    for i in range(1, len(values)):
        out[i] = alpha * values[i] + (1 - alpha) * out[i - 1]
    return out


def sma(values, period):
    out = [None] * len(values)
    for i in range(period - 1, len(values)):
        window = values[i - period + 1:i + 1]
        if all(v is not None for v in window):
            out[i] = sum(window) / period
    return out


def atr(high, low, close, period):
    tr = [None] * len(close)
    for i in range(len(close)):
        tr[i] = (high[i] - low[i]) if i == 0 else max(
            high[i] - low[i], abs(high[i] - close[i - 1]), abs(low[i] - close[i - 1]))
    return rma(tr, period)


def supertrend(high, low, close, period, factor):
    """pine ta.supertrend equivalent. direction: -1 uptrend, +1 downtrend."""
    n = len(close)
    a = atr(high, low, close, period)
    hl2 = [(high[i] + low[i]) / 2 for i in range(n)]
    upper = [None] * n
    lower = [None] * n
    st = [None] * n
    direction = [None] * n
    for i in range(n):
        if a[i] is None:
            continue
        ub = hl2[i] + factor * a[i]
        lb = hl2[i] - factor * a[i]
        prev_upper = upper[i - 1] if i > 0 and upper[i - 1] is not None else ub
        prev_lower = lower[i - 1] if i > 0 and lower[i - 1] is not None else lb
        lower[i] = lb if (lb > prev_lower or close[i - 1] < prev_lower) else prev_lower
        upper[i] = ub if (ub < prev_upper or close[i - 1] > prev_upper) else prev_upper
        if i == 0 or a[i - 1] is None or st[i - 1] is None:
            direction[i] = 1
        elif st[i - 1] == prev_upper:
            direction[i] = -1 if close[i] > upper[i] else 1
        else:
            direction[i] = 1 if close[i] < lower[i] else -1
        st[i] = lower[i] if direction[i] == -1 else upper[i]
    return st, direction


def rsi(close, period):
    n = len(close)
    gains = [0.0] * n
    losses = [0.0] * n
    for i in range(1, n):
        d = close[i] - close[i - 1]
        gains[i] = max(d, 0.0)
        losses[i] = max(-d, 0.0)
    ag = rma(gains, period)
    al = rma(losses, period)
    out = [None] * n
    for i in range(n):
        if ag[i] is None or al[i] is None:
            continue
        out[i] = 100.0 if al[i] == 0 else 100.0 - 100.0 / (1.0 + ag[i] / al[i])
    return out


def wavetrend(high, low, close, n1, n2, sma_len):
    n = len(close)
    ap = [(high[i] + low[i] + close[i]) / 3 for i in range(n)]
    esa = ema(ap, n1)
    dabs = [abs(ap[i] - esa[i]) if esa[i] is not None else 0.0 for i in range(n)]
    d = ema(dabs, n1)
    ci = [((ap[i] - esa[i]) / (0.015 * d[i])) if (esa[i] is not None and d[i]) else 0.0 for i in range(n)]
    wt1 = ema(ci, n2)
    wt2 = sma(wt1, sma_len)
    return wt1, wt2


def _r(x, p=4):
    return round(x, p) if isinstance(x, (int, float)) else None


_TF_UNIT_MS = {"m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}


def tf_to_ms(tf: str) -> int:
    m = re.match(r"(\d+)(m|h|d|w)$", tf.strip())
    return int(m.group(1)) * _TF_UNIT_MS[m.group(2)] if m else 0


def compute_tf(candles: list, tf: str) -> dict | None:
    """candles: sorted list of {time,open,high,low,close,volume} (ms time)."""
    need = max(ST_ATR_PERIOD, RSI_PERIOD, WT_N2) + 2
    if not candles or len(candles) < need:
        return None
    high  = [c["high"] for c in candles]
    low   = [c["low"] for c in candles]
    close = [c["close"] for c in candles]

    st, direction = supertrend(high, low, close, ST_ATR_PERIOD, ST_FACTOR)
    r = rsi(close, RSI_PERIOD)
    wt1, wt2 = wavetrend(high, low, close, WT_N1, WT_N2, WT_SMA)

    d_last, d_prev = direction[-1], direction[-2]
    cross = None
    if None not in (wt1[-1], wt2[-1], wt1[-2], wt2[-2]):
        if wt1[-1] > wt2[-1] and wt1[-2] <= wt2[-2]:
            cross = "bull"
        elif wt1[-1] < wt2[-1] and wt1[-2] >= wt2[-2]:
            cross = "bear"

    tf_ms = tf_to_ms(tf)
    bar_closed = bool(tf_ms) and (time.time() * 1000) >= (candles[-1]["time"] + tf_ms)

    return {
        "supertrend": {
            "dir": d_last,
            "trend": "up" if d_last == -1 else "down" if d_last == 1 else None,
            "value": _r(st[-1]),
            "flipped": (d_last is not None and d_prev is not None and d_last != d_prev),
        },
        "rsi": {"value": _r(r[-1])},
        "wavetrend": {"wt1": _r(wt1[-1]), "wt2": _r(wt2[-1]), "cross": cross},
        "bar_closed": bar_closed,
    }


# ── candle buffer ───────────────────────────────────────────────────────────
def _to_ms(t):
    """Normalise a candle time to epoch-ms. Accepts numeric ms (WS stream) or
    an ISO-8601 string like '2026-06-24T03:40:00.000Z' (REST candles)."""
    if isinstance(t, (int, float)):
        return int(t)
    if isinstance(t, str):
        s = t.strip()
        if not s:
            return None
        try:
            return int(float(s))                       # numeric string
        except ValueError:
            pass
        try:
            dt = datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=datetime.timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            return None
    return None


def _coerce_candle(c) -> dict | None:
    """Normalise one candle (dict with named fields, or [t,o,h,l,c,v] row)."""
    if isinstance(c, dict):
        t = c.get("time", c.get("t", c.get("timestamp")))
        o, h = c.get("open", c.get("o")), c.get("high", c.get("h"))
        lo, cl = c.get("low", c.get("l")), c.get("close", c.get("c"))
        v = c.get("volume", c.get("v", 0))
    elif isinstance(c, (list, tuple)) and len(c) >= 5:
        t, o, h, lo, cl = c[0], c[1], c[2], c[3], c[4]
        v = c[5] if len(c) > 5 else 0
    else:
        return None
    ms = _to_ms(t)
    if ms is None or None in (o, h, lo, cl):
        return None
    try:
        return {"time": ms, "open": float(o), "high": float(h),
                "low": float(lo), "close": float(cl), "volume": float(v or 0)}
    except (TypeError, ValueError):
        return None


def upsert(tf: str, raw_candle) -> bool:
    c = _coerce_candle(raw_candle)
    if c is None or tf not in buffers:
        return False
    b = buffers[tf]
    b[c["time"]] = c
    if len(b) > KLINES_LIMIT:
        for k in sorted(b)[:len(b) - KLINES_LIMIT]:
            del b[k]
    return True


def candles_sorted(tf: str) -> list:
    b = buffers.get(tf, {})
    return [b[k] for k in sorted(b)]


def parse_rest_candles(payload) -> list:
    rows = payload
    if isinstance(payload, dict):
        rows = payload.get("data") or payload.get("candles") or payload.get("list") or []
    out = []
    for r in rows if isinstance(rows, list) else []:
        c = _coerce_candle(r)
        if c:
            out.append(c)
    out.sort(key=lambda x: x["time"])
    return out


def fetch_rest_candles(tf: str) -> list:
    resp = requests.get(f"{LN_REST_URL}/v3/futures/candles",
                        params={"range": tf}, headers={"Accept": "application/json"}, timeout=10)
    resp.raise_for_status()
    return parse_rest_candles(resp.json())


# ── downstream message ──────────────────────────────────────────────────────
def build_message() -> dict:
    indicators = {}
    ok = True
    for tf in TFS:
        ind = compute_tf(candles_sorted(tf), tf)
        if ind is None:
            ok = False
        else:
            indicators[tf] = ind
    return {
        "ts": int(time.time() * 1000),
        "symbol": SYMBOL,
        "venue": VENUE,
        "base_tf": BASE_TF,
        "status": "ok" if ok and indicators else "error",
        "indicators": indicators,
    }


# ── LN Markets upstream (REST seed + WS stream) ─────────────────────────────
def handle_ln_message(raw):
    try:
        m = json.loads(raw)
    except (ValueError, TypeError):
        return
    if not isinstance(m, dict):
        return
    if m.get("method") == "subscription":
        p = m.get("params", {})
        topic = p.get("topic", "")
        data = p.get("data")
        if "/ohlc/" in topic and isinstance(data, dict):
            tf = topic.rsplit("/", 1)[-1]
            upsert(tf, data)
    elif m.get("error"):
        log.warning(f"LN stream error: {m['error']}")


async def reseed_all():
    loop = asyncio.get_event_loop()
    for tf in TFS:
        try:
            rows = await loop.run_in_executor(None, fetch_rest_candles, tf)
            for c in rows:
                upsert(tf, c)
            log.info(f"seeded {tf}: {len(buffers.get(tf, {}))} candles")
        except Exception as exc:
            log.warning(f"REST seed {tf} failed: {exc}")


async def ln_consumer():
    topics = [f"{LN_TOPIC_BASE}/{tf}" for tf in TFS]
    while not _stop:
        try:
            async with websockets.connect(LN_WS_URL, ping_interval=20, ping_timeout=20,
                                          max_size=2 ** 20) as ws:
                log.info(f"connected to {LN_WS_URL}")
                await reseed_all()   # fresh history on every (re)connect
                await ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "subscribe",
                                          "params": {"topics": topics}}))
                log.info("subscribed: " + ", ".join(topics))
                while not _stop:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=KEEPALIVE_SECS)
                        handle_ln_message(raw)
                    except asyncio.TimeoutError:
                        # idle — send a lightweight keepalive (LN idle timeout is 120s)
                        await ws.send(json.dumps({"jsonrpc": "2.0", "id": int(time.time()),
                                                  "method": "time"}))
        except Exception as exc:
            log.warning(f"LN stream dropped ({exc}); reconnecting in {RECONNECT_SECS:.0f}s")
            await asyncio.sleep(RECONNECT_SECS)


# ── downstream WebSocket server ─────────────────────────────────────────────
async def serve_client(ws, *_):
    clients.add(ws)
    log.info(f"Client connected. Total: {len(clients)}")
    try:
        if state["msg"]:
            await ws.send(json.dumps(state["msg"]))
        async for _m in ws:
            pass
    except Exception:
        pass
    finally:
        clients.discard(ws)
        log.info(f"Client disconnected. Total: {len(clients)}")


async def broadcast_loop():
    while not _stop:
        msg = build_message()
        state["msg"] = msg
        if clients:
            text = json.dumps(msg)
            await asyncio.gather(*(c.send(text) for c in list(clients)), return_exceptions=True)
        tf0 = msg["indicators"].get(BASE_TF, {})
        st = tf0.get("supertrend", {})
        log.info(f"[{msg['status']}] {BASE_TF} ST:{st.get('trend')} "
                 f"RSI:{(tf0.get('rsi') or {}).get('value')} "
                 f"WT:{(tf0.get('wavetrend') or {}).get('wt1')}  (clients={len(clients)})")
        await asyncio.sleep(POLL_SECS)


async def refresh_loop():
    """Periodically re-seed via REST so the forming candle stays fresh even if
    the OHLC stream only pushes on bar close."""
    if REFRESH_SECS <= 0:
        return
    while not _stop:
        await asyncio.sleep(REFRESH_SECS)
        await reseed_all()


async def main():
    log.info(f"Indicator publisher (LN Markets): {SYMBOL}@{VENUE} {','.join(TFS)}  "
             f"ST(atr={ST_ATR_PERIOD},f={ST_FACTOR}) RSI({RSI_PERIOD}) WT({WT_N1},{WT_N2},{WT_SMA})")
    async with websockets.serve(serve_client, PUB_HOST, PUB_PORT, ping_interval=20, ping_timeout=20):
        log.info(f"Listening on ws://{PUB_HOST}:{PUB_PORT}  (bot_ind.py: SIGNAL_WS_URL=ws://{PUB_HOST}:{PUB_PORT})")
        await asyncio.gather(ln_consumer(), broadcast_loop(), refresh_loop())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Shutting down.")
