from pathlib import Path

code = r'''import asyncio
import json
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import psycopg
import websockets
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
from psycopg.rows import dict_row

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("crypto-watcher")

SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]
PERIODS = {"1h": 3600, "24h": 86400, "7d": 604800, "30d": 2592000}
MAX_HISTORY = 43200
SIGNAL_INTERVAL = 300
PRICE_SAVE_INTERVAL = 60
CHART_MAX_POINTS = 1200
SIGNAL_MAX_POINTS = 9000

STREAMS = "/".join(
    stream
    for symbol in SYMBOLS
    for stream in (symbol.lower() + "@ticker", symbol.lower() + "@kline_1m")
)
BINANCE_URL = "wss://stream.binance.com:9443/stream?streams=" + STREAMS
DATABASE_URL = os.getenv("DATABASE_URL")

prices = {
    symbol: {"price": None, "change_24h_pct": None, "updated_at": None}
    for symbol in SYMBOLS
}
history = {symbol: deque(maxlen=MAX_HISTORY) for symbol in SYMBOLS}
candle_history = {symbol: deque(maxlen=MAX_HISTORY) for symbol in SYMBOLS}
last_price_saved = {symbol: 0.0 for symbol in SYMBOLS}
last_signal_saved = {symbol: 0.0 for symbol in SYMBOLS}

status = {
    "connected": False,
    "last_error": None,
    "db_connected": False,
    "db_error": None,
}
stop_event = asyncio.Event()
db_conn = None
db_lock = asyncio.Lock()


def calculate_rsi(points, period=14):
    if len(points) < period + 1:
        return None
    values = [float(point["price"]) for point in points]
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]
    gains = [max(value, 0) for value in changes]
    losses = [max(-value, 0) for value in changes]
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(changes)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return round(100 - (100 / (1 + rs)), 2)


def calculate_ema_series(values, period):
    if len(values) < period:
        return []
    multiplier = 2 / (period + 1)
    ema = sum(values[:period]) / period
    result = [None] * (period - 1) + [ema]
    for value in values[period:]:
        ema = (value - ema) * multiplier + ema
        result.append(ema)
    return result


def calculate_ema(points, period):
    values = [float(point["price"]) for point in points]
    series = calculate_ema_series(values, period)
    return round(series[-1], 8) if series else None


def calculate_macd(points):
    values = [float(point["price"]) for point in points]
    if len(values) < 34:
        return {
            "macd_line": None,
            "signal_line": None,
            "macd_histogram": None,
            "macd_status": "Недостаточно данных (нужно минимум 34 точки)",
        }
    ema12 = calculate_ema_series(values, 12)
    ema26 = calculate_ema_series(values, 26)
    macd_values = [
        ema12[i] - ema26[i]
        for i in range(len(values))
        if ema12[i] is not None and ema26[i] is not None
    ]
    signal_values = calculate_ema_series(macd_values, 9)
    macd_line = macd_values[-1]
    signal_line = signal_values[-1]
    histogram = macd_line - signal_line
    label = (
        "MACD выше Signal" if histogram > 0
        else "MACD ниже Signal" if histogram < 0
        else "MACD равен Signal"
    )
    return {
        "macd_line": round(macd_line, 8),
        "signal_line": round(signal_line, 8),
        "macd_histogram": round(histogram, 8),
        "macd_status": label,
    }


def calculate_bollinger(points, period=20, deviations=2):
    if len(points) < period:
        return {
            "bb_middle": None, "bb_upper": None, "bb_lower": None,
            "bb_bandwidth": None,
            "bb_position": "Недостаточно данных (нужно минимум 20 точек)",
        }
    values = [float(point["price"]) for point in points[-period:]]
    middle = sum(values) / period
    variance = sum((value - middle) ** 2 for value in values) / period
    std_dev = variance ** 0.5
    upper = middle + deviations * std_dev
    lower = middle - deviations * std_dev
    current = values[-1]
    bandwidth = (upper - lower) / middle * 100 if middle else None
    position = (
        "Цена выше верхней полосы" if current > upper
        else "Цена ниже нижней полосы" if current < lower
        else "Цена внутри полос"
    )
    return {
        "bb_middle": round(middle, 8),
        "bb_upper": round(upper, 8),
        "bb_lower": round(lower, 8),
        "bb_bandwidth": round(bandwidth, 4) if bandwidth is not None else None,
        "bb_position": position,
    }


def calculate_atr_series(candles, period=14):
    if len(candles) < period + 1:
        return []
    true_ranges = []
    for i in range(1, len(candles)):
        high = float(candles[i]["high"])
        low = float(candles[i]["low"])
        previous_close = float(candles[i - 1]["close"])
        true_ranges.append(max(
            high - low,
            abs(high - previous_close),
            abs(low - previous_close),
        ))
    atr = sum(true_ranges[:period]) / period
    values = [atr]
    for true_range in true_ranges[period:]:
        atr = (atr * (period - 1) + true_range) / period
        values.append(atr)
    return values


def calculate_atr(candles, period=14):
    values = calculate_atr_series(candles, period)
    if not values:
        return {"atr": None, "atr_percent": None}
    atr = values[-1]
    close = float(candles[-1]["close"])
    return {
        "atr": round(atr, 8),
        "atr_percent": round(atr / close * 100, 4) if close else None,
    }


def classify_market_state(ema20, ema50, macd_histogram):
    if ema20 is None or ema50 is None or macd_histogram is None:
        return "Недостаточно данных"
    if ema20 > ema50 and macd_histogram > 0:
        return "Восходящий тренд"
    if ema20 < ema50 and macd_histogram < 0:
        return "Нисходящий тренд"
    return "Смешанное движение"


def classify_volatility(candles):
    values = calculate_atr_series(candles, 14)
    if len(values) < 21:
        return "Нужно больше истории для оценки волатильности"
    baseline = sum(values[-21:-1]) / 20
    if baseline <= 0:
        return "Недостаточно данных"
    ratio = values[-1] / baseline
    if ratio >= 1.5:
        return "Повышенная волатильность"
    if ratio <= 0.67:
        return "Пониженная волатильность"
    return "Обычная волатильность"


def calculate_market_signal(price, rsi, ema20, ema50, macd_histogram, bb_middle):
    score = 0
    reasons = []
    available = 0

    if ema20 is not None and ema50 is not None:
        available += 1
        if ema20 > ema50:
            score += 1
            reasons.append("EMA указывает вверх")
        elif ema20 < ema50:
            score -= 1
            reasons.append("EMA указывает вниз")

    if macd_histogram is not None:
        available += 1
        if macd_histogram > 0:
            score += 1
            reasons.append("MACD положительный")
        elif macd_histogram < 0:
            score -= 1
            reasons.append("MACD отрицательный")

    if rsi is not None:
        available += 1
        if rsi > 55:
            score += 1
            reasons.append("RSI показывает силу")
        elif rsi < 45:
            score -= 1
            reasons.append("RSI показывает слабость")

    if price is not None and bb_middle is not None:
        available += 1
        if price > bb_middle:
            score += 1
            reasons.append("Цена выше средней полосы")
        elif price < bb_middle:
            score -= 1
            reasons.append("Цена ниже средней полосы")

    if available < 3:
        label = "Недостаточно данных"
    elif score >= 2:
        label = "Бычий сигнал"
    elif score <= -2:
        label = "Медвежий сигнал"
    else:
        label = "Нейтральный сигнал"

    return {"signal": label, "signal_score": score, "signal_reasons": reasons}


def build_indicators(symbol):
    points = list(history[symbol])
    candles = list(candle_history[symbol])
    rsi = calculate_rsi(points)
    ema20 = calculate_ema(points, 20)
    ema50 = calculate_ema(points, 50)
    macd = calculate_macd(points)
    bollinger = calculate_bollinger(points)
    atr = calculate_atr(candles)
    market_signal = calculate_market_signal(
        prices[symbol]["price"], rsi, ema20, ema50,
        macd["macd_histogram"], bollinger["bb_middle"],
    )
    return {
        **prices[symbol],
        "rsi": rsi,
        "rsi_label": (
            "Недостаточно данных" if rsi is None
            else "Ниже 30 — низкая зона" if rsi < 30
            else "Выше 70 — высокая зона" if rsi > 70
            else "Средняя зона"
        ),
        "ema20": ema20,
        "ema50": ema50,
        "ema_trend": (
            "Недостаточно данных" if ema20 is None or ema50 is None
            else "EMA 20 выше EMA 50" if ema20 > ema50
            else "EMA 20 ниже EMA 50" if ema20 < ema50
            else "EMA 20 равна EMA 50"
        ),
        **macd,
        **bollinger,
        **atr,
        "market_state": classify_market_state(
            ema20, ema50, macd["macd_histogram"]
        ),
        "volatility_state": classify_volatility(candles),
        **market_signal,
    }


async def save_candle(symbol, candle):
    async with db_lock:
        await db_conn.execute(
            """
            INSERT INTO candle_history (symbol, open_time, high, low, close)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (symbol, open_time) DO UPDATE SET
                high = EXCLUDED.high, low = EXCLUDED.low, close = EXCLUDED.close
            """,
            (
                symbol,
                datetime.fromtimestamp(candle["open_time"] / 1000, tz=timezone.utc),
                candle["high"], candle["low"], candle["close"],
            ),
        )


async def save_market_signal(symbol, timestamp, signal):
    async with db_lock:
        await db_conn.execute(
            """
            INSERT INTO signal_history (symbol, recorded_at, signal, score, reasons)
            VALUES (%s, %s, %s, %s, %s::jsonb)
            """,
            (
                symbol, timestamp, signal["signal"], signal["signal_score"],
                json.dumps(signal["signal_reasons"], ensure_ascii=False),
            ),
        )


async def save_price(symbol, timestamp, price):
    async with db_lock:
        await db_conn.execute(
            "INSERT INTO price_history (symbol, recorded_at, price) VALUES (%s, %s, %s)",
            (symbol, timestamp, price),
        )
        await db_conn.execute(
            """
            DELETE FROM price_history
            WHERE symbol = %s AND id NOT IN (
                SELECT id FROM price_history WHERE symbol = %s
                ORDER BY recorded_at DESC LIMIT %s
            )
            """,
            (symbol, symbol, MAX_HISTORY),
        )


async def load_history():
    async with db_lock:
        for symbol in SYMBOLS:
            cursor = await db_conn.execute(
                """
                SELECT recorded_at, price FROM price_history
                WHERE symbol = %s ORDER BY recorded_at DESC LIMIT %s
                """,
                (symbol, MAX_HISTORY),
            )
            rows = await cursor.fetchall()
            history[symbol].clear()
            for row in reversed(rows):
                history[symbol].append({
                    "time": row["recorded_at"].isoformat(),
                    "price": float(row["price"]),
                })


async def load_candles():
    async with db_lock:
        for symbol in SYMBOLS:
            cursor = await db_conn.execute(
                """
                SELECT open_time, high, low, close FROM candle_history
                WHERE symbol = %s ORDER BY open_time DESC LIMIT %s
                """,
                (symbol, MAX_HISTORY),
            )
            rows = await cursor.fetchall()
            candle_history[symbol].clear()
            for row in reversed(rows):
                candle_history[symbol].append({
                    "open_time": int(row["open_time"].timestamp() * 1000),
                    "high": float(row["high"]),
                    "low": float(row["low"]),
                    "close": float(row["close"]),
                })


async def monitor():
    delay = 2
    started = time.monotonic()
    for symbol in SYMBOLS:
        last_signal_saved[symbol] = started

    while not stop_event.is_set():
        try:
            async with websockets.connect(
                BINANCE_URL, ping_interval=20, ping_timeout=20, close_timeout=10
            ) as websocket:
                status["connected"] = True
                status["last_error"] = None
                delay = 2
                log.info("Connected to Binance combined stream")

                async for raw in websocket:
                    data = json.loads(raw).get("data", {})
                    symbol = data.get("s")
                    if symbol not in prices:
                        continue

                    if data.get("e") == "kline":
                        kline = data.get("k", {})
                        if kline.get("x"):
                            candle = {
                                "open_time": int(kline["t"]),
                                "high": float(kline["h"]),
                                "low": float(kline["l"]),
                                "close": float(kline["c"]),
                            }
                            try:
                                await save_candle(symbol, candle)
                                if (
                                    not candle_history[symbol]
                                    or candle_history[symbol][-1]["open_time"] != candle["open_time"]
                                ):
                                    candle_history[symbol].append(candle)
                                else:
                                    candle_history[symbol][-1] = candle
                                status["db_error"] = None
                            except Exception as error:
                                status["db_error"] = str(error)[:200]
                                log.exception("Candle database error")
                        continue

                    if data.get("e") != "24hrTicker":
                        continue

                    price = float(data["c"])
                    now = datetime.now(timezone.utc)
                    prices[symbol] = {
                        "price": price,
                        "change_24h_pct": float(data["P"]),
                        "updated_at": now.isoformat(),
                    }
                    current_time = time.monotonic()

                    if current_time - last_price_saved[symbol] < PRICE_SAVE_INTERVAL:
                        continue

                    try:
                        await save_price(symbol, now, price)
                        history[symbol].append({
                            "time": now.isoformat(), "price": price
                        })
                        last_price_saved[symbol] = current_time

                        if current_time - last_signal_saved[symbol] >= SIGNAL_INTERVAL:
                            indicators = build_indicators(symbol)
                            signal = {
                                "signal": indicators["signal"],
                                "signal_score": indicators["signal_score"],
                                "signal_reasons": indicators["signal_reasons"],
                            }
                            await save_market_signal(symbol, now, signal)
                            last_signal_saved[symbol] = current_time

                        status["db_error"] = None
                    except Exception as error:
                        status["db_error"] = str(error)[:200]
                        log.exception("Database write error")

        except asyncio.CancelledError:
            raise
        except Exception as error:
            status["last_error"] = str(error)[:200]
            log.warning("Binance connection error: %s", error)
        finally:
            status["connected"] = False

        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


@asynccontextmanager
async def lifespan(app):
    global db_conn
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is not configured in Render")

    db_conn = await psycopg.AsyncConnection.connect(
        DATABASE_URL, autocommit=True, row_factory=dict_row
    )
    async with db_conn.cursor() as cursor:
        await cursor.execute("""
            CREATE TABLE IF NOT EXISTS price_history (
                id BIGSERIAL PRIMARY KEY,
                symbol TEXT NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL,
                price DOUBLE PRECISION NOT NULL
            )
        """)
        await cursor.execute("""
            CREATE INDEX IF NOT EXISTS price_history_symbol_time
            ON price_history (symbol, recorded_at DESC)
        """)
        await cursor.execute("""
            CREATE TABLE IF NOT EXISTS candle_history (
                symbol TEXT NOT NULL,
                open_time TIMESTAMPTZ NOT NULL,
                high DOUBLE PRECISION NOT NULL,
                low DOUBLE PRECISION NOT NULL,
                close DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (symbol, open_time)
            )
        """)
        await cursor.execute("""
            CREATE INDEX IF NOT EXISTS candle_history_symbol_time
            ON candle_history (symbol, open_time DESC)
        """)
        await cursor.execute("""
            CREATE TABLE IF NOT EXISTS signal_history (
                id BIGSERIAL PRIMARY KEY,
                symbol TEXT NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL,
                signal TEXT NOT NULL,
                score INTEGER NOT NULL,
                reasons JSONB NOT NULL
            )
        """)
        await cursor.execute("""
            CREATE INDEX IF NOT EXISTS signal_history_symbol_time
            ON signal_history (symbol, recorded_at DESC)
        """)

    status["db_connected"] = True
    await load_history()
    await load_candles()
    stop_event.clear()
    task = asyncio.create_task(monitor())
    yield
    stop_event.set()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    await db_conn.close()
    status["db_connected"] = False


app = FastAPI(title="Crypto Watcher", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"ok": True, **status}


@app.get("/api/prices")
async def get_prices():
    return JSONResponse({
        "prices": {symbol: build_indicators(symbol) for symbol in SYMBOLS},
        "stream": status,
        "source": "Binance public market data",
    })


def downsample(points, maximum=CHART_MAX_POINTS):
    if len(points) <= maximum:
        return points
    step = (len(points) - 1) / (maximum - 1)
    return [points[round(i * step)] for i in range(maximum)]


@app.get("/api/history/{symbol}")
async def get_history(symbol: str, period: str = "24h"):
    symbol = symbol.upper()
    if symbol not in SYMBOLS:
        return JSONResponse({"error": "Unknown symbol"}, status_code=404)
    if period not in PERIODS:
        return JSONResponse({"error": "Invalid period"}, status_code=400)
    cutoff = datetime.now(timezone.utc).timestamp() - PERIODS[period]
    points = [
        point for point in history[symbol]
        if datetime.fromisoformat(point["time"]).timestamp() >= cutoff
    ]
    points = downsample(points)
    return {"symbol": symbol, "period": period, "points": points}


@app.get("/api/signals/{symbol}")
async def get_signals(symbol: str, period: str = "24h"):
    symbol = symbol.upper()
    if symbol not in SYMBOLS:
        return JSONResponse({"error": "Unknown symbol"}, status_code=404)
    if period not in PERIODS:
        return JSONResponse({"error": "Invalid period"}, status_code=400)

    cutoff = datetime.now(timezone.utc) - timedelta(seconds=PERIODS[period])
    async with db_lock:
        cursor = await db_conn.execute(
            """
            SELECT recorded_at, signal, score, reasons
            FROM signal_history
            WHERE symbol = %s AND recorded_at >= %s
            ORDER BY recorded_at DESC
            LIMIT %s
            """,
            (symbol, cutoff, SIGNAL_MAX_POINTS),
        )
        rows = await cursor.fetchall()

    return {
        "symbol": symbol,
        "period": period,
        "signals": [
            {
                "time": row["recorded_at"].isoformat(),
                "signal": row["signal"],
                "score": row["score"],
                "reasons": row["reasons"],
            }
            for row in reversed(rows)
        ],
    }


@app.get("/", response_class=HTMLResponse)
async def home():
    return r"""
<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Crypto Watcher</title>
<style>
:root { color-scheme: dark; }
* { box-sizing: border-box; }
body {
    background: #10151d; color: #eef3f8; font-family: Arial, sans-serif;
    max-width: 1120px; margin: 24px auto; padding: 0 16px 30px;
}
h1 { margin-bottom: 6px; }
h2 { margin: 0 0 14px; }
h3 { margin: 18px 0 10px; font-size: 16px; }
.card {
    background: #1b2633; padding: 20px; margin: 16px 0;
    border: 1px solid #2c3b4c; border-radius: 12px;
}
.price { font-size: 30px; font-weight: bold; }
.muted { color: #9eacbd; font-size: 13px; line-height: 1.5; }
.status { padding: 10px 12px; background: #1b2633; border-radius: 8px; }
.indicators {
    background: #243446; border-radius: 8px; padding: 14px;
    margin: 14px 0; line-height: 1.9; overflow-wrap: anywhere;
}
.indicators hr { border: 0; border-top: 1px solid #405267; margin: 12px 0; }
.controls { display: flex; flex-wrap: wrap; gap: 7px; margin: 14px 0; }
button {
    background: #26394d; color: white; border: 1px solid #52657a;
    border-radius: 7px; padding: 9px 13px; cursor: pointer;
}
button.active { background: #1676b8; border-color: #42b8ff; }
canvas { width: 100%; height: 210px; display: block; }
.chart-wrap {
    background: #141e29; border: 1px solid #2c3b4c;
    border-radius: 8px; padding: 10px; margin-top: 8px;
}
.signal-chart { height: 170px; }
.signal-list { max-height: 270px; overflow-y: auto; }
.signal-entry { padding: 9px 0; border-bottom: 1px solid #354657; }
.signal-entry:last-child { border-bottom: 0; }
.signal-positive { color: #58d68d; }
.signal-negative { color: #ff7777; }
.signal-neutral { color: #e5c46a; }
.grid-label { display:flex; justify-content:space-between; gap:10px; }
footer { color:#8292a5; font-size:12px; margin:20px 0; }
@media (max-width: 600px) {
    body { margin-top: 14px; padding: 0 10px 24px; }
    .card { padding: 14px; }
    .price { font-size: 25px; }
}
</style>
</head>
<body>
<h1>Crypto Watcher</h1>
<p class="muted">Мониторинг публичных рыночных данных Binance. Сделки не совершаются.</p>
<div id="status" class="status">Подключение...</div>

<div class="controls" aria-label="Период графиков">
    <button data-period="1h" onclick="setPeriod('1h')">1 час</button>
    <button data-period="24h" onclick="setPeriod('24h')">24 часа</button>
    <button data-period="7d" onclick="setPeriod('7d')">7 дней</button>
    <button data-period="30d" onclick="setPeriod('30d')">30 дней</button>
</div>
<p class="muted" id="period-note">Период графиков: 24 часа</p>
<div id="coins"></div>
<footer>
    Данные поступают из публичного потока Binance и сохраняются в Neon.
    Индикаторы и баллы — аналитические показатели, а не прогноз и не гарантия результата.
</footer>

<script>
const COINS = [
    {symbol:'BTCUSDT', name:'Bitcoin', id:'btc'},
    {symbol:'ETHUSDT', name:'Ethereum', id:'eth'},
    {symbol:'SOLUSDT', name:'Solana', id:'sol'},
    {symbol:'BNBUSDT', name:'BNB', id:'bnb'},
    {symbol:'XRPUSDT', name:'XRP', id:'xrp'}
];
const PERIOD_LABELS = {
    '1h':'1 час', '24h':'24 часа', '7d':'7 дней', '30d':'30 дней'
};
let selectedPeriod = '24h';
let historyLoadedAt = 0;
let updateBusy = false;
let lastPriceData = null;

const coinsContainer = document.getElementById('coins');
coinsContainer.innerHTML = COINS.map(coin => `
<section class="card">
    <h2>${coin.name}</h2>
    <div id="${coin.id}-price" class="price">Ожидание данных...</div>
    <p id="${coin.id}-change" class="muted"></p>

    <div class="indicators">
        <div><strong>RSI (14):</strong> <span id="${coin.id}-rsi">--</span></div>
        <div class="muted" id="${coin.id}-rsi-label">Ожидание данных</div>
        <div><strong>EMA 20:</strong> <span id="${coin.id}-ema20">--</span></div>
        <div><strong>EMA 50:</strong> <span id="${coin.id}-ema50">--</span></div>
        <div class="muted" id="${coin.id}-ema-trend">Ожидание данных</div>
        <hr>
        <strong>MACD (12, 26, 9)</strong>
        <div>MACD Line: <span id="${coin.id}-macd">--</span></div>
        <div>Signal Line: <span id="${coin.id}-macd-signal">--</span></div>
        <div>Histogram: <span id="${coin.id}-histogram">--</span></div>
        <div class="muted" id="${coin.id}-macd-status">Ожидание данных</div>
        <hr>
        <strong>Bollinger Bands (20, 2)</strong>
        <div>Middle: <span id="${coin.id}-bb-middle">--</span></div>
        <div>Upper: <span id="${coin.id}-bb-upper">--</span></div>
        <div>Lower: <span id="${coin.id}-bb-lower">--</span></div>
        <div>Bandwidth: <span id="${coin.id}-bb-width">--</span></div>
        <div class="muted" id="${coin.id}-bb-position">Ожидание данных</div>
        <hr>
        <strong>ATR (14)</strong>
        <div>ATR: <span id="${coin.id}-atr">--</span></div>
        <div>ATR %: <span id="${coin.id}-atr-percent">--</span></div>
        <hr>
        <strong>Состояние рынка</strong>
        <div>Тренд: <span id="${coin.id}-market-state">--</span></div>
        <div>Волатильность: <span id="${coin.id}-volatility">--</span></div>
        <hr>
        <strong>Автоматическая оценка</strong>
        <div>Сигнал: <strong id="${coin.id}-signal">--</strong></div>
        <div>Баллы: <strong id="${coin.id}-score">--</strong> из диапазона −4…+4</div>
        <div class="muted" id="${coin.id}-reasons">--</div>
    </div>

    <h3>График цены</h3>
    <div class="chart-wrap"><canvas id="${coin.id}-price-chart"></canvas></div>
    <p class="muted" id="${coin.id}-price-info">Загрузка истории...</p>

    <h3>Изменение баллов сигнала</h3>
    <div class="chart-wrap"><canvas class="signal-chart" id="${coin.id}-score-chart"></canvas></div>
    <p class="muted" id="${coin.id}-score-info">Загрузка истории сигналов...</p>

    <h3>Последние сигналы</h3>
    <div class="indicators signal-list" id="${coin.id}-signal-history">
        Пока нет сохранённых сигналов.
    </div>
</section>
`).join('');

function setPeriod(period) {
    if (!PERIOD_LABELS[period]) return;
    selectedPeriod = period;
    historyLoadedAt = 0;
    document.querySelectorAll('[data-period]').forEach(button => {
        button.classList.toggle('active', button.dataset.period === period);
    });
    document.getElementById('period-note').textContent =
        'Период графиков: ' + PERIOD_LABELS[period];
    update();
}

function setText(id, value) {
    const element = document.getElementById(id);
    if (element) element.textContent = value;
}

function formatPrice(value) {
    if (value === null || value === undefined) return '--';
    return Number(value).toLocaleString('en-US', {
        style: 'currency', currency: 'USD', maximumFractionDigits: 8
    });
}

function formatNumber(value, digits=6) {
    if (value === null || value === undefined) return '--';
    return Number(value).toLocaleString('en-US', {maximumFractionDigits:digits});
}

function drawPriceChart(canvasId, infoId, points) {
    const canvas = document.getElementById(canvasId);
    const ctx = canvas.getContext('2d');
    const width = Math.max(canvas.clientWidth, 260);
    const height = 210;
    const ratio = window.devicePixelRatio || 1;
    canvas.width = width * ratio;
    canvas.height = height * ratio;
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, width, height);

    if (!points || points.length < 2) {
        ctx.fillStyle = '#9eacbd';
        ctx.fillText('Недостаточно точек для графика', 12, 28);
        setText(infoId, 'Точек в истории: ' + (points ? points.length : 0));
        return;
    }

    const values = points.map(point => Number(point.price));
    const min = Math.min(...values);
    const max = Math.max(...values);
    const range = max - min || 1;
    const left = 12, right = width - 12, top = 18, bottom = height - 20;

    ctx.strokeStyle = '#35485c';
    ctx.lineWidth = 1;
    for (let i=0; i<4; i++) {
        const y = top + i * (bottom-top) / 3;
        ctx.beginPath(); ctx.moveTo(left,y); ctx.lineTo(right,y); ctx.stroke();
    }
    ctx.strokeStyle = '#42b8ff';
    ctx.lineWidth = 2;
    ctx.beginPath();
    values.forEach((value, i) => {
        const x = left + i / (values.length-1) * (right-left);
        const y = top + (max-value) / range * (bottom-top);
        if (i===0) ctx.moveTo(x,y); else ctx.lineTo(x,y);
    });
    ctx.stroke();

    ctx.fillStyle = '#9eacbd';
    ctx.font = '11px Arial';
    ctx.fillText('Макс. ' + formatPrice(max), left, 12);
    ctx.fillText('Мин. ' + formatPrice(min), left, height-4);
    setText(infoId, 'Точек: ' + points.length + ' · ' +
        new Date(points[0].time).toLocaleString() + ' — ' +
        new Date(points[points.length-1].time).toLocaleString());
}

function drawScoreChart(canvasId, infoId, signals) {
    const canvas = document.getElementById(canvasId);
    const ctx = canvas.getContext('2d');
    const width = Math.max(canvas.clientWidth, 260);
    const height = 170;
    const ratio = window.devicePixelRatio || 1;
    canvas.width = width * ratio;
    canvas.height = height * ratio;
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const left = 22, right = width - 10, top = 12, bottom = height - 22;
    const yFor = score => top + (4 - score) / 8 * (bottom-top);

    ctx.font = '10px Arial';
    ctx.fillStyle = '#9eacbd';
    [-4,-2,0,2,4].forEach(score => {
        const y = yFor(score);
        ctx.strokeStyle = score === 0 ? '#8292a5' : '#35485c';
        ctx.lineWidth = score === 0 ? 1.5 : 1;
        ctx.beginPath(); ctx.moveTo(left,y); ctx.lineTo(right,y); ctx.stroke();
        ctx.fillText(String(score), 3, y+3);
    });

    if (!signals || signals.length < 1) {
        ctx.fillStyle = '#9eacbd';
        ctx.fillText('История баллов появится после сохранения сигналов', left+5, height/2);
        setText(infoId, 'Сохранение оценки происходит примерно раз в 5 минут.');
        return;
    }

    const values = signals.map(item => Math.max(-4, Math.min(4, Number(item.score))));
    ctx.strokeStyle = '#42b8ff';
    ctx.lineWidth = 2;
    ctx.beginPath();
    values.forEach((value, i) => {
        const x = values.length === 1 ? (left+right)/2 :
            left + i/(values.length-1)*(right-left);
        const y = yFor(value);
        if (i===0) ctx.moveTo(x,y); else ctx.lineTo(x,y);
    });
    ctx.stroke();

    values.forEach((value, i) => {
        const x = values.length === 1 ? (left+right)/2 :
            left + i/(values.length-1)*(right-left);
        const y = yFor(value);
        ctx.fillStyle = value > 0 ? '#58d68d' : value < 0 ? '#ff7777' : '#e5c46a';
        ctx.beginPath(); ctx.arc(x,y,2.5,0,Math.PI*2); ctx.fill();
    });

    const latest = signals[signals.length-1];
    setText(infoId, 'Записей: ' + signals.length + ' · Последняя оценка: ' +
        (latest.score > 0 ? '+' : '') + latest.score + ' (' +
        new Date(latest.time).toLocaleString() + ')');
}

function renderSignals(coin, signals) {
    const element = document.getElementById(coin.id + '-signal-history');
    element.replaceChildren();
    if (!signals || signals.length === 0) {
        element.textContent =
            'Пока нет сохранённых сигналов. Первый появится примерно через 5 минут после запуска.';
        return;
    }

    signals.slice(-10).reverse().forEach(item => {
        const row = document.createElement('div');
        row.className = 'signal-entry';
        const time = document.createElement('strong');
        time.textContent = new Date(item.time).toLocaleString();
        const label = document.createElement('div');
        label.textContent = item.signal + ' (' +
            (item.score > 0 ? '+' : '') + item.score + ')';
        label.className = item.score > 0 ? 'signal-positive' :
            item.score < 0 ? 'signal-negative' : 'signal-neutral';
        const reasons = document.createElement('div');
        reasons.className = 'muted';
        reasons.textContent = Array.isArray(item.reasons) && item.reasons.length
            ? item.reasons.join(' | ') : 'Нет выраженного направления';
        row.append(time, label, reasons);
        element.appendChild(row);
    });
}

function renderPriceData(data) {
    for (const coin of COINS) {
        const p = data.prices[coin.symbol];
        if (!p) continue;
        setText(coin.id+'-price', formatPrice(p.price));
        setText(coin.id+'-change', p.change_24h_pct === null ? '' :
            Number(p.change_24h_pct).toFixed(2) + '% за 24 часа');
        setText(coin.id+'-rsi', p.rsi === null ? '--' : p.rsi.toFixed(2));
        setText(coin.id+'-rsi-label', p.rsi_label);
        setText(coin.id+'-ema20', formatNumber(p.ema20, 8));
        setText(coin.id+'-ema50', formatNumber(p.ema50, 8));
        setText(coin.id+'-ema-trend', p.ema_trend);
        setText(coin.id+'-macd', formatNumber(p.macd_line, 8));
        setText(coin.id+'-macd-signal', formatNumber(p.signal_line, 8));
        setText(coin.id+'-histogram', formatNumber(p.macd_histogram, 8));
        setText(coin.id+'-macd-status', p.macd_status);
        setText(coin.id+'-bb-middle', formatNumber(p.bb_middle, 8));
        setText(coin.id+'-bb-upper', formatNumber(p.bb_upper, 8));
        setText(coin.id+'-bb-lower', formatNumber(p.bb_lower, 8));
        setText(coin.id+'-bb-width', p.bb_bandwidth === null ? '--' :
            Number(p.bb_bandwidth).toFixed(4)+'%');
        setText(coin.id+'-bb-position', p.bb_position);
        setText(coin.id+'-atr', formatNumber(p.atr, 8));
        setText(coin.id+'-atr-percent', p.atr_percent === null ? '--' :
            Number(p.atr_percent).toFixed(4)+'%');
        setText(coin.id+'-market-state', p.market_state);
        setText(coin.id+'-volatility', p.volatility_state);
        setText(coin.id+'-signal', p.signal);
        setText(coin.id+'-score', (p.signal_score > 0 ? '+' : '') + p.signal_score);
        setText(coin.id+'-reasons', p.signal_reasons && p.signal_reasons.length
            ? p.signal_reasons.join(' | ') : 'Нет выраженного направления');
    }
}

async function loadChartsAndSignals() {
    const jobs = COINS.map(async coin => {
        const [historyResponse, signalsResponse] = await Promise.all([
            fetch(`/api/history/${coin.symbol}?period=${selectedPeriod}`),
            fetch(`/api/signals/${coin.symbol}?period=${selectedPeriod}`)
        ]);
        if (!historyResponse.ok || !signalsResponse.ok) {
            throw new Error('Не удалось загрузить историю ' + coin.symbol);
        }
        const [historyData, signalData] = await Promise.all([
            historyResponse.json(), signalsResponse.json()
        ]);
        drawPriceChart(coin.id+'-price-chart', coin.id+'-price-info', historyData.points);
        drawScoreChart(coin.id+'-score-chart', coin.id+'-score-info', signalData.signals);
        renderSignals(coin, signalData.signals);
    });
    await Promise.all(jobs);
    historyLoadedAt = Date.now();
}

async function update() {
    if (updateBusy) return;
    updateBusy = true;
    try {
        const response = await fetch('/api/prices', {cache:'no-store'});
        if (!response.ok) throw new Error('API error ' + response.status);
        const data = await response.json();
        lastPriceData = data;
        renderPriceData(data);

        const stream = data.stream || {};
        let statusText = stream.connected ? 'Binance подключён' : 'Подключение к Binance...';
        statusText += stream.db_connected ? ' · Neon подключён' : ' · Neon не подключён';
        if (stream.db_error) statusText += ' · Ошибка БД: ' + stream.db_error;
        if (stream.last_error) statusText += ' · Ошибка потока: ' + stream.last_error;
        setText('status', statusText);

        if (!historyLoadedAt || Date.now() - historyLoadedAt >= 60000) {
            await loadChartsAndSignals();
        }
    } catch (error) {
        setText('status', 'Ошибка обновления: ' + error.message);
    } finally {
        updateBusy = false;
    }
}

setPeriod('24h');
update();
setInterval(update, 5000);
window.addEventListener('resize', () => {
    if (lastPriceData) renderPriceData(lastPriceData);
    historyLoadedAt = 0;
});
</script>
</body>
</html>
"""


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
'''

path = Path("/mnt/data/main.py")
path.write_text(code, encoding="utf-8")
compile(code, str(path), "exec")
print(f"Готово: {path.name}, {len(code.splitlines())} строк. Python-синтаксис проверен.")
