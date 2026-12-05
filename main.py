import asyncio
import json
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import psycopg
import websockets
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
from psycopg.rows import dict_row

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("crypto-watcher")

SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT"]

STREAMS = "/".join(
    stream
    for s in SYMBOLS
    for stream in (
        s.lower() + "@ticker",
        s.lower() + "@kline_1m"
    )
)

URL = "wss://stream.binance.com:9443/stream?streams=" + STREAMS

DATABASE_URL = os.getenv("DATABASE_URL")

prices = {
    s: {"price": None, "change_24h_pct": None, "updated_at": None}
    for s in SYMBOLS
}

history = {s: deque(maxlen=43200) for s in SYMBOLS}
candle_history = {s: deque(maxlen=43200) for s in SYMBOLS}
last_saved = {s: 0 for s in SYMBOLS}
last_signal_saved = {s: 0 for s in SYMBOLS}

status = {
    "connected": False,
    "last_error": None,
    "db_connected": False,
    "db_error": None,
}

stop = asyncio.Event()
db_conn = None
db_lock = asyncio.Lock()


def calculate_rsi(points, period=14):
    if len(points) < period + 1:
        return None

    values = [float(p["price"]) for p in points]
    changes = [values[i] - values[i - 1] for i in range(1, len(values))]

    gains = [max(x, 0) for x in changes]
    losses = [max(-x, 0) for x in changes]

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period

    for i in range(period, len(changes)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period

    if avg_loss == 0:
        return 100.0 if avg_gain > 0 else 50.0

    rs = avg_gain / avg_loss
    return round(100 - (100 / (1 + rs)), 2)


def calculate_ema(points, period):
    if len(points) < period:
        return None

    values = [float(p["price"]) for p in points]
    multiplier = 2 / (period + 1)

    ema = sum(values[:period]) / period

    for price in values[period:]:
        ema = (price - ema) * multiplier + ema

    return round(ema, 8)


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


def calculate_macd(points):
    values = [float(p["price"]) for p in points]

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

    if histogram > 0:
        label = "MACD выше Signal"
    elif histogram < 0:
        label = "MACD ниже Signal"
    else:
        label = "MACD равен Signal"

    return {
        "macd_line": round(macd_line, 8),
        "signal_line": round(signal_line, 8),
        "macd_histogram": round(histogram, 8),
        "macd_status": label,
    }


def rsi_label(value):
    if value is None:
        return "Недостаточно данных"
    if value < 30:
        return "Ниже 30 — низкая зона"
    if value > 70:
        return "Выше 70 — высокая зона"
    return "Средняя зона"


def ema_trend(ema20, ema50):
    if ema20 is None or ema50 is None:
        return "Недостаточно данных"
    if ema20 > ema50:
        return "EMA 20 выше EMA 50"
    if ema20 < ema50:
        return "EMA 20 ниже EMA 50"
    return "EMA 20 равна EMA 50"


def calculate_bollinger(points, period=20, deviations=2):
    if len(points) < period:
        return {
            "bb_middle": None,
            "bb_upper": None,
            "bb_lower": None,
            "bb_bandwidth": None,
            "bb_position": "Недостаточно данных (нужно минимум 20 точек)",
        }

    values = [float(p["price"]) for p in points[-period:]]
    middle = sum(values) / period

    variance = sum(
        (value - middle) ** 2 for value in values
    ) / period

    standard_deviation = variance ** 0.5

    upper = middle + deviations * standard_deviation
    lower = middle - deviations * standard_deviation

    current_price = values[-1]

    bandwidth = (
        (upper - lower) / middle * 100
        if middle else None
    )

    if current_price > upper:
        position = "Цена выше верхней полосы"
    elif current_price < lower:
        position = "Цена ниже нижней полосы"
    else:
        position = "Цена внутри полос"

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
        atr = ((atr * (period - 1)) + true_range) / period
        values.append(atr)

    return values


def calculate_atr(candles, period=14):
    atr_values = calculate_atr_series(candles, period)

    if not atr_values:
        return {
            "atr": None,
            "atr_percent": None,
        }

    atr = atr_values[-1]
    current_close = float(candles[-1]["close"])

    atr_percent = (
        atr / current_close * 100
        if current_close else None
    )

    return {
        "atr": round(atr, 8),
        "atr_percent": round(atr_percent, 4) if atr_percent is not None else None,
    }


def classify_market_state(ema20, ema50, macd_histogram):
    if ema20 is None or ema50 is None or macd_histogram is None:
        return "Недостаточно данных"

    if ema20 > ema50 and macd_histogram > 0:
        return "Восходящий тренд"

    if ema20 < ema50 and macd_histogram < 0:
        return "Нисходящий тренд"

    return "Смешанное движение"


def classify_volatility(candles, period=14):
    atr_values = calculate_atr_series(candles, period)

    if len(atr_values) < 21:
        return "Нужно больше истории для оценки волатильности"

    baseline = sum(atr_values[-21:-1]) / 20
    current = atr_values[-1]

    if baseline <= 0:
        return "Недостаточно данных"

    ratio = current / baseline

    if ratio >= 1.5:
        return "Повышенная волатильность"

    if ratio <= 0.67:
        return "Пониженная волатильность"

    return "Обычная волатильность"


def calculate_market_signal(
    price,
    rsi,
    ema20,
    ema50,
    macd_histogram,
    bb_middle
):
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

    strength_percent = round(abs(score) / available * 100) if available >= 3 else None

    if strength_percent is None:
        strength_label = "Недостаточно данных"
    elif strength_percent < 25:
        strength_label = "Слабая согласованность"
    elif strength_percent < 50:
        strength_label = "Умеренная согласованность"
    elif strength_percent < 75:
        strength_label = "Заметная согласованность"
    else:
        strength_label = "Высокая согласованность"

    return {
        "signal": label,
        "signal_score": score,
        "signal_reasons": reasons,
        "signal_strength_percent": strength_percent,
        "signal_strength_label": strength_label,
    }


async def save_candle(symbol, candle):
    async with db_lock:
        await db_conn.execute(
            """
            INSERT INTO candle_history
                (symbol, open_time, high, low, close)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (symbol, open_time) DO UPDATE SET
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close
            """,
            (
                symbol,
                datetime.fromtimestamp(
                    candle["open_time"] / 1000,
                    tz=timezone.utc
                ),
                candle["high"],
                candle["low"],
                candle["close"],
            ),
        )


async def save_market_signal(symbol, timestamp, signal):
    async with db_lock:
        await db_conn.execute(
            """
            INSERT INTO signal_history
                (symbol, recorded_at, signal, score, reasons)
            VALUES (%s, %s, %s, %s, %s::jsonb)
            """,
            (
                symbol,
                timestamp,
                signal["signal"],
                signal["signal_score"],
                json.dumps(signal["signal_reasons"], ensure_ascii=False),
            ),
        )


async def save_price(symbol, timestamp, price):
    async with db_lock:
        await db_conn.execute(
            """
            INSERT INTO price_history (symbol, recorded_at, price)
            VALUES (%s, %s, %s)
            """,
            (symbol, timestamp, price),
        )

        await db_conn.execute(
            """
            DELETE FROM price_history
            WHERE symbol = %s
            AND id NOT IN (
                SELECT id FROM price_history
                WHERE symbol = %s
                ORDER BY recorded_at DESC
                LIMIT 43200
            )
            """,
            (symbol, symbol),
        )


async def load_history():
    async with db_lock:
        for symbol in history:
            cursor = await db_conn.execute(
                """
                SELECT recorded_at, price
                FROM price_history
                WHERE symbol = %s
                ORDER BY recorded_at DESC
                LIMIT 43200
                """,
                (symbol,),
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
        for symbol in candle_history:
            cursor = await db_conn.execute(
                """
                SELECT open_time, high, low, close
                FROM candle_history
                WHERE symbol = %s
                ORDER BY open_time DESC
                LIMIT 43200
                """,
                (symbol,),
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

    while not stop.is_set():
        try:
            async with websockets.connect(
                URL,
                ping_interval=20,
                ping_timeout=20
            ) as ws:

                status["connected"] = True
                status["last_error"] = None
                delay = 2

                async for raw in ws:
                    data = json.loads(raw)["data"]
                    symbol = data["s"]

                    if symbol not in prices:
                        continue

                    if data.get("e") == "kline":
                        kline = data["k"]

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
                                    or candle_history[symbol][-1]["open_time"]
                                    != candle["open_time"]
                                ):
                                    candle_history[symbol].append(candle)
                                else:
                                    candle_history[symbol][-1] = candle

                                status["db_error"] = None

                            except Exception as error:
                                status["db_error"] = str(error)[:200]
                                log.warning(
                                    "Candle database error: %s",
                                    error
                                )

                        continue

                    price = float(data["c"])
                    now = datetime.now(timezone.utc)
                                        updated = now.isoformat()

                    prices[symbol] = {
                        "price": price,
                        "change_24h_pct": float(data["P"]),
                        "updated_at": updated,
                    }

                    current_time = time.monotonic()

                    if current_time - last_saved[symbol] >= 60:
                        try:
                            await save_price(symbol, now, price)

                            history[symbol].append({
                                "time": updated,
                                "price": price,
                            })

                            last_saved[symbol] = current_time

                            if current_time - last_signal_saved[symbol] >= 300:
                                points = list(history[symbol])
                                rsi_value = calculate_rsi(points)
                                ema20_value = calculate_ema(points, 20)
                                ema50_value = calculate_ema(points, 50)
                                macd_value = calculate_macd(points)
                                bb_value = calculate_bollinger(points)

                                signal_value = calculate_market_signal(
                                    price,
                                    rsi_value,
                                    ema20_value,
                                    ema50_value,
                                    macd_value.get("macd_histogram"),
                                    bb_value.get("bb_middle"),
                                )

                                await save_market_signal(
                                    symbol,
                                    now,
                                    signal_value
                                )

                                last_signal_saved[symbol] = current_time

                            status["db_error"] = None

                        except Exception as error:
                            status["db_error"] = str(error)[:200]
                            log.warning("Database error: %s", error)

        except asyncio.CancelledError:
            raise

        except Exception as error:
            status["last_error"] = str(error)[:200]
            log.warning("Connection error: %s", error)

        finally:
            status["connected"] = False

        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


@asynccontextmanager
async def lifespan(app):
    global db_conn

    if not DATABASE_URL:
        raise RuntimeError(
            "DATABASE_URL is not configured in Render"
        )

    db_conn = await psycopg.AsyncConnection.connect(
        DATABASE_URL,
        autocommit=True,
        row_factory=dict_row,
    )

    async with db_conn.cursor() as cursor:
        await cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS price_history (
                id BIGSERIAL PRIMARY KEY,
                symbol TEXT NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL,
                price DOUBLE PRECISION NOT NULL
            )
            """
        )

        await cursor.execute(
            """
            CREATE INDEX IF NOT EXISTS price_history_symbol_time
            ON price_history (symbol, recorded_at DESC)
            """
        )

        await cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS candle_history (
                symbol TEXT NOT NULL,
                open_time TIMESTAMPTZ NOT NULL,
                high DOUBLE PRECISION NOT NULL,
                low DOUBLE PRECISION NOT NULL,
                close DOUBLE PRECISION NOT NULL,
                PRIMARY KEY (symbol, open_time)
            )
            """
        )

        await cursor.execute(
            """
            CREATE INDEX IF NOT EXISTS candle_history_symbol_time
            ON candle_history (symbol, open_time DESC)
            """
        )

        await cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS signal_history (
                id BIGSERIAL PRIMARY KEY,
                symbol TEXT NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL,
                signal TEXT NOT NULL,
                score INTEGER NOT NULL,
                reasons JSONB NOT NULL
            )
            """
        )

        await cursor.execute(
            """
            CREATE INDEX IF NOT EXISTS signal_history_symbol_time
            ON signal_history (symbol, recorded_at DESC)
            """
        )

    status["db_connected"] = True

    await load_history()
    await load_candles()

    stop.clear()
    task = asyncio.create_task(monitor())

    yield

    stop.set()
    task.cancel()

    try:
        await task
    except asyncio.CancelledError:
        pass

    await db_conn.close()
    status["db_connected"] = False


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {"ok": True, **status}


@app.get("/api/prices")
async def get_prices():
    result = {}

    for symbol in SYMBOLS:
        points = list(history[symbol])
        candles = list(candle_history[symbol])

        rsi = calculate_rsi(points)
        ema20 = calculate_ema(points, 20)
        ema50 = calculate_ema(points, 50)
        macd = calculate_macd(points)
        bollinger = calculate_bollinger(points)
        atr = calculate_atr(candles)

        market_state = classify_market_state(
            ema20,
            ema50,
            macd.get("macd_histogram")
        )

        volatility_state = classify_volatility(candles)

        market_signal = calculate_market_signal(
            prices[symbol]["price"],
            rsi,
            ema20,
            ema50,
            macd.get("macd_histogram"),
            bollinger.get("bb_middle"),
        )

        result[symbol] = {
            **prices[symbol],
            "rsi": rsi,
            "rsi_label": rsi_label(rsi),
            "ema20": ema20,
            "ema50": ema50,
            "ema_trend": ema_trend(ema20, ema50),
            **macd,
            **bollinger,
            **atr,
            "market_state": market_state,
            "volatility_state": volatility_state,
            **market_signal,
        }

    return JSONResponse({
        "prices": result,
        "stream": status,
        "source": "Binance public market data",
    })


@app.get("/api/history/{symbol}")
async def get_history(symbol: str, period: str = "24h"):
    symbol = symbol.upper()

    if symbol not in history:
        return JSONResponse(
            {"error": "Unknown symbol"},
            status_code=404
        )

    periods = {
        "1h": 3600,
        "24h": 86400,
        "7d": 604800,
        "30d": 2592000,
    }

    if period not in periods:
        return JSONResponse(
            {"error": "Invalid period"},
            status_code=400
        )

    cutoff = (
        datetime.now(timezone.utc).timestamp()
        - periods[period]
    )

    points = [
        p for p in history[symbol]
        if datetime.fromisoformat(p["time"]).timestamp() >= cutoff
    ]

    return {
        "symbol": symbol,
        "period": period,
        "points": points
    }


@app.get("/api/signals/{symbol}")
async def get_signals(symbol: str, period: str = "24h"):
    symbol = symbol.upper()

    if symbol not in SYMBOLS:
        return JSONResponse(
            {"error": "Unknown symbol"},
            status_code=404
        )

    periods = {
        "1h": 3600,
        "24h": 86400,
        "7d": 604800,
        "30d": 2592000,
    }

    if period not in periods:
        return JSONResponse(
            {"error": "Invalid period"},
            status_code=400
        )

    cutoff = datetime.fromtimestamp(
        datetime.now(timezone.utc).timestamp() - periods[period],
        tz=timezone.utc
    )

    async with db_lock:
        cursor = await db_conn.execute(
            """
            SELECT recorded_at, signal, score, reasons
            FROM signal_history
            WHERE symbol = %s AND recorded_at >= %s
            ORDER BY recorded_at DESC
            LIMIT 100
            """,
            (symbol, cutoff),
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
            for row in rows
        ],
    }


backtest_cache = {}


@app.get("/api/backtest/{symbol}")
async def get_backtest(symbol: str, period: str = "24h"):
    symbol = symbol.upper()
    if symbol not in SYMBOLS:
        return JSONResponse({"error": "Unknown symbol"}, status_code=404)
    periods = {"1h": 3600, "24h": 86400, "7d": 604800, "30d": 2592000}
    if period not in periods:
        return JSONResponse({"error": "Invalid period"}, status_code=400)
    cache_key = (symbol, period)
    cached = backtest_cache.get(cache_key)
    now_ts = datetime.now(timezone.utc).timestamp()
    if cached and now_ts - cached["cached_at"] < 60:
        return cached["data"]
    cutoff = datetime.fromtimestamp(now_ts - periods[period], tz=timezone.utc)
    warmup_start = datetime.fromtimestamp(
        now_ts - periods[period] - 300 * 60, tz=timezone.utc
    )
    async with db_lock:
        cursor = await db_conn.execute(
            """
            SELECT open_time, close
            FROM candle_history
            WHERE symbol = %s AND open_time >= %s
            ORDER BY open_time ASC
            """,
            (symbol, warmup_start),
        )
        rows = await cursor.fetchall()
    candles = [
        {"time": row["open_time"], "price": float(row["close"])}
        for row in rows
    ]
    result = {
        "symbol": symbol, "period": period, "horizon_minutes": 60,
        "tested_signals": 0, "bullish_signals": 0, "bearish_signals": 0,
        "neutral_signals": 0, "correct_signals": 0,
        "accuracy_percent": None,
        "average_directional_move_percent": None,
        "message": None,
        "note": (
            "Историческая проверка, не прогноз. "
            "Не учитывает комиссии, проскальзывание и исполнение."
        ),
    }
    if len(candles) < 361:
        result["message"] = (
            "Пока недостаточно свечей. Нужно накопить больше исторических данных."
        )
    else:
        directional_results = []
        correct = bullish = bearish = neutral = 0
        stride = max(1, (len(candles) - 360) // 500)
        for i in range(300, len(candles) - 60, stride):
            signal_time = candles[i]["time"]
            if signal_time < cutoff:
                continue
            future_time = candles[i + 60]["time"]
            elapsed = (future_time - signal_time).total_seconds()
            if abs(elapsed - 3600) > 120:
                continue
            history_points = candles[i - 299:i + 1]
            current_price = candles[i]["price"]
            future_price = candles[i + 60]["price"]
            signal_data = calculate_market_signal(
                current_price,
                calculate_rsi(history_points),
                calculate_ema(history_points, 20),
                calculate_ema(history_points, 50),
                calculate_macd(history_points).get("macd_histogram"),
                calculate_bollinger(history_points).get("bb_middle"),
            )
            label = signal_data["signal"]
            if label == "Бычий сигнал":
                bullish += 1
                directional_results.append(
                    (future_price / current_price - 1) * 100
                )
                if future_price > current_price:
                    correct += 1
            elif label == "Медвежий сигнал":
                bearish += 1
                directional_results.append(
                    (current_price / future_price - 1) * 100
                )
                if future_price < current_price:
                    correct += 1
            elif label == "Нейтральный сигнал":
                neutral += 1
        tested = bullish + bearish
        result.update({
            "tested_signals": tested,
            "bullish_signals": bullish,
            "bearish_signals": bearish,
            "neutral_signals": neutral,
            "correct_signals": correct,
            "accuracy_percent": round(correct / tested * 100, 2) if tested else None,
            "average_directional_move_percent": (
                round(sum(directional_results) / len(directional_results), 4)
                if directional_results else None
            ),
            "message": (
                None if tested else
                "За выбранный период пока нет завершённых сигналов для проверки на горизонте 1 часа."
            ),
        })
    backtest_cache[cache_key] = {"cached_at": now_ts, "data": result}
    return result
    @app.get("/", response_class=HTMLResponse)
async def home():
    return """
<!DOCTYPE html>
<html>
<head>
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Crypto Watcher</title>
<style>
body {
    background: #10151d;
    color: white;
    font-family: Arial, sans-serif;
    max-width: 1000px;
    margin: 25px auto;
    padding: 15px;
}
.card {
    background: #1b2633;
    padding: 20px;
    margin: 15px 0;
    border-radius: 12px;
}
.price {
    font-size: 30px;
    font-weight: bold;
}
canvas {
    width: 100%;
    height: 220px;
    display: block;
}
.muted {
    color: #9eacbd;
    font-size: 13px;
}
.indicators {
    background: #243446;
    border-radius: 8px;
    padding: 12px;
    margin: 12px 0;
    line-height: 1.8;
}
button {
    background: #26394d;
    color: white;
    border: 1px solid #52657a;
    border-radius: 6px;
    padding: 8px 12px;
    margin: 3px;
    cursor: pointer;
}
button.active {
    background: #1676b8;
}
</style>
</head>
<body>

<h1>Crypto Watcher</h1>
<p id="status">Connecting...</p>
<div id="coins"></div>
<p class="muted">Public market data. No trading.</p>

<script>
const SYMBOLS = [
    {symbol: 'BTCUSDT', name: 'Bitcoin', id: 'btc'},
    {symbol: 'ETHUSDT', name: 'Ethereum', id: 'eth'},
    {symbol: 'SOLUSDT', name: 'Solana', id: 'sol'},
    {symbol: 'BNBUSDT', name: 'BNB', id: 'bnb'},
    {symbol: 'XRPUSDT', name: 'XRP', id: 'xrp'}
];

let selectedPeriod = '24h';

const coinsContainer = document.getElementById('coins');

coinsContainer.innerHTML = SYMBOLS.map(coin => `
    <div class="card">
        <h2>${coin.name}</h2>
        <div id="${coin.id}" class="price">Loading...</div>
        <p id="${coin.id}p"></p>

        <div class="indicators">
            <div>RSI (14): <strong id="${coin.id}rsi">--</strong></div>
            <div class="muted" id="${coin.id}rsiLabel">Waiting...</div>

            <div>EMA 20: <strong id="${coin.id}ema20">--</strong></div>
            <div>EMA 50: <strong id="${coin.id}ema50">--</strong></div>
            <div class="muted" id="${coin.id}trend">Waiting...</div>

            <hr>

            <div><strong>MACD (12, 26, 9)</strong></div>
            <div>MACD Line: <strong id="${coin.id}macd">--</strong></div>
            <div>Signal Line: <strong id="${coin.id}signal">--</strong></div>
            <div>Histogram: <strong id="${coin.id}histogram">--</strong></div>
            <div class="muted" id="${coin.id}macdStatus">Waiting...</div>

            <hr>

            <div><strong>Bollinger Bands (20, 2)</strong></div>
            <div>Middle: <strong id="${coin.id}bbMiddle">--</strong></div>
            <div>Upper: <strong id="${coin.id}bbUpper">--</strong></div>
            <div>Lower: <strong id="${coin.id}bbLower">--</strong></div>
            <div>Bandwidth: <strong id="${coin.id}bbBandwidth">--</strong></div>
            <div class="muted" id="${coin.id}bbPosition">Waiting...</div>

            <hr>

            <div><strong>ATR (14)</strong></div>
            <div>ATR: <strong id="${coin.id}atr">--</strong></div>
            <div>ATR %: <strong id="${coin.id}atrPercent">--</strong></div>

            <hr>

            <div><strong>Market State</strong></div>
            <div>Состояние рынка: <strong id="${coin.id}marketState">--</strong></div>
            <div>Волатильность: <strong id="${coin.id}volatilityState">--</strong></div>

            <hr>

            <div><strong>Автоматический сигнал</strong></div>
            <div>Оценка: <strong id="${coin.id}signalLabel">--</strong></div>
            <div>Баллы: <strong id="${coin.id}signalScore">--</strong></div>
            <div>Согласованность индикаторов: <strong id="${coin.id}signalStrength">--</strong></div>
            <div class="muted" id="${coin.id}signalStrengthLabel">--</div>
            <div class="muted" id="${coin.id}signalReasons">--</div>

            <hr>
            <div><strong>История сигналов</strong></div>
            <div class="muted" id="${coin.id}signalHistory">Пока нет сохранённых сигналов</div>

            <hr>
            <div><strong>Историческая проверка сигналов (1 час)</strong></div>
            <div class="muted" id="${coin.id}backtest">Загрузка проверки...</div>
        </div>

        <h3>${coin.name} Price History</h3>

        <div>
            <button onclick="setPeriod('1h')">1 час</button>
            <button onclick="setPeriod('24h')">24 часа</button>
            <button onclick="setPeriod('7d')">7 дней</button>
            <button onclick="setPeriod('30d')">30 дней</button>
        </div>

        <canvas id="${coin.id}Chart"></canvas>
        <p class="muted" id="${coin.id}Info">Loading history...</p>
    </div>
`).join('');


function setPeriod(period) {
    selectedPeriod = period;

    document.querySelectorAll('.card').forEach(card => {
        card.querySelectorAll('button').forEach(button => {
            button.classList.toggle(
                'active',
                button.textContent === {
                    '1h': '1 час',
                    '24h': '24 часа',
                    '7d': '7 дней',
                    '30d': '30 дней'
                }[period]
            );
        });
    });

    update();
}


function drawChart(canvasId, infoId, points) {
    const canvas = document.getElementById(canvasId);
    const ctx = canvas.getContext('2d');
    const width = canvas.clientWidth;
    const height = 220;
    const ratio = window.devicePixelRatio || 1;

    canvas.width = width * ratio;
    canvas.height = height * ratio;
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, width, height);

    if (!points || points.length < 2) {
        ctx.fillStyle = '#9eacbd';
        ctx.fillText('Waiting for more data...', 10, 30);
        document.getElementById(infoId).textContent =
            'Collected points: ' + (points ? points.length : 0);
        return;
    }

    const values = points.map(p => p.price);
    const min = Math.min(...values);
    const max = Math.max(...values);
    const range = max - min || 1;
    const pad = 12;

    ctx.strokeStyle = '#52657a';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(0, height - 20);
    ctx.lineTo(width, height - 20);
    ctx.stroke();

    ctx.strokeStyle = '#42b8ff';
    ctx.lineWidth = 2;
    ctx.beginPath();

    values.forEach((value, i) => {
        const x = pad + i / (values.length - 1) * (width - 2 * pad);
        const y = 10 + (max - value) / range * (height - 40);

        if (i === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
    });

    ctx.stroke();

    ctx.fillStyle = '#9eacbd';
    ctx.font = '11px Arial';
    ctx.fillText('High: ' + max.toLocaleString('en-US'), 8, 12);
    ctx.fillText('Low: ' + min.toLocaleString('en-US'), 8, height - 5);

    document.getElementById(infoId).textContent =
        'Collected points: ' + points.length;
}



const backtestCache = {};
const backtestPending = {};

async function loadBacktest(coin) {
    const key = coin.symbol + ':' + selectedPeriod;
    if (backtestCache[key] || backtestPending[key]) return;
    backtestPending[key] = true;
    try {
        const response = await fetch(
            '/api/backtest/' + coin.symbol + '?period=' + selectedPeriod
        );
        const data = await response.json();
        if (!response.ok) throw new Error(data.error || 'Ошибка проверки');
        backtestCache[key] = data;
        const target = document.getElementById(coin.id + 'backtest');
        if (!target) return;
        if (data.accuracy_percent === null) {
            target.textContent = data.message || 'Недостаточно данных';
            return;
        }
        const averageMove = data.average_directional_move_percent;
        target.innerHTML =
            '<div>Проверено направленных сигналов: <strong>' +
            data.tested_signals + '</strong></div>' +
            '<div>Точность направления: <strong>' +
            data.accuracy_percent.toFixed(2) + '%</strong></div>' +
            '<div>Верных сигналов: ' + data.correct_signals +
            ' из ' + data.tested_signals + '</div>' +
            '<div>Бычьих: ' + data.bullish_signals +
            ' | Медвежьих: ' + data.bearish_signals +
            ' | Нейтральных: ' + data.neutral_signals + '</div>' +
            '<div>Среднее движение в сторону сигнала: ' +
            (averageMove === null ? '--' : averageMove.toFixed(4) + '%') +
            '</div><div class="muted">' + data.note + '</div>';
    } catch (error) {
        const target = document.getElementById(coin.id + 'backtest');
        if (target) target.textContent = 'Ошибка: ' + error.message;
    } finally {
        delete backtestPending[key];
    }
}


async function update() {
    try {
        const response = await fetch('/api/prices');
        const data = await response.json();

        document.getElementById('status').textContent =
            data.stream.connected
                ? (data.stream.db_connected
                    ? 'Connected to Binance | Neon saved'
                    : 'Connected to Binance')
                : 'Reconnecting';

        for (const coin of SYMBOLS) {
            loadBacktest(coin);
            const p = data.prices[coin.symbol];

            document.getElementById(coin.id).textContent =
                p.price === null
                    ? 'Waiting...'
                    : Number(p.price).toLocaleString('en-US', {
                        style: 'currency',
                        currency: 'USD'
                    });

            document.getElementById(coin.id + 'p').textContent =
                p.change_24h_pct === null
                    ? ''
                    : p.change_24h_pct.toFixed(2) + '% in 24h';

            document.getElementById(coin.id + 'rsi').textContent =
                p.rsi === null ? '--' : p.rsi.toFixed(2);

            document.getElementById(coin.id + 'rsiLabel').textContent =
                p.rsi_label;

            document.getElementById(coin.id + 'ema20').textContent =
                p.ema20 === null ? '--' : p.ema20.toLocaleString('en-US');

            document.getElementById(coin.id + 'ema50').textContent =
                p.ema50 === null ? '--' : p.ema50.toLocaleString('en-US');

            document.getElementById(coin.id + 'trend').textContent =
                p.ema_trend;

            document.getElementById(coin.id + 'macd').textContent =
                p.macd_line === null ? '--' : p.macd_line.toFixed(6);

            document.getElementById(coin.id + 'signal').textContent =
                p.signal_line === null ? '--' : p.signal_line.toFixed(6);

            document.getElementById(coin.id + 'histogram').textContent =
                p.macd_histogram === null
                    ? '--'
                    : p.macd_histogram.toFixed(6);

            document.getElementById(coin.id + 'macdStatus').textContent =
                p.macd_status;

            document.getElementById(coin.id + 'bbMiddle').textContent =
                p.bb_middle === null ? '--' : p.bb_middle.toLocaleString('en-US');

            document.getElementById(coin.id + 'bbUpper').textContent =
                p.bb_upper === null ? '--' : p.bb_upper.toLocaleString('en-US');

            document.getElementById(coin.id + 'bbLower').textContent =
                p.bb_lower === null ? '--' : p.bb_lower.toLocaleString('en-US');

            document.getElementById(coin.id + 'bbBandwidth').textContent =
                p.bb_bandwidth === null ? '--' : p.bb_bandwidth.toFixed(4) + '%';

            document.getElementById(coin.id + 'bbPosition').textContent =
                p.bb_position;

            document.getElementById(coin.id + 'atr').textContent =
                p.atr === null ? '--' : p.atr.toLocaleString('en-US');

            document.getElementById(coin.id + 'atrPercent').textContent =
                p.atr_percent === null
                    ? '--'
                    : p.atr_percent.toFixed(4) + '%';

            document.getElementById(coin.id + 'marketState').textContent =
                p.market_state;

            document.getElementById(coin.id + 'volatilityState').textContent =
                p.volatility_state;

            document.getElementById(coin.id + 'signalLabel').textContent =
                p.signal;

            document.getElementById(coin.id + 'signalScore').textContent =
                p.signal_score;

            document.getElementById(coin.id + 'signalStrength').textContent =
                p.signal_strength_percent === null || p.signal_strength_percent === undefined
                    ? '--'
                    : p.signal_strength_percent + '%';

            document.getElementById(coin.id + 'signalStrengthLabel').textContent =
                p.signal_strength_label || '--';

            document.getElementById(coin.id + 'signalReasons').textContent =
                p.signal_reasons && p.signal_reasons.length
                    ? p.signal_reasons.join(' | ')
                    : 'Нет выраженного направления';

            const result = await fetch(
                `/api/history/${coin.symbol}?period=${selectedPeriod}`
            );

            const chartData = await result.json();

            drawChart(
                coin.id + 'Chart',
                coin.id + 'Info',
                chartData.points
            );

            const signalResponse = await fetch(
                `/api/signals/${coin.symbol}?period=${selectedPeriod}`
            );

            const signalData = await signalResponse.json();

            const signalHistoryElement = document.getElementById(
                coin.id + 'signalHistory'
            );

            if (signalData.signals && signalData.signals.length) {
                signalHistoryElement.innerHTML = signalData.signals
                    .slice(0, 10)
                    .map(item => {
                        const time = new Date(item.time).toLocaleString();
                        const reasons = Array.isArray(item.reasons)
                            ? item.reasons.join(' | ')
                            : '';

                        return `<div style="padding:6px 0;border-bottom:1px solid #354657">
                            <strong>${time}</strong><br>
                            ${item.signal} (${item.score > 0 ? '+' : ''}${item.score})<br>
                            <span class="muted">${reasons}</span>
                        </div>`;
                    }).join('');
            } else {
                signalHistoryElement.textContent =
                    'Пока нет сохранённых сигналов. Первый появится примерно через 5 минут после запуска.';
            }
        }

    } catch (error) {
        document.getElementById('status').textContent = 'API unavailable';
    }
}

setPeriod('24h');
setInterval(update, 5000);
window.addEventListener('resize', update);
</script>
</body>
</html>
"""
