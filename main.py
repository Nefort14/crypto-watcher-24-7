import asyncio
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
