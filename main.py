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
