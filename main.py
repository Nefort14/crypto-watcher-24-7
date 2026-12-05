
import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import websockets
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("crypto-watcher")

URL = "wss://stream.binance.com:9443/stream?streams=btcusdt@ticker/ethusdt@ticker"

prices = {
    "BTCUSDT": {"price": None, "change_24h_pct": None, "updated_at": None},
    "ETHUSDT": {"price": None, "change_24h_pct": None, "updated_at": None},
}
status = {"connected": False, "last_error": None}
stop = asyncio.Event()


async def monitor():
    delay = 2
    while not stop.is_set():
        try:
            async with websockets.connect(
                URL, ping_interval=20, ping_timeout=20
            ) as ws:
                status["connected"] = True
                status["last_error"] = None
                delay = 2

                async for raw in ws:
                    data = json.loads(raw)["data"]
                    symbol = data["s"]

                    if symbol in prices:
                        prices[symbol] = {
                            "price": float(data["c"]),
                            "change_24h_pct": float(data["P"]),
                            "updated_at": datetime.now(
                                timezone.utc
                            ).isoformat(),
                        }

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
    task = asyncio.create_task(monitor())
    yield
    stop.set()
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {"ok": True, **status}


@app.get("/api/prices")
async def get_prices():
    return JSONResponse({
        "prices": prices,
        "stream": status,
        "source": "Binance public market data"
    })


@app.get("/", response_class=HTMLResponse)
async def home():
    return """
    <html>
    <head>
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Crypto Watcher</title>
    <style>
    body { background:#10151d; color:white; font-family:Arial;
           max-width:700px; margin:40px auto; padding:15px; }
    .card { background:#1b2633; padding:20px; margin:15px 0;
            border-radius:12px; }
    .price { font-size:30px; font-weight:bold; }
    </style>
    </head>
    <body>
    <h1>Crypto Watcher</h1>
    <p id="status">Connecting...</p>
    <div class="card">
    <h2>Bitcoin (BTC)</h2>
    <div id="btc" class="price">Loading...</div>
    <p id="btcp"></p>
    </div>
    <div class="card">
    <h2>Ethereum (ETH)</h2>
    <div id="eth" class="price">Loading...</div>
    <p id="ethp"></p>
    </div>
    <p>Public market data. No trading.</p>
    <script>
    async function update() {
      try {
        const response = await fetch('/api/prices');
        const data = await response.json();
        document.getElementById('status').textContent =
          data.stream.connected ? 'Connected to Binance' : 'Reconnecting';

        for (const [symbol, id] of [
          ['BTCUSDT', 'btc'], ['ETHUSDT', 'eth']
        ]) {
          const p = data.prices[symbol];
          document.getElementById(id).textContent =
            p.price === null ? 'Waiting...' :
            Number(p.price).toLocaleString('en-US',
              {style:'currency',currency:'USD'});
          document.getElementById(id+'p').textContent =
            p.change_24h_pct === null ? '' :
            p.change_24h_pct.toFixed(2) + '% in 24h';
        }
      } catch (e) {
        document.getElementById('status').textContent = 'API unavailable';
      }
    }
    update();
    setInterval(update, 5000);
    </script>
    </body>
    </html>
    """
