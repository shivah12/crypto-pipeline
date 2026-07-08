import asyncio
import json
import os

import websockets
from redis import Redis
from rq import Queue

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
SYMBOLS = [s.strip() for s in os.environ.get("SYMBOLS", "btcusdt").split(",")]

redis_conn = Redis.from_url(REDIS_URL)
trade_queue = Queue("trades", connection=redis_conn)

STREAM_URL = "wss://stream.binance.com:9443/stream?streams=" + "/".join(
    f"{s}@trade" for s in SYMBOLS
)


async def consume():
    backoff = 1
    while True:
        try:
            print(f"[ingestor] connecting to {STREAM_URL}", flush=True)
            async with websockets.connect(STREAM_URL, ping_interval=20) as ws:
                print("[ingestor] connected", flush=True)
                backoff = 1
                async for raw in ws:
                    msg = json.loads(raw)
                    data = msg.get("data", {})
                    symbol = data.get("s", "").lower()
                    price = data.get("p")
                    qty = data.get("q")
                    trade_time_ms = data.get("T")
                    if not (symbol and price and qty and trade_time_ms):
                        continue
                    trade_queue.enqueue(
                        "tasks.process_trade",
                        symbol,
                        float(price),
                        float(qty),
                        trade_time_ms / 1000.0,
                        job_timeout=10,
                    )
        except Exception as exc:
            print(f"[ingestor] connection lost: {exc}. Reconnecting in {backoff}s", flush=True)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


if __name__ == "__main__":
    asyncio.run(consume())
