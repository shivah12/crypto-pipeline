import os
import time
from datetime import datetime, timezone

from redis import Redis
from rq import Queue

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
SYMBOLS = [s.strip() for s in os.environ.get("SYMBOLS", "btcusdt").split(",")]

redis_conn = Redis.from_url(REDIS_URL)
candle_queue = Queue("candles", connection=redis_conn)


def seconds_until_next_minute() -> float:
    now = datetime.now(timezone.utc)
    return 60 - now.second - now.microsecond / 1_000_000


if __name__ == "__main__":
    print(f"[scheduler] tracking symbols: {SYMBOLS}", flush=True)
    while True:
        sleep_for = seconds_until_next_minute()
        time.sleep(sleep_for)
        for symbol in SYMBOLS:
            candle_queue.enqueue("tasks.finalize_candle", symbol, job_timeout=15)
        print(f"[scheduler] enqueued finalize_candle for {SYMBOLS}", flush=True)
