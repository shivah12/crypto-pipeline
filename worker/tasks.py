import os
from datetime import datetime, timezone

import psycopg2
from redis import Redis

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://pulse:pulse@localhost:5432/market_data"
)

redis_conn = Redis.from_url(REDIS_URL)


def _candle_key(symbol: str) -> str:
    return f"candle:current:{symbol}"


def process_trade(symbol: str, price: float, qty: float, trade_time: float):
    """Fold one trade into the in-progress candle for this symbol."""
    key = _candle_key(symbol)
    existing = redis_conn.hgetall(key)

    if not existing:
        redis_conn.hset(
            key,
            mapping={
                "open": price,
                "high": price,
                "low": price,
                "close": price,
                "volume": qty,
                "trade_count": 1,
                "window_start": trade_time,
            },
        )
    else:
        high = max(float(existing[b"high"]), price)
        low = min(float(existing[b"low"]), price)
        volume = float(existing[b"volume"]) + qty
        trade_count = int(existing[b"trade_count"]) + 1
        redis_conn.hset(
            key,
            mapping={
                "high": high,
                "low": low,
                "close": price,
                "volume": volume,
                "trade_count": trade_count,
            },
        )


def finalize_candle(symbol: str):
    """Called once a minute: write the completed candle to Postgres and reset."""
    key = _candle_key(symbol)
    data = redis_conn.hgetall(key)
    if not data:
        return

    window_start_ts = float(data[b"window_start"])
    window_start = datetime.fromtimestamp(window_start_ts, tz=timezone.utc).replace(
        second=0, microsecond=0
    )
    window_end = datetime.now(tz=timezone.utc).replace(second=0, microsecond=0)

    conn = psycopg2.connect(DATABASE_URL)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO candles
                    (symbol, open, high, low, close, volume, trade_count, window_start, window_end)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (symbol, window_start) DO NOTHING
                """,
                (
                    symbol,
                    float(data[b"open"]),
                    float(data[b"high"]),
                    float(data[b"low"]),
                    float(data[b"close"]),
                    float(data[b"volume"]),
                    int(data[b"trade_count"]),
                    window_start,
                    window_end,
                ),
            )
    finally:
        conn.close()

    redis_conn.delete(key)
