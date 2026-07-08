import os
from datetime import datetime
from typing import List, Optional

import asyncpg
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from redis.asyncio import Redis

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://pulse:pulse@localhost:5432/market_data"
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")

app = FastAPI(title="Live Market Data Pipeline")

pool: Optional[asyncpg.Pool] = None
redis_conn: Optional[Redis] = None


class Candle(BaseModel):
    symbol: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    trade_count: int
    window_start: datetime
    window_end: datetime


@app.on_event("startup")
async def startup():
    global pool, redis_conn
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    redis_conn = Redis.from_url(REDIS_URL, decode_responses=True)


@app.on_event("shutdown")
async def shutdown():
    if pool:
        await pool.close()
    if redis_conn:
        await redis_conn.close()


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/candles/{symbol}", response_model=List[Candle])
async def get_candles(symbol: str, limit: int = 60):
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT symbol, open, high, low, close, volume, trade_count, window_start, window_end
            FROM candles
            WHERE symbol = $1
            ORDER BY window_start DESC
            LIMIT $2
            """,
            symbol.lower(),
            limit,
        )
    if not rows:
        raise HTTPException(status_code=404, detail=f"No candles for {symbol} yet")
    return [dict(r) for r in reversed(rows)]


@app.get("/stats/current/{symbol}")
async def current_stats(symbol: str):
    key = f"candle:current:{symbol.lower()}"
    data = await redis_conn.hgetall(key)
    if not data:
        raise HTTPException(status_code=404, detail=f"No in-progress candle for {symbol}")
    return data
