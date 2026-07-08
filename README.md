# Live Market Data Pipeline

A production-inspired event-driven data pipeline that ingests live cryptocurrency trades from Binance's public WebSocket API, aggregates them into 1-minute OHLCV candles, and exposes both real-time and historical market data through a FastAPI service.

Built with **Python, FastAPI, asyncio, Redis, RQ, PostgreSQL, Docker Compose, and WebSockets**.

---

## Features

- Real-time trade ingestion from Binance WebSocket API
- Asynchronous event processing with `asyncio`
- Redis-backed job queues using RQ
- Live OHLCV candle aggregation
- PostgreSQL storage for finalized candles
- FastAPI endpoints for historical and live market data
- Automatic WebSocket reconnection with exponential backoff
- Fully containerized with Docker Compose

---

## Architecture

images/
![alt_text](images/architecture.png)
---

## Design Decisions

### Async Ingestion

The ingestor is responsible only for maintaining the WebSocket connection and receiving trade events. Incoming trades are immediately queued so downstream processing never blocks the live stream.

### Redis

Redis serves two purposes:

- Job queue for RQ workers
- Low-latency mutable storage for the current in-progress candle

Keeping active state in memory avoids repeatedly updating PostgreSQL while a candle is still forming.

### PostgreSQL

Only finalized one-minute OHLCV candles are persisted, separating mutable streaming state from durable historical storage.

### Why RQ instead of Celery?

RQ provides a lightweight Redis-backed worker model without requiring additional broker configuration. Since the focus of this project is stream aggregation rather than distributed task orchestration, RQ kept the architecture simpler while still supporting background processing.

---

## Engineering Challenge

### Queue Starvation

The initial implementation used a single worker listening to both the `trades` and `candles` queues.

Although the scheduler successfully enqueued `finalize_candle` jobs every minute, they were never executed.

The root cause was RQ's queue polling behavior.

Since Binance continuously produced trade events, the `trades` queue never became empty, preventing the worker from reaching the lower-priority `candles` queue.

### Solution

The architecture was redesigned to use dedicated workers.

[alt_text](images/image.png)

Separating high-frequency ingestion from scheduled aggregation prevents starvation and allows each workload to scale independently.

---

## API

| Endpoint | Description |
|----------|-------------|
| `GET /health` | Service health |
| `GET /stats/current/{symbol}` | Live in-progress candle |
| `GET /candles/{symbol}` | Historical OHLCV candles |

---

## Running

```bash
docker compose up --build
```

Once the services are running:

```bash
curl http://localhost:8000/health
curl http://localhost:8000/stats/current/btcusdt
curl http://localhost:8000/candles/btcusdt
```

---

## Configuration

Tracked symbols are configured through the `SYMBOLS` environment variable in `docker-compose.yml`.

Example:

```
SYMBOLS=btcusdt,ethusdt
```

---

## Future Improvements

- Historical replay
- Gap recovery using Binance REST API
- Horizontal worker scaling
- Metrics & observability
- Support for additional exchanges
- Web dashboard

---

## Key Learnings

This project explores several production-oriented backend and distributed systems concepts:

- Event-driven architectures
- Asynchronous programming
- Background workers
- Queue-based workload distribution
- Scheduler-worker coordination
- Mutable vs durable storage
- Failure recovery and exponential backoff
- Queue starvation and workload isolation