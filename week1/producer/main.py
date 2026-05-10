"""
Binance WebSocket producer.

Connects to Binance's combined trade stream for a configurable list of symbols,
normalizes each trade into our internal schema, and pushes it to a Redis Stream.

Internal tick schema (what lands in Redis):
    {
        "ts":       ISO-8601 UTC string, e.g. "2026-05-10T14:32:01.234Z"
        "exchange": "binance"
        "symbol":   "BTCUSDT"
        "price":    "65432.10"     (string — Redis Streams stores strings)
        "qty":      "0.0123"
        "side":     "buy" | "sell"
        "trade_id": "123456789"
    }

Run:
    python -m producer.main
or via docker-compose.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
from datetime import datetime, timezone
from typing import Iterable

import redis.asyncio as redis
import websockets
from websockets.exceptions import ConnectionClosed

# ---------------------------------------------------------------------------
# Config (env-driven so docker-compose can override)
# ---------------------------------------------------------------------------
SYMBOLS: list[str] = os.getenv(
    "SYMBOLS", "btcusdt,ethusdt,solusdt,dogeusdt"
).lower().split(",")

REDIS_URL: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_KEY: str = os.getenv("STREAM_KEY", "ticks")
STREAM_MAXLEN: int = int(os.getenv("STREAM_MAXLEN", "100000"))  # cap stream size

BINANCE_WS_BASE = "wss://stream.binance.com:9443/stream"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("producer")


def build_stream_url(symbols: Iterable[str]) -> str:
    """Build a Binance combined-stream URL: /stream?streams=btcusdt@trade/ethusdt@trade/..."""
    streams = "/".join(f"{s}@trade" for s in symbols)
    return f"{BINANCE_WS_BASE}?streams={streams}"


def normalize(raw: dict) -> dict | None:
    """
    Normalize a Binance combined-stream trade event into our internal schema.

    Combined-stream envelope looks like:
        {"stream": "btcusdt@trade", "data": {"e": "trade", "s": "BTCUSDT", "p": "...", ...}}
    """
    data = raw.get("data")
    if not data or data.get("e") != "trade":
        return None

    # Binance trade event fields:
    #   T = trade time (ms),  s = symbol,  p = price,  q = qty,
    #   m = is buyer the market maker? (True => the taker was a seller),
    #   t = trade id
    ts_ms = data["T"]
    ts_iso = (
        datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )

    return {
        "ts": ts_iso,
        "exchange": "binance",
        "symbol": data["s"],
        "price": data["p"],
        "qty": data["q"],
        "side": "sell" if data["m"] else "buy",
        "trade_id": str(data["t"]),
    }


async def push_to_redis(r: redis.Redis, tick: dict) -> None:
    """Append one normalized tick to the Redis Stream, with an approximate size cap."""
    await r.xadd(
        STREAM_KEY,
        tick,
        maxlen=STREAM_MAXLEN,
        approximate=True,  # ~ MAXLEN — cheaper than exact trim
    )


async def consume_socket(r: redis.Redis, stop: asyncio.Event) -> None:
    """
    Single connect-and-stream attempt. Returns on disconnect; the outer
    `run` loop handles reconnection with backoff.
    """
    url = build_stream_url(SYMBOLS)
    log.info("Connecting to %s", url)

    # ping_interval/timeout keep the socket alive; Binance closes idle sockets
    async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
        log.info("Connected. Streaming %d symbols.", len(SYMBOLS))
        n = 0
        async for raw_msg in ws:
            if stop.is_set():
                break
            try:
                tick = normalize(json.loads(raw_msg))
            except (ValueError, KeyError) as e:
                log.warning("Bad message dropped: %s", e)
                continue
            if tick is None:
                continue
            await push_to_redis(r, tick)
            n += 1
            if n % 200 == 0:
                log.info(
                    "Pushed %d ticks (last: %s @ %s)",
                    n, tick["symbol"], tick["price"],
                )


async def run() -> None:
    r = redis.from_url(REDIS_URL, decode_responses=True)
    # Fail fast if Redis isn't reachable
    await r.ping()
    log.info("Redis OK at %s, stream key=%r", REDIS_URL, STREAM_KEY)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    backoff = 1.0
    while not stop.is_set():
        try:
            await consume_socket(r, stop)
            # Clean disconnect — reset backoff and try again
            backoff = 1.0
        except (ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("WebSocket dropped (%s). Reconnecting in %.1fs…", e, backoff)
            try:
                await asyncio.wait_for(stop.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2, 30.0)
        except Exception:
            log.exception("Unexpected error; reconnecting in %.1fs", backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30.0)

    log.info("Producer shutting down cleanly.")
    await r.aclose()


if __name__ == "__main__":
    asyncio.run(run())
