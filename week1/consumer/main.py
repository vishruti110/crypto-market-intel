"""
Redis Streams consumer.

Reads ticks from the shared Redis Stream and prints a live snapshot of the
latest price + 1-second trade count per symbol. This is the "is data flowing?"
sanity check for Week 1.

Run:
    python -m consumer.main
or via docker-compose.
"""
from __future__ import annotations

import asyncio
import logging
import os
import signal
import time
from collections import defaultdict, deque
from typing import Deque

import redis.asyncio as redis

REDIS_URL: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_KEY: str = os.getenv("STREAM_KEY", "ticks")
GROUP: str = os.getenv("CONSUMER_GROUP", "dashboard")
CONSUMER_NAME: str = os.getenv("CONSUMER_NAME", "consumer-1")
PRINT_EVERY_SEC: float = float(os.getenv("PRINT_EVERY_SEC", "1.0"))

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("consumer")


class SymbolState:
    """Tracks the latest tick + a rolling window of recent trade timestamps."""

    __slots__ = ("last_price", "last_side", "last_ts", "recent_ts")

    def __init__(self) -> None:
        self.last_price: str = "-"
        self.last_side: str = "-"
        self.last_ts: str = "-"
        self.recent_ts: Deque[float] = deque(maxlen=500)  # wall-clock seconds

    def update(self, tick: dict) -> None:
        self.last_price = tick["price"]
        self.last_side = tick["side"]
        self.last_ts = tick["ts"]
        self.recent_ts.append(time.time())

    def trades_per_sec(self, window: float = 5.0) -> float:
        cutoff = time.time() - window
        n = sum(1 for t in self.recent_ts if t >= cutoff)
        return n / window


async def ensure_group(r: redis.Redis) -> None:
    """Create the consumer group if it doesn't already exist."""
    try:
        await r.xgroup_create(STREAM_KEY, GROUP, id="$", mkstream=True)
        log.info("Created consumer group %r on stream %r", GROUP, STREAM_KEY)
    except redis.ResponseError as e:
        if "BUSYGROUP" in str(e):
            log.info("Consumer group %r already exists.", GROUP)
        else:
            raise


async def print_loop(state: dict[str, SymbolState], stop: asyncio.Event) -> None:
    """Periodically print a one-line snapshot per symbol."""
    while not stop.is_set():
        await asyncio.sleep(PRINT_EVERY_SEC)
        if not state:
            continue
        rows = []
        for sym in sorted(state):
            s = state[sym]
            rows.append(
                f"  {sym:<10} {s.last_side:<4} {s.last_price:>14}  "
                f"{s.trades_per_sec():>5.1f}/s   {s.last_ts}"
            )
        print("\n--- live snapshot ---")
        print("  symbol     side      price        rate    last_ts")
        print("\n".join(rows), flush=True)


async def read_loop(r: redis.Redis, state: dict[str, SymbolState], stop: asyncio.Event) -> None:
    """XREADGROUP loop — blocks for up to 1s waiting for new messages."""
    while not stop.is_set():
        # ">" => only undelivered messages for this consumer
        resp = await r.xreadgroup(
            GROUP, CONSUMER_NAME, streams={STREAM_KEY: ">"},
            count=200, block=1000,
        )
        if not resp:
            continue
        # resp = [(stream_key, [(msg_id, {field: value, ...}), ...])]
        for _stream, messages in resp:
            ids_to_ack = []
            for msg_id, tick in messages:
                sym = tick.get("symbol", "?")
                state.setdefault(sym, SymbolState()).update(tick)
                ids_to_ack.append(msg_id)
            if ids_to_ack:
                await r.xack(STREAM_KEY, GROUP, *ids_to_ack)


async def run() -> None:
    r = redis.from_url(REDIS_URL, decode_responses=True)
    await r.ping()
    log.info("Redis OK at %s, reading from stream=%r as %s/%s",
             REDIS_URL, STREAM_KEY, GROUP, CONSUMER_NAME)
    await ensure_group(r)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    state: dict[str, SymbolState] = defaultdict(SymbolState)

    await asyncio.gather(
        read_loop(r, state, stop),
        print_loop(state, stop),
    )

    log.info("Consumer shutting down cleanly.")
    await r.aclose()


if __name__ == "__main__":
    asyncio.run(run())
