# Week 1 — Live data flowing end-to-end

A minimal real-time pipeline:

```
Binance WebSocket  →  Producer (normalize)  →  Redis Streams  →  Consumer (snapshot)
```

No LLM, no charts, no database — the only goal is to *feel* live data and confirm the plumbing works.

## What you'll see

The consumer prints a snapshot like this once per second:

```
--- live snapshot ---
  symbol     side      price        rate    last_ts
  BTCUSDT    buy      65432.10        4.6/s   2026-05-10T14:32:01.234Z
  DOGEUSDT   sell         0.1423      9.2/s   2026-05-10T14:32:01.190Z
  ETHUSDT    buy       3201.45        3.1/s   2026-05-10T14:32:01.211Z
  SOLUSDT    sell       148.22        2.0/s   2026-05-10T14:32:01.198Z
```

`rate` is trades per second over a trailing 5-second window.

## Run it

### Option A — Docker Compose (recommended)

```bash
cd week1
docker compose up --build
```

That spins up Redis + the producer + the consumer in one go. Logs from all three are interleaved in your terminal. Ctrl-C to stop.

### Option B — Local Python

You'll need a Redis running locally (e.g. `brew install redis && brew services start redis`).

```bash
cd week1
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# Terminal 1
python -m producer.main

# Terminal 2
python -m consumer.main
```

## Configuration

Both services read from environment variables — override in the shell or in `docker-compose.yml`.

| Variable | Default | Notes |
|---|---|---|
| `SYMBOLS` | `btcusdt,ethusdt,solusdt,dogeusdt` | Comma-separated, lowercase. |
| `REDIS_URL` | `redis://localhost:6379/0` | Standard URL. |
| `STREAM_KEY` | `ticks` | Single shared stream for all symbols. |
| `STREAM_MAXLEN` | `100000` | Approximate cap on stream length. |
| `CONSUMER_GROUP` | `dashboard` | Future consumers (aggregator, detector) join their own groups. |

## What's in each tick

```json
{
  "ts": "2026-05-10T14:32:01.234Z",
  "exchange": "binance",
  "symbol": "BTCUSDT",
  "price": "65432.10",
  "qty": "0.0123",
  "side": "buy",
  "trade_id": "987654321"
}
```

`price` and `qty` stay as strings inside Redis (Streams stores fields as strings); convert to float in the consumer when you do math.

## Things to try once it's running

1. `Ctrl-C` the producer while leaving the consumer running. Restart the producer — the consumer should pick up where it left off (consumer groups remember the last delivered ID).
2. Add a fifth symbol (e.g. `pepeusdt`) by changing `SYMBOLS` and restarting the producer.
3. Open `redis-cli` and run `XLEN ticks` — watch it grow. Run `XINFO STREAM ticks` to see group state.
4. Kill your wifi for 10 seconds. The producer should log a reconnection with backoff and recover automatically.

## Stretch (Week 1 → Week 2 bridge)

- Add Coinbase as a second producer process pushing into the *same* `ticks` stream. The normalize step is the only thing that differs — the consumer doesn't care which exchange a tick came from.
- Backfill the last 24h of 1-minute klines from Binance's REST API into a `bars` table so you don't start Week 2 with an empty DB.

## Common gotchas

- **`ConnectionClosed: 1008` from Binance.** You probably opened too many parallel connections from one IP. The combined-stream URL keeps everything on one socket — use that, not one socket per symbol.
- **Times look weird.** Everything is UTC. Don't fight it; the frontend converts to local time later.
- **Consumer prints nothing.** Check `XLEN ticks` in `redis-cli`. If it's 0, the producer isn't pushing — look at producer logs. If it's growing, the consumer group might be reading from `$` (only new messages) — that's expected behavior; you'll see ticks arrive within 1–2 seconds.
