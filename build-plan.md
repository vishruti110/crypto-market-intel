# Real-Time Crypto Market Intelligence Platform — Build Plan

A 6-week plan for an intermediate developer building this as a learning project. Each week has a goal, deliverables, and what you should walk away knowing. Weeks 1–4 build the core; weeks 5–6 are about making it impressive and shippable.

The guiding rule: **end every week with something runnable**. No "I'll wire it up next week" — you should be able to demo a slice of the system every Friday.

---

## Week 1 — Live data flowing end-to-end (no LLM yet)

**Goal.** Get a single Python process pulling live trades from Binance and printing them to your terminal, then push them through Redis Streams so a separate consumer process can read them. The point is to feel what "real-time" actually means — events arriving every few hundred ms, the system staying caught up under load.

**Deliverables.**
- `producer/` — async Python service connecting to `wss://stream.binance.com:9443/stream` for 3–5 symbols (BTC, ETH, SOL, plus a low-volume one to test edge cases).
- `consumer/` — reads from Redis Streams and prints the latest tick per symbol.
- `docker-compose.yml` — Redis + your two services. One command to bring it up.

**What you'll learn.** WebSockets in `websockets` or `aiohttp`, async Python (`asyncio.gather`, backpressure), Redis Streams (`XADD`, `XREAD`, consumer groups), why "stream processing" is its own discipline.

**Stretch.** Add a second exchange (Coinbase) so you start thinking about feed normalization.

---

## Week 2 — Storage, aggregation, and the first chart

**Goal.** Stop just printing ticks. Turn them into 1-second and 1-minute OHLCV bars, persist them to TimescaleDB, and serve a basic chart.

**Deliverables.**
- TimescaleDB hypertable for `bars(symbol, interval, ts, open, high, low, close, volume)`.
- An aggregator service that consumes from Redis and writes bars on each window close.
- A throwaway Streamlit page that plots BTC's last 60 minutes of 1-min bars. Yes Streamlit — you'll throw it away in week 4, but it gets you a visual sanity check today.

**What you'll learn.** Time-series databases vs. plain Postgres, window-based stream aggregation, why "exactly-once" is a lie and how to live with at-least-once.

**Stretch.** Add a 5-minute and 1-hour bar table. Backfill the last 24h from Binance's REST API so your DB isn't empty on cold start.

---

## Week 3 — Anomaly detection + the FastAPI backend

**Goal.** Detect interesting events automatically, and put a real API in front of your data so the future frontend has something to call.

**Deliverables.**
- `detector/` — runs on each new bar, flags: volume spikes (z-score > 3 vs trailing 60 bars), large price moves (>2σ), and unusual spread. Writes findings to an `anomalies` table.
- FastAPI app exposing: `GET /symbols`, `GET /bars?symbol=&interval=&limit=`, `GET /anomalies?since=`, and a `WS /stream` endpoint that pushes new bars + anomalies to connected clients.
- Postman/HTTPie collection so you can demo the API without a frontend.

**What you'll learn.** Rolling statistics on streaming data, FastAPI's async + WebSocket support, designing an API that a frontend can actually live with (pagination, time-range params, server-pushed updates).

**Stretch.** Add a simple alerting rule engine ("notify me when BTC moves >1% in 5 min").

---

## Week 4 — React frontend with a live ticking dashboard

**Goal.** A real frontend. Throw away the Streamlit page. Build something that updates without a refresh.

**Deliverables.**
- React app (Vite + TypeScript). Two pages: Dashboard and Chat (chat is empty for now).
- Dashboard: a price chart per watched symbol using **TradingView Lightweight Charts** (purpose-built for this; do not fight Recharts here), a "Top movers" panel, and an "Anomalies feed" that updates as events arrive.
- WebSocket client that connects to your FastAPI `/stream` and dispatches updates into React state (Zustand or just `useReducer`).

**What you'll learn.** WebSockets on the browser side, handling reconnection/backoff, rendering a chart that updates 1× per second without melting React, the difference between "data arrived" and "data should be drawn".

**Stretch.** Persist watchlist to localStorage. Add a dark mode (your eyes will thank you by week 6).

---

## Week 5 — The LLM consultant (the actual interesting week)

**Goal.** This is the week the project stops being a dashboard and starts being the thing you described. Build a chat that answers grounded questions about live market state.

**Deliverables.**
- LLM service (separate FastAPI process or module) using the Anthropic API with **tool use**. Define at minimum these tools:
  - `get_recent_bars(symbol, interval, lookback_minutes)` → returns OHLCV.
  - `get_anomalies(since, symbol?)` → returns flagged events.
  - `compare_symbols(symbols, window)` → returns relative performance.
  - `get_market_summary(window)` → top movers, total volume, breadth.
- A system prompt that defines the consultant persona: cite numbers from tool results, never invent prices, say "I don't know" when the data isn't there, explain in plain English.
- Streaming responses to the frontend chat (SSE or WebSocket — Anthropic's streaming + your WebSocket).
- "Explain this" buttons on chart anomalies that pre-fill a question like *"Why did BTC spike at 14:32 UTC?"*

**What you'll learn.** Tool use / function calling, why grounding-via-tools beats stuffing context, prompt design for personas, streaming UX (the response should *feel* fast even when it isn't).

**Stretch.** Add a vector store (pgvector) over recent news headlines from a free crypto news API. Now the LLM can pull both quantitative data *and* qualitative context.

---

## Week 6 — Polish, deploy, write it up

**Goal.** Ship something a stranger could use without you sitting next to them. This is the week most learning projects skip — don't.

**Deliverables.**
- Deploy: backend on Fly.io or Railway, frontend on Vercel, Redis + TimescaleDB managed (Upstash + Timescale Cloud free tiers). A real URL.
- A landing page explaining what it does in 3 sentences and 1 GIF.
- A README that covers architecture, setup, and the 3 hardest things you learned.
- A short demo video (Loom, 3 min) walking through: live data arriving → an anomaly firing → asking the LLM to explain it → the LLM citing the actual numbers.
- Cost guardrails: rate limit the LLM endpoint, cache common questions for 60s, set a hard daily token budget.

**What you'll learn.** Deployment realities (websockets behind reverse proxies are annoying), cost control on LLM apps, and how to talk about your project — which is honestly the highest-ROI skill on this list.

---

## Tech stack at a glance

- **Languages:** Python 3.11+ (backend), TypeScript (frontend).
- **Ingestion:** `websockets` or `aiohttp` → Redis Streams.
- **Storage:** TimescaleDB (PostgreSQL extension). Optional pgvector for week 5 stretch.
- **Backend:** FastAPI, Pydantic, `redis-py`, `asyncpg`.
- **LLM:** Anthropic API (`claude-sonnet-4-6` or `claude-haiku-4-5` for cheaper tool calls). Use the official `anthropic` Python SDK.
- **Frontend:** React + Vite + TypeScript, TradingView Lightweight Charts, Zustand, TailwindCSS.
- **Infra:** Docker Compose locally; Fly.io / Railway / Vercel / Upstash / Timescale Cloud in week 6.

## Things that will trip you up (write these on a sticky note)

1. WebSocket reconnection is not optional — the connection *will* drop. Build the retry loop in week 1.
2. Timezones. Pick UTC everywhere on day one. Convert to local only in the frontend.
3. Don't let the LLM see raw bar arrays — summarize first. 1000 bars in context is wasted tokens and worse answers.
4. Your first anomaly detector will fire constantly. Tune the thresholds against historical data before trusting the signal.
5. Streaming LLM responses through your own WebSocket adds two layers of buffering. Test latency early.
