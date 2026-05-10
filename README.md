# Real-Time Crypto Market Intelligence Platform

A learning project that streams live crypto market data, detects anomalies, and lets you ask a Claude-powered "consultant" questions about what's happening — grounded in real numbers, not hallucinations.

```
Binance / Coinbase WebSocket  →  Redis Streams  →  TimescaleDB
                                                      ↓
                            FastAPI  ←  Bar Aggregator + Anomaly Detector
                               ↓
                  React Dashboard  +  LLM Consultant Chat
```

Ask it things like:

- *"Why did BTC drop in the last 10 minutes?"*
- *"Which alts are showing unusual volume right now?"*
- *"Summarize the last hour of market action."*

## Status

- ✅ **Week 1** — Live data flowing end-to-end (Binance WebSocket → Redis Streams → consumer)
- ⏳ Week 2 — TimescaleDB + 1s/1m bar aggregation
- ⏳ Week 3 — Anomaly detector + FastAPI backend
- ⏳ Week 4 — React frontend with live ticking dashboard
- ⏳ Week 5 — LLM consultant with tool-use
- ⏳ Week 6 — Deploy + write-up

The full week-by-week plan with deliverables and learning targets is in [`build-plan.md`](./build-plan.md).

## Repo layout

```
.
├── build-plan.md       # 6-week plan with deliverables per week
├── week1/              # Binance WebSocket → Redis Streams pipeline
│   ├── README.md       # how to run week 1
│   ├── producer/       # WebSocket → Redis
│   ├── consumer/       # Redis → live snapshot
│   ├── docker-compose.yml
│   ├── Dockerfile
│   └── requirements.txt
├── week2/              # (coming soon) TimescaleDB + bar aggregator
└── ...
```

## Quick start (Week 1)

```bash
cd week1
docker compose up --build
```

You should see Binance trades flowing within ~5 seconds, and a per-symbol snapshot printing once per second. Full instructions in [`week1/README.md`](./week1/README.md).

## Tech stack

- **Languages:** Python 3.11+ (backend), TypeScript (frontend, weeks 4+)
- **Streaming:** Redis Streams (`websockets` + `redis-py` async)
- **Storage:** TimescaleDB (week 2+)
- **API:** FastAPI (week 3+)
- **LLM:** Anthropic API with tool use (week 5)
- **Frontend:** React + Vite + TradingView Lightweight Charts (week 4+)
- **Infra:** Docker Compose locally; Fly.io / Vercel / Upstash / Timescale Cloud for deploy

## License

MIT — see [LICENSE](./LICENSE).
