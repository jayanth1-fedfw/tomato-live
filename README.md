# Tomato Live

Order dispatch and live tracking backend. FastAPI, Postgres (state), Redis (locations, queue, pub/sub).

```
 clients ──HTTP──> Order / Rider / Payment / Support API ──> Postgres
                        │ READY            │ pings
                        ▼                  ▼
                 Redis queue          Redis GEO ──pub/sub──> SSE gateway ──> customer
                        ▼                  ▲
                 Dispatch worker ── nearest riders ──> offer (30 s) ──> Postgres
```

One deployable. The dispatch worker is a background task fed by a queue; no HTTP request ever dispatches.

## Run

    docker compose up --build          # API on http://localhost:8000, docs on /docs

## Deploy on Vercel

Serverless mode is switched on automatically when `VERCEL` is set: no background worker; the dispatch queue is
drained inline when an order becomes READY and when a rider polls offers, and `/api/internal/tick` (cron,
protect with `CRON_SECRET`) is a backstop. Needs a direct (non-pooled) Postgres URL (Neon) and Redis (Upstash,
`rediss://` URL). Set `DB_POOL=3`. SSE streams end at the function time limit; `EventSource` reconnects.

## Test

    docker compose up -d postgres redis
    python3 -m venv .venv && source .venv/bin/activate     # Python 3.11+
    pip install -r requirements-dev.txt
    pytest

## Simulate (server running with EVAL_ENABLED=true)

    python scripts/simulate.py --orders 200 --riders 100

## API

| Method and path | Role | Body |
|---|---|---|
| POST /api/auth/register, /login | open | `{role,email,password,name,lat?,lng?}` |
| POST /api/orders (`Idempotency-Key`) | customer | `{restaurant_id, items?:[{name,qty,price}], total?, dropoff?:{lat,lng}}` |
| GET /api/orders/{id} | parties to the order | |
| POST /api/orders/{id}/status | by transition | `{status}` |
| GET /api/orders/{id}/track | parties to the order | SSE; `Authorization` header or `?token=` |
| POST /api/riders/{id}/location | rider | `{lat,lng}` |
| GET /api/riders/{id}/offers | rider | |
| POST /api/riders/{id}/offers/{offerId}/accept | rider | |
| POST /api/payments/webhook | signed | `{id,type,data:{order_id,amount}}` + `X-Signature` |
| POST /api/support/ask | customer | `{question, order_id?}` |
| GET /api/admin/delays | admin | delay reasons of open orders |
| POST /api/eval/actors | only if EVAL_ENABLED | test actors and tokens |

Errors are always `{"error": {"code", "message", "details"}}`.

SSE events: `snapshot`, `payment`, `status`, `offered`, `assigned`, `location`. All carry `status`; all but
`snapshot` also carry `order_id`, and all carry `eta_seconds`.

## State machine

PLACED → ACCEPTED (needs payment) → READY → PICKED_UP → DELIVERED.
Cancel: customer while PLACED; restaurant while PLACED or ACCEPTED; admin also while READY. Never after pickup.
A paid order that is cancelled is marked REFUND_DUE.

## How dispatch stays safe

1. The order row is locked (`FOR UPDATE`) for offer, accept, expiry and cancel.
2. A partial unique index allows one live offer per order.
3. The rider row is picked with `FOR NO KEY UPDATE SKIP LOCKED`, and `CHECK (load <= capacity)` backs it up.
4. Accept is a conditional update (`status='PENDING' AND expires_at > now`), so a late accept gets 409.
5. The queue is rebuilt from Postgres every 5 s, so a lost job is not a lost order.

## Location writes

A ping is GEOADD + ZADD in Redis (plus pub/sub for the rider's open orders). Postgres is not touched.
Riders silent for 60 s are skipped by queries at once and removed by a sweeper.
To scale: one geo set per city, more stateless API instances, a separate worker process.

## Bonus

- Batching: prefers a rider already collecting from the same restaurant for a nearby drop.
- Surge-aware: the search radius widens (up to 2x) as the dispatch backlog grows.
- Rate limiting: register, login, order creation and support (HTTP 429).

## AI support

The model reads orders only through two tools; ownership is checked in code. Its reply is rejected if it did
not look up the order or claims a stage the order has not reached (a keyword check). Without `LLM_API_KEY`, or if
the model fails, a rule-based answer built from the same data is returned. `source` says which was used.
Delay reasons are rule-based (`app/support.py`).

## Assumptions and limits

- A replayed webhook event id returns 409 and changes nothing.
- No menu service: an item without a price costs 100.
- ETA uses straight-line distance x 1.3 at 18 km/h, and ignores the extra stop of a batched order.
- An accepted order is not reassigned if its rider later goes offline.

## Configuration

`DATABASE_URL`, `REDIS_URL`, `JWT_SECRET`, `WEBHOOK_SECRET`, `ADMIN_EMAIL` (default admin@tomato.dev),
`ADMIN_PASSWORD`, `EVAL_ENABLED`, `RUN_WORKER`, `BATCHING`, `OFFER_TTL_SECONDS`, `LLM_API_KEY`,
`LLM_BASE_URL`, `LLM_MODEL` (any OpenAI-compatible API; default Groq).
