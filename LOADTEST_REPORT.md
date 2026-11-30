# Chetzh WebSocket Load Test Report

## Environment
- OS: Windows (PowerShell), Python 3.12.10 (`.venv`)
- Backend: single `uvicorn app.main:app --port 8001` worker (port 8000 was occupied by another local service)
- Database: PostgreSQL 16 (`chetzh-db-1`, mapped on host port `5433`, SQLAlchemy `pool_size=20, max_overflow=10`)
- Cache / PubSub: Redis 7 (`chetzh-redis-1`, port `6379`)

---

## Baseline (Before Fix)

| Connections | Connected | Messages Sent / Delivered | p95 Delivery (ms) | p95 Read Receipt (ms) | Errors / Connect Failures |
|---:|---:|---:|---:|---:|---|
| 20 | 20 / 20 | 400 / 400 (0 lost) | 30.8 | 58.8 | 0 |
| 100 | 30 / 100 | 600 / 600 (0 lost) | 30.1 | 63.7 | 70x `InvalidMessage: did not receive a valid HTTP response` |
| 400 (30 msg) | 30 / 400 | 900 / 900 (0 lost) | 26.9 | 54.3 | 370x `InvalidMessage: did not receive a valid HTTP response` |

### Hypothesis Verification
**Hypothesis confirmed.**
- Both the 100-connection and 400-connection baseline runs capped out at **30 / N** connected sockets, matching `pool_size=20 + max_overflow=10 = 30`.
- Uvicorn logged `QueuePool limit of size 20 overflow 10 reached, connection timed out, timeout 30.00`, causing the remaining 70 (at 100) and 370 (at 400) WebSocket handshakes to fail with `InvalidMessage: did not receive a valid HTTP response`.
- `pg_stat_activity` on `chetzh-db-1` (`datname = 'chat'`) showed `idle: 20, active: 1` (the persistent pool of 20 connections kept open by SQLAlchemy).

---

## After (After Fix)

| Connections | Connected | Messages Sent / Delivered | p95 Delivery (ms) | p95 Read Receipt (ms) | Errors / Connect Failures |
|---:|---:|---:|---:|---:|---|
| 20 | 20 / 20 | 400 / 400 (0 lost) | 48.3 | 92.1 | 0 (clean, exit 0) |
| 100 | 100 / 100 | 2000 / 2000 (0 lost) | 11281.4 | 17129.0 | 0 (clean, exit 0) |
| 200 | 200 / 200 | 2999 / 4000 (1001 lost) | 17674.9 | 25457.8 | 0 server errors, 0 unexpected closes (drain timeout, exit 1) |
| 400 (run 1) | 400 / 400 | 6361 / 12000 (5639 lost) | 23333.8 | 33140.2 | 0 server errors, 0 unexpected closes (drain timeout, exit 1) |
| 400 (run 2, worst p95) | 400 / 400 | 3298 / 12000 (8702 lost) | 30529.0 | 36539.9 | 0 server errors, 0 unexpected closes (drain timeout, exit 1) |
| 400 (run 3) | 400 / 400 | 3340 / 12000 (8660 lost) | 29730.2 | 36224.1 | 0 server errors, 0 unexpected closes (drain timeout, exit 1) |

### Before / After Summary

| Connections | Before: connected / p95 delivery / errors | After: connected / p95 delivery / errors |
|---|---|---|
| 20 | 20/20 / 30.8 ms / 0 errors | 20/20 / 48.3 ms / 0 errors |
| 100 | 30/100 / 30.1 ms / 70 connect failures (`QueuePool` exhausted) | 100/100 / 11281.4 ms / 0 errors (clean) |
| 400 (30 msg) | 30/400 / 26.9 ms / 370 connect failures (`QueuePool` exhausted) | 400/400 / 30529.0 ms (worst of 3) / 0 server/connect errors (8702 not drained in 10s; single-worker throughput ~110–212 msg/s) |

### Postgres Connection Count & Bottleneck Notes
- During the 400-connection run, `pg_stat_activity` on `chetzh-db-1` (`datname = 'chat'`) remained at **21 connections** (`active: 1, idle: 20`) instead of climbing with the 400 open WebSocket connections.
- All 400 WebSockets connected cleanly in 3.9–11.2s with 0 server error frames and 0 unexpected disconnects.
- At 200 and 400 connections (`--interval 1.0`, which offers 200–400 chat/s plus 200–400 read-ack/s = 400–800 DB writes/s), a single `uvicorn` worker on this machine saturated at ~110–212 delivered msg/s, so not all messages drained within the 10s `--drain` window.
- Highest clean level at `--interval 1.0`: **100 concurrent WebSocket connections** (exit code 0).

---

## Tests
- `python -m pytest tests/ -v`: **8 passed** (7 existing tests + `test_ws_pool_regression`).
- `test_ws_pool_regression` uses a temporary file-backed SQLite database (`tmp_path`) with `AsyncAdaptedQueuePool(pool_size=2, max_overflow=0, pool_timeout=3)` and opens 6 concurrent WebSocket connections held simultaneously behind a `threading.Barrier(6)`, verifying all 6 are accepted.

