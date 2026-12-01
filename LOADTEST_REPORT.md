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

### Lower-Rate Follow-up Runs (`--interval 5`)

| Command | Connected | Messages Sent / Delivered | Lost | p95 / p99 Delivery (ms) | Errors | Exit Code |
|---|---:|---:|---:|---:|---|---:|
| `--connections 100 --interval 5` | 100 / 100 | 2000 / 2000 | 0 | 1007.4 / 2862.0 | 0 | 0 |
| `--connections 400 --interval 5 --drain 15` | 400 / 400 | 8000 / 7337 | 663 | 31614.6 / 42169.9 | 0 server errors, 0 unexpected closes | 1 |

---

## Controlled Experiment (Fixed Backend `:8001`, `voxbento` Stopped, 3 Runs Each)

### Environment Note
- Stopped all 7 `voxbento-*` Docker containers before running; only `chetzh-db-1` and `chetzh-redis-1` remained active in Docker.
- Top host processes running alongside the test: `Antigravity`, `msedge`, `Code`, `com.docker.backend` / `Docker Desktop`, `language_server`, `dptf_helper`, `OneDrive.Sync.Service`, `explorer`.

### Experiment A: Constant ~20 msg/s Offered, Varying Connections

| Config | Run | Connected | Sent / Delivered (Lost) | p50 (ms) | p95 (ms) | p99 (ms) | Errors | Exit |
|---|---:|---:|---:|---:|---:|---:|---|---:|
| `--connections 20 --interval 1` | 1 | 20 / 20 | 400 / 400 (0) | 33.4 | 66.0 | 75.4 | 0 | 0 |
| `--connections 20 --interval 1` | 2 | 20 / 20 | 400 / 400 (0) | 34.8 | 96.2 | 145.6 | 0 | 0 |
| `--connections 20 --interval 1` | 3 | 20 / 20 | 400 / 400 (0) | 264.5 | 1434.4 | 1792.9 | 0 | 0 |
| `--connections 50 --interval 2.5` | 1 | 50 / 50 | 1000 / 1000 (0) | 79.8 | 3583.4 | 5184.4 | 0 | 0 |
| `--connections 50 --interval 2.5` | 2 | 50 / 50 | 1000 / 1000 (0) | 39.7 | 1524.9 | 2611.8 | 0 | 0 |
| `--connections 50 --interval 2.5` | 3 | 50 / 50 | 1000 / 996 (4) | 4982.9 | 10900.5 | 12214.6 | 0 | 1 |
| `--connections 100 --interval 5` | 1 | 100 / 100 | 2000 / 2000 (0) | 4134.4 | 13086.0 | 18036.8 | 0 | 0 |
| `--connections 100 --interval 5` | 2 | 100 / 100 | 2000 / 2000 (0) | 1019.3 | 4113.6 | 5940.7 | 0 | 0 |
| `--connections 100 --interval 5` | 3 | 100 / 100 | 2000 / 2000 (0) | 19.4 | 67.4 | 276.3 | 0 | 0 |
| `--connections 200 --interval 10` | 1 | 200 / 200 | 4000 / 4000 (0) | 18.6 | 30.3 | 46.1 | 0 | 0 |
| `--connections 200 --interval 10` | 2 | 200 / 200 | 4000 / 4000 (0) | 18.0 | 28.9 | 40.8 | 0 | 0 |
| `--connections 200 --interval 10` | 3 | 200 / 200 | 4000 / 4000 (0) | 17.7 | 29.0 | 41.4 | 0 | 0 |

### Experiment B: Constant 100 Connections, Varying Rate

| Config | Run | Connected | Sent / Delivered (Lost) | p50 (ms) | p95 (ms) | p99 (ms) | Errors | Exit |
|---|---:|---:|---:|---:|---:|---:|---|---:|
| `--connections 100 --interval 10` (~10 msg/s) | 1 | 100 / 100 | 2000 / 2000 (0) | 21.5 | 36.3 | 59.1 | 0 | 0 |
| `--connections 100 --interval 10` (~10 msg/s) | 2 | 100 / 100 | 2000 / 2000 (0) | 25.4 | 44.0 | 67.6 | 0 | 0 |
| `--connections 100 --interval 10` (~10 msg/s) | 3 | 100 / 100 | 2000 / 2000 (0) | 26.4 | 42.2 | 56.7 | 0 | 0 |
| `--connections 100 --interval 5` (~20 msg/s) | 1 | 100 / 100 | 2000 / 2000 (0) | 4134.4 | 13086.0 | 18036.8 | 0 | 0 |
| `--connections 100 --interval 5` (~20 msg/s) | 2 | 100 / 100 | 2000 / 2000 (0) | 1019.3 | 4113.6 | 5940.7 | 0 | 0 |
| `--connections 100 --interval 5` (~20 msg/s) | 3 | 100 / 100 | 2000 / 2000 (0) | 19.4 | 67.4 | 276.3 | 0 | 0 |
| `--connections 100 --interval 2.5` (~40 msg/s) | 1 | 100 / 100 | 2000 / 2000 (0) | 146.3 | 2484.8 | 3599.0 | 0 | 0 |
| `--connections 100 --interval 2.5` (~40 msg/s) | 2 | 100 / 100 | 2000 / 2000 (0) | 22.1 | 73.2 | 171.6 | 0 | 0 |
| `--connections 100 --interval 2.5` (~40 msg/s) | 3 | 100 / 100 | 2000 / 2000 (0) | 22.7 | 246.3 | 631.6 | 0 | 0 |

### Mid-Run Profiling (`--connections 100 --interval 10`, 10s sample)
- `uvicorn` (`PID=23828`): **18.1% of 1 core** (`2.3%` across 8 logical cores; `1.81s` CPU in 10s).
- `load_test.py` (`PID=22100`): **1.9% of 1 core** (`0.2%` across 8 logical cores; `0.19s` CPU in 10s).
- `pg_stat_activity` (`datname = 'chat'`): `active: 1` (the `psql` query itself), `idle: 20` (`wait_event_type = Client`, `wait_event = ClientRead`).

---

## Investigation of latency variance

- **Mock-server control (`scripts/mock_server.py`, `:8002`, 6 runs of `100@5`):** All 6 runs were clean and flat (`p95 2.6–3.7 ms`, `p99 3.4–5.8 ms`, 0 lost).
- **Instrumented real backend (`:8001`, 6 runs of `100@5`):** One bad run (Run 4, `p95 2831.6 ms`) logged `593` slow `db.commit()` calls (>200 ms) up to `5431.9 ms` (5.4 s), alongside `41` slow Redis publishes (max `1250.6 ms`) and `22` event-loop lag events (max `1059.0 ms`). The other 5 runs had `0–33` slow `db.commit()` calls (max `393.7 ms`).
- **Postgres server-side logging (`log_checkpoints = on`, `log_min_duration_statement = 200`, 20 runs total):** Postgres logged **no** SQL statement over `200 ms` across all 20 runs (10 baseline + 10 `synchronous_commit = off`).
- **`synchronous_commit = off` diagnostic (10 runs of `100@5`):** Did not eliminate the spikes — 5 of 10 runs still spiked (`547.5 ms`, `370.8 ms`, `2677.1 ms`, `6706.1 ms`, `1436.5 ms` p95), vs. 1 of 10 runs (`990.6 ms` p95) in the 10-run baseline.
- **Conclusion:** The stalls sit outside Postgres query execution and WAL flush; the exact cause is not isolated, with the Windows/Docker Desktop host environment suspected.

### `127.0.0.1` vs `localhost` Quick Test (`.env` `DATABASE_URL` and `REDIS_URL` set to `127.0.0.1`, 10 runs of `100@5`)

| Run | p50 Delivery (ms) | p95 Delivery (ms) | p99 Delivery (ms) | Lost | Exit |
|---:|---:|---:|---:|---:|---:|
| 1 | 35.8 | 89.2 | 272.1 | 0 | 0 |
| 2 | 50.0 | 1108.7 | 1860.0 | 0 | 0 |
| 3 | 79.8 | 1367.8 | 2569.2 | 0 | 0 |
| 4 | 33.9 | 59.7 | 87.0 | 0 | 0 |
| 5 | 30.6 | 135.6 | 449.1 | 0 | 0 |
| 6 | 30.9 | 213.4 | 1394.8 | 0 | 0 |
| 7 | 30.2 | 55.5 | 128.0 | 0 | 0 |
| 8 | 29.6 | 57.4 | 91.8 | 0 | 0 |
| 9 | 27.9 | 39.2 | 45.0 | 0 | 0 |
| 10 | 28.1 | 44.7 | 59.0 | 0 | 0 |

Changing `localhost` to `127.0.0.1` did not eliminate the latency spikes (2 of 10 runs still exceeded `1100 ms` p95).

---

## Tests
- `python -m pytest tests/ -v`: **8 passed** (7 existing tests + `test_ws_pool_regression`).
- `test_ws_pool_regression` uses a temporary file-backed SQLite database (`tmp_path`) with `AsyncAdaptedQueuePool(pool_size=2, max_overflow=0, pool_timeout=3)` and opens 6 concurrent WebSocket connections held simultaneously behind a `threading.Barrier(6)`, verifying all 6 are accepted.

