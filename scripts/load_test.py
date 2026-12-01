#!/usr/bin/env python3
"""
Load test for the realtime chat backend.

Opens N concurrent WebSocket connections (paired into 1:1 rooms), has every
connection send timed chat messages, and reports:

  * how many connections the server actually held open
  * delivery latency: sender writes the frame -> receiver's socket gets it
    (this covers FastAPI, the Postgres insert, the Redis publish and the
    Redis -> listener -> socket forward)
  * read-receipt latency: sender writes the frame -> sender sees the
    "read" status_update that the receiver's ack triggered
  * dropped messages, server error frames (e.g. rate limiting) and
    unexpected disconnects

Each client behaves like the real frontend: it acks every message it
receives with a "read" ack, which is also a frame the server must process
and rate-limit.

Usage (from the project root, venv active):

    python scripts/load_test.py                          # 100 connections
    python scripts/load_test.py --connections 400 --messages 30
    python scripts/load_test.py --http http://127.0.0.1:8080   # via nginx

Needs `websockets` and `httpx`, both already installed through
requirements.txt (uvicorn[standard] pulls in websockets).

Test users are named loadtest_0000, loadtest_0001, ... and are reused
between runs (tokens are cached in loadtest_cache.json for 20 hours;
pass --fresh to rebuild).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

import httpx
import websockets

PASSWORD = "loadtest-pw-123"
CACHE_MAX_AGE_SECONDS = 20 * 3600  # JWTs last 24h by default; stay well inside that
MSG_PREFIX = "LT:"


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #


def percentile(values: list[float], p: float) -> float:
    if not values:
        return float("nan")
    ordered = sorted(values)
    rank = (len(ordered) - 1) * p / 100
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (rank - lo)


def parse_sent_ns(content: str) -> int | None:
    """Messages carry their own send timestamp: 'LT:<perf_counter_ns>:<seq>'."""
    if not content.startswith(MSG_PREFIX):
        return None
    try:
        return int(content.split(":")[1])
    except (IndexError, ValueError):
        return None


def auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


@dataclass
class Stats:
    sent: int = 0
    send_failures: int = 0
    delivered: int = 0
    delivery_ms: list[float] = field(default_factory=list)
    receipt_ms: list[float] = field(default_factory=list)
    errors: Counter = field(default_factory=Counter)
    unexpected_closes: int = 0
    stopping: bool = False


@dataclass
class Client:
    index: int
    user_id: str
    token: str
    room_id: str
    ws: object | None = None
    # message id -> perf_counter_ns at send time, filled when our own message echoes back
    pending_receipts: dict[str, int] = field(default_factory=dict)


# --------------------------------------------------------------------------- #
# setup: users + rooms (REST)
# --------------------------------------------------------------------------- #


async def provision(http: httpx.AsyncClient, args, n_users: int) -> tuple[list[dict], list[str]]:
    cache = Path(args.cache)
    if cache.exists() and not args.fresh:
        try:
            data = json.loads(cache.read_text())
            fresh_enough = time.time() - data["created"] < CACHE_MAX_AGE_SECONDS
            if (
                data["api"] == args.http
                and data["prefix"] == args.prefix
                and fresh_enough
                and len(data["users"]) >= n_users
                and len(data["rooms"]) >= n_users // 2
            ):
                print(f"Reusing {n_users} cached test users and {n_users // 2} rooms ({cache})")
                return data["users"][:n_users], data["rooms"][: n_users // 2]
        except (ValueError, KeyError):
            pass  # unreadable cache: just rebuild

    print(f"Creating {n_users} test users and {n_users // 2} rooms (one-time; bcrypt makes this slow)...")
    sem = asyncio.Semaphore(args.setup_concurrency)
    started = time.perf_counter()

    async def make_user(i: int) -> dict:
        username = f"{args.prefix}_{i:04d}"
        async with sem:
            r = await http.post(
                "/auth/register",
                json={"username": username, "email": f"{username}@example.com", "password": PASSWORD},
            )
            if r.status_code not in (201, 409):  # 409 = already exists from an earlier run
                sys.exit(f"Registering {username} failed: {r.status_code} {r.text}")
            r = await http.post("/auth/login", json={"username": username, "password": PASSWORD})
            if r.status_code != 200:
                sys.exit(f"Login for {username} failed: {r.status_code} {r.text}")
            token = r.json()["access_token"]
            me = await http.get("/auth/me", headers=auth(token))
            me.raise_for_status()
            return {"username": username, "id": me.json()["id"], "token": token}

    users = list(await asyncio.gather(*(make_user(i) for i in range(n_users))))

    async def make_room(pair: int) -> str:
        creator, other = users[2 * pair], users[2 * pair + 1]
        async with sem:
            r = await http.post(
                "/rooms",
                json={"name": None, "is_group": False, "member_ids": [other["id"]]},
                headers=auth(creator["token"]),
            )
            r.raise_for_status()
            return r.json()["id"]

    rooms = list(await asyncio.gather(*(make_room(p) for p in range(n_users // 2))))
    print(f"  done in {time.perf_counter() - started:.1f}s")

    cache.write_text(
        json.dumps(
            {"api": args.http, "prefix": args.prefix, "created": time.time(), "users": users, "rooms": rooms}
        )
    )
    return users, rooms


# --------------------------------------------------------------------------- #
# the clients
# --------------------------------------------------------------------------- #


async def open_connection(c: Client, ws_base: str, args, sem: asyncio.Semaphore) -> float | None:
    """Returns connect time in ms, or None if the connection failed."""
    url = f"{ws_base}/ws/{c.room_id}?token={c.token}"
    async with sem:
        started = time.perf_counter()
        try:
            c.ws = await websockets.connect(
                url,
                open_timeout=args.connect_timeout,
                # Don't let the client's own keepalive pings cause disconnects if this
                # process's event loop gets busy. The server's pings are still answered.
                ping_interval=None,
            )
        except Exception as exc:  # noqa: BLE001 - any failure to connect counts as a failure
            _connect_errors[f"{type(exc).__name__}: {exc}"[:120]] += 1
            return None
        return (time.perf_counter() - started) * 1000


_connect_errors: Counter = Counter()


async def read_loop(c: Client, stats: Stats) -> None:
    try:
        async for raw in c.ws:  # type: ignore[union-attr]
            now = time.perf_counter_ns()
            frame = json.loads(raw)
            kind = frame.get("type")

            if kind == "chat":
                msg = frame["message"]
                sent_ns = parse_sent_ns(msg["content"])
                if msg["sender_id"] == c.user_id:
                    # Echo of our own message: remember when we sent it, so we can
                    # time the read receipt when it comes back.
                    if sent_ns is not None:
                        c.pending_receipts[msg["id"]] = sent_ns
                else:
                    if sent_ns is not None:
                        stats.delivered += 1
                        stats.delivery_ms.append((now - sent_ns) / 1e6)
                    # Behave like the real frontend: ack every incoming message as read.
                    await c.ws.send(  # type: ignore[union-attr]
                        json.dumps({"type": "ack", "message_id": msg["id"], "status": "read"})
                    )

            elif kind == "status_update":
                if frame.get("status") == "read":
                    sent_ns = c.pending_receipts.pop(frame["message_id"], None)
                    if sent_ns is not None:
                        stats.receipt_ms.append((now - sent_ns) / 1e6)

            elif kind == "error":
                stats.errors[frame.get("detail", "unknown error")] += 1
            # "presence" and "typing" frames are ignored
    except websockets.ConnectionClosed:
        pass
    finally:
        if not stats.stopping:
            stats.unexpected_closes += 1


async def send_loop(c: Client, args, stats: Stats) -> None:
    # Random start offset so 400 clients don't all fire in the same millisecond;
    # real users aren't synchronised.
    await asyncio.sleep(random.uniform(0, args.interval))
    start = time.perf_counter()
    for seq in range(args.messages):
        content = f"{MSG_PREFIX}{time.perf_counter_ns()}:{seq}"
        try:
            await c.ws.send(json.dumps({"type": "chat", "content": content}))  # type: ignore[union-attr]
            stats.sent += 1
        except websockets.ConnectionClosed:
            stats.send_failures += 1
            return
        # fixed-rate schedule (not "sleep interval after each send") so slowness doesn't
        # silently lower the offered load
        if seq == args.messages - 1:
            break  # no trailing sleep, so the measured send window isn't padded
        delay = start + (seq + 1) * args.interval - time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)


# --------------------------------------------------------------------------- #
# run + report
# --------------------------------------------------------------------------- #


async def run(args) -> int:
    n_conn = args.connections - (args.connections % 2)
    if n_conn < 2:
        sys.exit("--connections must be at least 2")
    http_base = args.http.rstrip("/")
    args.http = http_base
    ws_base = "ws" + http_base[len("http"):]  # http -> ws, https -> wss

    frames_per_window = 2 * args.rate_window / args.interval  # one chat + one ack per interval
    if frames_per_window > 0.9 * args.rate_limit:
        print(
            f"WARNING: each user will send ~{frames_per_window:.0f} frames per {args.rate_window}s "
            f"(chat + read-ack) against a rate limit of {args.rate_limit}. Expect rate-limit errors; "
            f"raise --interval to measure the server rather than the limiter.\n"
        )

    async with httpx.AsyncClient(base_url=http_base, timeout=60) as http:
        try:
            (await http.get("/health")).raise_for_status()
        except Exception as exc:  # noqa: BLE001
            sys.exit(f"Can't reach the backend at {http_base} ({exc}). Is uvicorn running?")
        users, rooms = await provision(http, args, n_conn)

    clients = [Client(i, users[i]["id"], users[i]["token"], rooms[i // 2]) for i in range(n_conn)]
    stats = Stats()

    print(f"\nOpening {n_conn} WebSocket connections ({n_conn // 2} rooms)...")
    sem = asyncio.Semaphore(args.connect_concurrency)
    t0 = time.perf_counter()
    connect_times = await asyncio.gather(*(open_connection(c, ws_base, args, sem) for c in clients))
    connect_seconds = time.perf_counter() - t0
    live = [c for c, t in zip(clients, connect_times) if t is not None]
    connect_ms = [t for t in connect_times if t is not None]
    print(f"  {len(live)}/{n_conn} connected in {connect_seconds:.1f}s")
    if not live:
        sys.exit("No connections succeeded.\n" + "\n".join(f"  {k} (x{v})" for k, v in _connect_errors.items()))

    readers = [asyncio.create_task(read_loop(c, stats)) for c in live]
    await asyncio.sleep(1.0)  # let presence snapshots settle before the timed part

    total_planned = len(live) * args.messages
    print(
        f"Sending {args.messages} messages from each of {len(live)} connections "
        f"(1 every {args.interval}s each, ~{len(live) / args.interval:.0f} msg/s offered, "
        f"{total_planned} total)..."
    )
    send_started = time.perf_counter()
    await asyncio.gather(*(send_loop(c, args, stats) for c in live))
    send_seconds = time.perf_counter() - send_started

    # Wait for stragglers: stop early once every message has been delivered and receipted.
    deadline = time.perf_counter() + args.drain
    while time.perf_counter() < deadline:
        if stats.delivered >= stats.sent and len(stats.receipt_ms) >= stats.sent:
            break
        await asyncio.sleep(0.2)

    stats.stopping = True
    await asyncio.gather(*(c.ws.close() for c in live), return_exceptions=True)  # type: ignore[union-attr]
    await asyncio.gather(*readers, return_exceptions=True)

    return report(args, n_conn, len(live), connect_ms, stats, send_seconds)


def report(args, n_conn: int, connected: int, connect_ms: list[float], stats: Stats, send_seconds: float) -> int:
    def row(label: str, values: list[float]) -> str:
        if not values:
            return f"  {label:<26} no samples"
        return (
            f"  {label:<26} p50 {percentile(values, 50):8.1f} ms   p95 {percentile(values, 95):8.1f} ms   "
            f"p99 {percentile(values, 99):8.1f} ms   max {max(values):8.1f} ms"
        )

    lost = stats.sent - stats.delivered
    delivered_rate = stats.delivered / send_seconds if send_seconds > 0 else 0.0
    clean = (
        connected == n_conn
        and lost == 0
        and stats.send_failures == 0
        and not stats.errors
        and stats.unexpected_closes == 0
    )

    print("\n" + "=" * 78)
    print(f"RESULTS  ({args.http})")
    print("=" * 78)
    print(f"  Connections held open      {connected} / {n_conn}")
    print(row("WebSocket connect time", connect_ms))
    print(f"  Messages sent              {stats.sent}")
    print(f"  Messages delivered         {stats.delivered}   ({lost} lost)")
    print(f"  Sustained throughput       {delivered_rate:.0f} delivered msg/s over {send_seconds:.1f}s")
    print(row("Delivery latency", stats.delivery_ms))
    print(row("Read-receipt latency", stats.receipt_ms))
    print(f"  Server error frames        {sum(stats.errors.values())}")
    for detail, count in stats.errors.most_common():
        print(f"      {count:>6} x {detail}")
    print(f"  Unexpected disconnects     {stats.unexpected_closes}")
    if stats.send_failures:
        print(f"  Sends that failed          {stats.send_failures}")
    for detail, count in _connect_errors.most_common():
        print(f"  Connect failure ({count}x)     {detail}")
    print("=" * 78)

    if clean:
        p95 = percentile(stats.delivery_ms, 95)
        p99 = percentile(stats.delivery_ms, 99)
        print("\nClean run. A resume line you can defend with these numbers:")
        print(
            f'  "Load-tested to {connected} concurrent WebSocket connections at ~{delivered_rate:.0f} '
            f"messages/s with p95 delivery latency of {p95:.0f} ms (p99 {p99:.0f} ms) and zero "
            f'dropped messages on a single uvicorn worker."'
        )
        print(
            "\nBefore quoting: run it 2-3 times and use the worst p95. State the setup "
            "(single worker, client and server on one machine) if asked."
        )
        return 0

    print(
        "\nThis run had failures (see above), so don't quote it as-is. Lower --connections "
        "or raise --interval until a run is clean, and quote the highest CLEAN level. "
        "Where it starts failing is also a good interview answer."
    )
    return 1


def main() -> None:
    p = argparse.ArgumentParser(description="WebSocket load test for the realtime chat backend")
    p.add_argument("--http", default="http://127.0.0.1:8000", help="backend base URL (default: %(default)s)")
    p.add_argument("--connections", type=int, default=100, help="concurrent WebSocket connections, rounded down to even")
    p.add_argument("--messages", type=int, default=20, help="messages each connection sends")
    p.add_argument("--interval", type=float, default=1.0, help="seconds between messages per connection")
    p.add_argument("--drain", type=float, default=10.0, help="max seconds to wait for stragglers after the last send")
    p.add_argument("--prefix", default="loadtest", help="username prefix for test users")
    p.add_argument("--cache", default="loadtest_cache.json", help="where to cache test users/rooms/tokens")
    p.add_argument("--fresh", action="store_true", help="ignore the cache and re-create users and rooms")
    p.add_argument("--setup-concurrency", type=int, default=8, help="parallel REST calls while creating users")
    p.add_argument("--connect-concurrency", type=int, default=50, help="parallel WebSocket handshakes")
    p.add_argument("--connect-timeout", type=float, default=15.0, help="seconds to wait for each handshake")
    p.add_argument("--rate-limit", type=int, default=30, help="backend ws_message_rate_limit (for the warning only)")
    p.add_argument("--rate-window", type=int, default=5, help="backend ws_rate_limit_window_seconds (for the warning only)")
    args = p.parse_args()

    if args.interval <= 0 or args.messages < 1:
        p.error("--interval must be > 0 and --messages >= 1")
    try:
        sys.exit(asyncio.run(run(args)))
    except KeyboardInterrupt:
        sys.exit(130)


if __name__ == "__main__":
    main()
