"""
Regression test: more WebSocket connections than a small pool allows should all
be accepted after the fix (no long-lived sessions held across the socket lifetime).

Uses a temporary file-backed SQLite database (via tmp_path) so SQLAlchemy's
AsyncAdaptedQueuePool can enforce pool_size=2, max_overflow=0 across multiple
concurrent connections (SQLite :memory: uses StaticPool by default and ignores
pool_size).
"""
import threading
import uuid

import fakeredis.aioredis
import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool
from starlette.testclient import TestClient

import app.auth.dependencies as dep_module
import app.routers.websocket as ws_module
import app.services.pubsub as pubsub_module
import app.services.rate_limiter as rl_module
from app.database import Base, get_db
from app.main import app


@pytest.mark.asyncio
async def test_ws_pool_regression(tmp_path, monkeypatch):
    """
    Configure the test engine with pool_size=2, max_overflow=0 and open 6
    concurrent WebSocket connections (3 pairs). With the old code, the 3rd
    connection would hang on pool checkout. With the fix, all 6 are accepted
    because sessions are released before entering the receive loop.
    """
    db_file = tmp_path / "ws_pool_test.db"
    engine = create_async_engine(
        f"sqlite+aiosqlite:///{db_file}",
        connect_args={"check_same_thread": False},
        poolclass=AsyncAdaptedQueuePool,
        pool_size=2,
        max_overflow=0,
        pool_timeout=3,
    )
    TestSessionLocal = async_sessionmaker(bind=engine, expire_on_commit=False)

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async def override_get_db():
        async with TestSessionLocal() as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db
    monkeypatch.setattr(dep_module, "AsyncSessionLocal", TestSessionLocal)
    monkeypatch.setattr(ws_module, "AsyncSessionLocal", TestSessionLocal)

    fake_redis = fakeredis.aioredis.FakeRedis(decode_responses=True)
    monkeypatch.setattr(rl_module, "redis_client", fake_redis)
    monkeypatch.setattr(pubsub_module, "redis_client", fake_redis)

    N_PAIRS = 3  # 6 concurrent connections > pool_size(2) + max_overflow(0) = 2

    try:
        with TestClient(app, raise_server_exceptions=True) as tc:
            users = []
            for i in range(N_PAIRS * 2):
                uname = f"wspool_{i}_{uuid.uuid4().hex[:6]}"
                reg = tc.post(
                    "/auth/register",
                    json={"username": uname, "email": f"{uname}@example.com", "password": "hunter2"},
                )
                assert reg.status_code == 201, reg.text
                login = tc.post("/auth/login", json={"username": uname, "password": "hunter2"})
                assert login.status_code == 200, login.text
                users.append({"id": reg.json()["id"], "token": login.json()["access_token"]})

            rooms = []
            for p in range(N_PAIRS):
                a, b = users[2 * p], users[2 * p + 1]
                resp = tc.post(
                    "/rooms",
                    json={"name": None, "is_group": False, "member_ids": [b["id"]]},
                    headers={"Authorization": f"Bearer {a['token']}"},
                )
                assert resp.status_code == 201, resp.text
                rooms.append(resp.json()["id"])

            # Hold all 6 WebSockets open simultaneously before closing any.
            barrier = threading.Barrier(N_PAIRS * 2, timeout=10)
            accepted = []
            errors = []
            lock = threading.Lock()

            def _connect_and_hold(user, room_id):
                url = f"/ws/{room_id}?token={user['token']}"
                try:
                    with tc.websocket_connect(url) as ws:
                        with lock:
                            accepted.append(1)
                        barrier.wait()
                        ws.send_json({"type": "typing", "is_typing": True})
                except Exception as exc:
                    with lock:
                        errors.append(f"{type(exc).__name__}: {exc}")

            threads = [
                threading.Thread(target=_connect_and_hold, args=(users[2 * p + idx], rooms[p]), daemon=True)
                for p in range(N_PAIRS)
                for idx in range(2)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=15)

            assert not errors, f"WebSocket connection errors (pool exhaustion?): {errors}"
            assert len(accepted) == N_PAIRS * 2
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()
