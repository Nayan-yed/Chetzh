"""
Stand-in for the chat API, used ONLY to check that load_test.py's connection,
latency and receipt accounting works. It mimics the endpoints and frame shapes
of the real backend (including the 30-frames-per-5s per-user rate limit) but
has no database, Redis or auth, so its latency numbers mean nothing.
"""

import json
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Header, Query, WebSocket, WebSocketDisconnect

app = FastAPI()
users_by_name: dict[str, dict] = {}
users_by_id: dict[str, dict] = {}
room_members: dict[str, set[str]] = {}
sockets: dict[str, dict[str, WebSocket]] = defaultdict(dict)
frames: dict[str, list[float]] = defaultdict(list)

RATE_LIMIT, RATE_WINDOW = 30, 5


def user_from_header(authorization: str | None) -> dict:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(401, "no token")
    user = users_by_id.get(authorization[7:])
    if not user:
        raise HTTPException(401, "bad token")
    return user


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.post("/auth/register", status_code=201)
async def register(body: dict):
    if body["username"] in users_by_name:
        raise HTTPException(409, "Username already taken")
    user = {"id": str(uuid.uuid4()), "username": body["username"], "password": body["password"]}
    users_by_name[user["username"]] = user
    users_by_id[user["id"]] = user
    return user


@app.post("/auth/login")
async def login(body: dict):
    user = users_by_name.get(body["username"])
    if not user or user["password"] != body["password"]:
        raise HTTPException(401, "Incorrect username or password")
    return {"access_token": user["id"], "token_type": "bearer"}  # token == user id in this mock


@app.get("/auth/me")
async def me(authorization: str | None = Header(default=None)):
    return user_from_header(authorization)


@app.post("/rooms", status_code=201)
async def create_room(body: dict, authorization: str | None = Header(default=None)):
    creator = user_from_header(authorization)
    room_id = str(uuid.uuid4())
    room_members[room_id] = set(body["member_ids"]) | {creator["id"]}
    return {"id": room_id}


async def broadcast(room_id: str, payload: dict):
    text = json.dumps(payload)
    for ws in list(sockets[room_id].values()):
        await ws.send_text(text)


@app.websocket("/ws/{room_id}")
async def ws_endpoint(websocket: WebSocket, room_id: str, token: str = Query(...)):
    user = users_by_id.get(token)
    if not user or user["id"] not in room_members.get(room_id, set()):
        await websocket.close(code=1008)
        return
    await websocket.accept()
    sockets[room_id][user["id"]] = websocket
    try:
        while True:
            data = json.loads(await websocket.receive_text())
            now = time.monotonic()
            window = [t for t in frames[user["id"]] if now - t < RATE_WINDOW]
            window.append(now)
            frames[user["id"]] = window
            if len(window) > RATE_LIMIT:
                await websocket.send_text(json.dumps({"type": "error", "detail": "Rate limit exceeded - slow down"}))
                continue
            if data["type"] == "chat":
                await broadcast(
                    room_id,
                    {
                        "type": "chat",
                        "message": {
                            "id": str(uuid.uuid4()),
                            "room_id": room_id,
                            "sender_id": user["id"],
                            "content": data["content"],
                            "status": "sent",
                            "created_at": datetime.now(timezone.utc).isoformat(),
                        },
                    },
                )
            elif data["type"] == "ack":
                await broadcast(room_id, {"type": "status_update", "message_id": data["message_id"], "status": data["status"]})
    except WebSocketDisconnect:
        pass
    finally:
        sockets[room_id].pop(user["id"], None)
