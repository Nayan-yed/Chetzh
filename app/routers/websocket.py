import uuid

from fastapi import APIRouter, Depends, WebSocket, WebSocketDisconnect
from pydantic import ValidationError

from app.auth.dependencies import get_current_user_ws
from app.crud.message import update_message_status
from app.crud.room import is_room_member
from app.database import AsyncSessionLocal
from app.models.user import User
from app.schemas.message import (
    WSError,
    WSIncomingAck,
    WSIncomingChat,
    WSIncomingTyping,
    WSOutgoingPresence,
    WSOutgoingStatusUpdate,
    WSOutgoingTyping,
)
from app.services.connection_manager import manager
from app.services.message_service import send_chat_message
from app.services.pubsub import get_online_user_ids, mark_offline, mark_online, publish_to_room
from app.services.rate_limiter import check_rate_limit

router = APIRouter()


@router.websocket("/ws/{room_id}")
async def chat_websocket(
    websocket: WebSocket,
    room_id: uuid.UUID,
    current_user: User = Depends(get_current_user_ws),
):
    # Room-membership check in a short-lived session - closed before we accept.
    async with AsyncSessionLocal() as db:
        allowed = await is_room_member(db, room_id, current_user.id)
    if not allowed:
        await websocket.close(code=4403, reason="Not a member of this room")
        return

    await manager.connect(room_id, current_user.id, websocket)

    already_online = await get_online_user_ids(room_id)
    for uid in already_online:
        await websocket.send_text(
            WSOutgoingPresence(user_id=uuid.UUID(uid), status="online").model_dump_json()
        )

    await mark_online(room_id, current_user.id)
    await publish_to_room(
        room_id,
        WSOutgoingPresence(user_id=current_user.id, status="online").model_dump_json(),
    )

    try:
        while True:
            raw = await websocket.receive_text()
            await _handle_incoming(raw, room_id=room_id, user=current_user, websocket=websocket)

    except WebSocketDisconnect:
        pass
    finally:
        manager.disconnect(room_id, current_user.id)
        await mark_offline(room_id, current_user.id)
        await publish_to_room(
            room_id,
            WSOutgoingPresence(user_id=current_user.id, status="offline").model_dump_json(),
        )


async def _handle_incoming(raw: str, *, room_id: uuid.UUID, user: User, websocket: WebSocket) -> None:
    """
    Parse and dispatch one incoming WebSocket frame. Every payload is a JSON
    object with a "type" field - we peek at it before validating against the
    specific schema so an unknown/malformed type gets a clean error back
    instead of the connection just dying.

    No DB session is held across the receive_text() await above: each frame
    that needs the database opens its own short-lived session and commits
    before publishing to Redis.
    """
    import json

    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        await websocket.send_text(WSError(detail="Malformed JSON").model_dump_json())
        return

    if not await check_rate_limit(user.id):
        await websocket.send_text(
            WSError(detail="Rate limit exceeded - slow down").model_dump_json()
        )
        return

    msg_type = data.get("type")

    if msg_type == "chat":
        try:
            incoming = WSIncomingChat.model_validate(data)
        except ValidationError:
            await websocket.send_text(WSError(detail="Invalid chat payload").model_dump_json())
            return
        # Open a fresh session per frame; commit inside; then publish to Redis.
        async with AsyncSessionLocal() as db:
            await send_chat_message(db, room_id=room_id, sender_id=user.id, content=incoming.content)
        # publish_to_room is called inside send_chat_message, after the commit in create_message.

    elif msg_type == "typing":
        # Typing indicators are Redis-only; no DB session opened.
        try:
            incoming = WSIncomingTyping.model_validate(data)
        except ValidationError:
            await websocket.send_text(WSError(detail="Invalid typing payload").model_dump_json())
            return
        outgoing = WSOutgoingTyping(user_id=user.id, is_typing=incoming.is_typing)
        await publish_to_room(room_id, outgoing.model_dump_json())

    elif msg_type == "ack":
        try:
            incoming = WSIncomingAck.model_validate(data)
        except ValidationError:
            await websocket.send_text(WSError(detail="Invalid ack payload").model_dump_json())
            return
        # Short-lived session; commit happens inside update_message_status.
        async with AsyncSessionLocal() as db:
            updated = await update_message_status(db, incoming.message_id, incoming.status)
        if updated is not None:
            outgoing = WSOutgoingStatusUpdate(message_id=updated.id, status=updated.status)
            await publish_to_room(room_id, outgoing.model_dump_json())

    else:
        await websocket.send_text(WSError(detail=f"Unknown message type: {msg_type}").model_dump_json())
