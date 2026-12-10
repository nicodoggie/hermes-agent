"""Retained Matrix tools. Only the receiving adapter can bind a live room capability."""
from contextlib import contextmanager
from gateway.session_context import _MATRIX_PEER_TOOL_SCOPE as _active
from dataclasses import dataclass
import json
from typing import Any

from plugins.platforms.matrix.peer_admission import MatrixPeerAdmission
from plugins.platforms.matrix.peer_turn import _receipt


@dataclass
class _Scope:
    buffer: Any
    db: Any
    room: str
    partition: str
    session: str
    active: bool = True


@contextmanager
def peer_tool_scope(buffer, db, room, session):
    scope = _Scope(buffer, db, room, MatrixPeerAdmission.partition_key(room, db.scope.profile_dir), session)
    token = _active.set(scope)
    try:
        yield
    finally:
        scope.active = False  # also revoke copies inherited by asynchronous jobs
        _active.reset(token)


def _perform(args, *, ack):
    scope = _active.get()
    if not scope or not scope.active or not scope.session or not scope.buffer.config.enabled:
        raise ValueError("An active Matrix room turn with peer buffering is required")
    if (not isinstance(args, dict) or args.keys() - ({"batch_id"} if ack else {"batch_id", "before_batch_id"})
            or any(not isinstance(v, str) or not v or len(v)>128 for v in args.values()) or len(args)>1):
        raise ValueError("Invalid batch arguments")
    buffer, partition = scope.buffer, scope.partition
    key = args.get("batch_id")
    if ack and not key:
        raise ValueError("batch_id is required")
    if not key and not ack:
        candidates = buffer.delivered_batches(room_id=partition, limit=21, before_batch_id=args.get("before_batch_id"))
        return dict(batches=[{k:b[k] for k in ("batch_id", "event_count", "omitted_count")} for b in candidates[:20]],
                    next_before_batch_id=candidates[19]["batch_id"] if len(candidates)>20 else None)
    with buffer._connect() as conn:
        claim = conn.execute("SELECT * FROM peer_batches WHERE room_id=? AND batch_id=? AND claimed=1",
                             (partition, key)).fetchone()
    if not claim or claim["runtime_scope"] != scope.db.scope.hermes_home_key or not claim["receipt_nonce"]:
        raise ValueError("Unknown or unverified Matrix peer batch")
    proof = _receipt(scope.db, claim)
    if not proof or (claim["canonical_row_id"] is not None and
                     proof != (claim["canonical_session"], claim["canonical_row_id"])):
        raise ValueError("Unverified Matrix peer batch")
    if ack:
        count = buffer.acknowledge_batch(room_id=partition, batch_id=key, session_key=scope.session,
                                         receipt_nonce=claim["receipt_nonce"], canonical_row=proof)
        return dict(acknowledged=count, batch_id=key)
    batch = buffer.read_delivered_batch(room_id=partition, batch_id=key, session_key=scope.session)
    if batch is None:
        raise ValueError("Unknown or undelivered Matrix peer batch")
    return batch


def _dispatch(args, ack):
    try:
        result = _perform(args, ack=ack)
        return json.dumps({"ok": True, "room_id": _active.get().room, **result}, ensure_ascii=False)
    except ValueError as exc:
        return json.dumps({"ok":False, "error":str(exc)})


def _read_peer_messages(args, **kwargs):
    return _dispatch(args, False)


def _ack_peer_messages(args, **kwargs):
    return _dispatch(args, True)


def register_tools(ctx) -> None:
    ctx.register_tool(
        name="matrix_read_peer_messages",
        toolset="hermes-matrix",
        schema={
            "name": "matrix_read_peer_messages",
            "description": "List up to 20 delivered batches of quoted peer data in this room, or read an exact batch_id.",
            "parameters": {
                "type": "object", "additionalProperties": False,
                "properties": {
                    "batch_id": {"type": "string"},
                    "before_batch_id": {
                        "type": "string",
                        "description": "Continue discovery before the prior page's last batch ID.",
                    },
                },
            },
        },
        handler=_read_peer_messages,
        description="Read exact retained Matrix peer messages for the current room.",
        emoji="📖",
    )
    ctx.register_tool(
        name="matrix_ack_peer_messages",
        toolset="hermes-matrix",
        schema={
            "name": "matrix_ack_peer_messages",
            "description": "Acknowledge only this exact peer batch. After a session change, read it first. Repeats are safe.",
            "parameters": {
                "type": "object", "additionalProperties": False,
                "properties": {"batch_id": {"type": "string"}},
                "required": ["batch_id"],
            },
        },
        handler=_ack_peer_messages,
        description="Acknowledge exact retained Matrix peer messages for the current room.",
        emoji="📥",
    )
