"""Room-scoped Matrix peer turn budgets and durable ingress retention."""
from __future__ import annotations

import hashlib
import time

from gateway.session_identity import identity_of

from hermes_constants import get_hermes_home

from .peer_buffer import MatrixPeerBuffer, PeerBufferConfig


class MatrixPeerAdmission:
    def __init__(self, extra: dict, *, require_mention: bool):
        raw_ids = extra.get("peer_agent_ids") or []
        values = raw_ids if isinstance(raw_ids, list) else str(raw_ids).split(",")
        self.peer_ids = {str(value).strip() for value in values if str(value).strip()}
        try:
            limit = int(extra.get("peer_reply_budget_per_human_message", 0))
        except (TypeError, ValueError, OverflowError):
            limit = 0
        self.limit = max(0, limit)
        self.require_mention = require_mention
        self.remaining: dict[str, int] = {}
        buffer_config = PeerBufferConfig.from_mapping(extra.get("peer_message_buffer"))
        self.buffer = MatrixPeerBuffer(
            get_hermes_home() / "matrix_peer_messages.sqlite3", buffer_config)

    def room_partition(self, source):
        # Receiver-owned DB; split the room by its pinned execution home, including thread- and
        # sender-based routes. Old unscoped rooms stay retained, never silently reassigned.
        identity = identity_of(source)
        if identity is None or identity.runtime_home is None:
            return None
        return self.partition_key(source.chat_id, identity.runtime_home)

    @staticmethod
    def partition_key(room, home):
        return str(room) + "|runtime:" + hashlib.sha256(str(home.resolve()).encode()).hexdigest()

    def admit(self, source, *, check_authorized, blocked, is_mentioned, body, event_ts) -> bool:
        """Authorize before retaining, spending, or opening a new budget on this receiver."""
        if not self.peer_ids:
            return not blocked
        sender, room_id = source.user_id, source.chat_id
        is_peer = sender in self.peer_ids
        if not is_peer and (blocked or source.is_bot):
            return not blocked
        authorized = check_authorized(sender, source.chat_type, room_id, source=source) is True
        if not is_peer:
            if authorized:
                self.remaining[room_id] = self.limit
            return True  # normal human admission stays with the gateway
        if not authorized:
            return False
        remaining = self.remaining.get(room_id, 0)
        if blocked or (self.require_mention and not is_mentioned) or remaining <= 0:
            partition = self.room_partition(source)
            self.buffer.add(room_id=partition or room_id, event_id=source.message_id, sender=sender,
                            body=body, timestamp=event_ts or time.time())
            return False
        self.remaining[room_id] = remaining - 1
        return True
