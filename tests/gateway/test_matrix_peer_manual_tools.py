import json

from hermes_cli.plugins import discover_plugins
from model_tools import get_tool_definitions, handle_function_call
from persistence_assembly import open_persistence, profile_scope
from plugins.platforms.matrix.peer_buffer import MatrixPeerBuffer, PeerBufferConfig
from plugins.platforms.matrix.peer_turn import run_retained_turn
from tests.fixtures.storage_seed import seed_session, seed_messages


READ = "matrix_read_peer_messages"
ACK = "matrix_ack_peer_messages"


def dispatch(name, **args):
    return json.loads(handle_function_call("tool_call", {"calls":[{"name":name, "arguments":args}]},
                                           enabled_toolsets=["hermes-matrix"]))


def test_registered_manual_tools_reopen_rotate_page_and_isolate(tmp_path, monkeypatch):
    home = tmp_path / "runtime"
    monkeypatch.setenv("HERMES_HOME", str(home))
    discover_plugins(force=True)
    names = {d["function"]["name"] for d in get_tool_definitions(enabled_toolsets=["hermes-matrix"])}
    assert "tool_describe" in names
    schemas = json.loads(handle_function_call("tool_describe", {"names":[READ, ACK]},
                                              enabled_toolsets=["hermes-matrix"]))["tools"]
    assert set(schemas) == {READ, ACK}
    assert schemas[ACK]["parameters"]["required"] == ["batch_id"]
    from plugins.platforms.matrix.tools import peer_tool_scope
    from plugins.platforms.matrix.peer_admission import MatrixPeerAdmission

    path = tmp_path / "receiver" / "peers.db"
    partition = MatrixPeerAdmission.partition_key("!r", home)
    config = PeerBufferConfig(enabled=True)
    buffer = MatrixPeerBuffer(path, config)
    scope = profile_scope(home=home)
    with open_persistence(scope, eager=True) as db:
        seed_session(db, "first", "matrix")
        for i in range(22):
            buffer.add(room_id=partition, event_id=f"p{i}", sender="peer", timestamp=i, body=f"peer {i}")
            def commit(text, **kw):
                seed_messages(db, "first", {"role":"user", "content":text, "platform_message_id":f"h{i}",
                                           "display_metadata":kw["persist_user_display_metadata"]})
                return {"completed":True, "final_response":"ok"}
            run_retained_turn(buffer, db, partition, "first", "human", {"persist_user_platform_id":f"h{i}"}, commit)
        oldest = buffer.delivered_batches(room_id=partition, limit=50)[-1]["batch_id"]
    buffer = MatrixPeerBuffer(path, config)
    with open_persistence(scope, eager=True) as db:
        history = db.messages.read_transcript("first")
        buffer.add(room_id=partition, event_id="new", sender="peer", timestamp=25, body="new")
        assert not dispatch(READ)["ok"]
        with peer_tool_scope(buffer, db, "!r", "rotated"):
            first = dispatch(READ)
            assert first.get("ok"), first
            assert len(first["batches"]) == 20 and all(row["batch_id"] != oldest for row in first["batches"])
            assert not dispatch(ACK, batch_id=oldest)["ok"]
            with peer_tool_scope(buffer, db, "!another", "rotated"):
                assert not dispatch(READ, batch_id=oldest)["ok"]
                assert not dispatch(ACK, batch_id=oldest)["ok"]
            # A wrong canonical row pointer cannot grant read/ack even for the claiming session.
            with buffer._connect() as conn:
                pointer = conn.execute("SELECT canonical_row_id FROM peer_batches WHERE batch_id=?", (oldest,)).fetchone()[0]
                conn.execute("UPDATE peer_batches SET canonical_row_id=? WHERE batch_id=?", (pointer+1, oldest))
            with peer_tool_scope(buffer, db, "!r", "first"):
                assert not dispatch(READ, batch_id=oldest)["ok"] and not dispatch(ACK, batch_id=oldest)["ok"]
            with buffer._connect() as conn:
                conn.execute("UPDATE peer_batches SET canonical_row_id=? WHERE batch_id=?", (pointer, oldest))
            exact = dispatch(READ, batch_id=oldest)
            assert [m["body"] for m in exact["messages"]] == ["peer 0"]
            second = dispatch(READ, before_batch_id=first["next_before_batch_id"])
            assert len(second["batches"]) == 2 and not second["next_before_batch_id"]
            assert dispatch(ACK, batch_id=oldest)["acknowledged"] == 1
            assert dispatch(ACK, batch_id=oldest)["acknowledged"] == 1
        other = MatrixPeerBuffer(tmp_path / "other-receiver" / "peers.db", config)
        with open_persistence(profile_scope(home=tmp_path / "other-runtime"), eager=True) as other_db:
            for receiver, runtime, room in [(buffer, db, "!other"), (buffer, other_db, "!r"), (other, db, "!r")]:
                with peer_tool_scope(receiver, runtime, room, "rotated"):
                    assert not dispatch(READ)["batches"] and not dispatch(ACK, batch_id=oldest)["ok"]
        with peer_tool_scope(buffer, db, "!r", "unrelated-session"):
            assert not dispatch(ACK, batch_id=oldest)["ok"]
        assert not dispatch(ACK, batch_id=oldest)["ok"]
        assert db.messages.read_transcript("first") == history
        assert [r["event_id"] for r in buffer.pending(partition)["messages"]] == [f"p{i}" for i in range(1,22)] + ["new"]
    # Fresh interpreter: no plugin registrations, in-memory claim or read grant survives.
    import subprocess, sys, textwrap
    child = subprocess.run([sys.executable, "-c", textwrap.dedent("""
        import sys, json
        from pathlib import Path
        from hermes_cli.plugins import discover_plugins
        from model_tools import handle_function_call
        from plugins.platforms.matrix.tools import peer_tool_scope
        from plugins.platforms.matrix.peer_buffer import MatrixPeerBuffer, PeerBufferConfig
        from persistence_assembly import open_persistence, profile_scope
        path, home, batch = sys.argv[1:]
        discover_plugins(force=True)
        buffer = MatrixPeerBuffer(Path(path), PeerBufferConfig(enabled=True))
        with open_persistence(profile_scope(home=Path(home)), eager=True) as db:
            with peer_tool_scope(buffer, db, "!r", "rotated"):
                result = handle_function_call("matrix_ack_peer_messages", {"batch_id":batch})
                assert json.loads(result)["acknowledged"] == 1, result
        """), str(path), str(home), oldest], capture_output=True, timeout=40, check=False)
    assert child.returncode == 0, child.stderr.decode(errors="replace")


def test_native_media_bypasses_text_replay_with_the_same_parts(tmp_path):
    # The adapter calls this seam after preprocessing; it must not flatten native image parts.
    buffer = MatrixPeerBuffer(tmp_path / "receiver" / "peers.db", PeerBufferConfig(enabled=True))
    buffer.add(room_id="!r", event_id="p", sender="peer", timestamp=1, body="retained")
    parts = [{"type":"text", "text":"caption"}, {"type":"image_url", "image_url":{"url":"fixture"}}]
    with open_persistence(profile_scope(home=tmp_path / "runtime"), eager=True) as db:
        def invoke(message, **kw):
            assert message is parts and kw == {"persist_user_platform_id":"m"}
            return {"completed":True, "final_response":"ordinary result"}
        assert run_retained_turn(buffer, db, "!r", "session", parts, {"persist_user_platform_id":"m"}, invoke)["completed"]
    assert buffer.batch_receipt(room_id="!r", batch_id=buffer.prepare_batch("!r")["batch_id"]) is None
