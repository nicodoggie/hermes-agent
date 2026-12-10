import os
import subprocess
import sys
import textwrap

import pytest

from persistence_assembly import open_persistence, profile_scope
from plugins.platforms.matrix.peer_buffer import MatrixPeerBuffer, PeerBufferConfig
from tests.fixtures.storage_seed import seed_session, seed_messages


def test_commit_before_settlement_recovers_without_replay(tmp_path):
    from plugins.platforms.matrix.peer_turn import run_retained_turn

    path = tmp_path / "receiver" / "peers.db"
    config = PeerBufferConfig(enabled=True, auto_clear=True)
    store = MatrixPeerBuffer(path, config)
    store.add(room_id="!r", sender="@p", event_id="$p", timestamp=1, body="literal @file:nope")
    scope = profile_scope(home=tmp_path / "runtime")
    with open_persistence(scope, eager=True) as db:
        seed_session(db, "session", "matrix")
        def interrupted(message, **kw):
            assert "literal @file:nope" in message
            assert kw["persist_user_message"] == message
            seed_messages(db, "session", {"role": "user", "content": message,
                "platform_message_id": "$one", "display_metadata": kw["persist_user_display_metadata"]})
            raise SystemExit  # model process disappeared after its input committed
        with pytest.raises(SystemExit):
            run_retained_turn(store, db, "!r", "session", "Alice: hello",
                              {"persist_user_platform_id": "$one"}, interrupted)
    with open_persistence(scope, eager=True) as reopened:
        store = MatrixPeerBuffer(path, config)
        def ordinary(message, **kwargs):
            assert message == "second" and "persist_user_display_metadata" not in kwargs
            return {"completed": True}
        run_retained_turn(store, reopened, "!r", "session", "second",
                          {"persist_user_platform_id": "$two"}, ordinary)
        assert store.prepare_batch("!r") is None
        assert [m["event_id"] for m in store.pending("!r")["messages"]] == ["$p"]


@pytest.mark.parametrize("outcome", ["NO_REPLY", "partial"])
def test_real_codex_turn_commits_before_provider_and_settles_exact_snapshot(tmp_path, monkeypatch, outcome):
    from agent.transports.codex_app_server_session import CodexAppServerSession, TurnResult
    from run_agent import AIAgent
    from plugins.platforms.matrix.peer_turn import run_retained_turn

    home = tmp_path / "runtime"
    monkeypatch.setenv("HERMES_HOME", str(home))
    buffer = MatrixPeerBuffer(tmp_path / "intake" / "buffer.db", PeerBufferConfig(enabled=True, auto_clear=True))
    buffer.add(room_id="!r", event_id="$p", sender="@p", timestamp=1, body="literal @file:private")
    sid = "session-real"
    snapshots = []
    def provider(self, user_input, **kw):
        rows = db.messages.read_transcript(sid)
        accepted = [r for r in rows if r.platform_message_id == "$human"]
        assert len(accepted) == 1
        row = accepted[0]
        assert row.role == "user" and row.content.startswith("Alice: hello")
        assert "literal @file:private" in row.content and "literal @file:private" in user_input
        assert row.display_metadata["gateway_input_owner"] == "owner"
        snapshots.append(row.id)
        buffer.add(room_id="!r", event_id="$late", sender="@p", timestamp=2, body="new")
        return TurnResult(final_text=outcome, projected_messages=[{"role":"assistant", "content":outcome}],
                          interrupted=(outcome == "partial"))
    monkeypatch.setattr(CodexAppServerSession, "run_turn", provider)
    monkeypatch.setattr(CodexAppServerSession, "ensure_started", lambda self: "fixture-thread")
    with open_persistence(profile_scope(home=home), eager=True) as db:
        agent = AIAgent(model="test", api_key="stub", base_url="https://stub.invalid", provider="openai",
                        api_mode="codex_app_server", platform="matrix", session_id=sid, session_db=db,
                        persistence=db, quiet_mode=True, skip_context_files=True, skip_memory=True, enabled_toolsets=[])
        agent._title_generated = True
        monkeypatch.setattr(agent, "_spawn_background_review", lambda *a, **k: None)
        run_retained_turn(buffer, db, "!r", sid, "Alice: hello", {"persist_user_platform_id": "$human",
                          "persist_user_display_metadata": {"gateway_input_owner": "owner"}}, agent.run_conversation)
        assert len(snapshots) == 1
        with buffer._connect() as conn:
            batch = conn.execute("SELECT * FROM peer_batches").fetchone()
            assert batch["canonical_row_id"] == snapshots[0] and batch["canonical_session"] == sid
            assert batch["state"] == ("acknowledged" if outcome == "NO_REPLY" else "delivered")
        assert [m["event_id"] for m in buffer.pending("!r")["messages"]] == (
            ["$late"] if outcome == "NO_REPLY" else ["$p", "$late"])


def test_failure_before_insert_retries_only_in_original_runtime(tmp_path):
    from plugins.platforms.matrix.peer_turn import run_retained_turn

    buffer = MatrixPeerBuffer(tmp_path / "receiver" / "buffer.db", PeerBufferConfig(enabled=True))
    buffer.add(room_id="r", event_id="p", timestamp=1, body="private", sender="peer")
    kwargs = {"persist_user_platform_id": "human"}
    with open_persistence(profile_scope(home=tmp_path / "a"), eager=True) as a, open_persistence(
            profile_scope(home=tmp_path / "b"), eager=True) as b:
        seed_session(a, "sid", "matrix")
        def precommit(text, **kw):
            # Same body and inbound id but another writer: not a receipt for our claim.
            seed_messages(a, "sid", {"role":"user", "platform_message_id":"human", "content":text})
            raise RuntimeError("precommit")
        with pytest.raises(RuntimeError, match="precommit"):
            run_retained_turn(buffer, a, "r", "sid", "hello", kwargs, precommit)
        inputs = []
        def capture(message, **kw):
            inputs.append(message)
            return {"failed":True, "completed":False}
        run_retained_turn(buffer, b, "r", "sid", "wrong runtime", kwargs, capture)
        run_retained_turn(buffer, a, "other-room", "sid", "wrong room", kwargs, capture)
        run_retained_turn(buffer, a, "r", "sid", "retry", kwargs, capture)
        assert inputs[:2] == ["wrong runtime", "wrong room"]
        assert inputs[2].startswith("retry") and "private" in inputs[2]
        assert buffer.pending("r")["messages"][0]["event_id"] == "p"


@pytest.mark.asyncio
@pytest.mark.parametrize("manual_ack", [False, True], ids=["retain", "explicit-ack"])
async def test_gateway_prepares_and_executes_matrix_text(tmp_path, monkeypatch, manual_ack):
    from gateway.config import GatewayConfig, Platform, PlatformConfig
    from gateway.run import GatewayRunner
    from gateway.platforms.event import MessageEvent
    from plugins.platforms.matrix.adapter import MatrixAdapter
    from agent.transports.codex_app_server_session import CodexAppServerSession, TurnResult

    home = tmp_path / "home"
    monkeypatch.setenv("HERMES_HOME", str(home))
    runner = GatewayRunner(GatewayConfig())
    adapter = MatrixAdapter(PlatformConfig(enabled=True, extra={"homeserver":"https://example.invalid",
        "user_id":"@bot:fixture", "peer_message_buffer":{"enabled": True}}))
    adapter.gateway_runner = runner
    runner.adapters = {Platform.MATRIX: adapter}
    runner._is_user_authorized = lambda *a: True
    monkeypatch.setattr("gateway.run._resolve_runtime_agent_kwargs", lambda: dict(
        api_key="fixture", base_url="https://example.invalid", provider="openai", api_mode="codex_app_server"))
    source = adapter.build_source("!r", chat_type="group", user_id="@human:hs", user_name="Alice")
    adapter._canonicalize(source)
    admission = adapter._peer_admission
    partition = admission.room_partition(source)
    assert partition
    admission.buffer.add(room_id=partition, event_id="$peer", sender="@p", timestamp=1, body="literal @file:missing")
    calls = []
    def provider(self, user_input, **kw):
        calls.append(user_input)
        if manual_ack:
            import json
            from model_tools import handle_function_call
            batch_id = admission.buffer.prepare_batch(partition)["batch_id"]
            ack = json.loads(handle_function_call("tool_call", {"calls": [{"name":"matrix_ack_peer_messages",
                "arguments":{"batch_id":batch_id}}]}, enabled_toolsets=["hermes-matrix"]))
            assert ack.get("acknowledged") == 1, ack
        return TurnResult(final_text="done", projected_messages=[{"role":"assistant", "content":"done"}])
    monkeypatch.setattr(CodexAppServerSession, "run_turn", provider)
    monkeypatch.setattr(CodexAppServerSession, "ensure_started", lambda self: "fixture-thread")
    sid = runner.session_store.get_or_create_session(source).session_id
    await runner._handle_message(MessageEvent(text="/help", source=source, message_id="$command"))
    assert not calls and admission.buffer.prepare_batch(partition)
    reply = await runner._handle_message(MessageEvent(text="hello", source=source, message_id="$human"))
    assert calls and "literal @file:missing" in calls[0], reply
    rows = [r for r in runner.persistence.messages.read_transcript(sid) if r.role == "user"]
    assert len(rows) == 1 and rows[0].platform_message_id == "$human"
    assert "literal @file:missing" in rows[0].content
    assert admission.buffer.prepare_batch(partition) is None
    assert len(admission.buffer.pending(partition)["messages"]) == (0 if manual_ack else 1)


def test_process_exit_after_real_turn_insert_releases_lease_without_replay(tmp_path):
    from plugins.platforms.matrix.peer_turn import run_retained_turn

    child = textwrap.dedent("""
        import os, sys
        from pathlib import Path
        from run_agent import AIAgent
        from agent.transports.codex_app_server_session import CodexAppServerSession
        from plugins.platforms.matrix.peer_buffer import MatrixPeerBuffer, PeerBufferConfig
        from plugins.platforms.matrix.peer_turn import run_retained_turn
        from persistence_assembly import open_persistence, profile_scope
        path = Path(sys.argv[1]); home = path / 'runtime'
        buffer = MatrixPeerBuffer(path / 'intake' / 'buffer.db', PeerBufferConfig(enabled=True,auto_clear=True))
        buffer.add(room_id='r', sender='p', event_id='peer', timestamp=1, body='quoted')
        with open_persistence(profile_scope(home=home), eager=True) as db:
            def die(self, user_input, **kw):
                rows = db.messages.read_transcript('sid')
                assert any(r.platform_message_id=='event' and 'quoted' in r.content for r in rows)
                os._exit(27)
            CodexAppServerSession.ensure_started = lambda self: 'fixture'
            CodexAppServerSession.run_turn = die
            agent = AIAgent(model='test',api_key='stub',base_url='https://stub.invalid',provider='openai',
                api_mode='codex_app_server', platform='matrix', session_id='sid',persistence=db,
                quiet_mode=True,skip_context_files=True,skip_memory=True,enabled_toolsets=[])
            agent._title_generated=True
            run_retained_turn(buffer,db,'r','sid','ask',{'persist_user_platform_id':'event'},agent.run_conversation)
        """)
    proc = subprocess.run([sys.executable, "-c", child, str(tmp_path)], timeout=45, capture_output=True, check=False,
                          env={**os.environ, "HERMES_HOME":str(tmp_path / "runtime")})
    assert proc.returncode == 27, proc.stderr.decode(errors="replace")
    buffer = MatrixPeerBuffer(tmp_path / "intake" / "buffer.db", PeerBufferConfig(enabled=True,auto_clear=True))
    with open_persistence(profile_scope(home=tmp_path / "runtime"), eager=True) as db:
        def next_turn(text, **kw):
            assert text == "next" and "persist_user_display_metadata" not in kw
            return {"completed":True, "final_response":"ok"}
        run_retained_turn(buffer, db, "r", "sid", "next", {"persist_user_platform_id":"other"}, next_turn)
        assert buffer.prepare_batch("r") is None and len(buffer.pending("r")["messages"]) == 1
        assert len([r for r in db.messages.read_transcript("sid") if r.role == "user"]) == 1
