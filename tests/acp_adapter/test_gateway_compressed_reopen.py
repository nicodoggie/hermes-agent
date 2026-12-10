"""A compressed editor chat reopens under its logical id (real authority + SQLite, real dispatch).

Compression advances the physical transcript to a new row; the authority's policy, FIFO and live
session stay keyed by the logical (root) id. The picker and an editor-held tip id must both land
on that logical id before the first ``session.info``. The durable model and reasoning choices
remain authoritative when a fresh owner adopts the physical tip.
"""
import asyncio
import json
from types import SimpleNamespace

import pytest
from persistence.conversation.lineage import CompressionChild
from persistence.conversation.messages import NewMessage
from tests.fixtures.storage_seed import seed_messages


class _Bridge:
    """``GatewayClient.rpc`` over a real ``AuthorityConnection.dispatch`` (no socket)."""

    def __init__(self, connection):
        self.connection, self.events = connection, asyncio.Queue()

    async def rpc(self, method, _timeout=None, **params):  # the client budget is never on the wire
        from hermes_cli.gateway_client import GatewayClientError
        reply = await self.connection.dispatch({'id': 1, 'method': method, 'params': params})
        if 'error' in reply:
            raise GatewayClientError(reply['error']['message'])
        return reply['result']


class _Editor:
    def __init__(self):
        self.updates = []

    async def session_update(self, session_id, update, **kwargs):
        self.updates.append(session_id)


@pytest.mark.asyncio
async def test_compressed_acp_chat_lists_and_reopens_under_its_logical_id(tmp_path, monkeypatch):
    from acp_adapter.gateway_server import GatewayACPAgent
    from gateway.config import GatewayConfig
    from gateway.run_turn_prepare import GatewayTurnPrepareMixin
    from gateway.session import SessionStore
    from gateway.session_authority import initialize_session_authority
    from gateway.session_controls import AuthorityConnection
    from gateway.session_local import create_local_session
    from gateway.session_policy import policy_for_source
    from hermes_cli import model_switch

    initial_url = 'http://127.0.0.1:9001/v1'
    picked_url = 'http://127.0.0.1:9002/v1'
    monkeypatch.setenv('HERMES_HOME', str(tmp_path))
    (tmp_path / 'config.yaml').write_text(json.dumps({
        'model': {'provider': 'custom', 'default': 'frozen', 'base_url': initial_url, 'api_key': 'initial-fixture'},
        'providers': {'picked': {'base_url': picked_url, 'api_key': 'picked-fixture'}},
        'platform_toolsets': {'acp': []},
    }), encoding='utf-8')

    def switch(*, explicit_provider, raw_input, **_kwargs):
        assert (explicit_provider, raw_input) == ('custom:picked', 'selected-model')
        return model_switch.ModelSwitchResult(
            success=True, new_model=raw_input, target_provider=explicit_provider,
            provider_changed=True, base_url=picked_url, api_mode='chat_completions')

    monkeypatch.setattr(model_switch, 'switch_model', switch)

    async def open_owner(instance_id):
        store = SessionStore(tmp_path / 'sessions', GatewayConfig())
        runner = SimpleNamespace(session_store=store, _session_db=store.persistence, adapters={}, _draining=False,
                                 _cached_agent_for=lambda route: None, _peek_session_state=lambda key: None,
                                 _evict_cached_agent=lambda route: None, _set_session_reasoning_override=lambda key, value: None)
        runner._adapter_for_source = lambda source: runner.adapters.get(source.platform)
        runner._resolve_session_agent_runtime = GatewayTurnPrepareMixin._resolve_session_agent_runtime.__get__(runner)
        authority = await initialize_session_authority(runner, profile_id=str(tmp_path), instance_id=instance_id)
        connection = AuthorityConnection(authority, object(), {'user_id': 'human', 'profile_id': str(tmp_path)})
        return store, authority, connection

    store, authority, connection = await open_owner('first-owner')
    db = authority.persistence
    try:
        ref = create_local_session(authority, connection.actor, {
            'request_id': 'editor', 'source': 'acp', 'cwd': str(tmp_path), 'follow_profile_config': True, 'toolsets': []})
        seed_messages(db, ref.session_id, {'role': 'user', 'content': 'before compression'})
        agent = GatewayACPAgent()
        agent._home = tmp_path
        agent._gateway, agent._conn = _Bridge(connection), _Editor()
        await agent.set_session_model('custom:picked:selected-model', ref.session_id)
        await agent.set_config_option('reasoning_effort', ref.session_id, 'high')

        # Give the tip a different model so its row cannot satisfy the runtime assertion.
        assert db.coordination.try_acquire_compression_lock(session_id=ref.session_id, holder='fixture')
        db.lineage.publish_compression_child(
            ref.session_id, CompressionChild(session_id='compressed-tip', source='acp', model='frozen'),
            [NewMessage.from_live({'role': 'user', 'content': 'summary'}),
             NewMessage.from_live({'role': 'assistant', 'content': 'retained'})],
            compression_lock_holder='fixture')
        db.coordination.release_compression_lock(session_id=ref.session_id, holder='fixture')
    finally:
        await connection.close()
        store.close_all_db_handles()

    store, authority, connection = await open_owner('cold-owner')
    try:
        agent = GatewayACPAgent()
        agent._home = tmp_path
        agent._gateway, agent._conn = _Bridge(connection), _Editor()
        listed = [row.session_id for row in (await agent.list_sessions(cwd=str(tmp_path))).sessions]
        assert listed == [ref.session_id], 'the picker must offer the logical id, not the physical tip'
        await agent.load_session(cwd=str(tmp_path), session_id=listed[0], mcp_servers=[])
        assert list(agent._snapshots) == [ref.session_id]
        info = await agent._gateway.rpc('session.info', session_id=ref.session_id)
        assert (info['model'], info['provider']) == ('selected-model', 'custom:picked')
        snapshot = agent._snapshots[ref.session_id]
        assert [message['content'] for message in snapshot['messages'] if not message.get('archived')] == [
            'summary', 'retained']
        assert authority.persistence.bindings.receipt(ref.session_id).current_target == 'compressed-tip'
        live = authority.sessions[ref.session_id]
        model, runtime = authority.runner._resolve_session_agent_runtime(
            source=live.source, session_key=live.route, fallback=False)
        assert (model, runtime['provider'], runtime['base_url'].rstrip('/')) == (
            'selected-model', 'custom', picked_url)
        policy = policy_for_source(authority.runner, live.source)
        assert policy.current_reasoning_config(authority.runner, live.route)['effort'] == 'high'

        # An editor that saved the tip id before this fix still reopens the same conversation,
        # and every update it sees stays addressed to the id it holds.
        held = GatewayACPAgent()
        held._home = tmp_path
        held._gateway, held._conn = _Bridge(connection), _Editor()
        await held.load_session(cwd=str(tmp_path), session_id='compressed-tip', mcp_servers=[])
        assert list(held._snapshots) == [ref.session_id]
        assert set(held._conn.updates) == {'compressed-tip'}
        await held._project({'session_id': ref.session_id, 'type': 'message.delta', 'admission_id': 'a',
                             'payload': {'text': 'live'}})
        assert held._conn.updates[-1] == 'compressed-tip'
        await held.cancel('compressed-tip')  # resolves to the logical owner instead of not_found
    finally:
        await connection.close()
        store.close_all_db_handles()
