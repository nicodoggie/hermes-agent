"""An ACP editor receives the gateway's automatic second goal turn."""
import json

import pytest

from tests.acp_adapter.test_gateway_sessions import editor, viewer
from tests.gateway.test_session_authoring_commands import _JudgeModel
from tests.waiting import async_wait_until


def _assistant_text(frames, session_id):
    chunks = []
    for frame in frames:
        params = frame.get('params', {})
        update = params.get('update', {})
        if (frame.get('method') == 'session/update' and params.get('sessionId') == session_id
                and update.get('sessionUpdate') == 'agent_message_chunk'):
            chunks.append(update.get('content', {}).get('text', ''))
    return ''.join(chunks)


@pytest.mark.platforms('linux')
@pytest.mark.asyncio
async def test_goal_continues_and_streams_to_the_same_editor_session(daemon, tmp_path, model_peer):
    model_peer.verdicts = 0
    model_peer.RequestHandlerClass = _JudgeModel
    async with viewer(daemon) as ws, editor(daemon, tmp_path) as acp:
        created = await ws.rpc('session.create', source='acp', request_id='goal-acp',
                               cwd=str(tmp_path), toolsets=[])
        sid = created['session_id']
        await acp.rpc('initialize', protocolVersion=1, clientCapabilities={})
        loaded = await acp.rpc('session/load', sessionId=sid, cwd=str(tmp_path), mcpServers=[])
        assert 'result' in loaded, loaded
        first = len(acp.frames)
        reply = await acp.rpc('session/prompt', sessionId=sid, prompt=[
            {'type': 'text', 'text': '/goal write the ACP probe'},
        ])
        assert reply.get('result', {}).get('stopReason') == 'end_turn', reply
        await async_wait_until(lambda: _assistant_text(acp.frames[first:], sid).count('ACK') >= 2,
                               timeout=15, what='both goal replies on the original ACP session')
        snapshot = await ws.rpc('session.resume', session_id=sid)
        users = [m['content'] for m in snapshot['messages'] if m.get('role') == 'user']
        assert len(users) == 2 and users[0] == 'write the ACP probe', json.dumps(users)
        assert 'standing goal' in users[1], users[1]
