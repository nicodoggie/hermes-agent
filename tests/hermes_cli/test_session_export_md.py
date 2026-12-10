from pathlib import Path

import pytest

from hermes_cli.session_export_md import (
    append_manifest_entry,
    render_session_markdown,
    safe_session_filename,
    verify_export_file,
    write_session_markdown,
)


def _session(**overrides):
    data = {
        "id": "20260706_123456_abcd1234",
        "title": "Export Test",
        "source": "telegram",
        "model": "gpt-5.5",
        "billing_provider": "openai-codex",
        "cwd": "/tmp/project",
        "started_at": 1783331696.0,
        "last_active": 1783331705.0,
        "ended_at": 1783331710.0,
        "message_count": 3,
        "tool_call_count": 1,
        "archived": 0,
        "messages": [
            {"role": "user", "content": "Hello", "created_at": 1783331697.0},
            {
                "role": "assistant",
                "content": "",
                "tool_calls": [
                    {"function": {"name": "terminal", "arguments": "{\"command\": \"pwd\"}"}}
                ],
                "created_at": 1783331698.0,
            },
            {"role": "tool", "name": "terminal", "content": "output", "created_at": 1783331699.0},
        ],
    }
    data.update(overrides)
    return data




def test_safe_session_filename_is_deterministic_and_path_safe():
    filename = safe_session_filename(
        _session(id="20260706_123456_abcd1234", title="Bad / title: * ?"), fmt="qmd"
    )

    assert filename.startswith("20260706_123456_abcd1234-")
    assert filename.endswith(".qmd")
    assert "/" not in filename
    assert ":" not in filename
    assert "*" not in filename
    assert "?" not in filename






def test_verify_export_file_checks_count_and_sha(tmp_path):
    session = _session()
    path = write_session_markdown(session, tmp_path)

    ok, reason = verify_export_file(path, session)
    assert ok is True
    assert reason == "ok"

    path.write_text(path.read_text(encoding="utf-8").replace("Hello", "Tampered"), encoding="utf-8")
    ok, reason = verify_export_file(path, session)
    assert ok is False
    assert "sha256" in reason


def _single_message_session(content):
    message = {"role": "tool", "name": "read_file", "content": content, "created_at": 1783331697.0}
    return _session(messages=[message], message_count=1)


def test_transcript_quoting_the_verification_marker_exports_verbatim_and_verifies(tmp_path):
    # A session that read this exporter's source quotes its placeholder, heading and SHA line.
    quoted = (
        '_SHA_PLACEHOLDER = "__SHA256_PLACEHOLDER__"\n'
        "\n## Export verification\n\n"
        "- SHA256 of exported body: `__SHA256_PLACEHOLDER__`\n"
        "- SHA256 of exported body: `" + "0" * 64 + "`"
    )
    session = _single_message_session(quoted)
    path = write_session_markdown(session, tmp_path)

    assert quoted in path.read_text(encoding="utf-8")
    assert verify_export_file(path, session) == (True, "ok")
    assert quoted in render_session_markdown(session, include_verification=False)


def test_transcript_with_carriage_returns_round_trips_and_verifies(tmp_path):
    content = "progress 10%\rprogress 100%\r\nwindows line\r\nend"
    session = _single_message_session(content)
    path = write_session_markdown(session, tmp_path)

    assert content.encode("utf-8") in path.read_bytes()
    assert verify_export_file(path, session) == (True, "ok")
