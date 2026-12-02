"""Tests for watch polling, streaming loop, notifications, and exec hooks."""

from __future__ import annotations

import io
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from wechat_local.client import WeChatClient
from wechat_local.store import StorePaths, load_cursor
from wechat_local.watch import (
    TIMEOUT_EXIT_CODE,
    WatchFilter,
    invoke_exec_handler,
    poll_updates,
    run_watch_loop,
    send_macos_notification,
    validate_exec_handler,
)

from .test_client import FakeBackend, FakeWxMessage, _sample_directory


def _paths(tmp_path: Path) -> StorePaths:
    share = tmp_path / "share"
    return StorePaths(share_dir=share, cursors_dir=share / "cursors")


def test_poll_updates_initializes_without_history_dump(tmp_path: Path) -> None:
    now_ts = datetime.now().timestamp()
    old_msg = FakeWxMessage(
        timestamp=datetime.fromtimestamp(now_ts - 10),
        sender="wxid_alice",
        sender_display_name="Alice Chen",
        content="earlier message",
        chat_name="1001@chatroom",
        chat_display_name="Ops Room",
        is_group_chat=True,
        server_id="old_1",
    )
    backend = FakeBackend(directory=_sample_directory(), messages=[old_msg])
    client = WeChatClient(backend)
    paths = _paths(tmp_path)

    first = poll_updates(paths, client, cursor_name="ops", watch_filter=WatchFilter(conversations=("Ops Room",)))
    assert first["initialized"] is True
    assert first["count"] == 0
    assert first["messages"] == []
    assert load_cursor(paths, "ops") is not None

    # New message arrives after initialization
    backend.messages.append(
        FakeWxMessage(
            timestamp=datetime.fromtimestamp(now_ts + 2),
            sender="wxid_alice",
            sender_display_name="Alice Chen",
            content="deploy done",
            chat_name="1001@chatroom",
            chat_display_name="Ops Room",
            is_group_chat=True,
            server_id="new_1",
        )
    )
    second = poll_updates(paths, client, cursor_name="ops", watch_filter=WatchFilter(conversations=("Ops Room",)))
    assert second["initialized"] is False
    assert second["count"] == 1
    assert second["messages"][0]["content"] == "deploy done"

    third = poll_updates(paths, client, cursor_name="ops", watch_filter=WatchFilter(conversations=("Ops Room",)))
    assert third["count"] == 0


def test_poll_updates_with_since_and_filters(tmp_path: Path) -> None:
    t0 = 1796200000.0
    msgs = [
        FakeWxMessage(
            timestamp=datetime.fromtimestamp(t0 + 1),
            sender="wxid_alice",
            sender_display_name="Alice Chen",
            content="URGENT server down",
            chat_name="1001@chatroom",
            chat_display_name="Ops Room",
            is_group_chat=True,
            server_id="m1",
        ),
        FakeWxMessage(
            timestamp=datetime.fromtimestamp(t0 + 2),
            sender="wxid_bob1",
            sender_display_name="Bob Lin",
            content="urgent from bob",
            chat_name="1001@chatroom",
            chat_display_name="Ops Room",
            is_group_chat=True,
            server_id="m2",
        ),
        FakeWxMessage(
            timestamp=datetime.fromtimestamp(t0 + 3),
            sender="wxid_alice",
            sender_display_name="Alice Chen",
            content="regular update",
            chat_name="1001@chatroom",
            chat_display_name="Ops Room",
            is_group_chat=True,
            server_id="m3",
        ),
    ]
    client = WeChatClient(FakeBackend(directory=_sample_directory(), messages=msgs))
    paths = _paths(tmp_path)

    res = poll_updates(
        paths,
        client,
        cursor_name="alerts",
        since=t0,
        watch_filter=WatchFilter(
            conversations=("Ops Room",),
            senders=("Alice Chen",),
            keywords=("urgent",),
        ),
    )
    assert res["count"] == 1
    assert res["messages"][0]["server_id"] == "m1"


def test_run_watch_loop_streams_and_respects_max_events(tmp_path: Path) -> None:
    t0 = 1796200000.0
    backend = FakeBackend(directory=_sample_directory(), messages=[])
    client = WeChatClient(backend)
    paths = _paths(tmp_path)

    tick = {"n": 0, "clock": 0.0}

    def fake_fp(_wxid_dir: Any) -> tuple[int]:
        return (tick["n"],)

    def fake_sleep(seconds: float) -> None:
        tick["clock"] += seconds
        tick["n"] += 1
        if tick["n"] == 1:
            backend.messages.append(
                FakeWxMessage(
                    timestamp=datetime.fromtimestamp(t0 + 5),
                    sender="wxid_alice",
                    sender_display_name="Alice Chen",
                    content="hello live",
                    chat_name="1001@chatroom",
                    chat_display_name="Ops Room",
                    is_group_chat=True,
                    server_id="live_1",
                )
            )

    notified: list[dict[str, Any]] = []
    out = io.StringIO()
    err = io.StringIO()
    code = run_watch_loop(
        paths,
        client,
        watch_filter=WatchFilter(conversations=("Ops Room",)),
        cursor_name="stream1",
        since=t0,
        interval=1.0,
        max_events=1,
        timeout=30.0,
        notify=True,
        notify_redact=True,
        stdout=out,
        stderr=err,
        fingerprint_fn=fake_fp,
        sleep_fn=fake_sleep,
        monotonic_fn=lambda: tick["clock"],
        notify_fn=lambda msg, redact=False: notified.append({"msg": msg, "redact": redact}),
    )

    assert code == 0
    lines = [json.loads(line) for line in out.getvalue().splitlines() if line.strip()]
    assert len(lines) == 1
    assert lines[0]["content"] == "hello live"
    assert len(notified) == 1 and notified[0]["redact"] is True
    assert json.loads(err.getvalue().splitlines()[0])["event"] == "watching"


def test_run_watch_loop_timeout_returns_124(tmp_path: Path) -> None:
    backend = FakeBackend(directory=_sample_directory(), messages=[])
    client = WeChatClient(backend)
    paths = _paths(tmp_path)

    clock = {"now": 0.0}

    def fake_sleep(seconds: float) -> None:
        clock["now"] += seconds

    code = run_watch_loop(
        paths,
        client,
        watch_filter=WatchFilter(),
        cursor_name="idle",
        interval=1.0,
        timeout=2.5,
        stdout=io.StringIO(),
        stderr=io.StringIO(),
        fingerprint_fn=lambda _: (("message_0.db", 1, 100),),
        sleep_fn=fake_sleep,
        monotonic_fn=lambda: clock["now"],
    )
    assert code == TIMEOUT_EXIT_CODE
    # Idle loop only queries on first pass, not on subsequent unchanged fingerprints.
    assert len(backend.read_calls) == 2  # 1 for latest_watermark + 1 for first_pass


def test_send_macos_notification_uses_argv_and_redact() -> None:
    calls: list[list[str]] = []

    def fake_run(cmd: list[str], **_kwargs: Any) -> None:
        calls.append(cmd)

    malicious = {
        "sender_display": 'Alice "quote"',
        "conversation_name": "Ops Room",
        "content": 'body with "quotes" & $(rm -rf /)',
    }
    send_macos_notification(malicious, redact=False, runner=fake_run)
    send_macos_notification(malicious, redact=True, runner=fake_run)

    assert calls[0][:4] == ["osascript", "-e", calls[0][2], "--"]
    assert calls[0][4] == 'WeChat: Alice "quote" (Ops Room)'
    assert 'quotes' in calls[0][5]
    assert calls[1][5] == "收到一条新消息"


def test_validate_and_invoke_exec_handler(tmp_path: Path) -> None:
    non_exec = tmp_path / "plain.txt"
    non_exec.write_text("hi", encoding="utf-8")
    with pytest.raises(ValueError):
        validate_exec_handler(str(non_exec))

    script = tmp_path / "hook.sh"
    script.write_text("#!/bin/sh\ncat > /dev/null\n", encoding="utf-8")
    os.chmod(script, 0o700)
    resolved = validate_exec_handler(str(script))

    captured: dict[str, Any] = {}

    def fake_run(cmd: list[str], **kwargs: Any) -> None:
        captured["cmd"] = cmd
        captured["kwargs"] = kwargs

    invoke_exec_handler(resolved, {"content": "ping"}, runner=fake_run)
    assert captured["cmd"] == [str(resolved)]
    assert captured["kwargs"]["shell"] is False
    assert json.loads(captured["kwargs"]["input"]) == {"content": "ping"}
