"""Tests for WeChatClient resolution, history, search, and incremental dedup."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pytest

from wechat_local.client import WeChatClient, parse_time
from wechat_local.store import CursorState, StoreError


@dataclass
class FakeWxMessage:
    timestamp: datetime
    sender: str
    content: str
    chat_name: str
    msg_type: str = "text"
    sender_display_name: str = ""
    chat_display_name: str = ""
    is_group_chat: bool = False
    server_id: str = ""


class FakeBackend:
    def __init__(
        self,
        *,
        directory: list[dict[str, Any]] | None = None,
        messages: list[FakeWxMessage] | None = None,
        ready: bool = True,
        wxid_dir: str | None = "/tmp/fake_wxid",
    ) -> None:
        self.directory = directory or []
        self.messages = list(messages or [])
        self.ready = ready
        self.wxid_dir = wxid_dir
        self.read_calls: list[tuple[float, str | None, float | None]] = []

    def diagnose(self) -> dict[str, Any]:
        return {
            "wxid_dir": self.wxid_dir if self.ready else None,
            "weixin_pids": [1234] if self.ready else [],
            "db_files_found": ["message_0.db"] if self.ready else [],
            "per_db_keys_count": 1 if self.ready else 0,
            "key_extracted": self.ready,
            "key_length": 32 if self.ready else 0,
        }

    def read_conversation_directory(self) -> list[dict[str, Any]] | None:
        return list(self.directory)

    def read_after(
        self,
        since_ts: float,
        chat_name: str | None = None,
        until_ts: float | None = None,
    ) -> list[Any]:
        self.read_calls.append((since_ts, chat_name, until_ts))
        out = []
        for msg in self.messages:
            ts = msg.timestamp.timestamp()
            if ts <= int(since_ts):
                continue
            if until_ts is not None and ts > int(until_ts):
                continue
            if chat_name is not None and chat_name not in msg.chat_name:
                continue
            out.append(msg)
        return out


def _sample_directory() -> list[dict[str, Any]]:
    return [
        {
            "conversation_id": "wxid_alice",
            "label": "Alice Chen",
            "conversation_type": "direct",
            "message_count": 120,
        },
        {
            "conversation_id": "wxid_bob1",
            "label": "Bob Lin",
            "conversation_type": "direct",
            "message_count": 40,
        },
        {
            "conversation_id": "wxid_bob2",
            "label": "Bob Wu",
            "conversation_type": "direct",
            "message_count": 10,
        },
        {
            "conversation_id": "1001@chatroom",
            "label": "Ops Room",
            "conversation_type": "group",
            "message_count": 500,
        },
        {
            "conversation_id": "wxid_alice_alt",
            "label": "Alice Alt",
            "conversation_type": "direct",
            "message_count": 0,
        },
    ]


def test_require_ready_raises_when_missing_keys() -> None:
    client = WeChatClient(FakeBackend(ready=False))
    with pytest.raises(StoreError):
        client.require_ready()


def test_resolve_conversation_exact_and_ambiguity() -> None:
    client = WeChatClient(FakeBackend(directory=_sample_directory()))
    assert client.resolve_conversation("wxid_alice") == ("wxid_alice", "Alice Chen")
    assert client.resolve_conversation("ops room") == ("1001@chatroom", "Ops Room")

    with pytest.raises(ValueError, match="ambiguous"):
        client.resolve_conversation("Bob")

    with pytest.raises(ValueError, match="not found"):
        client.resolve_conversation("Nonexistent")


def test_resolve_sender_contact_ambiguous_and_literal_fallback() -> None:
    client = WeChatClient(FakeBackend(directory=_sample_directory()))
    alice = client.resolve_sender("Alice Chen")
    assert alice["sender_id"] == "wxid_alice"
    assert alice["match_mode"] == "contact"

    with pytest.raises(ValueError, match="ambiguous"):
        client.resolve_sender("Bob")

    guest = client.resolve_sender("Group Guest")
    assert guest == {
        "sender_id": "Group Guest",
        "display_name": "Group Guest",
        "match_mode": "literal",
    }


def test_fetch_new_messages_handles_same_second_burst_and_limit() -> None:
    base_ts = 1796200000.0
    msgs = [
        FakeWxMessage(
            timestamp=datetime.fromtimestamp(base_ts),
            sender="wxid_alice",
            sender_display_name="Alice Chen",
            content="first burst",
            chat_name="1001@chatroom",
            chat_display_name="Ops Room",
            is_group_chat=True,
            server_id="srv_1",
        ),
        FakeWxMessage(
            timestamp=datetime.fromtimestamp(base_ts),
            sender="wxid_alice",
            sender_display_name="Alice Chen",
            content="second burst same second",
            chat_name="1001@chatroom",
            chat_display_name="Ops Room",
            is_group_chat=True,
            server_id="srv_2",
        ),
    ]
    backend = FakeBackend(directory=_sample_directory(), messages=msgs)
    client = WeChatClient(backend)

    # First poll with limit=1 must only consume srv_1 and not lose srv_2 in the same second.
    state0 = CursorState(watermark_ts=base_ts - 1.0, seen_ids=[])
    batch1, state1 = client.fetch_new_messages(state0, limit=1)
    assert [m["server_id"] for m in batch1] == ["srv_1"]

    # Second poll starts from state1 (watermark=base_ts) and must pick up srv_2 without re-emitting srv_1.
    batch2, state2 = client.fetch_new_messages(state1, limit=10)
    assert [m["server_id"] for m in batch2] == ["srv_2"]

    # Third poll emits nothing.
    batch3, _ = client.fetch_new_messages(state2, limit=10)
    assert batch3 == []


def test_parse_time_variants() -> None:
    assert parse_time("1700000000") == 1700000000.0
    assert parse_time("2026-12-02") is not None
    assert parse_time("2026-12-02 18:30") is not None
    with pytest.raises(ValueError):
        parse_time("not-a-date")
