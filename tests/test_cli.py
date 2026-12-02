"""CLI parsing and safety tests."""

from __future__ import annotations

import os

import pytest

from wechat_local import cli


def test_refuse_root(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    code = cli.main(["doctor"])
    assert code == 1


def test_build_parser_watch_flags() -> None:
    parser = cli.build_parser()
    args = parser.parse_args(
        [
            "watch",
            "--in",
            "Ops Room",
            "--from",
            "Alice",
            "--keyword",
            "urgent",
            "--cursor",
            "ops-watch",
            "--interval",
            "2",
            "--max-events",
            "1",
            "--timeout",
            "60",
            "--notify",
            "--notify-redact",
        ]
    )
    assert args.command == "watch"
    assert args.conversations == ["Ops Room"]
    assert args.senders == ["Alice"]
    assert args.keywords == ["urgent"]
    assert args.cursor == "ops-watch"
    assert args.interval == 2.0
    assert args.max_events == 1
    assert args.timeout == 60.0
    assert args.notify is True
    assert args.notify_redact is True
