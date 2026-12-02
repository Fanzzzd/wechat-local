"""Tests for private cursor storage and DB/WAL fingerprinting."""

from __future__ import annotations

import stat
from pathlib import Path

import pytest

from wechat_local.store import (
    CursorState,
    StoreError,
    StorePaths,
    db_fingerprint,
    load_cursor,
    save_cursor,
    validate_cursor_name,
)


def _tmp_paths(tmp_path: Path) -> StorePaths:
    share = tmp_path / "share"
    return StorePaths(share_dir=share, cursors_dir=share / "cursors")


@pytest.mark.parametrize(
    "bad_name",
    ["", "../escape", "a/b", "a..b", ".hidden", "-dash", "with space", "x" * 65],
)
def test_validate_cursor_name_rejects_unsafe(bad_name: str) -> None:
    with pytest.raises(ValueError):
        validate_cursor_name(bad_name)


@pytest.mark.parametrize("good_name", ["inbox", "watch_1", "chat-a.b", "A0"])
def test_validate_cursor_name_accepts_safe(good_name: str) -> None:
    assert validate_cursor_name(good_name) == good_name


def test_cursor_persistence_and_permissions(tmp_path: Path) -> None:
    paths = _tmp_paths(tmp_path)
    assert load_cursor(paths, "inbox") is None

    state = CursorState(watermark_ts=1700000123.5, seen_ids=["k1", "k2"])
    save_cursor(paths, "inbox", state)

    loaded = load_cursor(paths, "inbox")
    assert loaded is not None
    assert loaded.watermark_ts == 1700000123.5
    assert loaded.seen_ids == ["k1", "k2"]

    dir_mode = stat.S_IMODE(paths.cursors_dir.stat().st_mode)
    file_mode = stat.S_IMODE((paths.cursors_dir / "inbox.json").stat().st_mode)
    assert dir_mode == 0o700
    assert file_mode == 0o600


def test_corrupted_cursor_raises_store_error(tmp_path: Path) -> None:
    paths = _tmp_paths(tmp_path)
    paths.cursors_dir.mkdir(parents=True, exist_ok=True)
    (paths.cursors_dir / "broken.json").write_text("{not-json", encoding="utf-8")
    with pytest.raises(StoreError):
        load_cursor(paths, "broken")


def test_db_fingerprint_tracks_db_and_wal_changes(tmp_path: Path) -> None:
    msg_dir = tmp_path / "db_storage" / "message"
    msg_dir.mkdir(parents=True)
    db0 = msg_dir / "message_0.db"
    wal0 = msg_dir / "message_0.db-wal"
    ignored = msg_dir / "other.db"

    db0.write_bytes(b"header")
    wal0.write_bytes(b"wal1")
    ignored.write_bytes(b"ignore")

    fp1 = db_fingerprint(tmp_path)
    assert [name for name, _, _ in fp1] == ["message_0.db", "message_0.db-wal"]

    wal0.write_bytes(b"wal1-appended")
    fp2 = db_fingerprint(tmp_path)
    assert fp2 != fp1
