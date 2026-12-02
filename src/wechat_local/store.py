"""Private cursor storage, permissions, and low-CPU DB/WAL fingerprinting."""

from __future__ import annotations

import json
import os
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

CURSOR_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
MAX_SEEN_IDS = 500


class StoreError(RuntimeError):
    """Raised when local WeChat store state or cursor persistence fails."""


@dataclass(frozen=True)
class StorePaths:
    share_dir: Path
    cursors_dir: Path

    @classmethod
    def from_environment(cls) -> "StorePaths":
        share_dir = Path(
            os.environ.get(
                "WECHAT_LOCAL_SHARE_DIR",
                str(Path.home() / ".local" / "share" / "wechat-local"),
            )
        ).expanduser()
        cursors_dir = Path(
            os.environ.get("WECHAT_LOCAL_CURSORS_DIR", str(share_dir / "cursors"))
        ).expanduser()
        return cls(share_dir=share_dir, cursors_dir=cursors_dir)


@dataclass
class CursorState:
    watermark_ts: float = 0.0
    seen_ids: list[str] = field(default_factory=list)
    updated_at: int = 0

    def trimmed_seen(self, max_items: int = MAX_SEEN_IDS) -> list[str]:
        if len(self.seen_ids) <= max_items:
            return list(self.seen_ids)
        return list(self.seen_ids[-max_items:])

    def to_dict(self) -> dict[str, Any]:
        return {
            "watermark_ts": float(self.watermark_ts),
            "seen_ids": self.trimmed_seen(),
            "updated_at": int(self.updated_at or time.time()),
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CursorState":
        raw_ts = data.get("watermark_ts", 0.0)
        watermark_ts = float(raw_ts) if raw_ts is not None else 0.0
        raw_seen = data.get("seen_ids")
        seen_ids = (
            [str(item) for item in raw_seen if item]
            if isinstance(raw_seen, list)
            else []
        )
        updated_at = int(data.get("updated_at") or 0)
        return cls(
            watermark_ts=watermark_ts,
            seen_ids=seen_ids[-MAX_SEEN_IDS:],
            updated_at=updated_at,
        )


def ensure_private_dir(path: Path) -> None:
    """Create directory if needed and tighten permissions to 0700."""
    path.mkdir(parents=True, exist_ok=True)
    os.chmod(path, 0o700)


def write_private_bytes(path: Path, data: bytes) -> None:
    """Atomically write sensitive bytes with 0600 permissions."""
    ensure_private_dir(path.parent)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.chmod(tmp, 0o600)
    os.replace(tmp, path)


def validate_cursor_name(name: str) -> str:
    """Allow safe cursor filenames only; reject path separators and traversal."""
    if not CURSOR_NAME_PATTERN.fullmatch(name) or ".." in name:
        raise ValueError(
            f"invalid cursor name '{name}'; use 1-64 chars matching [A-Za-z0-9._-] without '..'"
        )
    return name


def cursor_path(paths: StorePaths, name: str) -> Path:
    safe_name = validate_cursor_name(name)
    return paths.cursors_dir / f"{safe_name}.json"


def load_cursor(paths: StorePaths, name: str) -> CursorState | None:
    path = cursor_path(paths, name)
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise StoreError(f"cursor '{name}' is corrupted: {error}") from error
    if not isinstance(payload, dict):
        raise StoreError(f"cursor '{name}' has invalid JSON structure")
    return CursorState.from_dict(payload)


def save_cursor(paths: StorePaths, name: str, state: CursorState) -> None:
    payload = CursorState(
        watermark_ts=state.watermark_ts,
        seen_ids=state.trimmed_seen(),
        updated_at=int(time.time()),
    ).to_dict()
    write_private_bytes(
        cursor_path(paths, name),
        (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode("utf-8"),
    )


def db_fingerprint(wxid_dir: str | Path | None) -> tuple[tuple[str, int, int], ...]:
    """Return a cheap (filename, mtime_ns, size) tuple across message_*.db and -wal files.

    Avoids opening or decrypting SQLCipher databases while idle.
    """
    if not wxid_dir:
        return ()
    msg_dir = Path(wxid_dir) / "db_storage" / "message"
    if not msg_dir.is_dir():
        return ()
    entries: list[tuple[str, int, int]] = []
    try:
        for child in msg_dir.iterdir():
            name = child.name
            if not name.startswith("message_"):
                continue
            if not (name.endswith(".db") or name.endswith(".db-wal")):
                continue
            try:
                st = child.stat()
            except OSError:
                continue
            entries.append((name, st.st_mtime_ns, st.st_size))
    except OSError:
        return ()
    entries.sort()
    return tuple(entries)
