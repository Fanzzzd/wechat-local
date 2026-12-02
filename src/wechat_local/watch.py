"""Incremental message watching and cursor-based update polling for macOS WeChat 4.x.

Supports watching specific conversations, specific senders (across all chats),
or keyword filters with persistent private cursors, low-CPU DB/WAL fingerprint gating,
injection-safe macOS notifications, and stdin-JSON executable hooks.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, TextIO

from .client import WeChatClient
from .store import (
    MAX_SEEN_IDS,
    CursorState,
    StorePaths,
    db_fingerprint,
    load_cursor,
    save_cursor,
    validate_cursor_name,
)

MIN_INTERVAL_SECONDS = 1.0
EXEC_TIMEOUT_SECONDS = 15
TIMEOUT_EXIT_CODE = 124

_APPLESCRIPT_NOTIFY = (
    "on run argv\n"
    "  set notifTitle to item 1 of argv\n"
    "  set notifBody to item 2 of argv\n"
    "  display notification notifBody with title notifTitle\n"
    "end run"
)


@dataclass(frozen=True)
class WatchFilter:
    conversations: tuple[str, ...] = ()
    senders: tuple[str, ...] = ()
    keywords: tuple[str, ...] = ()


def resolve_filters(
    client: WeChatClient,
    watch_filter: WatchFilter,
) -> tuple[list[str], list[dict[str, str]], dict[str, Any]]:
    """Resolve user-provided conversation and sender references before watching."""
    conv_ids: list[str] = []
    conv_meta: list[dict[str, str]] = []
    for ref in watch_filter.conversations:
        cid, name = client.resolve_conversation(ref)
        if cid not in conv_ids:
            conv_ids.append(cid)
            conv_meta.append({"conversation_id": cid, "conversation_name": name})

    sender_filters: list[dict[str, str]] = []
    seen_senders: set[tuple[str, str]] = set()
    for ref in watch_filter.senders:
        resolved = client.resolve_sender(ref)
        sig = (resolved["sender_id"], resolved["match_mode"])
        if sig not in seen_senders:
            seen_senders.add(sig)
            sender_filters.append(resolved)

    keywords = [kw for kw in watch_filter.keywords if kw]
    return conv_ids, sender_filters, {
        "conversations": conv_meta,
        "senders": sender_filters,
        "keywords": keywords,
    }


def poll_updates(
    paths: StorePaths,
    client: WeChatClient,
    *,
    cursor_name: str | None = None,
    since: float | None = None,
    watch_filter: WatchFilter | None = None,
    limit: int = 50,
) -> dict[str, Any]:
    """Fetch new messages since the previous cursor/since timestamp and persist cursor."""
    if cursor_name is not None:
        validate_cursor_name(cursor_name)
    if limit < 1 or limit > 500:
        raise ValueError("limit must be between 1 and 500")

    client.require_ready()
    active_filter = watch_filter or WatchFilter()
    conv_ids, sender_filters, filter_meta = resolve_filters(client, active_filter)

    state: CursorState | None = None
    inclusive_since = False

    if cursor_name is not None:
        state = load_cursor(paths, cursor_name)

    if state is None:
        if since is None:
            initial = client.latest_watermark()
            if cursor_name is not None:
                save_cursor(paths, cursor_name, initial)
            return {
                "initialized": True,
                "cursor": cursor_name,
                "watermark_ts": initial.watermark_ts,
                "count": 0,
                "filters": filter_meta,
                "messages": [],
            }
        state = CursorState(watermark_ts=float(since), seen_ids=[])
        inclusive_since = True

    messages, next_state = client.fetch_new_messages(
        state,
        conversation_ids=conv_ids or None,
        sender_filters=sender_filters or None,
        keywords=active_filter.keywords or None,
        limit=limit,
        inclusive_since=inclusive_since,
    )

    if cursor_name is not None:
        save_cursor(paths, cursor_name, next_state)

    return {
        "initialized": False,
        "cursor": cursor_name,
        "watermark_ts": next_state.watermark_ts,
        "count": len(messages),
        "filters": filter_meta,
        "messages": messages,
    }


def send_macos_notification(
    message: dict[str, Any],
    *,
    redact: bool = False,
    runner: Callable[..., Any] = subprocess.run,
) -> None:
    """Display a macOS notification passing title/body strictly via argv (never interpolated)."""
    sender = str(message.get("sender_display") or message.get("sender_id") or "WeChat")
    conv = str(message.get("conversation_name") or message.get("conversation_id") or "")
    title = f"WeChat: {sender}" if not conv or conv == sender else f"WeChat: {sender} ({conv})"
    if redact:
        body = "收到一条新消息"
    else:
        raw_body = str(message.get("content") or "").strip() or "[非文本消息]"
        body = raw_body[:120] + ("..." if len(raw_body) > 120 else "")
    runner(
        ["osascript", "-e", _APPLESCRIPT_NOTIFY, "--", title, body],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )


def validate_exec_handler(path_str: str) -> Path:
    path = Path(path_str).expanduser().resolve()
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"--exec target must be an existing executable file: {path}")
    return path


def invoke_exec_handler(
    exec_path: Path,
    event: dict[str, Any],
    *,
    timeout: int = EXEC_TIMEOUT_SECONDS,
    runner: Callable[..., Any] = subprocess.run,
) -> None:
    """Invoke an executable with event JSON on stdin (shell=False, bounded timeout)."""
    payload = json.dumps(event, ensure_ascii=False) + "\n"
    runner(
        [str(exec_path)],
        input=payload,
        capture_output=True,
        text=True,
        timeout=timeout,
        shell=False,
        check=False,
    )


def run_watch_loop(
    paths: StorePaths,
    client: WeChatClient,
    *,
    watch_filter: WatchFilter,
    cursor_name: str | None = None,
    since: float | None = None,
    interval: float = 3.0,
    max_events: int = 0,
    timeout: float = 0.0,
    notify: bool = False,
    notify_redact: bool = False,
    exec_path: Path | None = None,
    stdout: TextIO | None = None,
    stderr: TextIO | None = None,
    fingerprint_fn: Callable[[str | Path | None], Any] = db_fingerprint,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
    notify_fn: Callable[..., None] = send_macos_notification,
    exec_fn: Callable[..., None] = invoke_exec_handler,
) -> int:
    """Stream matching new messages as JSONL until max_events, timeout, or SIGINT/SIGTERM."""
    if interval < MIN_INTERVAL_SECONDS:
        raise ValueError(f"interval must be at least {MIN_INTERVAL_SECONDS} seconds")
    if max_events < 0:
        raise ValueError("max_events must be zero or greater")
    if timeout < 0:
        raise ValueError("timeout must be zero or greater")
    if cursor_name is not None:
        validate_cursor_name(cursor_name)

    out_stream = stdout or sys.stdout
    err_stream = stderr or sys.stderr

    diag = client.require_ready()
    wxid_dir = diag.get("wxid_dir")
    conv_ids, sender_filters, filter_meta = resolve_filters(client, watch_filter)

    state: CursorState | None = None
    inclusive_since = False
    if cursor_name is not None:
        state = load_cursor(paths, cursor_name)

    if state is None:
        if since is not None:
            state = CursorState(watermark_ts=float(since), seen_ids=[])
            inclusive_since = True
        else:
            state = client.latest_watermark()
            if cursor_name is not None:
                save_cursor(paths, cursor_name, state)

    err_stream.write(
        json.dumps(
            {
                "event": "watching",
                "cursor": cursor_name,
                "watermark_ts": state.watermark_ts,
                "filters": filter_meta,
                "interval": interval,
            },
            ensure_ascii=False,
        )
        + "\n"
    )
    err_stream.flush()

    stop_requested = False

    def _handle_signal(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    prev_int = signal.signal(signal.SIGINT, _handle_signal)
    prev_term = signal.signal(signal.SIGTERM, _handle_signal)

    emitted = 0
    started = monotonic_fn()
    last_fp = fingerprint_fn(wxid_dir)
    first_pass = True

    try:
        while not stop_requested:
            if not first_pass:
                fp = fingerprint_fn(wxid_dir)
                if fp and fp == last_fp:
                    if timeout > 0 and (monotonic_fn() - started) >= timeout:
                        return TIMEOUT_EXIT_CODE
                    sleep_for = (
                        min(interval, max(0.05, timeout - (monotonic_fn() - started)))
                        if timeout > 0
                        else interval
                    )
                    sleep_fn(sleep_for)
                    continue
                last_fp = fp

            first_pass = False
            batch_limit = (max_events - emitted) if max_events > 0 else 100
            messages, next_state = client.fetch_new_messages(
                state,
                conversation_ids=conv_ids or None,
                sender_filters=sender_filters or None,
                keywords=watch_filter.keywords or None,
                limit=batch_limit,
                inclusive_since=inclusive_since,
            )
            inclusive_since = False

            seen_running = list(state.seen_ids)
            seen_set = set(seen_running)
            watermark_running = state.watermark_ts

            for msg in messages:
                out_stream.write(json.dumps(msg, ensure_ascii=False) + "\n")
                out_stream.flush()
                if notify:
                    notify_fn(msg, redact=notify_redact)
                if exec_path is not None:
                    try:
                        exec_fn(exec_path, msg)
                    except (OSError, subprocess.TimeoutExpired) as error:
                        err_stream.write(f"Warning: exec handler failed: {error}\n")
                        err_stream.flush()

                emitted += 1
                key = msg["event_key"]
                if key not in seen_set:
                    seen_running.append(key)
                    seen_set.add(key)
                if msg["timestamp"] > watermark_running:
                    watermark_running = msg["timestamp"]

                state = CursorState(
                    watermark_ts=watermark_running,
                    seen_ids=seen_running[-MAX_SEEN_IDS:],
                )
                if cursor_name is not None:
                    save_cursor(paths, cursor_name, state)
                if max_events > 0 and emitted >= max_events:
                    return 0

            if (
                next_state.watermark_ts > state.watermark_ts
                or next_state.seen_ids != state.seen_ids
            ):
                state = next_state
                if cursor_name is not None:
                    save_cursor(paths, cursor_name, state)

            if timeout > 0 and (monotonic_fn() - started) >= timeout:
                return TIMEOUT_EXIT_CODE

            sleep_for = interval
            if timeout > 0:
                remaining = timeout - (monotonic_fn() - started)
                if remaining <= 0:
                    return TIMEOUT_EXIT_CODE
                sleep_for = min(interval, remaining)
            sleep_fn(sleep_for)
    finally:
        signal.signal(signal.SIGINT, prev_int)
        signal.signal(signal.SIGTERM, prev_term)

    return 0
