"""Command-line interface for wechat-local."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from typing import Sequence

from . import __version__
from .client import ChatlogKeeperBackend, WeChatClient, parse_time
from .store import StoreError, StorePaths
from .watch import WatchFilter, poll_updates, run_watch_loop, validate_exec_handler


def _refuse_root() -> None:
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        raise StoreError("refusing to run as root/sudo; run as your normal macOS user")


def _dump_json(payload: object) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="wechat-local",
        description="Read-only macOS local WeChat 4.x CLI with cursor-based real-time watch",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("doctor", help="Check local WeChat DB, running process, and extracted keys")

    p_boot = sub.add_parser(
        "bootstrap",
        help="Extract or refresh local WeChat DB keys via chatlog-keeper (never touches /Applications/WeChat.app)",
    )
    p_boot.add_argument(
        "--method",
        default="active",
        choices=("active", "auto", "memory"),
        help="Key extraction method passed to chatlog-keeper (default: active)",
    )

    p_conv = sub.add_parser("conversations", help="List conversations and groups")
    p_conv.add_argument("-q", "--query", help="Substring filter on name or conversation_id")
    p_conv.add_argument("-n", "--limit", type=int, default=50, help="Max results (default: 50)")
    p_conv.add_argument(
        "--active-only",
        action="store_true",
        help="Only show conversations with at least 1 message",
    )

    p_contacts = sub.add_parser("contacts", help="List direct contacts")
    p_contacts.add_argument("-q", "--query", help="Substring filter on name or wxid")
    p_contacts.add_argument("-n", "--limit", type=int, default=50, help="Max results (default: 50)")

    p_hist = sub.add_parser("history", help="Read messages from one conversation")
    p_hist.add_argument("chat", help="Conversation name or exact conversation_id")
    p_hist.add_argument("-n", "--limit", type=int, default=30, help="Max messages (default: 30)")
    p_hist.add_argument("--since", help="Start time (YYYY-MM-DD[ HH:MM] or unix timestamp)")
    p_hist.add_argument("--until", help="End time (YYYY-MM-DD[ HH:MM] or unix timestamp)")
    p_hist.add_argument("--days", type=float, default=30.0, help="Lookback days if --since omitted")

    p_search = sub.add_parser("search", help="Search messages across chats or within one chat")
    p_search.add_argument("query", help="Keyword to match in content, sender, or chat name")
    p_search.add_argument("--in", dest="chat", help="Restrict search to one conversation")
    p_search.add_argument("-n", "--limit", type=int, default=30, help="Max matches (default: 30)")
    p_search.add_argument("--since", help="Start time (YYYY-MM-DD[ HH:MM] or unix timestamp)")
    p_search.add_argument("--until", help="End time (YYYY-MM-DD[ HH:MM] or unix timestamp)")
    p_search.add_argument("--days", type=float, default=14.0, help="Lookback days if --since omitted")

    p_watch = sub.add_parser(
        "watch",
        help="Watch for new WeChat messages incrementally (streaming JSONL or --once polling)",
    )
    p_watch.add_argument(
        "--in",
        dest="conversations",
        action="append",
        default=[],
        help="Watch specific conversation (repeatable; name or exact conversation_id)",
    )
    p_watch.add_argument(
        "--from",
        dest="senders",
        action="append",
        default=[],
        help="Watch specific sender across chats (repeatable; contact name or wxid)",
    )
    p_watch.add_argument(
        "--keyword",
        dest="keywords",
        action="append",
        default=[],
        help="Case-insensitive keyword filter (repeatable; matches any)",
    )
    p_watch.add_argument(
        "--cursor",
        help="Persistent cursor name stored privately in ~/.local/share/wechat-local/cursors/<name>.json",
    )
    p_watch.add_argument(
        "--since",
        help="Start time when cursor does not exist (YYYY-MM-DD[ HH:MM] or unix timestamp)",
    )
    p_watch.add_argument(
        "-n",
        "--limit",
        type=int,
        default=50,
        help="Max messages per --once poll (default: 50, max: 500)",
    )
    p_watch.add_argument(
        "--once",
        action="store_true",
        help="Poll once, print JSON, update cursor, and exit (first run initializes without dumping history)",
    )
    p_watch.add_argument(
        "--interval",
        type=float,
        default=3.0,
        help="Polling interval in seconds for streaming mode (default: 3.0, min: 1.0)",
    )
    p_watch.add_argument(
        "--max-events",
        type=int,
        default=0,
        help="Exit 0 after emitting this many matching messages (0 = unlimited)",
    )
    p_watch.add_argument(
        "--timeout",
        type=float,
        default=0.0,
        help="Exit 124 after this many seconds (0 = unlimited)",
    )
    p_watch.add_argument(
        "--notify",
        action="store_true",
        help="Send a macOS notification for each matching message",
    )
    p_watch.add_argument(
        "--notify-redact",
        action="store_true",
        help="Hide message body in macOS notifications (requires --notify)",
    )
    p_watch.add_argument(
        "--exec",
        dest="exec_handler",
        help="Executable file to invoke per event with event JSON on stdin (shell=False)",
    )

    return parser


def _run_bootstrap(method: str) -> int:
    exe = shutil.which("chatlog-keeper")
    cmd = (
        [exe, "extract-key", "--source", "wechat", "--method", method]
        if exe
        else [sys.executable, "-m", "chatlog_keeper", "extract-key", "--source", "wechat", "--method", method]
    )
    result = subprocess.run(cmd, check=False)
    return int(result.returncode)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        _refuse_root()
        if args.command == "bootstrap":
            return _run_bootstrap(args.method)

        paths = StorePaths.from_environment()
        client = WeChatClient(ChatlogKeeperBackend())

        if args.command == "doctor":
            diag = client.diagnose()
            _dump_json(diag)
            return 0 if diag["ready"] else 1

        client.require_ready()

        if args.command == "conversations":
            _dump_json(
                client.list_conversations(
                    query=args.query,
                    limit=args.limit,
                    active_only=args.active_only,
                )
            )
            return 0

        if args.command == "contacts":
            _dump_json(client.list_contacts(query=args.query, limit=args.limit))
            return 0

        if args.command == "history":
            _dump_json(
                client.get_history(
                    args.chat,
                    limit=args.limit,
                    since=parse_time(args.since),
                    until=parse_time(args.until),
                    days=args.days,
                )
            )
            return 0

        if args.command == "search":
            _dump_json(
                client.search_messages(
                    args.query,
                    chat_ref=args.chat,
                    limit=args.limit,
                    since=parse_time(args.since),
                    until=parse_time(args.until),
                    days=args.days,
                )
            )
            return 0

        if args.command == "watch":
            watch_filter = WatchFilter(
                conversations=tuple(args.conversations),
                senders=tuple(args.senders),
                keywords=tuple(args.keywords),
            )
            since_ts = parse_time(args.since)
            if args.once:
                payload = poll_updates(
                    paths,
                    client,
                    cursor_name=args.cursor,
                    since=since_ts,
                    watch_filter=watch_filter,
                    limit=args.limit,
                )
                _dump_json(payload)
                return 0

            exec_path = validate_exec_handler(args.exec_handler) if args.exec_handler else None
            return run_watch_loop(
                paths,
                client,
                watch_filter=watch_filter,
                cursor_name=args.cursor,
                since=since_ts,
                interval=args.interval,
                max_events=args.max_events,
                timeout=args.timeout,
                notify=args.notify,
                notify_redact=args.notify_redact,
                exec_path=exec_path,
            )

        parser.error(f"unknown command: {args.command}")
        return 2
    except (StoreError, ValueError) as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
