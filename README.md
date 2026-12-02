# wechat-local

Read-only macOS local WeChat 4.x CLI with cursor-based real-time watching, built on top of [`chatlog-keeper`](https://github.com/labazhou2024/chatlog-keeper).

## Features

- Read-only local SQLCipher queries: `doctor`, `conversations`, `contacts`, `history`, `search`.
- Real-time `watch` with persistent private cursors (`~/.local/share/wechat-local/cursors/<name>.json`, `0700`/`0600`), dedup across same-second bursts and sharded `message_*.db` files, and low-CPU DB/WAL fingerprint gating.
- Flexible filtering: `--in <chat>` (repeatable), `--from <sender>` (repeatable), `--keyword <word>` (repeatable), strict ambiguity rejection for conversation and contact names.
- Automation-friendly exits and hooks: `--once` JSON polling, `--max-events N` (exit `0`), `--timeout S` (exit `124`), injection-safe macOS `--notify` (`--notify-redact`), and stdin-JSON `--exec <executable>` (`shell=False`).
- Refuses to run as `root`/`sudo` and never modifies `/Applications/WeChat.app` or disables SIP.

## Install

Requires macOS with WeChat 4.x and Python 3.10+.

```bash
uv venv .venv
uv pip install -e .
```

If you maintain a local checkout of `chatlog-keeper` (for example with newer WeChat build allowlist entries):

```bash
uv pip install -e /path/to/chatlog-keeper
uv pip install --no-deps -e .
```

## One-Time Key Extraction

Extract the local DB key once via `chatlog-keeper` (runs against a temporary debug copy; official `/Applications/WeChat.app` stays untouched):

```bash
wechat-local bootstrap
wechat-local doctor
```

Re-run `wechat-local bootstrap` only if WeChat rotates keys or after a major account re-login.

## Usage

```bash
# Health check
wechat-local doctor

# List conversations and contacts
wechat-local conversations --active-only -n 20
wechat-local contacts -q "Alice"

# Read conversation history or search messages
wechat-local history "Project Group" -n 30 --days 7
wechat-local search "deadline" --in "Project Group" --days 14

# Poll once with a persistent cursor (first call initializes without dumping history)
wechat-local watch --cursor inbox --once

# Wait for the next reply from a specific chat or sender (exit 0 on match, 124 on timeout)
wechat-local watch --in "Project Group" --from "Alice" --cursor alice-reply --max-events 1 --timeout 1800

# Stream matching events as JSONL with redacted macOS notifications or a hook script
wechat-local watch --keyword "urgent" --cursor alerts --notify --notify-redact
wechat-local watch --in "Project Group" --cursor hook --exec /path/to/handler.sh
```

## Security Model

- Never run `wechat-local` with `sudo`.
- Cursor files are written atomically with `0600` permissions inside a `0700` directory.
- `--notify` passes title and body strictly via `osascript` `argv` (never interpolated into AppleScript source).
- `--exec` validates that the target is an existing executable file and invokes it with `shell=False`, event JSON on stdin, and a 15-second timeout.
- Read-only by design: this tool never sends messages.

## Development

```bash
uv pip install -e ".[dev]"
uv run pytest
```
