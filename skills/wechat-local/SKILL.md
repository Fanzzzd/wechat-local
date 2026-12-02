---
name: wechat-local
description: Read, search, and watch macOS WeChat 4.x messages locally via the `wechat-local` CLI.
---

# wechat-local

Read-only local CLI for macOS WeChat 4.x backed by `chatlog-keeper`.

## Commands

```bash
wechat-local doctor
wechat-local conversations --active-only -n 30
wechat-local contacts -q "<name>"
wechat-local history "<chat_or_id>" -n 30 --days 7
wechat-local search "<query>" --in "<chat>" --days 14
```

## Watching for New Messages

```bash
# Poll once with a persistent cursor (first run initializes without dumping history)
wechat-local watch --cursor <name> --once

# Wait for one reply from a chat or sender (exit 0 on match, 124 on timeout)
wechat-local watch --in "<chat>" --from "<sender>" --cursor <name> --max-events 1 --timeout 1800

# Stream JSONL with redacted macOS notifications
wechat-local watch --keyword "<word>" --cursor <name> --notify --notify-redact
```

## Rules

- Never run with `sudo`.
- If `wechat-local doctor` reports `ready: false`, run `wechat-local bootstrap` once to extract keys.
- Resolve ambiguous chat or contact names by passing the exact `conversation_id` / `wxid`.
