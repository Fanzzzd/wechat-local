"""WeChat 4.x local query client backed by chatlog-keeper."""

from __future__ import annotations

import hashlib
import time
from datetime import datetime
from typing import Any, Protocol, Sequence

from .store import MAX_SEEN_IDS, CursorState, StoreError

OVERLAP_SECONDS = 5.0
INITIAL_LOOKBACK_SECONDS = 3600.0
SEEN_WINDOW_SECONDS = 120.0


def ts_epoch(value: Any) -> float:
    if isinstance(value, datetime):
        return value.timestamp()
    if value is None:
        return 0.0
    return float(value)


def fmt_ts(value: Any) -> str:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if value:
        return datetime.fromtimestamp(float(value)).strftime("%Y-%m-%d %H:%M:%S")
    return ""


def parse_time(value: str | None) -> float | None:
    if not value:
        return None
    raw = value.strip()
    try:
        return float(raw)
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(raw, fmt).timestamp()
        except ValueError:
            continue
    try:
        return datetime.fromisoformat(raw).timestamp()
    except ValueError as error:
        raise ValueError(
            f"invalid time format '{value}'; use YYYY-MM-DD, YYYY-MM-DD HH:MM, or unix timestamp"
        ) from error


def message_dedup_key(msg: dict[str, Any]) -> str:
    """Return a deterministic dedup key that handles same-second bursts and cross-shard reads."""
    conv = str(msg.get("conversation_id") or "")
    server_id = str(msg.get("server_id") or "").strip()
    if server_id and server_id != "0":
        return f"{conv}|sid:{server_id}"
    ts = float(msg.get("timestamp") or 0.0)
    sender = str(msg.get("sender_id") or "")
    content = str(msg.get("content") or "")
    digest = hashlib.sha1(f"{sender}|{content}".encode("utf-8")).hexdigest()[:12]
    return f"{conv}|ts:{ts:.3f}|h:{digest}"


def normalize_message(raw: Any) -> dict[str, Any]:
    """Normalize a chatlog-keeper WxMessage or dict into a stable JSON-serializable record."""
    if isinstance(raw, dict):
        ts = ts_epoch(raw.get("timestamp"))
        conv_id = str(raw.get("conversation_id") or raw.get("chat_name") or "")
        conv_name = str(raw.get("conversation_name") or raw.get("chat_display_name") or conv_id)
        sender_id = str(raw.get("sender_id") or raw.get("sender") or "")
        sender_display = str(raw.get("sender_display") or raw.get("sender_display_name") or sender_id)
        content = str(raw.get("content") or "")
        msg_type = str(raw.get("msg_type") or "text")
        is_group = bool(raw.get("is_group") if "is_group" in raw else raw.get("is_group_chat", False))
        server_id = str(raw.get("server_id") or "")
    else:
        ts = ts_epoch(getattr(raw, "timestamp", 0.0))
        conv_id = str(getattr(raw, "chat_name", "") or "")
        conv_name = str(getattr(raw, "chat_display_name", "") or conv_id)
        sender_id = str(getattr(raw, "sender", "") or "")
        sender_display = str(getattr(raw, "sender_display_name", "") or sender_id)
        content = str(getattr(raw, "content", "") or "")
        msg_type = str(getattr(raw, "msg_type", "text") or "text")
        is_group = bool(getattr(raw, "is_group_chat", False))
        server_id = str(getattr(raw, "server_id", "") or "")

    record = {
        "timestamp": ts,
        "time": fmt_ts(ts),
        "conversation_id": conv_id,
        "conversation_name": conv_name,
        "is_group": is_group,
        "sender_id": sender_id,
        "sender_display": sender_display,
        "msg_type": msg_type,
        "content": content,
        "server_id": server_id,
    }
    record["event_key"] = message_dedup_key(record)
    return record


class WeChatBackend(Protocol):
    """Minimal backend interface so tests can inject a synthetic DB without real WeChat data."""

    def diagnose(self) -> dict[str, Any]: ...

    def read_conversation_directory(self) -> list[dict[str, Any]] | None: ...

    def read_after(
        self,
        since_ts: float,
        chat_name: str | None = None,
        until_ts: float | None = None,
    ) -> list[Any]: ...


class ChatlogKeeperBackend:
    """Default WeChat 4.x backend backed by chatlog_keeper.wechat_db.WeChatDBReader."""

    def __init__(self) -> None:
        try:
            from chatlog_keeper.wechat_db import WeChatDBReader
        except ImportError as error:
            raise StoreError(
                "chatlog-keeper is not installed in this environment; install it before running wechat-local"
            ) from error
        self._reader = WeChatDBReader(allow_live_key_extract=False)
        self._reader.initialize()

    def diagnose(self) -> dict[str, Any]:
        return dict(self._reader.diagnose())

    def read_conversation_directory(self) -> list[dict[str, Any]] | None:
        entries = self._reader.read_conversation_directory()
        return list(entries) if entries is not None else None

    def read_after(
        self,
        since_ts: float,
        chat_name: str | None = None,
        until_ts: float | None = None,
    ) -> list[Any]:
        return list(
            self._reader.read_after(
                since_ts=since_ts,
                chat_name=chat_name,
                until_ts=until_ts,
            )
        )


def _format_candidates(items: Sequence[dict[str, Any]], limit: int = 8) -> str:
    shown = [
        f"{item.get('label') or item.get('conversation_id')} ({item.get('conversation_id')})"
        for item in items[:limit]
    ]
    suffix = f" ... (+{len(items) - limit} more)" if len(items) > limit else ""
    return ", ".join(shown) + suffix


class WeChatClient:
    """High-level query and incremental polling client over a WeChatBackend."""

    def __init__(self, backend: WeChatBackend) -> None:
        self.backend = backend

    def diagnose(self) -> dict[str, Any]:
        info = self.backend.diagnose()
        db_files = info.get("db_files_found") or []
        per_db_keys = int(info.get("per_db_keys_count") or 0)
        ready = bool(info.get("wxid_dir") and db_files and per_db_keys > 0)
        return {
            "ready": ready,
            "wxid_dir": info.get("wxid_dir"),
            "weixin_pids": list(info.get("weixin_pids") or []),
            "db_files_found": list(db_files),
            "per_db_keys_count": per_db_keys,
            "key_extracted": bool(info.get("key_extracted")),
            "key_length": int(info.get("key_length") or 0),
        }

    def require_ready(self) -> dict[str, Any]:
        diag = self.diagnose()
        if not diag["ready"]:
            raise StoreError(
                "local WeChat DB is not ready (missing key or DB files); "
                "run `wechat-local bootstrap` or `chatlog-keeper extract-key --source wechat --method active` first"
            )
        return diag

    def _directory(self) -> list[dict[str, Any]]:
        entries = self.backend.read_conversation_directory()
        if entries is None:
            raise StoreError("failed to read WeChat conversation directory")
        return entries

    def list_conversations(
        self,
        *,
        query: str | None = None,
        limit: int = 50,
        active_only: bool = False,
    ) -> dict[str, Any]:
        entries = self._directory()
        total = len(entries)
        if active_only:
            entries = [e for e in entries if int(e.get("message_count") or 0) > 0]
        if query:
            q = query.lower()
            entries = [
                e
                for e in entries
                if q in str(e.get("label") or "").lower()
                or q in str(e.get("conversation_id") or "").lower()
            ]
        entries.sort(
            key=lambda e: (
                -int(e.get("message_count") or 0),
                str(e.get("label") or ""),
                str(e.get("conversation_id") or ""),
            )
        )
        return {
            "total": total,
            "matched": len(entries),
            "conversations": entries[:limit],
        }

    def list_contacts(
        self,
        *,
        query: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        entries = [
            e
            for e in self._directory()
            if str(e.get("conversation_type") or "") != "group"
        ]
        total = len(entries)
        if query:
            q = query.lower()
            entries = [
                e
                for e in entries
                if q in str(e.get("label") or "").lower()
                or q in str(e.get("conversation_id") or "").lower()
            ]
        entries.sort(
            key=lambda e: (
                -int(e.get("message_count") or 0),
                str(e.get("label") or ""),
                str(e.get("conversation_id") or ""),
            )
        )
        return {
            "total": total,
            "matched": len(entries),
            "contacts": entries[:limit],
        }

    def resolve_conversation(self, ref: str) -> tuple[str, str]:
        """Resolve a conversation ID or display name strictly; reject ambiguous matches."""
        ref_clean = ref.strip()
        if not ref_clean:
            raise ValueError("conversation reference must not be empty")
        entries = self._directory()

        # 1. Exact conversation_id match
        for entry in entries:
            if str(entry.get("conversation_id") or "") == ref_clean:
                cid = str(entry["conversation_id"])
                return cid, str(entry.get("label") or cid)

        ref_lower = ref_clean.lower()

        # 2. Exact label match (case-insensitive)
        exact_label = [
            e for e in entries if str(e.get("label") or "").strip().lower() == ref_lower
        ]
        if len(exact_label) == 1:
            cid = str(exact_label[0]["conversation_id"])
            return cid, str(exact_label[0].get("label") or cid)
        if len(exact_label) > 1:
            raise ValueError(
                f"ambiguous conversation '{ref}'; exact label matches multiple chats: "
                f"{_format_candidates(exact_label)}. Pass an exact conversation_id."
            )

        # 3. Substring match on label or conversation_id
        partial = [
            e
            for e in entries
            if ref_lower in str(e.get("label") or "").lower()
            or ref_lower in str(e.get("conversation_id") or "").lower()
        ]
        if len(partial) == 1:
            cid = str(partial[0]["conversation_id"])
            return cid, str(partial[0].get("label") or cid)
        if len(partial) > 1:
            partial.sort(key=lambda e: -int(e.get("message_count") or 0))
            raise ValueError(
                f"ambiguous conversation '{ref}'; matches {len(partial)} chats: "
                f"{_format_candidates(partial)}. Pass a more specific name or exact conversation_id."
            )
        raise ValueError(f"conversation not found: '{ref}'")

    def resolve_sender(self, ref: str) -> dict[str, str]:
        """Resolve a sender filter against contacts, or fall back to exact literal match."""
        ref_clean = ref.strip()
        if not ref_clean:
            raise ValueError("sender reference must not be empty")
        contacts = [
            e
            for e in self._directory()
            if str(e.get("conversation_type") or "") != "group"
        ]

        # 1. Exact wxid match in contacts
        for entry in contacts:
            if str(entry.get("conversation_id") or "") == ref_clean:
                return {
                    "sender_id": str(entry["conversation_id"]),
                    "display_name": str(entry.get("label") or entry["conversation_id"]),
                    "match_mode": "contact",
                }

        ref_lower = ref_clean.lower()

        # 2. Exact label match
        exact = [
            e for e in contacts if str(e.get("label") or "").strip().lower() == ref_lower
        ]
        if len(exact) == 1:
            return {
                "sender_id": str(exact[0]["conversation_id"]),
                "display_name": str(exact[0].get("label") or exact[0]["conversation_id"]),
                "match_mode": "contact",
            }
        if len(exact) > 1:
            raise ValueError(
                f"ambiguous sender '{ref}'; matches multiple contacts: "
                f"{_format_candidates(exact)}. Pass an exact wxid."
            )

        # 3. Substring match in contacts
        partial = [
            e
            for e in contacts
            if ref_lower in str(e.get("label") or "").lower()
            or ref_lower in str(e.get("conversation_id") or "").lower()
        ]
        if len(partial) == 1:
            return {
                "sender_id": str(partial[0]["conversation_id"]),
                "display_name": str(partial[0].get("label") or partial[0]["conversation_id"]),
                "match_mode": "contact",
            }
        if len(partial) > 1:
            partial.sort(key=lambda e: -int(e.get("message_count") or 0))
            raise ValueError(
                f"ambiguous sender '{ref}'; matches {len(partial)} contacts: "
                f"{_format_candidates(partial)}. Pass a more specific name or exact wxid."
            )

        # 4. Non-friend group member or raw wxid: match exact sender_id or case-insensitive sender_display
        return {
            "sender_id": ref_clean,
            "display_name": ref_clean,
            "match_mode": "literal",
        }

    def get_history(
        self,
        chat_ref: str,
        *,
        limit: int = 30,
        since: float | None = None,
        until: float | None = None,
        days: float = 30.0,
    ) -> dict[str, Any]:
        cid, label = self.resolve_conversation(chat_ref)
        effective_since = since if since is not None else (time.time() - days * 86400.0)
        raw_msgs = self.backend.read_after(
            since_ts=max(0.0, effective_since - 1.0),
            chat_name=cid,
            until_ts=until,
        )
        normalized = [
            m
            for m in (normalize_message(raw) for raw in raw_msgs)
            if m["conversation_id"] == cid and m["timestamp"] >= effective_since
        ]
        normalized.sort(key=lambda m: (m["timestamp"], m["server_id"], m["event_key"]))
        return {
            "conversation_id": cid,
            "conversation_name": label,
            "since": fmt_ts(effective_since),
            "total_in_window": len(normalized),
            "messages": normalized[-limit:] if limit > 0 else normalized,
        }

    def search_messages(
        self,
        query: str,
        *,
        chat_ref: str | None = None,
        limit: int = 30,
        since: float | None = None,
        until: float | None = None,
        days: float = 14.0,
    ) -> dict[str, Any]:
        q = query.strip()
        if not q:
            raise ValueError("search query must not be empty")
        cid: str | None = None
        if chat_ref:
            cid, _ = self.resolve_conversation(chat_ref)
        effective_since = since if since is not None else (time.time() - days * 86400.0)
        raw_msgs = self.backend.read_after(
            since_ts=max(0.0, effective_since - 1.0),
            chat_name=cid,
            until_ts=until,
        )
        q_lower = q.lower()
        hits: list[dict[str, Any]] = []
        for raw in raw_msgs:
            msg = normalize_message(raw)
            if cid is not None and msg["conversation_id"] != cid:
                continue
            if msg["timestamp"] < effective_since:
                continue
            if (
                q_lower in msg["content"].lower()
                or q_lower in msg["sender_display"].lower()
                or q_lower in msg["conversation_name"].lower()
            ):
                hits.append(msg)
        hits.sort(key=lambda m: (m["timestamp"], m["server_id"], m["event_key"]))
        return {
            "query": q,
            "conversation_id": cid,
            "since": fmt_ts(effective_since),
            "total_matches": len(hits),
            "messages": hits[-limit:] if limit > 0 else hits,
        }

    def latest_watermark(
        self,
        *,
        now_ts: float | None = None,
        lookback_seconds: float = INITIAL_LOOKBACK_SECONDS,
    ) -> CursorState:
        """Build an initial cursor at current latest state without emitting history."""
        now = float(now_ts if now_ts is not None else time.time())
        recent_raw = self.backend.read_after(since_ts=max(0.0, now - lookback_seconds))
        recent = [normalize_message(raw) for raw in recent_raw]
        watermark = now
        if recent:
            max_ts = max(m["timestamp"] for m in recent)
            watermark = max(now, max_ts)
        cutoff = watermark - SEEN_WINDOW_SECONDS
        seen = [
            m["event_key"]
            for m in sorted(recent, key=lambda m: (m["timestamp"], m["server_id"], m["event_key"]))
            if m["timestamp"] >= cutoff
        ]
        return CursorState(
            watermark_ts=watermark,
            seen_ids=seen[-MAX_SEEN_IDS:],
            updated_at=int(now),
        )

    def fetch_new_messages(
        self,
        state: CursorState,
        *,
        conversation_ids: Sequence[str] | None = None,
        sender_filters: Sequence[dict[str, str]] | None = None,
        keywords: Sequence[str] | None = None,
        limit: int = 100,
        overlap_seconds: float = OVERLAP_SECONDS,
        inclusive_since: bool = False,
    ) -> tuple[list[dict[str, Any]], CursorState]:
        """Fetch incremental messages newer than cursor state with dedup across bursts."""
        conv_set = set(conversation_ids or ())
        single_chat = next(iter(conv_set)) if len(conv_set) == 1 else None
        kw_lower = [k.lower() for k in (keywords or ()) if k]

        if inclusive_since:
            query_since = max(0.0, state.watermark_ts - 1.0)
            min_ts = state.watermark_ts
        else:
            query_since = max(0.0, state.watermark_ts - overlap_seconds)
            min_ts = query_since

        raw_msgs = self.backend.read_after(since_ts=query_since, chat_name=single_chat)
        normalized = [normalize_message(raw) for raw in raw_msgs]
        normalized.sort(key=lambda m: (m["timestamp"], m["server_id"], m["event_key"]))

        seen_list = list(state.seen_ids)
        seen_set = set(seen_list)
        watermark = float(state.watermark_ts)
        matched: list[dict[str, Any]] = []

        for msg in normalized:
            if msg["timestamp"] < min_ts:
                continue
            key = msg["event_key"]
            if key in seen_set:
                continue

            if _message_matches(msg, conv_set, sender_filters, kw_lower):
                matched.append(msg)
                seen_list.append(key)
                seen_set.add(key)
                if msg["timestamp"] > watermark:
                    watermark = msg["timestamp"]
                if limit > 0 and len(matched) >= limit:
                    break
            else:
                seen_list.append(key)
                seen_set.add(key)
                if msg["timestamp"] > watermark:
                    watermark = msg["timestamp"]

        next_state = CursorState(
            watermark_ts=watermark,
            seen_ids=seen_list[-MAX_SEEN_IDS:],
            updated_at=int(time.time()),
        )
        return matched, next_state


def _message_matches(
    msg: dict[str, Any],
    conv_set: set[str],
    sender_filters: Sequence[dict[str, str]] | None,
    kw_lower: Sequence[str],
) -> bool:
    if conv_set and msg["conversation_id"] not in conv_set:
        return False

    if sender_filters:
        sender_id = msg["sender_id"]
        sender_display_lower = msg["sender_display"].strip().lower()
        sender_ok = False
        for sf in sender_filters:
            target_id = sf.get("sender_id", "")
            target_name = sf.get("display_name", "").strip().lower()
            if sender_id == target_id or (target_name and sender_display_lower == target_name):
                sender_ok = True
                break
        if not sender_ok:
            return False

    if kw_lower:
        haystack = msg["content"].lower()
        if not any(kw in haystack for kw in kw_lower):
            return False

    return True
