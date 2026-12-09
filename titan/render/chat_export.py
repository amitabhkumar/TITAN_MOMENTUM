"""Read a posted assistant response on the active branch of a ChatGPT data export."""
from __future__ import annotations

import hashlib
import json
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

from markdown_it import MarkdownIt

from titan.storage.frozen_history import PublishedResponse


def read_posted_response(path: Path, response_id: str) -> PublishedResponse | None:
    """The operator supplies the official export. No transcript text is written or logged."""
    raw = path.read_bytes()
    payload = json.loads(raw)
    conversations = payload if isinstance(payload, list) else [payload]
    found = []
    for conversation in conversations:
        if not isinstance(conversation, dict):
            continue
        mapping = conversation.get("mapping")
        node_id = conversation.get("current_node")
        if not isinstance(mapping, dict):
            continue
        seen = set()
        while isinstance(node_id, str) and node_id not in seen:
            seen.add(node_id)
            node = mapping.get(node_id)
            if not isinstance(node, dict):
                break
            message = node.get("message")
            if isinstance(message, dict) and message.get("id") == response_id:
                found.append(message)
                break
            node_id = node.get("parent")
    if len(found) != 1:
        return None
    message = found[0]
    metadata = message.get("metadata") or {}
    content = message.get("content") or {}
    author = message.get("author") or {}
    if (not isinstance(author, dict) or author.get("role") != "assistant"
            or message.get("channel") not in (None, "final") or message.get("recipient") != "all"
            or message.get("status") != "finished_successfully" or message.get("end_turn") is not True
            or not isinstance(metadata, dict) or metadata.get("is_visually_hidden_from_conversation")
            or not isinstance(content, dict) or content.get("content_type") not in ("text", "multimodal_text")
            or not isinstance(content.get("parts"), list)):
        return None
    created = message.get("create_time")
    updated = message.get("update_time")
    if type(created) not in (float, int) or (updated is not None and type(updated) not in (float, int)):
        return None
    try:
        published_at = datetime.fromtimestamp(updated if updated is not None else created, tz=timezone.utc)
        if published_at < datetime.fromtimestamp(created, tz=timezone.utc):
            return None
    except (ValueError, OverflowError, OSError):
        return None
    markdown = "\n".join(part for part in content["parts"] if isinstance(part, str))
    tokens = MarkdownIt("commonmark", {"linkify": True}).enable("linkify").parse(markdown)
    links = []
    for token in tokens:
        href = ""
        visible = False
        for child in token.children or []:
            if child.type == "link_open":
                href, visible = child.attrGet("href") or "", False
            elif child.type == "link_close":
                if href and visible:
                    links.append(href)
                href = ""
            elif href and child.type in ("text", "code_inline"):
                visible |= any(not c.isspace() and not unicodedata.category(c).startswith("C") for c in child.content)

    return PublishedResponse(response_id=response_id, published_at=published_at, visible_urls=links,
                             evidence_source="chatgpt_export", evidence_sha256=hashlib.sha256(raw).hexdigest())
