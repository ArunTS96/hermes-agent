"""Outbound SimpleX acknowledgement reactions."""
import json

import pytest

from gateway.config import Platform, PlatformConfig
from gateway.platforms.event import MessageEvent, ProcessingOutcome
from gateway.session import SessionSource
from plugins.platforms.simplex.adapter import SimplexAdapter


class _SilentSocket:
    """Accepts writes and never answers: a reaction must not wait for a reply."""

    def __init__(self):
        self.commands = []

    async def send(self, raw):
        self.commands.append(json.loads(raw)["cmd"])


def _adapter(**extra):
    adapter = SimplexAdapter(PlatformConfig(enabled=True, extra={"ws_url": "ws://localhost:5225", **extra}))
    adapter._ws = _SilentSocket()
    return adapter


def _event(chat_id, message_id):
    source = SessionSource(platform=Platform("simplex"), chat_id=chat_id, user_id="42")
    return MessageEvent(source=source, text="hi", message_id=message_id)


def _reaction(target, item, state, emoji):
    return f"/_reaction {target} {item} {state} " + json.dumps({"type": "emoji", "emoji": emoji}, ensure_ascii=False)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("chat_id", "target", "outcome", "final"),
    [
        ("42", "@42", ProcessingOutcome.SUCCESS, "✅"),
        ("group:7", "#7", ProcessingOutcome.FAILURE, "👎"),
        ("42", "@42", ProcessingOutcome.CANCELLED, None),
    ],
)
async def test_ack_is_swapped_for_outcome_without_waiting_for_the_daemon(chat_id, target, outcome, final):
    adapter = _adapter()
    event = _event(chat_id, "12")
    await adapter.on_processing_start(event)
    await adapter.on_processing_complete(event, outcome)
    expected = [_reaction(target, 12, "on", "👍"), _reaction(target, 12, "off", "👍")]
    if final:
        expected.append(_reaction(target, 12, "on", final))
    assert adapter._ws.commands == expected
    assert not adapter._pending_responses


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("extra", "message_id"), [({"reactions": False}, "12"), ({"reactions": "off"}, "12"), ({}, None), ({}, "²")])
async def test_no_reaction_when_disabled_or_without_a_numeric_item_id(extra, message_id):
    adapter = _adapter(**extra)
    event = _event("42", message_id)
    await adapter.on_processing_start(event)
    await adapter.on_processing_complete(event, ProcessingOutcome.SUCCESS)
    assert adapter._ws.commands == []


@pytest.mark.asyncio
@pytest.mark.parametrize(("meta", "expected"), [({"itemId": 0}, "0"), ({}, None)])
async def test_inbound_item_id_becomes_message_id(meta, expected):
    adapter = _adapter()
    captured = []
    adapter._enqueue_text_event = captured.append
    await adapter._handle_chat_item({
        "chatInfo": {"type": "direct", "contact": {"contactId": 42, "localDisplayName": "Alice"}},
        "chatItem": {
            "meta": {"itemTs": "2026-01-01T00:00:00Z", **meta},
            "chatDir": {"type": "directRcv"},
            "content": {"type": "rcvMsgContent", "msgContent": {"type": "text", "text": "ping"}},
        },
    })
    assert [event.message_id for event in captured] == [expected]
