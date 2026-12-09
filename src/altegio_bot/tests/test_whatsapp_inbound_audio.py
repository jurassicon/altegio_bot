"""Inbound WhatsApp audio → one playable Chatwoot attachment.

What this module is about: a customer sends a voice note or an audio file, and
the operator gets ONE incoming Chatwoot message with a playable recording in
the right conversation — after which an ordinary text reply to that recording
links to it natively through the mechanism that already exists.

The defect it pins down is silence rather than an error. ``extract_message_text``
returns ``""`` for ``type: "audio"``, so the worker's ``if text and cmd is None``
branch was never entered: the event was marked processed with no Chatwoot
message id and no destination conversation, and the recording was never shown to
anybody. ``test_audio_without_the_audio_branch_is_dropped`` keeps that stated
rather than remembered.

Exactly-once is NOT answered by searching Chatwoot, and the tests say why: a
bounded page walk of a long conversation runs out of budget (so refusing to
deliver would mean a first recording never arrives in a busy chat), and an
empty answer moments after a timed-out POST is not proof that nothing was
created. The right to POST comes from a durable claim in
``whatsapp_inbound_audio_deliveries``; the bounded search only ever settles an
attempt that claim says was begun.

Every expectation here is derived from a contract — Meta's two-step media API,
Chatwoot's attachment endpoint, the project's own routing rules — never from
what the code currently answers. Preconditions are synthetic fixtures; external
HTTP is mocked with ``respx`` under ``assert_all_mocked=True``, so an unmocked
real request to Meta or Chatwoot fails loudly instead of leaking. Each negative
scenario carries a sensitivity check: the guard under test is mutated, the
scenario is shown to change, and ``monkeypatch`` rolls the mutation back.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import quote

import httpx
import pytest
import respx
from sqlalchemy import select
from sqlalchemy import update as sa_update

import altegio_bot.chatwoot_client as cc
import altegio_bot.whatsapp_media as wm
import altegio_bot.workers.whatsapp_inbox_worker as worker
from altegio_bot.chatwoot_client import (
    ChatwootAttachmentError,
    ChatwootClient,
    IncomingAudioLookup,
    build_chatwoot_installation_id,
    build_chatwoot_scope_id,
)
from altegio_bot.models.models import (
    Client,
    WhatsAppEvent,
    WhatsAppInboundAudioDelivery,
    WhatsAppSender,
)
from altegio_bot.providers.base import WhatsAppProvider
from altegio_bot.request_log_redaction import (
    RequestLogRedactingFilter,
    ensure_request_log_redaction,
)
from altegio_bot.settings import settings
from altegio_bot.whatsapp_consent import extract_inbound_receipts, record_inbound_receipts
from altegio_bot.whatsapp_inbound_audio_registry import (
    claim_audio_delivery,
    deliveries_needing_attention,
    find_audio_delivery,
    release_audio_delivery_claim,
    settle_audio_delivery,
)
from altegio_bot.whatsapp_media import (
    INBOUND_AUDIO_MAX_BYTES,
    InboundMediaError,
    download_inbound_audio,
    normalize_audio_mime_type,
    safe_audio_filename,
)
from altegio_bot.workers.whatsapp_inbox_worker import _extract_actions, handle_event

# ---------------------------------------------------------------------------
# Synthetic world. No value here is taken from the production deployment: the
# task states explicitly that the real inbox (8) and conversation (945) must
# not decide routing, so nothing is pinned to them.
# ---------------------------------------------------------------------------

PHONE_NUMBER_ID = "PNID-AUDIO-ROUTE"
FOREIGN_PHONE_NUMBER_ID = "PNID-SOMEBODY-ELSE"
FROM_PHONE = "49555111222"
PHONE_E164 = "+49555111222"

AUDIO_WAMID = "wamid.AUDIO-ONE"
MEDIA_ID = "MEDIA-5577"
VOICE_MIME = "audio/ogg; codecs=opus"
OGG_BYTES = b"OggS\x00\x02audio-voice-note-bytes"
MP3_BYTES = b"ID3\x04\x00audio-file-bytes"

GRAPH_URL = "https://graph.facebook.com"
API_VERSION = "v21.0"
ACCESS_TOKEN = "META-ACCESS-TOKEN-NEVER-LOGGED"
MEDIA_METADATA_URL = f"{GRAPH_URL}/{API_VERSION}/{MEDIA_ID}"
MEDIA_DOWNLOAD_URL = "https://lookaside.fbsbx.com/whatsapp_business/attachments/?mid=MEDIA-5577&hash=secret-hash"

CHATWOOT_BASE_URL = "https://chatwoot.test"
CHATWOOT_ACCOUNT_ID = 1
CHATWOOT_INBOX_ID = 4201
CHATWOOT_TENANT_INBOX_ID = 4301
CHATWOOT_CONTACT_ID = 5001
CHATWOOT_CONVERSATION_ID = 77001
CHATWOOT_AUDIO_MESSAGE_ID = 90001
CHATWOOT_TEXT_MESSAGE_ID = 90002


class _CaptureProvider(WhatsAppProvider):
    """Records any WhatsApp send. Audio must never produce one."""

    def __init__(self) -> None:
        self.sent: list[tuple[int, str, str]] = []

    async def send(
        self,
        sender_id: int,
        phone_e164: str,
        text: str,
        contact_name: str | None = None,
    ) -> str:
        self.sent.append((sender_id, phone_e164, text))
        return "wamid.SHOULD-NEVER-HAPPEN"


def _audio_message(
    *,
    wamid: str = AUDIO_WAMID,
    media_id: object = MEDIA_ID,
    mime_type: object = VOICE_MIME,
    voice: bool | None = True,
    from_phone: str = FROM_PHONE,
    context_id: str | None = None,
    audio: object = None,
) -> dict[str, Any]:
    audio_object: Any
    if audio is not None:
        audio_object = audio
    else:
        audio_object = {"id": media_id, "mime_type": mime_type}
        if voice is not None:
            audio_object["voice"] = voice
    msg: dict[str, Any] = {
        "from": from_phone,
        "id": wamid,
        "timestamp": "1700000000",
        "type": "audio",
        "audio": audio_object,
    }
    if context_id is not None:
        msg["context"] = {"id": context_id}
    return msg


def _text_message(
    text: str,
    *,
    wamid: str,
    from_phone: str = FROM_PHONE,
    context_id: str | None = None,
) -> dict[str, Any]:
    msg: dict[str, Any] = {
        "from": from_phone,
        "id": wamid,
        "timestamp": "1700000001",
        "type": "text",
        "text": {"body": text},
    }
    if context_id is not None:
        msg["context"] = {"id": context_id}
    return msg


def _payload(
    *messages: dict[str, Any],
    phone_number_id: str = PHONE_NUMBER_ID,
) -> dict[str, Any]:
    return {
        "entry": [
            {
                "changes": [
                    {
                        "value": {
                            "metadata": {"phone_number_id": phone_number_id},
                            "messages": list(messages),
                        }
                    }
                ]
            }
        ]
    }


def _event(payload: dict[str, Any], *, dedupe_key: str = "wa:audio-1") -> WhatsAppEvent:
    return WhatsAppEvent(
        dedupe_key=dedupe_key,
        status="received",
        error=None,
        query={},
        headers={},
        payload=payload,
    )


# ---------------------------------------------------------------------------
# _extract_actions — the audio action
# ---------------------------------------------------------------------------


def test_voice_note_becomes_an_audio_action() -> None:
    actions = _extract_actions(_payload(_audio_message()))

    assert len(actions) == 1
    action = actions[0]
    assert action["kind"] == "audio"
    assert action["media_id"] == MEDIA_ID
    assert action["media_mime_type"] == VOICE_MIME
    assert action["media_voice"] is True
    assert action["whatsapp_message_id"] == AUDIO_WAMID
    assert action["phone_e164"] == PHONE_E164
    assert action["phone_number_id"] == PHONE_NUMBER_ID
    # No text and no command: a recording must never reach STOP/START/promo.
    assert action["text"] == ""
    assert action["cmd"] is None


def test_plain_audio_file_without_the_voice_flag_is_an_audio_action() -> None:
    """``voice`` marks a recorded note; an uploaded file simply omits it.

    Both are the customer sending audio, so neither may depend on the flag.
    """
    actions = _extract_actions(_payload(_audio_message(mime_type="audio/mpeg", voice=None)))

    assert actions[0]["kind"] == "audio"
    assert actions[0]["media_voice"] is False
    assert actions[0]["media_mime_type"] == "audio/mpeg"


def test_audio_action_carries_its_reply_context() -> None:
    actions = _extract_actions(_payload(_audio_message(context_id="wamid.OPERATOR")))

    assert actions[0]["reply_to_provider_message_id"] == "wamid.OPERATOR"


@pytest.mark.parametrize("hostile_audio", ["not-a-dict", 42, [], None, {"id": 17}, {"id": "  "}])
def test_malformed_audio_object_yields_an_action_without_a_media_id(hostile_audio: object) -> None:
    """A malformed ``audio`` leaf is narrowed, never crashed on.

    The action is still produced so the worker fails the event closed with a
    diagnosable reason, rather than silently dropping a message a customer
    believes was delivered.
    """
    payload = _payload(_audio_message())
    payload["entry"][0]["changes"][0]["value"]["messages"][0]["audio"] = hostile_audio

    actions = _extract_actions(payload)

    assert actions[0]["kind"] == "audio"
    assert actions[0]["media_id"] is None


def test_audio_keeps_the_positional_join_with_the_inbound_receipts() -> None:
    """``_actions_on_allowed_routes`` joins actions to receipts BY POSITION.

    The two readings of one payload must therefore agree on which messages
    exist. Audio changes nothing about that only as long as both walkers keep
    counting it, which is what this asserts — including a reaction and a message
    whose sender cannot be normalised, the one kind both sides skip.
    """
    payload = _payload(
        _text_message("Hallo", wamid="wamid.T1"),
        _audio_message(wamid="wamid.A1"),
        {"from": "not-a-phone", "id": "wamid.BAD", "type": "text", "text": {"body": "x"}},
        {
            "from": FROM_PHONE,
            "id": "wamid.R1",
            "type": "reaction",
            "reaction": {"emoji": "👍", "message_id": "wamid.A1"},
        },
        _audio_message(wamid="wamid.A2", mime_type="audio/mp4", voice=None),
    )

    actions = _extract_actions(payload)
    receipts = extract_inbound_receipts(payload, observed_at=datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc))

    assert [action.get("kind") for action in actions] == [None, "audio", "reaction", "audio"]
    assert len(receipts) == len(actions)
    assert [receipt.message_index for receipt in receipts] == [0, 1, 2, 3]
    assert [receipt.whatsapp_message_id for receipt in receipts] == [
        "wamid.T1",
        "wamid.A1",
        "wamid.R1",
        "wamid.A2",
    ]
    assert all(receipt.wa_address == action["phone_e164"] for receipt, action in zip(receipts, actions))


# ---------------------------------------------------------------------------
# whatsapp_media — normalisation and filename composition
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value,expected",
    [
        ("audio/ogg; codecs=opus", "audio/ogg"),
        ("AUDIO/OGG", "audio/ogg"),
        ("  audio/mpeg  ", "audio/mpeg"),
        ("audio/mp4;codecs=mp4a.40.2", "audio/mp4"),
        ("", None),
        ("   ", None),
        (b"audio/ogg", None),
        (17, None),
        (None, None),
    ],
)
def test_normalize_audio_mime_type(value: object, expected: str | None) -> None:
    assert normalize_audio_mime_type(value) == expected


@pytest.mark.parametrize(
    "media_id,mime_type,expected",
    [
        (MEDIA_ID, "audio/ogg", "wa-audio-MEDIA-5577.ogg"),
        ("../../etc/passwd", "audio/mpeg", "wa-audio-etcpasswd.mp3"),
        ('a"\r\nContent-Type: text/html', "audio/mp4", "wa-audio-aContent-Typetexthtml.m4a"),
        ("", "audio/amr", "wa-audio-audio.amr"),
        ("___", "audio/aac", "wa-audio-audio.aac"),
    ],
)
def test_safe_audio_filename_cannot_carry_a_path_or_a_header_break(
    media_id: str,
    mime_type: str,
    expected: str,
) -> None:
    """The filename is COMPOSED here, never taken from the payload.

    A separator, a quote or a CRLF in the name would be a multipart header
    injection; the character class allows none of them through.
    """
    result = safe_audio_filename(media_id, mime_type)

    assert result == expected
    assert not any(ch in result for ch in '/\\"\r\n\x00')


# ---------------------------------------------------------------------------
# whatsapp_media — the two-step Meta retrieval
# ---------------------------------------------------------------------------


@pytest.fixture
def meta_access(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "whatsapp_access_token", ACCESS_TOKEN)
    monkeypatch.setattr(settings, "whatsapp_graph_url", GRAPH_URL)
    monkeypatch.setattr(settings, "whatsapp_api_version", API_VERSION)


def _metadata_response(
    *,
    mime_type: str | None = VOICE_MIME,
    file_size: object = len(OGG_BYTES),
    url: object = MEDIA_DOWNLOAD_URL,
) -> httpx.Response:
    body: dict[str, Any] = {"id": MEDIA_ID, "messaging_product": "whatsapp"}
    if url is not None:
        body["url"] = url
    if mime_type is not None:
        body["mime_type"] = mime_type
    if file_size is not None:
        body["file_size"] = file_size
    return httpx.Response(200, json=body)


async def test_voice_note_is_retrieved_in_two_legs_scoped_to_the_route(meta_access: None) -> None:
    """Metadata first, then the short-lived link, both with the same bearer.

    ``phone_number_id`` is the business number the message arrived on — the
    media read is scoped to it, not to whatever number happens to be configured.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        metadata = router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        audio = await download_inbound_audio(
            media_id=MEDIA_ID,
            phone_number_id=PHONE_NUMBER_ID,
            declared_mime_type=VOICE_MIME,
            voice=True,
        )

    assert audio.content == OGG_BYTES
    assert audio.mime_type == "audio/ogg"
    assert audio.filename == f"wa-audio-{MEDIA_ID}.ogg"
    assert audio.voice is True
    assert audio.size_bytes == len(OGG_BYTES)

    metadata_request = metadata.calls.last.request
    assert metadata_request.url.params["phone_number_id"] == PHONE_NUMBER_ID
    assert metadata_request.headers["authorization"] == f"Bearer {ACCESS_TOKEN}"
    assert download.calls.last.request.headers["authorization"] == f"Bearer {ACCESS_TOKEN}"


async def test_plain_audio_file_uses_the_media_type_meta_reports(meta_access: None) -> None:
    """Meta's metadata is authoritative; the webhook's own type is a fallback."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(
            return_value=_metadata_response(mime_type="audio/mpeg", file_size=len(MP3_BYTES))
        )
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP3_BYTES))

        audio = await download_inbound_audio(
            media_id=MEDIA_ID,
            phone_number_id=PHONE_NUMBER_ID,
            declared_mime_type="audio/ogg",
            voice=False,
        )

    assert audio.mime_type == "audio/mpeg"
    assert audio.filename.endswith(".mp3")
    assert audio.voice is False


async def test_media_type_falls_back_to_the_webhook_when_metadata_omits_it(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type=None))
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        audio = await download_inbound_audio(
            media_id=MEDIA_ID,
            phone_number_id=PHONE_NUMBER_ID,
            declared_mime_type="audio/aac",
        )

    assert audio.mime_type == "audio/aac"


async def test_expired_download_link_is_a_named_failure_not_a_delivery(meta_access: None) -> None:
    """A short-lived link that has expired answers 410 on the SECOND leg."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(410, text="expired"))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_download_http_410"


async def test_unsupported_media_type_is_refused_before_a_single_byte_is_read(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sensitivity check included: widening the supported set lets it through.

    The mutation proves the refusal comes from the media-type rule and not from
    a route that happened to be missing. ``monkeypatch`` restores the set.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type="video/mp4"))
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

        assert excinfo.value.reason == "media_unsupported_mime"
        assert not download.called

        monkeypatch.setattr(wm, "SUPPORTED_AUDIO_MIME_TYPES", frozenset({"video/mp4"}))
        mutated = await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)
        assert mutated.content == OGG_BYTES
        assert download.called


async def test_media_type_that_is_unknown_on_both_sides_is_refused(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type=None))
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_unknown_mime"
    assert not download.called


async def test_declared_size_above_metas_audio_ceiling_is_refused_before_download(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """16 MB is Meta's own audio limit, checked on the declared size first."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(
            return_value=_metadata_response(file_size=INBOUND_AUDIO_MAX_BYTES + 1),
        )
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

        assert excinfo.value.reason == "media_too_large"
        assert not download.called

        # Sensitivity check: with the ceiling raised, the same answer is
        # accepted — so the refusal was the limit, not the fixture.
        monkeypatch.setattr(wm, "INBOUND_AUDIO_MAX_BYTES", INBOUND_AUDIO_MAX_BYTES + 2)
        assert (await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)).content == OGG_BYTES


async def test_a_body_that_exceeds_the_ceiling_mid_stream_is_abandoned(meta_access: None) -> None:
    """The declared size is a cheap refusal; the stream is the real bound.

    Here the metadata under-reports the size and the response carries no
    ``Content-Length`` at all (chunked), which is exactly the shape a declared
    size cannot protect against. The real 16 MB constant is used: the body is
    streamed in 1 MB chunks and must be abandoned, never fully buffered.
    """
    chunk = b"\0" * (1024 * 1024)
    chunks_requested = 0

    async def oversized_body():
        nonlocal chunks_requested
        for _ in range(20):
            chunks_requested += 1
            yield chunk

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(file_size=1024))
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=oversized_body()))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_too_large"
    # Abandoned, not buffered to the end: the limit is 16 MiB, so the 17th
    # chunk is the one that trips it and the remaining three are never asked for.
    assert chunks_requested == 17


async def test_a_content_length_above_the_ceiling_is_refused_without_reading_the_body(
    meta_access: None,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(file_size=None))
        router.get(MEDIA_DOWNLOAD_URL).mock(
            return_value=httpx.Response(
                200,
                headers={"content-length": str(INBOUND_AUDIO_MAX_BYTES + 1)},
                content=OGG_BYTES,
            )
        )

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_too_large"


async def test_a_redirect_to_an_untrusted_host_never_receives_the_token(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bearer token can send WhatsApp messages as the salon.

    So an untrusted hop is refused BEFORE the request is made, not stripped of
    its header afterwards. ``assert_all_mocked=True`` with no route for the
    attacker's host is the proof: had the request been attempted at all, respx
    would have failed the test instead of our own check.

    Sensitivity check: adding the attacker's domain to the trusted set makes the
    very same redirect succeed.
    """
    evil_url = "https://audio.evil.example/steal"
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(
            return_value=httpx.Response(302, headers={"location": evil_url}),
        )

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)
        assert excinfo.value.reason == "media_untrusted_download_host"

        evil = router.get(evil_url).mock(return_value=httpx.Response(200, content=OGG_BYTES))
        monkeypatch.setattr(wm, "_TRUSTED_MEDIA_DOMAINS", frozenset({"fbsbx.com", "evil.example"}))
        assert (await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)).content == OGG_BYTES
        assert evil.called


async def test_a_redirect_within_metas_own_cdn_is_followed_with_the_token(meta_access: None) -> None:
    """Positive control for the redirect path: a trusted hop must still work."""
    cdn_url = "https://scontent.xx.fbcdn.net/v/media.ogg"
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        first = router.get(MEDIA_DOWNLOAD_URL).mock(
            return_value=httpx.Response(307, headers={"location": cdn_url}),
        )
        second = router.get(cdn_url).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        audio = await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert audio.content == OGG_BYTES
    assert first.calls.last.request.headers["authorization"] == f"Bearer {ACCESS_TOKEN}"
    assert second.calls.last.request.headers["authorization"] == f"Bearer {ACCESS_TOKEN}"


async def test_a_plain_http_download_link_is_refused(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(
            return_value=_metadata_response(url="http://lookaside.fbsbx.com/m"),
        )

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_download_url_not_https"


@pytest.mark.parametrize(
    "host,trusted",
    [
        ("lookaside.fbsbx.com", True),
        ("scontent.xx.fbcdn.net", True),
        ("mmg.whatsapp.net", True),
        ("graph.facebook.com", True),
        ("evil-fbcdn.net", False),
        ("fbcdn.net.evil.example", False),
        ("", False),
        (None, False),
        (17, False),
    ],
)
def test_trusted_media_host_matches_on_a_dotted_boundary(host: object, trusted: bool) -> None:
    """A plain suffix test would accept ``evil-fbcdn.net``. This one does not."""
    assert wm.is_trusted_media_host(host) is trusted


async def test_metadata_without_a_url_is_refused(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(url=None))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_metadata_without_url"


async def test_malformed_metadata_body_is_refused(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=httpx.Response(200, text="<html>nope</html>"))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_metadata_malformed_json"


async def test_an_empty_body_is_not_a_recording(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(file_size=None))
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=b""))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_download_empty"


async def test_media_retrieval_without_a_configured_token_is_refused_without_a_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "whatsapp_access_token", "")
    monkeypatch.setattr(settings, "whatsapp_graph_url", GRAPH_URL)
    monkeypatch.setattr(settings, "whatsapp_api_version", API_VERSION)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_access_not_configured"


@pytest.mark.parametrize(
    "media_id,phone_number_id",
    [(None, PHONE_NUMBER_ID), ("", PHONE_NUMBER_ID), (MEDIA_ID, None), (MEDIA_ID, ""), (17, PHONE_NUMBER_ID)],
)
async def test_an_incomplete_media_request_is_refused(
    meta_access: None,
    media_id: object,
    phone_number_id: object,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=media_id, phone_number_id=phone_number_id)

    assert excinfo.value.reason == "media_request_incomplete"


async def test_the_wall_clock_budget_is_a_real_cancellation_boundary(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A budget can only be tested against a clock the test controls.

    The budget is shortened, the metadata leg is made slower than it, and the
    retrieval must come back as a named deadline failure rather than waiting for
    the HTTPX timeout. This matters because the caller holds the event row
    locked while this runs.
    """
    monkeypatch.setattr(wm, "_MEDIA_TOTAL_DEADLINE_SEC", 0.1)

    async def slow_metadata(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(1.0)
        return _metadata_response()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(side_effect=slow_metadata)

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_deadline_exceeded"


async def test_an_external_cancellation_is_not_reported_as_a_media_failure(meta_access: None) -> None:
    """Worker shutdown cancels the task. That is not a failed download.

    Reporting it as one would write a misleading reason onto the event and mark
    a message permanently failed because the process was asked to stop.
    """
    started = asyncio.Event()

    async def hanging_download(request: httpx.Request) -> httpx.Response:
        started.set()
        await asyncio.sleep(30)
        return httpx.Response(200, content=OGG_BYTES)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(side_effect=hanging_download)

        task = asyncio.create_task(
            download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID),
        )
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_no_media_failure_ever_names_the_token_or_the_download_url(
    meta_access: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Redaction, asserted rather than assumed.

    ``event.error`` is read by operators and the logs are archived, so neither
    may carry the access token, the signed download URL, its hash query or the
    audio bytes.
    """
    caplog.set_level(logging.DEBUG)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(401, text="bad token"))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    haystack = f"{excinfo.value.reason} {caplog.text}"
    assert ACCESS_TOKEN not in haystack
    assert "secret-hash" not in haystack
    assert MEDIA_DOWNLOAD_URL not in haystack
    assert excinfo.value.reason == "media_download_http_401"


# ---------------------------------------------------------------------------
# ChatwootClient — the attachment POST
# ---------------------------------------------------------------------------


@pytest.fixture
async def chatwoot_client():
    client = ChatwootClient(
        base_url=CHATWOOT_BASE_URL,
        api_token="cw-token",
        account_id=CHATWOOT_ACCOUNT_ID,
        inbox_id=CHATWOOT_INBOX_ID,
    )
    try:
        yield client
    finally:
        await client.aclose()


def _messages_url(conversation_id: int = CHATWOOT_CONVERSATION_ID) -> str:
    return f"{CHATWOOT_BASE_URL}/api/v1/accounts/{CHATWOOT_ACCOUNT_ID}/conversations/{conversation_id}/messages"


async def test_the_attachment_post_is_multipart_with_the_wamid_as_source_id(chatwoot_client) -> None:
    """Chatwoot takes a file only as an upload, so this leg cannot be JSON.

    The boundary is the HTTP client's: it is generated together with the body it
    describes, so composing one here would be a second source of truth for the
    same string. ``private`` is omitted entirely — Chatwoot answers 422 when an
    incoming message carries that field at all.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        route = router.post(_messages_url()).mock(
            return_value=httpx.Response(201, json={"id": CHATWOOT_AUDIO_MESSAGE_ID}),
        )

        message_id = await chatwoot_client.send_incoming_attachment(
            CHATWOOT_CONVERSATION_ID,
            attachment=OGG_BYTES,
            filename="wa-audio-MEDIA-5577.ogg",
            mime_type="audio/ogg",
            source_id=AUDIO_WAMID,
        )

    assert message_id == CHATWOOT_AUDIO_MESSAGE_ID
    request = route.calls.last.request
    content_type = request.headers["content-type"]
    assert content_type.startswith("multipart/form-data; boundary=")
    boundary = content_type.split("boundary=", 1)[1]
    body = request.content
    assert boundary.encode() in body
    assert b'Content-Disposition: form-data; name="message_type"\r\n\r\nincoming' in body
    assert f'name="source_id"\r\n\r\n{AUDIO_WAMID}'.encode() in body
    assert b'name="attachments[]"; filename="wa-audio-MEDIA-5577.ogg"' in body
    assert b"Content-Type: audio/ogg" in body
    assert OGG_BYTES in body
    # Neither a `private` field nor a JSON content type may appear.
    assert b'name="private"' not in body
    assert "application/json" not in content_type
    assert request.headers["api_access_token"] == "cw-token"


async def test_a_refused_attachment_post_is_a_proven_failure(chatwoot_client) -> None:
    """A rate-limited upload can release its claim for the next delivery."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.post(_messages_url()).mock(return_value=httpx.Response(429))

        with pytest.raises(ChatwootAttachmentError) as excinfo:
            await chatwoot_client.send_incoming_attachment(
                CHATWOOT_CONVERSATION_ID,
                attachment=OGG_BYTES,
                filename="a.ogg",
                mime_type="audio/ogg",
                source_id=AUDIO_WAMID,
            )

    assert excinfo.value.outcome_unknown is False
    assert excinfo.value.reason == "http_429"


@pytest.mark.parametrize(
    "response,expected_reason",
    [
        (httpx.Response(422, json={"error": "could not create"}), "http_422"),
        (httpx.Response(502, text="bad gateway"), "http_502"),
        (httpx.Response(201, text="not json"), "malformed_json"),
        (httpx.Response(201, json={"id": 0}), "missing_message_id"),
        (httpx.Response(201, json={"id": "90001"}), "missing_message_id"),
        (httpx.Response(201, json=[]), "missing_message_id"),
    ],
)
async def test_an_attachment_post_whose_outcome_is_open_says_so(
    chatwoot_client,
    response: httpx.Response,
    expected_reason: str,
) -> None:
    """Chatwoot may hold the attachment in every one of these cases.

    Calling any of them a clean failure is how a lost response becomes a second
    recording in the operator's conversation on the next attempt.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.post(_messages_url()).mock(return_value=response)

        with pytest.raises(ChatwootAttachmentError) as excinfo:
            await chatwoot_client.send_incoming_attachment(
                CHATWOOT_CONVERSATION_ID,
                attachment=OGG_BYTES,
                filename="a.ogg",
                mime_type="audio/ogg",
                source_id=AUDIO_WAMID,
            )

    assert excinfo.value.outcome_unknown is True
    assert excinfo.value.reason == expected_reason


async def test_a_transport_error_on_the_attachment_post_leaves_the_outcome_open(chatwoot_client) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.post(_messages_url()).mock(side_effect=httpx.ReadTimeout("timeout"))

        with pytest.raises(ChatwootAttachmentError) as excinfo:
            await chatwoot_client.send_incoming_attachment(
                CHATWOOT_CONVERSATION_ID,
                attachment=OGG_BYTES,
                filename="a.ogg",
                mime_type="audio/ogg",
                source_id=AUDIO_WAMID,
            )

    assert excinfo.value.outcome_unknown is True
    assert excinfo.value.reason == "transport_error:ReadTimeout"


async def test_the_attachment_post_never_logs_the_response_body(
    chatwoot_client,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A Chatwoot message response echoes the body and the contact's details."""
    caplog.set_level(logging.DEBUG)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.post(_messages_url()).mock(
            return_value=httpx.Response(
                422,
                json={"error": "bad", "contact": {"phone_number": PHONE_E164}, "content": "geheim"},
            )
        )

        with pytest.raises(ChatwootAttachmentError):
            await chatwoot_client.send_incoming_attachment(
                CHATWOOT_CONVERSATION_ID,
                attachment=OGG_BYTES,
                filename="a.ogg",
                mime_type="audio/ogg",
                source_id=AUDIO_WAMID,
            )

    assert PHONE_E164 not in caplog.text
    assert "geheim" not in caplog.text
    assert "status=422" in caplog.text


async def test_the_json_text_path_is_untouched_by_the_attachment_path(chatwoot_client) -> None:
    """Positive control: a text message still goes as JSON, not as multipart."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        route = router.post(_messages_url()).mock(
            return_value=httpx.Response(200, json={"id": CHATWOOT_TEXT_MESSAGE_ID}),
        )

        message_id = await chatwoot_client.send_message(
            CHATWOOT_CONVERSATION_ID,
            "Guten Tag",
            message_type="incoming",
        )

    assert message_id == CHATWOOT_TEXT_MESSAGE_ID
    request = route.calls.last.request
    assert request.headers["content-type"] == "application/json"
    assert b'"content":"Guten Tag"' in request.content
    assert b"private" not in request.content


# ---------------------------------------------------------------------------
# ChatwootClient — the reconciliation that makes a repeat safe
# ---------------------------------------------------------------------------


def _audio_message_row(
    *,
    message_id: int = CHATWOOT_AUDIO_MESSAGE_ID,
    conversation_id: object = CHATWOOT_CONVERSATION_ID,
    source_id: object = AUDIO_WAMID,
    message_type: object = "incoming",
    attachments: object = None,
) -> dict[str, Any]:
    return {
        "id": message_id,
        "conversation_id": conversation_id,
        "source_id": source_id,
        "message_type": message_type,
        "attachments": [{"id": 1, "file_type": "audio"}] if attachments is None else attachments,
    }


def _page(*rows: dict[str, Any]) -> httpx.Response:
    return httpx.Response(200, json={"payload": list(rows)})


async def test_reconciliation_finds_the_recording_this_wamid_already_became(chatwoot_client) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page(_audio_message_row()))

        lookup = await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)

    assert lookup == IncomingAudioLookup(
        message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )


async def test_a_short_page_proves_the_recording_is_absent(chatwoot_client) -> None:
    """The one outcome that licenses a POST: proven absence, not a failed look."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page())

        lookup = await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)

    assert lookup.message_id is None
    assert lookup.conclusive is True
    assert lookup.reason == "absent"


@pytest.mark.parametrize(
    "row,why",
    [
        (_audio_message_row(source_id="wamid.SOMETHING-ELSE"), "another message"),
        (_audio_message_row(source_id=None), "no source id at all"),
        (_audio_message_row(message_type="outgoing"), "an operator message"),
        (_audio_message_row(message_type=1), "an operator message by enum"),
        (_audio_message_row(message_type=False), "a bool that equals the incoming enum"),
        (_audio_message_row(conversation_id=CHATWOOT_CONVERSATION_ID + 1), "another conversation"),
        (_audio_message_row(attachments=[]), "no attachment"),
        (_audio_message_row(attachments=[{"file_type": "image"}]), "an image, not the recording"),
        (_audio_message_row(attachments="broken"), "a malformed attachments field"),
        (_audio_message_row(message_id=0), "an unusable id"),
    ],
)
async def test_source_id_alone_never_settles_the_question(chatwoot_client, row: dict[str, Any], why: str) -> None:
    """``source_id`` is not a uniqueness constraint on an API inbox.

    So it is ONE condition of the match, never the whole test: the conversation,
    the direction and an actual audio attachment all have to hold too. Each row
    here satisfies some of them and must still read as absent.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page(row))

        lookup = await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)

    assert lookup.message_id is None, why
    assert lookup.conclusive is True


async def test_a_message_with_the_right_source_id_but_no_audio_is_not_adopted(
    chatwoot_client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sensitivity check for the attachment condition specifically.

    With the attachment requirement dropped, the very same page would be read as
    proof — which is the bug the condition exists to prevent.
    """
    row = _audio_message_row(attachments=[])
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page(row))

        assert (
            await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)
        ).message_id is None

        monkeypatch.setattr(cc, "_has_audio_attachment", lambda message: True)
        mutated = await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)
        assert mutated.message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_two_messages_claiming_one_wamid_are_never_chosen_between(chatwoot_client) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(
            return_value=_page(
                _audio_message_row(message_id=90001),
                _audio_message_row(message_id=90002),
            )
        )

        lookup = await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)

    assert lookup.message_id is None
    assert lookup.conclusive is False
    assert lookup.reason == "ambiguous_matches"


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(500, text="boom"),
        httpx.Response(200, text="not json"),
        httpx.Response(200, json={"payload": {"unexpected": True}}),
    ],
)
async def test_an_unusable_page_is_inconclusive_and_never_read_as_absent(
    chatwoot_client,
    response: httpx.Response,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=response)

        lookup = await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)

    assert lookup.message_id is None
    assert lookup.conclusive is False
    assert lookup.reason == "page_unusable"


async def test_a_history_deeper_than_the_budget_is_inconclusive(chatwoot_client) -> None:
    """Running out of pages is not a proof of absence."""
    pages_served = 0

    def full_page(request: httpx.Request) -> httpx.Response:
        nonlocal pages_served
        pages_served += 1
        # Every page is full, so the history never proves it ends, and its
        # chronological boundary strictly decreases, so the cursor advances.
        base = 10_000 - pages_served * 1_000
        return httpx.Response(
            200,
            json={
                "payload": [
                    _audio_message_row(
                        message_id=base + index,
                        source_id=f"wamid.OTHER-{pages_served}-{index}",
                    )
                    for index in range(cc._MIRROR_NOTE_PAGE_SIZE)
                ]
            },
        )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(side_effect=full_page)

        lookup = await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)

    assert lookup.conclusive is False
    assert lookup.reason == "page_budget_exhausted"
    assert pages_served == cc._INBOUND_ATTACHMENT_MAX_PAGES


# ---------------------------------------------------------------------------
# The durable delivery claim — the thing that makes a POST safe to begin
# ---------------------------------------------------------------------------

# The namespace a delivery claim is keyed by: the normalized Chatwoot base URL
# and the account id, joined by the field separator, with no rotatable
# generation token in it. Spelled out rather than only taken from the helper, so
# the composition itself is pinned and the writer and the reader are then proven
# to agree by using the production helper everywhere else.
INSTALLATION_ID = f"{CHATWOOT_BASE_URL}|{CHATWOOT_ACCOUNT_ID}"


def test_the_delivery_claim_namespace_is_the_installation_and_account() -> None:
    """And nothing else — in particular not the API token, and not a generation.

    The mirror registry's scope stays inert until an operator configures a
    generation token, which is right for a cosmetic reply preview and wrong for
    a delivery claim: a claim that does not exist cannot stop a redelivery from
    creating a second recording.
    """
    assert build_chatwoot_installation_id(CHATWOOT_BASE_URL, CHATWOOT_ACCOUNT_ID) == INSTALLATION_ID
    # Case and a trailing slash are normalized away, so one installation has one
    # namespace however the URL happens to be written.
    assert build_chatwoot_installation_id(f"{CHATWOOT_BASE_URL.upper()}/", CHATWOOT_ACCOUNT_ID) == INSTALLATION_ID
    # A generation token changes the mirror scope and must not change this.
    assert (
        build_chatwoot_scope_id(CHATWOOT_BASE_URL, CHATWOOT_ACCOUNT_ID, "2026-12-08") == f"{INSTALLATION_ID}|2026-12-08"
    )
    assert build_chatwoot_scope_id(CHATWOOT_BASE_URL, CHATWOOT_ACCOUNT_ID, "") is None
    assert build_chatwoot_installation_id(CHATWOOT_BASE_URL, 0) is None
    assert build_chatwoot_installation_id("", CHATWOOT_ACCOUNT_ID) is None


async def test_only_one_caller_may_begin_a_delivery(session_maker: Any) -> None:
    """The claim IS the right to POST, and exactly one caller gets it.

    Both columns of the key are NOT NULL on purpose: a nullable namespace would
    let PostgreSQL treat two NULLs as distinct, both inserts would succeed, and
    two recordings would appear in the operator's conversation.
    """
    first = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        inbox_id=CHATWOOT_INBOX_ID,
    )
    second = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        # A later pass may have resolved a DIFFERENT conversation; the claim
        # still answers with the one the attempt actually targeted.
        conversation_id=CHATWOOT_CONVERSATION_ID + 500,
        inbox_id=CHATWOOT_INBOX_ID,
    )

    assert first is not None and first.granted is True
    assert second is not None and second.granted is False
    assert second.conversation_id == CHATWOOT_CONVERSATION_ID
    assert second.chatwoot_message_id is None


async def test_a_settled_claim_names_the_message_it_created(session_maker: Any) -> None:
    await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        inbox_id=CHATWOOT_INBOX_ID,
    )
    assert await settle_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=datetime.now(timezone.utc),
    )

    recorded = await find_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
    )
    assert recorded is not None
    assert recorded.settled is True
    assert recorded.conversation_id == CHATWOOT_CONVERSATION_ID
    assert recorded.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID

    # The first proof wins: a second settle cannot name a different message.
    assert not await settle_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID + 1,
        settled_at=datetime.now(timezone.utc),
    )
    claim = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
    )
    assert claim is not None and claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_a_released_claim_may_be_taken_again_but_a_settled_one_may_not(session_maker: Any) -> None:
    """Release is only for a PROVEN refusal, where nothing was created."""
    await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
    )
    assert await release_audio_delivery_claim(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
    )
    retaken = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
    )
    assert retaken is not None and retaken.granted is True

    await settle_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=datetime.now(timezone.utc),
    )
    # A delivered recording's record is never rolled back.
    assert not await release_audio_delivery_claim(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
    )


async def test_a_claim_in_another_installation_is_a_separate_claim(session_maker: Any) -> None:
    """Chatwoot ids only mean something inside one installation and account."""
    mine = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
    )
    theirs = await claim_audio_delivery(
        session_maker,
        installation_id="https%3A//other.example|9",
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
    )

    assert mine is not None and mine.granted is True
    assert theirs is not None and theirs.granted is True


@pytest.mark.parametrize(
    "installation_id,provider_message_id,conversation_id",
    [
        (None, AUDIO_WAMID, CHATWOOT_CONVERSATION_ID),
        ("", AUDIO_WAMID, CHATWOOT_CONVERSATION_ID),
        (INSTALLATION_ID, None, CHATWOOT_CONVERSATION_ID),
        (INSTALLATION_ID, "  ", CHATWOOT_CONVERSATION_ID),
        (INSTALLATION_ID, AUDIO_WAMID, 0),
        (INSTALLATION_ID, AUDIO_WAMID, None),
        (INSTALLATION_ID, AUDIO_WAMID, True),
    ],
)
async def test_an_unusable_claim_key_is_refused_rather_than_stored(
    session_maker: Any,
    installation_id: object,
    provider_message_id: object,
    conversation_id: object,
) -> None:
    """No namespace, no wamid or no conversation means no claim — and no POST."""
    assert (
        await claim_audio_delivery(
            session_maker,
            installation_id=installation_id,  # type: ignore[arg-type]
            provider_message_id=provider_message_id,  # type: ignore[arg-type]
            conversation_id=conversation_id,
        )
        is None
    )


async def test_the_recovery_selection_leaves_a_young_attempt_alone(session_maker: Any) -> None:
    """A claim taken a second ago is a delivery in flight, not a crashed one.

    Reconciling underneath a running upload would read the conversation before
    Chatwoot finished writing to it, and an empty answer there proves nothing.
    """
    now = datetime.now(timezone.utc)
    await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id="wamid.YOUNG",
        conversation_id=CHATWOOT_CONVERSATION_ID,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.OLD",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=now - timedelta(hours=1),
    )

    outstanding = await deliveries_needing_attention(
        session_maker,
        installation_id=INSTALLATION_ID,
        started_before=now - timedelta(seconds=worker._AUDIO_DELIVERY_RECOVERY_MIN_AGE_SEC),
        limit=10,
    )

    assert [row.provider_message_id for row in outstanding] == ["wamid.OLD"]


async def _insert_claim(
    session_maker: Any,
    *,
    provider_message_id: str,
    conversation_id: int,
    attempt_started_at: datetime,
    inbox_id: int | None = None,
    installation_id: str = INSTALLATION_ID,
    whatsapp_event_id: int | None = None,
    chatwoot_message_id: int | None = None,
    settled_at: datetime | None = None,
    last_checked_at: datetime | None = None,
) -> None:
    """Leave behind exactly the row a worker that died mid-attempt would leave."""
    async with session_maker() as session:
        async with session.begin():
            session.add(
                WhatsAppInboundAudioDelivery(
                    chatwoot_installation_id=installation_id,
                    provider_message_id=provider_message_id,
                    chatwoot_conversation_id=conversation_id,
                    chatwoot_inbox_id=inbox_id,
                    attempt_started_at=attempt_started_at,
                    whatsapp_event_id=whatsapp_event_id,
                    chatwoot_message_id=chatwoot_message_id,
                    settled_at=settled_at,
                    last_checked_at=last_checked_at,
                )
            )


async def _insert_event(
    session_maker: Any,
    *,
    dedupe_key: str,
    status: str = "processed",
    whatsapp_message_id: str | None = AUDIO_WAMID,
    error: str | None = None,
    payload: dict[str, Any] | None = None,
) -> int:
    """One stored WhatsAppEvent, exactly as the ingress committed it."""
    async with session_maker() as session:
        async with session.begin():
            event = WhatsAppEvent(
                dedupe_key=dedupe_key,
                status=status,
                error=error,
                query={},
                headers={},
                payload=payload if payload is not None else _payload(_audio_message()),
                whatsapp_message_id=whatsapp_message_id,
            )
            session.add(event)
            await session.flush()
            return int(event.id)


async def _event_by_key(session_maker: Any, dedupe_key: str) -> WhatsAppEvent:
    async with session_maker() as session:
        return (
            (await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.dedupe_key == dedupe_key))).scalars().one()
        )


async def _claim_row(session_maker: Any, provider_message_id: str) -> WhatsAppInboundAudioDelivery | None:
    async with session_maker() as session:
        return (
            (
                await session.execute(
                    select(WhatsAppInboundAudioDelivery).where(
                        WhatsAppInboundAudioDelivery.provider_message_id == provider_message_id
                    )
                )
            )
            .scalars()
            .first()
        )


# ---------------------------------------------------------------------------
# Worker integration. Meta is a real HTTP exchange through respx; Chatwoot is a
# recorder, so what the worker ASKS of Chatwoot is asserted directly. The wire
# format of the attachment itself, and a first delivery into a long history, are
# proven against a real ChatwootClient further down.
# ---------------------------------------------------------------------------


@dataclass
class _ChatwootRecorder:
    conversation_id: int = CHATWOOT_CONVERSATION_ID
    attachment_message_id: int = CHATWOOT_AUDIO_MESSAGE_ID
    text_message_id: int = CHATWOOT_TEXT_MESSAGE_ID
    attachment_error: ChatwootAttachmentError | None = None
    lookup_results: list[IncomingAudioLookup] = field(default_factory=list)
    lookup_by_conversation: dict[int, IncomingAudioLookup] = field(default_factory=dict)
    attachment_gate: asyncio.Event | None = None
    attachment_entered: asyncio.Event | None = None
    installation_id: str | None = INSTALLATION_ID
    inbox_ids: list[int | None] = field(default_factory=list)
    conversation_calls: list[tuple[str, str | None]] = field(default_factory=list)
    lookups: list[tuple[int, str]] = field(default_factory=list)
    attachments: list[dict[str, Any]] = field(default_factory=list)
    created: list[int] = field(default_factory=list)
    messages: list[dict[str, Any]] = field(default_factory=list)
    closed: int = 0

    def next_lookup(self, conversation_id: int) -> IncomingAudioLookup:
        if conversation_id in self.lookup_by_conversation:
            return self.lookup_by_conversation[conversation_id]
        if self.lookup_results:
            return self.lookup_results.pop(0)
        return IncomingAudioLookup(message_id=None, conclusive=True, reason="absent")


def _patch_chatwoot(monkeypatch: pytest.MonkeyPatch, recorder: _ChatwootRecorder) -> None:
    class _Recorded:
        def __init__(self, *, inbox_id: int | None = None, **_: Any) -> None:
            recorder.inbox_ids.append(inbox_id)
            self._inbox_id = inbox_id

        @property
        def installation_id(self) -> str | None:
            return recorder.installation_id

        @property
        def inbox_id(self) -> int | None:
            return self._inbox_id

        async def get_or_create_incoming_conversation(
            self,
            phone_e164: str,
            *,
            contact_name: str | None = None,
        ) -> int:
            recorder.conversation_calls.append((phone_e164, contact_name))
            return recorder.conversation_id

        async def find_incoming_audio_message(self, conversation_id: int, source_id: str) -> IncomingAudioLookup:
            recorder.lookups.append((conversation_id, source_id))
            return recorder.next_lookup(conversation_id)

        async def send_incoming_attachment(
            self,
            conversation_id: int,
            *,
            attachment: bytes,
            filename: str,
            mime_type: str,
            source_id: str,
            content: str = "",
        ) -> int:
            recorder.attachments.append(
                {
                    "conversation_id": conversation_id,
                    "attachment": attachment,
                    "filename": filename,
                    "mime_type": mime_type,
                    "source_id": source_id,
                    "content": content,
                }
            )
            if recorder.attachment_entered is not None:
                recorder.attachment_entered.set()
            if recorder.attachment_gate is not None:
                # Held here so a test can decide exactly what the second
                # webhook sees: a claim taken and a POST not yet answered.
                await recorder.attachment_gate.wait()
            if recorder.attachment_error is not None:
                raise recorder.attachment_error
            # `attachments` counts POST ATTEMPTS; `created` counts the ones
            # Chatwoot actually answered for. A request that never reached
            # Chatwoot is an attempt and not a recording, and the difference is
            # the whole question in a retry scenario.
            recorder.created.append(recorder.attachment_message_id)
            return recorder.attachment_message_id

        async def send_message(
            self,
            conversation_id: int,
            content: str,
            *,
            message_type: str = "outgoing",
            private: bool = False,
            content_attributes: dict[str, Any] | None = None,
            log_response_body: bool = True,
        ) -> int:
            recorder.messages.append(
                {
                    "conversation_id": conversation_id,
                    "content": content,
                    "message_type": message_type,
                    "content_attributes": content_attributes,
                }
            )
            return recorder.text_message_id

        async def aclose(self) -> None:
            recorder.closed += 1

    monkeypatch.setattr(worker, "ChatwootClient", _Recorded)


@pytest.fixture
def chatwoot_recorder(monkeypatch: pytest.MonkeyPatch) -> _ChatwootRecorder:
    recorder = _ChatwootRecorder()
    _patch_chatwoot(monkeypatch, recorder)
    return recorder


@pytest.fixture
def inbound_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """The deployment's shape, stated here instead of inherited from a `.env`."""
    monkeypatch.setattr(settings, "whatsapp_access_token", ACCESS_TOKEN)
    monkeypatch.setattr(settings, "whatsapp_graph_url", GRAPH_URL)
    monkeypatch.setattr(settings, "whatsapp_api_version", API_VERSION)
    monkeypatch.setattr(settings, "chatwoot_base_url", CHATWOOT_BASE_URL)
    monkeypatch.setattr(settings, "chatwoot_api_token", "cw-token")
    monkeypatch.setattr(settings, "chatwoot_account_id", CHATWOOT_ACCOUNT_ID)
    monkeypatch.setattr(settings, "chatwoot_inbox_id", CHATWOOT_INBOX_ID)
    monkeypatch.setattr(settings, "chatwoot_inbox_company_map", "{}")
    monkeypatch.setattr(settings, "chatwoot_inbound_routing_mode", "context")


def _meta_routes(router: respx.Router, *, content: bytes = OGG_BYTES, mime_type: str = VOICE_MIME) -> respx.Route:
    router.get(MEDIA_METADATA_URL).mock(
        return_value=_metadata_response(mime_type=mime_type, file_size=len(content)),
    )
    return router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=content))


async def _seed_sender(session_maker: Any) -> None:
    async with session_maker() as session:
        async with session.begin():
            existing = (
                (await session.execute(select(WhatsAppSender).where(WhatsAppSender.phone_number_id == PHONE_NUMBER_ID)))
                .scalars()
                .first()
            )
            if existing is None:
                session.add(
                    WhatsAppSender(
                        company_id=1,
                        sender_code="default",
                        phone_number_id=PHONE_NUMBER_ID,
                        display_phone="+49555000000",
                        is_active=True,
                    )
                )


async def _run_handle_event(
    session_maker: Any,
    payload: dict[str, Any],
    *,
    dedupe_key: str = "wa:audio-1",
    seed: Any = None,
) -> tuple[WhatsAppEvent, _CaptureProvider]:
    provider = _CaptureProvider()
    await _seed_sender(session_maker)
    async with session_maker() as session:
        async with session.begin():
            event = _event(payload, dedupe_key=dedupe_key)
            session.add(event)
            await session.flush()
            if seed is not None:
                await seed(session, event)
            await handle_event(session, event, provider)
    return event, provider


async def _run_handle_event_like_the_worker(
    session_maker: Any,
    payload: dict[str, Any],
    *,
    dedupe_key: str = "wa:audio-1",
) -> str:
    """Drive one event the way ``process_one_event`` does, failure included.

    The plain helper above lets the exception out of ``session.begin()``, which
    rolls the event row back with it — fine when the assertion is about the
    claim table, which lives in a transaction of its own precisely so it
    survives that. But a test about what an operator finds afterwards needs the
    row production would actually have: ``failed``, with the diagnosable reason
    on it. So this mirrors the worker's own try/except around ``handle_event``.

    Returns the persisted ``event.error``.
    """
    provider = _CaptureProvider()
    await _seed_sender(session_maker)
    async with session_maker() as session:
        async with session.begin():
            event = _event(payload, dedupe_key=dedupe_key)
            session.add(event)
            await session.flush()
            try:
                await handle_event(session, event, provider)
                event.status = "processed"
            except Exception as exc:
                event.status = "failed"
                event.error = str(exc)
            return str(event.error or "")


async def test_a_voice_note_becomes_one_incoming_attachment_with_both_ids_stored(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, provider = await _run_handle_event(session_maker, _payload(_audio_message()))

    assert download.called
    # Exactly one incoming message, carrying the file and the wamid.
    assert len(chatwoot_recorder.attachments) == 1
    posted = chatwoot_recorder.attachments[0]
    assert posted["conversation_id"] == CHATWOOT_CONVERSATION_ID
    assert posted["attachment"] == OGG_BYTES
    assert posted["mime_type"] == "audio/ogg"
    assert posted["filename"] == f"wa-audio-{MEDIA_ID}.ogg"
    assert posted["source_id"] == AUDIO_WAMID
    assert chatwoot_recorder.messages == []
    # Two clients: one to ask the registry whether an attempt exists (built
    # before routing, so a redelivery costs no conversation and no media) and
    # one routed to the destination. Both closed.
    assert chatwoot_recorder.closed == 2
    # A first delivery asks Chatwoot NOTHING about its own history: the right to
    # post comes from the claim, so conversation length cannot veto it.
    assert chatwoot_recorder.lookups == []

    # The ids are written only after delivery is confirmed, and the
    # Chatwoot-origin marker is left alone.
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.whatsapp_message_id == AUDIO_WAMID
    assert event.chatwoot_conversation_id is None
    assert event.error is None
    # A recording is not a word: nothing is sent back to the customer.
    assert provider.sent == []

    # And the attempt is on disk as settled, which is what makes a redelivery
    # cheap and a crash recoverable.
    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert claim.chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert claim.settled_at is not None
    assert claim.last_reason is None


async def test_a_plain_audio_file_takes_the_same_path(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router, content=MP3_BYTES, mime_type="audio/mpeg")
        event, provider = await _run_handle_event(
            session_maker,
            _payload(_audio_message(mime_type="audio/mpeg", voice=None)),
        )

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["mime_type"] == "audio/mpeg"
    assert chatwoot_recorder.attachments[0]["filename"].endswith(".mp3")
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert provider.sent == []


async def test_audio_without_the_audio_branch_is_dropped(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The original defect, stated. With the audio action removed, nothing lands.

    This is the sensitivity check for the whole feature: it reproduces the
    behaviour production showed — the event is marked handled, no Chatwoot
    message and no conversation are recorded, and the recording is lost — and it
    fails the moment the audio branch stops being load-bearing.
    """
    original = worker._extract_actions

    def without_audio_actions(payload: dict[str, Any]) -> list[dict[str, Any]]:
        return [action for action in original(payload) if action.get("kind") != "audio"]

    monkeypatch.setattr(worker, "_extract_actions", without_audio_actions)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()))

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert event.chatwoot_message_id is None
    assert event.forwarded_chatwoot_conversation_id is None


async def test_the_next_text_reply_links_natively_to_the_recording(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The acceptance criterion the operator actually sees.

    A text reply whose ``context.id`` is the audio wamid resolves to the prior
    inbound event's stored pair and is posted with native ``in_reply_to``
    metadata into the SAME conversation — through the existing reply mechanism,
    with nothing audio-specific in it.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        audio_event, _ = await _run_handle_event(session_maker, _payload(_audio_message()))

        reply_event, provider = await _run_handle_event(
            session_maker,
            _payload(_text_message("Ja, passt!", wamid="wamid.REPLY", context_id=AUDIO_WAMID)),
            dedupe_key="wa:audio-reply-1",
        )

    assert audio_event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert len(chatwoot_recorder.messages) == 1
    sent = chatwoot_recorder.messages[0]
    assert sent["conversation_id"] == CHATWOOT_CONVERSATION_ID
    assert sent["message_type"] == "incoming"
    assert sent["content_attributes"] == {
        "in_reply_to": CHATWOOT_AUDIO_MESSAGE_ID,
        "in_reply_to_external_id": AUDIO_WAMID,
    }
    # Native preview renders the quote, so the body is not duplicated.
    assert sent["content"] == "Ja, passt!"
    assert reply_event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert provider.sent == []


async def test_a_redelivered_webhook_in_another_envelope_adds_no_second_attachment(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Meta may resend the same message inside a new envelope.

    The ingress stores that as a new event with its own ``dedupe_key``, so the
    wamid is the deduplication boundary, not the row. The second event adopts
    the ids the first one recorded and makes no request at all.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        first, _ = await _run_handle_event(session_maker, _payload(_audio_message()))
        assert len(chatwoot_recorder.attachments) == 1

        second, _ = await _run_handle_event(
            session_maker,
            _payload(_audio_message()),
            dedupe_key="wa:audio-redelivered",
        )

    assert len(chatwoot_recorder.attachments) == 1
    assert len(download.calls) == 1
    assert second.chatwoot_message_id == first.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert second.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert second.error is None


async def test_a_settled_claim_spares_a_redelivery_the_download_entirely(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The case no event row can answer: the POST landed, the event rolled back.

    The claim is settled and the event has no pair — so the redelivery learns
    the answer from the claim, downloads nothing and posts nothing.
    """
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )
    await settle_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=AUDIO_WAMID,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=datetime.now(timezone.utc),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()))

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.lookups == []
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.error is None


async def test_an_event_already_carrying_both_ids_is_not_delivered_twice(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A stale `processing` event re-examined after a successful run.

    Its own row already carries the complete pair, so the answer is local and
    costs no request.
    """

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        event.chatwoot_message_id = CHATWOOT_AUDIO_MESSAGE_ID
        event.forwarded_chatwoot_conversation_id = CHATWOOT_CONVERSATION_ID

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()), seed=seed)

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.lookups == []
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.error is None


async def test_an_outstanding_attempt_is_reconciled_instead_of_posted_again(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A webhook redelivery meeting an attempt whose outcome is unknown.

    The claim says somebody began this delivery into conversation X. So the
    recording is looked for in X — the conversation the ATTEMPT chose, never the
    one resolved just now — and adopting what is found costs no POST.

    Sensitivity check: with the claim absent, the same run posts the recording.
    """
    original_conversation_id = CHATWOOT_CONVERSATION_ID + 404
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=original_conversation_id,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )
    chatwoot_recorder.lookup_results = [
        IncomingAudioLookup(message_id=CHATWOOT_AUDIO_MESSAGE_ID, conclusive=True, reason="found"),
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()))

    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.lookups == [(original_conversation_id, AUDIO_WAMID)]
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == original_conversation_id
    assert event.error is None
    settled = await _claim_row(session_maker, AUDIO_WAMID)
    assert settled is not None and settled.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_without_the_claim_the_same_redelivery_would_post_again(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The mutation half of the test above, with the claim row simply absent."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        await _run_handle_event(session_maker, _payload(_audio_message()))

    assert len(chatwoot_recorder.attachments) == 1


async def test_an_unsettled_attempt_that_cannot_be_reconciled_fails_closed(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Not finding it is not the opposite of finding it.

    An empty or unreadable history is not proof that Chatwoot created nothing,
    so this event keeps a diagnosable reason, no second POST is made, and the
    claim stays outstanding for the recovery pass.
    """
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )
    chatwoot_recorder.lookup_results = [
        IncomingAudioLookup(message_id=None, conclusive=True, reason="absent"),
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        with pytest.raises(RuntimeError) as excinfo:
            await _run_handle_event(session_maker, _payload(_audio_message()))

    assert chatwoot_recorder.attachments == []
    assert "outstanding_attempt_unsettled:absent" in str(excinfo.value)
    assert f"conversation_id={CHATWOOT_CONVERSATION_ID}" in str(excinfo.value)
    assert ACCESS_TOKEN not in str(excinfo.value)
    outstanding = await _claim_row(session_maker, AUDIO_WAMID)
    assert outstanding is not None
    assert outstanding.chatwoot_message_id is None
    assert outstanding.last_reason == "outstanding_attempt_unsettled:absent"


async def test_two_concurrent_events_for_one_wamid_create_one_attachment(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A concurrent webhook can see a pending attempt or adopt a settled delivery."""
    await _seed_sender(session_maker)
    provider = _CaptureProvider()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        outcomes = await asyncio.gather(
            _deliver(session_maker, provider, dedupe_key="wa:audio-concurrent-a"),
            _deliver(session_maker, provider, dedupe_key="wa:audio-concurrent-b"),
        )

    assert chatwoot_recorder.created == [CHATWOOT_AUDIO_MESSAGE_ID]
    assert len(chatwoot_recorder.attachments) == 1
    assert provider.sent == []

    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert claim.chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert any(status == "delivered" for status, _, _ in outcomes)
    for status, conversation_id, message_id in outcomes:
        if status == "delivered":
            assert (conversation_id, message_id) == (claim.chatwoot_conversation_id, claim.chatwoot_message_id)
        else:
            assert status.startswith(
                (
                    "refused:inbound audio failed: outstanding_attempt_unsettled:",
                    "refused:inbound audio failed: concurrent_attempt_unsettled:",
                )
            )
            assert (conversation_id, message_id) == (None, None)


async def test_an_unknown_post_outcome_is_reconciled_rather_than_repeated(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The POST was delivered, the answer was lost, the message exists.

    The reconciliation finds it, the id is adopted and settled, and the POST is
    NOT repeated — one attachment in the conversation, one recorded id.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError("transport_error:ReadTimeout", outcome_unknown=True)
    chatwoot_recorder.lookup_results = [
        IncomingAudioLookup(message_id=CHATWOOT_AUDIO_MESSAGE_ID, conclusive=True, reason="found"),
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()))

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.lookups == [(CHATWOOT_CONVERSATION_ID, AUDIO_WAMID)]
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.error is None
    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None and claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_an_empty_history_after_a_timed_out_post_is_not_proof_of_nothing(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The POST timed out and the conversation looks empty. Both can be true.

    Chatwoot may have accepted the upload and still be committing it, so an
    immediate empty read settles nothing. The attempt stays outstanding with a
    diagnosable reason, the event fails closed, and NO second POST is made —
    the recovery pass is what finishes this, not a retry.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError("transport_error:ReadTimeout", outcome_unknown=True)
    chatwoot_recorder.lookup_results = [
        IncomingAudioLookup(message_id=None, conclusive=True, reason="absent"),
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        with pytest.raises(RuntimeError) as excinfo:
            await _run_handle_event(session_maker, _payload(_audio_message()))

    assert len(chatwoot_recorder.attachments) == 1
    assert "attachment_outcome_unknown:transport_error:ReadTimeout:absent" in str(excinfo.value)
    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id is None
    assert claim.last_reason is not None and claim.last_reason.startswith("attachment_outcome_unknown")


async def test_a_refused_post_releases_the_claim_so_a_redelivery_may_try_again(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A rate limit releases the claim so a later delivery can post the recording."""
    chatwoot_recorder.attachment_error = ChatwootAttachmentError("http_429", outcome_unknown=False)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        with pytest.raises(RuntimeError) as excinfo:
            await _run_handle_event(session_maker, _payload(_audio_message()))

    assert "attachment_not_created:http_429" in str(excinfo.value)
    assert chatwoot_recorder.lookups == []
    assert await _claim_row(session_maker, AUDIO_WAMID) is None

    chatwoot_recorder.attachment_error = None
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(_audio_message()),
            dedupe_key="wa:audio-after-429",
        )

    assert len(chatwoot_recorder.attachments) == 2
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_a_media_failure_never_looks_like_a_delivered_recording(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """An expired link fails the event; it does not post an empty message.

    The media is fetched BEFORE the claim is taken, so a failure here leaves no
    attempt behind to release and nothing for a recovery pass to chase.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(410, text="expired"))

        with pytest.raises(RuntimeError) as excinfo:
            await _run_handle_event(session_maker, _payload(_audio_message()))

    assert chatwoot_recorder.attachments == []
    assert "media_download_http_410" in str(excinfo.value)
    assert ACCESS_TOKEN not in str(excinfo.value)
    assert "secret-hash" not in str(excinfo.value)
    assert FROM_PHONE not in str(excinfo.value)
    assert await _claim_row(session_maker, AUDIO_WAMID) is None


async def test_an_audio_message_without_a_media_id_fails_closed(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A malformed payload is diagnosed, not silently dropped."""
    payload = _payload(_audio_message(audio={"mime_type": "audio/ogg"}))
    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        with pytest.raises(RuntimeError) as excinfo:
            await _run_handle_event(session_maker, payload)

    assert "missing_media_id" in str(excinfo.value)
    assert chatwoot_recorder.attachments == []


async def test_delivery_without_a_chatwoot_namespace_is_refused(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """No namespace means no claim, and no claim means no POST.

    Posting unprotected would be worse than not delivering: a redelivery would
    then create a second recording with nothing able to notice.
    """
    chatwoot_recorder.installation_id = None

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        with pytest.raises(RuntimeError) as excinfo:
            await _run_handle_event(session_maker, _payload(_audio_message()))

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert "delivery_claim_unavailable" in str(excinfo.value)


async def test_two_prior_envelopes_with_different_destinations_are_never_chosen_between(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Conflicting history fails closed instead of picking by row order."""

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        for index, (message_id, conversation_id) in enumerate(((91001, 78001), (91002, 78002))):
            session.add(
                WhatsAppEvent(
                    dedupe_key=f"wa:audio-prior-{index}",
                    status="processed",
                    query={},
                    headers={},
                    payload=_payload(_audio_message()),
                    whatsapp_message_id=AUDIO_WAMID,
                    chatwoot_message_id=message_id,
                    forwarded_chatwoot_conversation_id=conversation_id,
                )
            )
        await session.flush()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        with pytest.raises(RuntimeError) as excinfo:
            await _run_handle_event(session_maker, _payload(_audio_message()), seed=seed)

    assert "ambiguous_prior_forwarded_message" in str(excinfo.value)
    assert chatwoot_recorder.attachments == []


async def test_a_prior_envelope_of_another_customer_is_not_adopted(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The wamid lookup is phone-scoped as defense-in-depth.

    A row that names the same wamid but proves a different sender must never
    hand this recording another client's conversation.
    """

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        session.add(
            WhatsAppEvent(
                dedupe_key="wa:audio-other-customer",
                status="processed",
                query={},
                headers={},
                payload=_payload(_audio_message(from_phone="49999888777")),
                whatsapp_message_id=AUDIO_WAMID,
                chatwoot_message_id=91999,
                forwarded_chatwoot_conversation_id=78999,
            )
        )
        await session.flush()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()), seed=seed)

    assert len(chatwoot_recorder.attachments) == 1
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


# ---------------------------------------------------------------------------
# Routing, loop protection and batch rules
# ---------------------------------------------------------------------------


async def _write_receipts(
    session: Any,
    event: WhatsAppEvent,
    *,
    allowed: set[str],
) -> None:
    await record_inbound_receipts(
        session,
        dedupe_key=event.dedupe_key,
        event_id=event.id,
        payload=event.payload,
        signature_verified=True,
        observed_at=datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc),
        allowed_phone_number_ids=allowed,
    )
    await session.flush()


async def test_a_message_from_another_business_number_is_not_fetched_or_forwarded(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The ingress refused this route, so nothing here acts on the message.

    Not the media read, not the Chatwoot delivery. The verdict is the one
    recorded per message when it arrived, never re-decided against today's
    configuration.
    """

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        await _write_receipts(session, event, allowed={PHONE_NUMBER_ID})

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(_audio_message(), phone_number_id=FOREIGN_PHONE_NUMBER_ID),
            seed=seed,
        )

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert event.chatwoot_message_id is None
    assert event.forwarded_chatwoot_conversation_id is None


async def test_the_same_audio_on_an_accepted_route_is_forwarded(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Positive control for the route filter: the path is reachable."""

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        await _write_receipts(session, event, allowed={PHONE_NUMBER_ID})

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()), seed=seed)

    assert len(chatwoot_recorder.attachments) == 1
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_a_chatwoot_origin_audio_event_is_never_sent_back_to_chatwoot(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Loop protection. A mirror of our own message is not a new recording."""
    payload = _payload(_audio_message())
    payload["_chatwoot"] = {"source": "mirror"}

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            payload,
            dedupe_key="chatwoot:audio-mirror-1",
        )

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.inbox_ids == []
    assert event.chatwoot_message_id is None
    assert event.error is None


async def test_in_a_mixed_batch_the_first_accepted_message_still_decides(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The batch rule is unchanged, and audio does not get an exception to it.

    A general rework of batched webhooks is out of this change's scope, so the
    contract asserted here is the EXISTING one: the first accepted message
    drives the handling. With text first, the recording is not fetched; with
    audio first, no text message is posted.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)

        text_first, _ = await _run_handle_event(
            session_maker,
            _payload(
                _text_message("Erst Text", wamid="wamid.T-FIRST"),
                _audio_message(),
            ),
            dedupe_key="wa:audio-mixed-text-first",
        )
        assert not download.called
        assert chatwoot_recorder.attachments == []
        assert len(chatwoot_recorder.messages) == 1
        assert text_first.chatwoot_message_id == CHATWOOT_TEXT_MESSAGE_ID

        audio_first, _ = await _run_handle_event(
            session_maker,
            _payload(
                _audio_message(wamid="wamid.AUDIO-FIRST"),
                _text_message("Dann Text", wamid="wamid.T-SECOND"),
            ),
            dedupe_key="wa:audio-mixed-audio-first",
        )

    assert download.called
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["source_id"] == "wamid.AUDIO-FIRST"
    assert len(chatwoot_recorder.messages) == 1
    assert audio_first.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_audio_reuses_the_tenant_inbox_the_reply_path_would_choose(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Inbox selection is shared code, so a recording lands where a text does.

    Here the customer is proven to belong to one branch through affinity, and
    the audio has to be created in that branch's inbox — not in General.
    """
    monkeypatch.setattr(
        settings,
        "chatwoot_inbox_company_map",
        f'{{"{CHATWOOT_TENANT_INBOX_ID}":{{"provider":"easyweek","company_id":900077}}}}',
    )
    monkeypatch.setattr(settings, "chatwoot_inbound_routing_mode", "affinity")

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        session.add(
            Client(
                provider="easyweek",
                company_id=900077,
                easyweek_customer_uuid="11111111-2222-3333-4444-555555555555",
                display_name="Frau Audio",
                phone_e164=PHONE_E164,
                raw={},
            )
        )
        await session.flush()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()), seed=seed)

    # The first client is the registry lookup, which carries no inbox by
    # design; the branch inbox is the one the delivery itself is routed to.
    assert chatwoot_recorder.inbox_ids == [None, CHATWOOT_TENANT_INBOX_ID]
    assert chatwoot_recorder.conversation_calls == [(PHONE_E164, "Frau Audio")]
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None and claim.chatwoot_inbox_id == CHATWOOT_TENANT_INBOX_ID


async def test_audio_threads_into_the_exact_conversation_a_reply_context_proves(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """An audio REPLY to a prior inbound message reuses that conversation.

    The exact-conversation rule bypasses inbox selection entirely, so no
    conversation is created and no inbox is chosen.
    """
    prior_conversation_id = 78500

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        session.add(
            WhatsAppEvent(
                dedupe_key="wa:audio-prior-inbound",
                status="processed",
                query={},
                headers={},
                payload=_payload(_text_message("Frage", wamid="wamid.PRIOR-IN")),
                whatsapp_message_id="wamid.PRIOR-IN",
                chatwoot_message_id=89500,
                forwarded_chatwoot_conversation_id=prior_conversation_id,
            )
        )
        await session.flush()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(_audio_message(context_id="wamid.PRIOR-IN")),
            seed=seed,
        )

    assert chatwoot_recorder.conversation_calls == []
    assert chatwoot_recorder.attachments[0]["conversation_id"] == prior_conversation_id
    assert event.forwarded_chatwoot_conversation_id == prior_conversation_id


# ---------------------------------------------------------------------------
# A first delivery into a LONG conversation, against a real ChatwootClient
# ---------------------------------------------------------------------------


def _chatwoot_rest_routes(
    router: respx.Router,
    *,
    conversation_id: int = CHATWOOT_CONVERSATION_ID,
    inbox_id: int = CHATWOOT_INBOX_ID,
    history: list[dict[str, Any]] | None = None,
) -> dict[str, respx.Route]:
    """The whole Chatwoot REST surface one inbound delivery touches.

    Deliberately real: the client composes the multipart body, the contact and
    conversation resolution run their own logic, and the messages endpoint is
    registered so the test can assert whether it was read at all.
    """
    account = f"{CHATWOOT_BASE_URL}/api/v1/accounts/{CHATWOOT_ACCOUNT_ID}"
    page = history if history is not None else []
    return {
        "contact_search": router.get(f"{account}/contacts/search").mock(
            return_value=httpx.Response(
                200,
                json={"payload": [{"id": CHATWOOT_CONTACT_ID, "phone_number": PHONE_E164, "name": None}]},
            )
        ),
        "conversations": router.get(f"{account}/contacts/{CHATWOOT_CONTACT_ID}/conversations").mock(
            return_value=httpx.Response(
                200,
                json={"payload": [{"id": conversation_id, "inbox_id": inbox_id, "status": "open"}]},
            )
        ),
        "messages_get": router.get(f"{account}/conversations/{conversation_id}/messages").mock(
            return_value=httpx.Response(200, json={"payload": page})
        ),
        "messages_post": router.post(f"{account}/conversations/{conversation_id}/messages").mock(
            return_value=httpx.Response(201, json={"id": CHATWOOT_AUDIO_MESSAGE_ID})
        ),
    }


async def test_a_first_delivery_into_a_long_conversation_still_lands(
    session_maker: Any,
    inbound_settings: None,
) -> None:
    """A busy chat must not be able to veto a customer's first recording.

    The conversation here is deeper than any page budget — every page comes back
    full, so a bounded walk could never reach its end — and the delivery still
    goes through, because the right to POST comes from the claim and the history
    is never consulted. That is why 60, 61 or several hundred messages all
    behave the same: the number stopped mattering.

    This runs against the REAL ``ChatwootClient``, so it also proves the wire
    format end to end: multipart, ``message_type=incoming``, the wamid as
    ``source_id``, and no ``private`` field.
    """
    full_history = [
        {
            "id": 50_000 + index,
            "conversation_id": CHATWOOT_CONVERSATION_ID,
            "message_type": "incoming",
            "source_id": f"wamid.OLD-{index}",
            "attachments": [],
        }
        for index in range(cc._MIRROR_NOTE_PAGE_SIZE)
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        routes = _chatwoot_rest_routes(router, history=full_history)
        event, provider = await _run_handle_event(session_maker, _payload(_audio_message()))

    assert not routes["messages_get"].called
    assert len(routes["messages_post"].calls) == 1

    request = routes["messages_post"].calls.last.request
    assert request.headers["content-type"].startswith("multipart/form-data; boundary=")
    body = request.content
    assert b'name="message_type"\r\n\r\nincoming' in body
    assert f'name="source_id"\r\n\r\n{AUDIO_WAMID}'.encode() in body
    assert f'name="attachments[]"; filename="wa-audio-{MEDIA_ID}.ogg"'.encode() in body
    assert b"Content-Type: audio/ogg" in body
    assert OGG_BYTES in body
    assert b'name="private"' not in body

    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.error is None
    assert provider.sent == []

    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None and claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


# ---------------------------------------------------------------------------
# Crash recovery through the worker's own poll cycle
# ---------------------------------------------------------------------------


async def test_the_poll_cycle_settles_a_delivery_that_outlived_the_worker(
    session_maker: Any,
    inbound_settings: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Chatwoot created the attachment; the worker stopped before recording it.

    The test starts from exactly the state that leaves behind — an outstanding
    claim and an event with no pair — and goes through the worker's real
    startup/poll recovery, not a helper written for the test. Afterwards the
    recording is found in the conversation the ATTEMPT named, both ids are
    saved, no POST is made, and the next text reply links to the audio
    natively.
    """
    await _seed_sender(session_maker)
    # The state a crash actually leaves: the event is on disk because the
    # ingress committed it, and its `whatsapp_message_id` is still NULL because
    # the worker stamps that INSIDE the transaction that rolled back. This is
    # why the attempt records the event id — the wamid is no route back.
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-crashed",
        status="processing",
        whatsapp_message_id=None,
    )
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        inbox_id=CHATWOOT_INBOX_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=30),
        whatsapp_event_id=event_id,
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        routes = _chatwoot_rest_routes(
            router,
            history=[
                {
                    "id": CHATWOOT_AUDIO_MESSAGE_ID,
                    "conversation_id": CHATWOOT_CONVERSATION_ID,
                    "message_type": "incoming",
                    "source_id": AUDIO_WAMID,
                    "attachments": [{"id": 7, "file_type": "audio"}],
                }
            ],
        )
        stats = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

    assert stats.audio_deliveries_settled == 1
    assert routes["messages_get"].called
    assert not routes["messages_post"].called

    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert claim.settled_at is not None

    recovered = await _event_by_key(session_maker, "wa:audio-crashed")
    assert recovered.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert recovered.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    # Finished, not left hanging in `processing` for ever.
    assert recovered.status == "processed"
    assert recovered.processed_at is not None
    # The wamid the rolled-back transaction never wrote, which is what the next
    # text reply resolves its native target against.
    assert recovered.whatsapp_message_id == AUDIO_WAMID
    assert recovered.error is None

    # And the acceptance criterion the operator sees: the next text reply to
    # that recording resolves natively, through the existing mechanism.
    recorder = _ChatwootRecorder()
    _patch_chatwoot(monkeypatch, recorder)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        reply_event, _ = await _run_handle_event(
            session_maker,
            _payload(_text_message("Danke!", wamid="wamid.REPLY-AFTER-RECOVERY", context_id=AUDIO_WAMID)),
            dedupe_key="wa:audio-reply-after-recovery",
        )

    assert len(recorder.messages) == 1
    assert recorder.messages[0]["content_attributes"] == {
        "in_reply_to": CHATWOOT_AUDIO_MESSAGE_ID,
        "in_reply_to_external_id": AUDIO_WAMID,
    }
    assert reply_event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID


async def test_a_delayed_success_after_an_empty_lookup_is_settled_by_recovery(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The whole sequence the empty GET is not allowed to short-circuit.

    The POST times out. The conversation is read at once and looks empty — which
    proves nothing, because Chatwoot may still be committing the upload. So the
    event fails closed with a diagnosable reason and NO second POST. The upload
    then lands, and the recovery pass is what notices: it finds the recording in
    the conversation the attempt named, settles the claim, writes the pair onto
    the event, and still never posts.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError("transport_error:ReadTimeout", outcome_unknown=True)
    chatwoot_recorder.lookup_results = [
        IncomingAudioLookup(message_id=None, conclusive=True, reason="absent"),
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        error = await _run_handle_event_like_the_worker(session_maker, _payload(_audio_message()))

    assert "attachment_outcome_unknown:transport_error:ReadTimeout:absent" in error
    assert len(chatwoot_recorder.attachments) == 1
    outstanding = await _claim_row(session_maker, AUDIO_WAMID)
    assert outstanding is not None and outstanding.chatwoot_message_id is None

    # Time passes; the attempt stops looking like one that is still running.
    await _age_claim(session_maker, AUDIO_WAMID, age=timedelta(minutes=30))

    # And by now Chatwoot has finished writing the message it accepted.
    chatwoot_recorder.lookup_results = [
        IncomingAudioLookup(message_id=CHATWOOT_AUDIO_MESSAGE_ID, conclusive=True, reason="found"),
    ]
    assert await worker.recover_inbound_audio_deliveries() == 1

    # Still exactly one POST in the whole sequence.
    assert len(chatwoot_recorder.attachments) == 1
    settled = await _claim_row(session_maker, AUDIO_WAMID)
    assert settled is not None and settled.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID

    async with session_maker() as session:
        event = (
            (await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.dedupe_key == "wa:audio-1")))
            .scalars()
            .one()
        )
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID


async def _age_claim(session_maker: Any, provider_message_id: str, *, age: timedelta) -> None:
    """Make an outstanding attempt old enough for the recovery pass to look at."""
    async with session_maker() as session:
        async with session.begin():
            await session.execute(
                sa_update(WhatsAppInboundAudioDelivery)
                .where(WhatsAppInboundAudioDelivery.provider_message_id == provider_message_id)
                .values(attempt_started_at=datetime.now(timezone.utc) - age)
            )


async def test_recovery_leaves_an_attempt_it_cannot_prove_outstanding(
    session_maker: Any,
    inbound_settings: None,
) -> None:
    """Nothing found is not an error, and never a POST.

    The row stays outstanding so the next pass can ask again — which is the
    behaviour that makes a delayed Chatwoot commit recoverable instead of
    duplicated.
    """
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        inbox_id=CHATWOOT_INBOX_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=30),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        routes = _chatwoot_rest_routes(router, history=[])
        settled = await worker.recover_inbound_audio_deliveries()

    assert settled == 0
    assert not routes["messages_post"].called
    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None and claim.chatwoot_message_id is None


async def test_recovery_does_not_touch_a_delivery_that_is_still_running(
    session_maker: Any,
    inbound_settings: None,
) -> None:
    """A claim taken moments ago belongs to a pass that may be mid-upload."""
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        inbox_id=CHATWOOT_INBOX_ID,
        attempt_started_at=datetime.now(timezone.utc),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        routes = _chatwoot_rest_routes(router, history=[])
        settled = await worker.recover_inbound_audio_deliveries()

    assert settled == 0
    assert not routes["messages_get"].called


async def test_recovery_never_overwrites_an_event_that_already_has_its_pair(
    session_maker: Any,
    inbound_settings: None,
) -> None:
    """A recovered pair is written only onto events still missing one."""
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        inbox_id=CHATWOOT_INBOX_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=30),
    )
    async with session_maker() as session:
        async with session.begin():
            session.add_all(
                [
                    WhatsAppEvent(
                        dedupe_key="wa:audio-already-paired",
                        status="processed",
                        query={},
                        headers={},
                        payload=_payload(_audio_message()),
                        whatsapp_message_id=AUDIO_WAMID,
                        chatwoot_message_id=88888,
                        forwarded_chatwoot_conversation_id=79999,
                    ),
                    # A Chatwoot-origin mirror of the same wamid is not this
                    # message and is never written to.
                    WhatsAppEvent(
                        dedupe_key="chatwoot:audio-mirror",
                        status="processed",
                        query={},
                        headers={},
                        payload={"_chatwoot": {"source": "mirror"}},
                        whatsapp_message_id=AUDIO_WAMID,
                    ),
                ]
            )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _chatwoot_rest_routes(
            router,
            history=[
                {
                    "id": CHATWOOT_AUDIO_MESSAGE_ID,
                    "conversation_id": CHATWOOT_CONVERSATION_ID,
                    "message_type": "incoming",
                    "source_id": AUDIO_WAMID,
                    "attachments": [{"id": 7, "file_type": "audio"}],
                }
            ],
        )
        assert await worker.recover_inbound_audio_deliveries() == 1

    async with session_maker() as session:
        rows = {
            row.dedupe_key: row
            for row in (
                (await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.whatsapp_message_id == AUDIO_WAMID)))
                .scalars()
                .all()
            )
        }
    assert rows["wa:audio-already-paired"].chatwoot_message_id == 88888
    assert rows["wa:audio-already-paired"].forwarded_chatwoot_conversation_id == 79999
    assert rows["chatwoot:audio-mirror"].chatwoot_message_id is None


# ---------------------------------------------------------------------------
# The signed media URL must never reach a log
# ---------------------------------------------------------------------------


@pytest.fixture
def httpx_request_log_at_production_level(caplog: pytest.LogCaptureFixture) -> Iterator[pytest.LogCaptureFixture]:
    """HTTPX's own request log, at the level a deployed worker runs, filterless.

    Three things are made explicit here instead of being inherited:

    * **the level.** The session fixture in ``conftest`` pins the ``httpx``
      logger to WARNING so webhook secrets in query strings cannot leak into
      test diagnostics. That is a property of the TEST environment: in
      production the worker runs at INFO and HTTPX writes one
      ``HTTP Request: <method> <url> "<status>"`` line per request. Raising the
      level restores the production configuration, because silencing HTTPX
      would hide the record from these tests rather than from the log;
    * **which filters are attached.** ``redact_easyweek_url_logging`` installs
      a scrubber of its own on the same logger, and whether it has run depends
      on what else the suite did first. The logger therefore starts with NO
      filters at all, so anything that masks a value here was installed by the
      code under test and nothing else;
    * **who installs it.** Nothing is installed by this fixture. The
      production code has to do it — ``ChatwootClient.__init__`` for the
      Chatwoot path and ``download_inbound_audio`` for the Meta path — which is
      what makes "the FIRST request is already covered" a tested claim rather
      than a test arrangement.

    The original filters are put back afterwards.
    """
    httpx_logger = logging.getLogger("httpx")
    preexisting = list(httpx_logger.filters)
    for existing in preexisting:
        httpx_logger.removeFilter(existing)
    caplog.set_level(logging.INFO, logger="httpx")
    caplog.set_level(logging.INFO)
    try:
        yield caplog
    finally:
        for installed in list(httpx_logger.filters):
            httpx_logger.removeFilter(installed)
        for existing in preexisting:
            httpx_logger.addFilter(existing)


def _assert_no_signed_url(text: str) -> None:
    assert ACCESS_TOKEN not in text
    assert "secret-hash" not in text
    assert MEDIA_DOWNLOAD_URL not in text
    assert "whatsapp_business/attachments" not in text
    assert "mid=MEDIA-5577" not in text


async def test_a_successful_download_never_logs_the_signed_url(
    meta_access: None,
    httpx_request_log_at_production_level: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The leak, and the proof that the production filter is what closes it.

    Sensitivity check included: with the filter removed from the ``httpx``
    logger, the very same request writes the whole signed URL — host, path,
    query and hash — into the log this assertion reads.
    """
    caplog = httpx_request_log_at_production_level
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        audio = await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)
        assert audio.content == OGG_BYTES

        # HTTPX did log the request, and the useful part survived.
        assert "HTTP Request: GET" in caplog.text
        assert "lookaside.fbsbx.com/<redacted>" in caplog.text
        assert "200 OK" in caplog.text
        _assert_no_signed_url(caplog.text)

        # Mutation: drop the redaction, keep every other thing identical, and
        # watch the whole signed URL — host, path, query and hash — appear in
        # the same log line. Restored in the `finally` below.
        monkeypatch.setattr(wm, "ensure_request_log_redaction", lambda: None)
        httpx_logger = logging.getLogger("httpx")
        removed = [f for f in httpx_logger.filters if isinstance(f, RequestLogRedactingFilter)]
        assert removed, "the production filter must be the thing under test"
        for existing in removed:
            httpx_logger.removeFilter(existing)
        try:
            caplog.clear()
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)
            assert "secret-hash" in caplog.text
            assert MEDIA_DOWNLOAD_URL in caplog.text
        finally:
            for existing in removed:
                httpx_logger.addFilter(existing)


async def test_a_redirect_never_logs_either_signed_url(
    meta_access: None,
    httpx_request_log_at_production_level: pytest.LogCaptureFixture,
) -> None:
    """Both hops are logged by HTTPX, so both have to be redacted."""
    caplog = httpx_request_log_at_production_level
    cdn_url = "https://scontent.xx.fbcdn.net/v/signed-media.ogg?oh=another-secret-hash"
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(307, headers={"location": cdn_url}))
        router.get(cdn_url).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        audio = await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert audio.content == OGG_BYTES
    assert "lookaside.fbsbx.com/<redacted>" in caplog.text
    assert "scontent.xx.fbcdn.net/<redacted>" in caplog.text
    _assert_no_signed_url(caplog.text)
    assert "another-secret-hash" not in caplog.text
    assert "signed-media.ogg" not in caplog.text


async def test_a_failed_download_logs_its_status_but_not_its_url(
    meta_access: None,
    httpx_request_log_at_production_level: pytest.LogCaptureFixture,
) -> None:
    """The useful technical reason survives the redaction; the URL does not."""
    caplog = httpx_request_log_at_production_level
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(401, text="bad token"))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_download_http_401"
    assert "401 Unauthorized" in caplog.text
    assert "media_download_http_401" in caplog.text
    _assert_no_signed_url(caplog.text)


async def test_the_redaction_leaves_other_services_request_logs_alone(
    httpx_request_log_at_production_level: pytest.LogCaptureFixture,
) -> None:
    """Only Meta's media hosts are rewritten.

    A Chatwoot or Altegio request log is how an operator traces an ordinary
    failure, and blanking every URL in the process would trade one problem for
    another.
    """
    caplog = httpx_request_log_at_production_level
    ensure_request_log_redaction()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(f"{CHATWOOT_BASE_URL}/api/v1/accounts/1/conversations/5/messages").mock(
            return_value=httpx.Response(200, json={"payload": []})
        )
        async with httpx.AsyncClient() as client:
            await client.get(f"{CHATWOOT_BASE_URL}/api/v1/accounts/1/conversations/5/messages")

    assert "chatwoot.test/api/v1/accounts/1/conversations/5/messages" in caplog.text
    assert "<redacted>" not in caplog.text


# ---------------------------------------------------------------------------
# One bounded retry of the safe Meta read
# ---------------------------------------------------------------------------


async def test_a_stale_download_link_is_replaced_by_a_fresh_one(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A short-lived link that expired between the two legs is not a lost note.

    The retry starts from the METADATA leg again, with the original media id and
    the original ``phone_number_id``, so the second attempt carries a link Meta
    has just signed. One attachment reaches Chatwoot.
    """
    fresh_url = "https://lookaside.fbsbx.com/whatsapp_business/attachments/?mid=MEDIA-5577&hash=fresh-hash"
    metadata_calls = 0

    def metadata(request: httpx.Request) -> httpx.Response:
        nonlocal metadata_calls
        metadata_calls += 1
        assert request.url.params["phone_number_id"] == PHONE_NUMBER_ID
        url = MEDIA_DOWNLOAD_URL if metadata_calls == 1 else fresh_url
        return _metadata_response(url=url)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(side_effect=metadata)
        stale = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(404, text="gone"))
        fresh = router.get(fresh_url).mock(return_value=httpx.Response(200, content=OGG_BYTES))
        _chatwoot_rest_routes(router)

        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()))

    assert metadata_calls == 2
    assert len(stale.calls) == 1
    assert len(fresh.calls) == 1
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["attachment"] == OGG_BYTES
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.error is None


@pytest.mark.parametrize("stale_status", [404, 410])
async def test_both_stale_link_statuses_get_the_fresh_link(
    meta_access: None,
    stale_status: int,
) -> None:
    fresh_url = "https://lookaside.fbsbx.com/fresh"
    metadata_calls = 0

    def metadata(request: httpx.Request) -> httpx.Response:
        nonlocal metadata_calls
        metadata_calls += 1
        return _metadata_response(url=MEDIA_DOWNLOAD_URL if metadata_calls == 1 else fresh_url)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(side_effect=metadata)
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(stale_status))
        router.get(fresh_url).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        audio = await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert audio.content == OGG_BYTES
    assert metadata_calls == 2


@pytest.mark.parametrize(
    "first_response",
    [
        httpx.Response(503, text="unavailable"),
        httpx.Response(429, text="slow down"),
        httpx.Response(500, text="boom"),
    ],
)
async def test_a_transient_server_answer_gets_exactly_one_more_attempt(
    meta_access: None,
    first_response: httpx.Response,
) -> None:
    responses = [first_response, _metadata_response()]

    def metadata(request: httpx.Request) -> httpx.Response:
        return responses.pop(0)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(side_effect=metadata)
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        audio = await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert audio.content == OGG_BYTES
    assert responses == []


async def test_a_transient_transport_failure_gets_one_more_attempt(meta_access: None) -> None:
    attempts = 0

    def flaky(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("reset")
        return _metadata_response()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(side_effect=flaky)
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        audio = await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert audio.content == OGG_BYTES
    assert attempts == 2


async def test_two_transient_failures_are_the_end_of_it(meta_access: None) -> None:
    """One extra attempt, never a loop: the budget belongs to the recording."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        metadata = router.get(MEDIA_METADATA_URL).mock(return_value=httpx.Response(503, text="unavailable"))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_metadata_http_503"
    assert len(metadata.calls) == wm._MEDIA_MAX_ATTEMPTS == 2


@pytest.mark.parametrize(
    "metadata_response,expected_reason",
    [
        (httpx.Response(401, text="bad token"), "media_metadata_http_401"),
        (httpx.Response(403, text="forbidden"), "media_metadata_http_403"),
        (httpx.Response(404, text="unknown media"), "media_metadata_http_404"),
        (httpx.Response(200, text="not json"), "media_metadata_malformed_json"),
    ],
)
async def test_a_permanent_failure_is_never_retried(
    meta_access: None,
    metadata_response: httpx.Response,
    expected_reason: str,
) -> None:
    """Access, route and payload failures are the same request twice.

    Retrying them would spend a customer's recording's budget to get the same
    answer, which is why ``retryable`` is false for every one of them.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        metadata = router.get(MEDIA_METADATA_URL).mock(return_value=metadata_response)

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == expected_reason
    assert excinfo.value.retryable is False
    assert len(metadata.calls) == 1


@pytest.mark.parametrize(
    "mime_type,file_size,expected_reason",
    [
        ("video/mp4", 1024, "media_unsupported_mime"),
        (None, 1024, "media_unknown_mime"),
        ("audio/ogg", INBOUND_AUDIO_MAX_BYTES + 1, "media_too_large"),
    ],
)
async def test_a_refusal_about_the_file_itself_is_never_retried(
    meta_access: None,
    mime_type: str | None,
    file_size: int,
    expected_reason: str,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        metadata = router.get(MEDIA_METADATA_URL).mock(
            return_value=_metadata_response(mime_type=mime_type, file_size=file_size)
        )
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == expected_reason
    assert len(metadata.calls) == 1
    assert not download.called


async def test_an_untrusted_redirect_is_never_retried_either(
    meta_access: None,
) -> None:
    """A host we refuse to hand the token to is not a moment that passes."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        metadata = router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(
            return_value=httpx.Response(302, headers={"location": "https://audio.evil.example/steal"})
        )

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_untrusted_download_host"
    assert len(metadata.calls) == 1


async def test_both_attempts_share_the_one_wall_clock_budget(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The retry does not buy more time; the budget bounds them together.

    A budget can only be tested against a clock the test controls, so it is
    shortened here while the server stays slower than it. The retry must not be
    able to double the time the event row stays locked.
    """
    monkeypatch.setattr(wm, "_MEDIA_TOTAL_DEADLINE_SEC", 0.3)
    attempts = 0

    async def slow_then_fail(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        await asyncio.sleep(0.2)
        return httpx.Response(503, text="unavailable")

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(side_effect=slow_then_fail)

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_deadline_exceeded"
    assert attempts <= wm._MEDIA_MAX_ATTEMPTS


async def test_a_cancelled_worker_is_never_retried(meta_access: None) -> None:
    """Shutdown is not a transient failure, so the retry must not swallow it."""
    started = asyncio.Event()
    attempts = 0

    async def hanging(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        started.set()
        await asyncio.sleep(30)
        return _metadata_response()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(side_effect=hanging)

        task = asyncio.create_task(
            download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID),
        )
        await asyncio.wait_for(started.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert attempts == 1


# ---------------------------------------------------------------------------
# The customer's phone must not reach the transport log either
# ---------------------------------------------------------------------------


def _assert_no_phone(text: str) -> None:
    """Neither spelling. The URL carries the encoded one; a body the raw one."""
    assert PHONE_E164 not in text
    assert quote(PHONE_E164, safe="") not in text
    assert FROM_PHONE not in text


def _contact_search_transport(seen: list[str]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(200, json={"payload": [{"id": CHATWOOT_CONTACT_ID, "phone_number": PHONE_E164}]})

    return httpx.MockTransport(handler)


async def _search_contact_once() -> list[str]:
    """One real first GET through an ordinary ChatwootClient. Returns the URLs."""
    seen: list[str] = []
    client = ChatwootClient(
        base_url=CHATWOOT_BASE_URL,
        api_token="cw-token",
        account_id=CHATWOOT_ACCOUNT_ID,
        inbox_id=CHATWOOT_INBOX_ID,
    )
    client._client = httpx.AsyncClient(transport=_contact_search_transport(seen))
    try:
        assert await client.get_or_create_contact(PHONE_E164) == CHATWOOT_CONTACT_ID
    finally:
        await client.aclose()
    return seen


async def test_the_contact_search_url_never_logs_the_number(
    httpx_request_log_at_production_level: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Resolving a contact is ``GET /contacts/search?q=<phone>``.

    HTTPX logs that URL at INFO, so the number itself was written to the
    application log on the FIRST request of every inbound message. The logger
    starts here with no filters at all and at INFO, exactly as the fixture
    leaves it, and the ONLY thing that may install a mask is the ordinary
    ``ChatwootClient`` constructor — which is what makes "the first request is
    already covered" a tested claim.

    The mask is on the log and not on the wire: the request really does carry
    the number, which is what makes the search work.

    Sensitivity check, required to be part of this test: with the
    constructor's install turned off, the very same first GET writes the
    percent-encoded number into the same line.
    """
    caplog = httpx_request_log_at_production_level
    httpx_logger = logging.getLogger("httpx")
    assert httpx_logger.filters == []
    assert httpx_logger.getEffectiveLevel() <= logging.INFO

    requested = await _search_contact_once()

    # The constructor installed it, nothing else did.
    assert any(isinstance(f, RequestLogRedactingFilter) for f in httpx_logger.filters)
    assert quote(PHONE_E164, safe="") in requested[0]
    assert "/contacts/search" in requested[0]

    assert "HTTP Request: GET" in caplog.text
    assert "/contacts/search?q=<redacted>" in caplog.text
    # The useful half survives: host, path, the other parameter, the status.
    assert "chatwoot.test/api/v1/accounts/1/contacts/search" in caplog.text
    assert "include_contacts=true" in caplog.text
    assert "200 OK" in caplog.text
    _assert_no_phone(caplog.text)

    # ── mutation: take the constructor's install away ───────────────────────
    monkeypatch.setattr("altegio_bot.chatwoot_client.ensure_request_log_redaction", lambda: None)
    for installed in list(httpx_logger.filters):
        httpx_logger.removeFilter(installed)
    caplog.clear()

    await _search_contact_once()

    assert httpx_logger.filters == []
    assert quote(PHONE_E164, safe="") in caplog.text
    assert "HTTP Request: GET" in caplog.text


async def test_the_first_request_of_a_voice_note_is_already_masked(
    session_maker: Any,
    inbound_settings: None,
    httpx_request_log_at_production_level: pytest.LogCaptureFixture,
) -> None:
    """An ordinary voice note with no reply context, end to end.

    The contact search is the FIRST Chatwoot request the delivery makes, so a
    mask installed any later than the client's construction would already be
    too late. Nothing in the whole exchange — Chatwoot or Meta — may name the
    customer or carry Meta's signed link.
    """
    caplog = httpx_request_log_at_production_level
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        routes = _chatwoot_rest_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_audio_message()))

    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert routes["contact_search"].called
    first_logged = next(line for line in caplog.text.splitlines() if "HTTP Request:" in line)
    assert "/contacts/search" in first_logged
    _assert_no_phone(caplog.text)
    _assert_no_signed_url(caplog.text)


async def test_the_mask_leaves_an_ordinary_query_parameter_alone(
    httpx_request_log_at_production_level: pytest.LogCaptureFixture,
) -> None:
    """Only contact-shaped values go. A log an operator reads stays readable."""
    caplog = httpx_request_log_at_production_level
    ensure_request_log_redaction()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get("https://api.example.test/v1/records").mock(return_value=httpx.Response(200, json={}))
        async with httpx.AsyncClient() as client:
            await client.get("https://api.example.test/v1/records", params={"page": 3, "count": 50})

    assert "api.example.test/v1/records?page=3&count=50" in caplog.text
    assert "<redacted>" not in caplog.text


# ---------------------------------------------------------------------------
# A repeated webhook costs nothing: no Meta, no conversation, no POST
# ---------------------------------------------------------------------------


async def test_a_repeat_whose_routing_moved_still_adopts_the_original_conversation(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The hard shape of a redelivery, all three awkward parts at once.

    Routing now resolves to a DIFFERENT conversation than the attempt chose,
    the media is no longer available at Meta, and the attachment is sitting in
    the original conversation. The attempt is found before any of that matters,
    so the repeat makes zero Meta requests, opens zero conversations and posts
    zero attachments — and the ids it records are the original ones.

    Looking in today's conversation instead would find nothing and invite a
    second POST for a recording the operator can already play.
    """
    original_conversation_id = 78100
    todays_conversation_id = 78200
    chatwoot_recorder.conversation_id = todays_conversation_id
    chatwoot_recorder.lookup_by_conversation = {
        original_conversation_id: IncomingAudioLookup(
            message_id=CHATWOOT_AUDIO_MESSAGE_ID, conclusive=True, reason="found"
        ),
        todays_conversation_id: IncomingAudioLookup(message_id=None, conclusive=True, reason="absent"),
    }
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=original_conversation_id,
        inbox_id=CHATWOOT_INBOX_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=10),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        metadata = router.get(MEDIA_METADATA_URL).mock(return_value=httpx.Response(404, text="gone"))
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(410))
        event, provider = await _run_handle_event(
            session_maker,
            _payload(_audio_message()),
            dedupe_key="wa:audio-repeat-moved",
        )

    assert not metadata.called
    assert not download.called
    assert chatwoot_recorder.conversation_calls == []
    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.lookups == [(original_conversation_id, AUDIO_WAMID)]
    assert event.forwarded_chatwoot_conversation_id == original_conversation_id
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.error is None
    assert provider.sent == []


async def test_a_repeat_of_a_settled_attempt_asks_chatwoot_nothing_at_all(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A finished attempt is answered from its own record."""
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        inbox_id=CHATWOOT_INBOX_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=10),
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=datetime.now(timezone.utc) - timedelta(minutes=9),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        metadata = router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        event, _ = await _run_handle_event(
            session_maker,
            _payload(_audio_message()),
            dedupe_key="wa:audio-repeat-settled",
        )

    assert not metadata.called
    assert chatwoot_recorder.conversation_calls == []
    assert chatwoot_recorder.lookups == []
    assert chatwoot_recorder.attachments == []
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID


# ---------------------------------------------------------------------------
# Two explicit orderings of one wamid arriving twice
# ---------------------------------------------------------------------------


async def _deliver(
    session_maker: Any,
    provider: _CaptureProvider,
    *,
    dedupe_key: str,
) -> tuple[str, int | None, int | None]:
    """One whole delivery in its own session. Returns (outcome, conv, msg)."""
    async with session_maker() as session:
        try:
            async with session.begin():
                event = _event(_payload(_audio_message()), dedupe_key=dedupe_key)
                session.add(event)
                await session.flush()
                await handle_event(session, event, provider)
                return (
                    "delivered",
                    event.forwarded_chatwoot_conversation_id,
                    event.chatwoot_message_id,
                )
        except RuntimeError as exc:
            return f"refused:{exc}", None, None


async def test_the_second_webhook_arriving_before_the_first_post_is_answered(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Ordering one, pinned rather than hoped for.

    The second webhook is released exactly while the first delivery is inside
    its POST: the claim is taken and no answer has come back. The second one
    therefore finds an attempt whose outcome is unknown, reads the conversation
    that attempt named, finds nothing there yet, and refuses — without a POST
    of its own. One attachment in total.
    """
    await _seed_sender(session_maker)
    provider = _CaptureProvider()
    chatwoot_recorder.attachment_gate = asyncio.Event()
    chatwoot_recorder.attachment_entered = asyncio.Event()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)

        first = asyncio.create_task(_deliver(session_maker, provider, dedupe_key="wa:audio-order-a-1"))
        await asyncio.wait_for(chatwoot_recorder.attachment_entered.wait(), timeout=5)

        second = await _deliver(session_maker, provider, dedupe_key="wa:audio-order-a-2")

        chatwoot_recorder.attachment_gate.set()
        first_outcome, first_conversation, first_message = await asyncio.wait_for(first, timeout=5)

    assert len(chatwoot_recorder.attachments) == 1
    assert first_outcome == "delivered"
    assert first_conversation == CHATWOOT_CONVERSATION_ID
    assert first_message == CHATWOOT_AUDIO_MESSAGE_ID
    assert second[0].startswith("refused:")
    assert "outstanding_attempt_unsettled" in second[0]
    assert provider.sent == []


async def test_the_second_webhook_arriving_after_the_first_post_adopts_its_ids(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Ordering two: the first delivery is finished before the second starts.

    The attempt is settled, so the second webhook adopts its ids, downloads
    nothing and posts nothing. One attachment in total here as well.
    """
    await _seed_sender(session_maker)
    provider = _CaptureProvider()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)

        first = await _deliver(session_maker, provider, dedupe_key="wa:audio-order-b-1")
        assert first == ("delivered", CHATWOOT_CONVERSATION_ID, CHATWOOT_AUDIO_MESSAGE_ID)
        assert len(download.calls) == 1

        second = await _deliver(session_maker, provider, dedupe_key="wa:audio-order-b-2")

    assert len(chatwoot_recorder.attachments) == 1
    assert len(download.calls) == 1
    assert second == ("delivered", CHATWOOT_CONVERSATION_ID, CHATWOOT_AUDIO_MESSAGE_ID)
    assert chatwoot_recorder.lookups == []
    assert provider.sent == []


# ---------------------------------------------------------------------------
# The bounded recovery queue has to advance
# ---------------------------------------------------------------------------


async def test_twenty_unconfirmable_attempts_cannot_hide_the_twenty_first(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Starvation, and the cursor that ends it.

    Twenty attempts that can never be confirmed sit at the head of the queue by
    age. A pass bounded at twenty and ordered by age alone would re-read exactly
    those twenty for ever, and the twenty-first — already visible in Chatwoot —
    would never be looked at. With ``last_checked_at`` advancing for every row
    examined, the second bounded pass reaches it.
    """
    batch = worker._AUDIO_DELIVERY_RECOVERY_BATCH
    assert batch == 20
    old = datetime.now(timezone.utc) - timedelta(hours=2)
    stuck_conversation_id = 79000
    recoverable_conversation_id = 79100

    for index in range(batch):
        await _insert_claim(
            session_maker,
            provider_message_id=f"wamid.STUCK-{index}",
            conversation_id=stuck_conversation_id,
            attempt_started_at=old + timedelta(seconds=index),
        )
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-twenty-first",
        status="processing",
        whatsapp_message_id=None,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.TWENTY-FIRST",
        conversation_id=recoverable_conversation_id,
        attempt_started_at=old + timedelta(minutes=1),
        whatsapp_event_id=event_id,
    )

    chatwoot_recorder.lookup_by_conversation = {
        stuck_conversation_id: IncomingAudioLookup(message_id=None, conclusive=False, reason="page_unusable"),
        recoverable_conversation_id: IncomingAudioLookup(
            message_id=CHATWOOT_AUDIO_MESSAGE_ID, conclusive=True, reason="found"
        ),
    }

    first_pass = await worker.recover_inbound_audio_deliveries()
    assert first_pass == 0
    assert len(chatwoot_recorder.lookups) == batch
    assert all(conversation_id == stuck_conversation_id for conversation_id, _ in chatwoot_recorder.lookups)

    second_pass = await worker.recover_inbound_audio_deliveries()

    assert second_pass == 1
    assert (recoverable_conversation_id, "wamid.TWENTY-FIRST") in chatwoot_recorder.lookups
    assert chatwoot_recorder.attachments == []
    settled = await _claim_row(session_maker, "wamid.TWENTY-FIRST")
    assert settled is not None and settled.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    recovered = await _event_by_key(session_maker, "wa:audio-twenty-first")
    assert recovered.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert recovered.whatsapp_message_id == "wamid.TWENTY-FIRST"


async def test_every_examined_attempt_moves_to_the_back_of_the_queue(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The cursor is written even for an attempt the pass could not finish."""
    old = datetime.now(timezone.utc) - timedelta(hours=2)
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=old,
    )
    chatwoot_recorder.lookup_by_conversation = {
        CHATWOOT_CONVERSATION_ID: IncomingAudioLookup(message_id=None, conclusive=False, reason="page_unusable"),
    }

    assert await worker.recover_inbound_audio_deliveries() == 0

    row = await _claim_row(session_maker, AUDIO_WAMID)
    assert row is not None
    assert row.last_checked_at is not None
    assert row.chatwoot_message_id is None


# ---------------------------------------------------------------------------
# Bringing the event in line with the registry
# ---------------------------------------------------------------------------


async def test_a_late_confirmation_clears_this_deliverys_own_failure(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The event failed because this delivery could not be settled.

    When the recording is finally proven, that verdict is wrong and is lifted:
    the ids are written, the status goes back to ``processed`` and the error is
    cleared — but only because the error was this delivery's own.
    """
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-late-confirm",
        status="failed",
        whatsapp_message_id=None,
        error="inbound audio failed: attachment_outcome_unknown:http_502:absent conversation_id=77001",
    )
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(hours=1),
        whatsapp_event_id=event_id,
    )
    chatwoot_recorder.lookup_by_conversation = {
        CHATWOOT_CONVERSATION_ID: IncomingAudioLookup(
            message_id=CHATWOOT_AUDIO_MESSAGE_ID, conclusive=True, reason="found"
        ),
    }

    assert await worker.recover_inbound_audio_deliveries() == 1

    event = await _event_by_key(session_maker, "wa:audio-late-confirm")
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.whatsapp_message_id == AUDIO_WAMID
    assert event.status == "processed"
    assert event.error is None
    assert event.processed_at is not None
    assert chatwoot_recorder.attachments == []


async def test_a_late_confirmation_leaves_an_unrelated_failure_alone(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """An event that failed for another reason keeps its verdict.

    The ids are still recorded, because the recording really is in that
    conversation — but a late audio confirmation must not launder a failure it
    knows nothing about.
    """
    other_error = "chatwoot tenant routing failed: invalid_inbox_company_map"
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-other-failure",
        status="failed",
        whatsapp_message_id=None,
        error=other_error,
    )
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(hours=1),
        whatsapp_event_id=event_id,
    )
    chatwoot_recorder.lookup_by_conversation = {
        CHATWOOT_CONVERSATION_ID: IncomingAudioLookup(
            message_id=CHATWOOT_AUDIO_MESSAGE_ID, conclusive=True, reason="found"
        ),
    }

    assert await worker.recover_inbound_audio_deliveries() == 1

    event = await _event_by_key(session_maker, "wa:audio-other-failure")
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.whatsapp_message_id == AUDIO_WAMID
    assert event.status == "failed"
    assert event.error == other_error


async def test_a_settled_attempt_whose_event_never_heard_is_reconciled(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The second stop window: the registry knows, the event does not.

    The POST was proven and recorded, and the process stopped before the event
    was updated. Nothing is read from Chatwoot — the message is already proven —
    and nothing is posted; only the event is brought in line.
    """
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-registry-only",
        status="processing",
        whatsapp_message_id=None,
    )
    moment = datetime.now(timezone.utc)
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=moment - timedelta(minutes=59),
    )

    assert await worker.recover_inbound_audio_deliveries() == 1

    assert chatwoot_recorder.lookups == []
    assert chatwoot_recorder.attachments == []
    event = await _event_by_key(session_maker, "wa:audio-registry-only")
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.whatsapp_message_id == AUDIO_WAMID

    # And the queue drains: a reconciled attempt is not selected again.
    assert await worker.recover_inbound_audio_deliveries() == 0


async def test_an_event_held_by_a_live_transaction_is_retried_not_declared_done(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Zero rows written is not a success.

    While a worker transaction holds the event row, the reconciliation reads it
    with ``SKIP LOCKED`` and gets nothing back — which looks exactly like a row
    that does not exist. It must not report either as done: the attempt stays on
    record, its reason says why, and a later pass finishes the job.
    """
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-locked",
        status="processing",
        whatsapp_message_id=None,
    )
    moment = datetime.now(timezone.utc)
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=moment - timedelta(minutes=59),
    )

    holder = session_maker()
    await holder.begin()
    try:
        # Exactly what `process_one_event` holds while it works.
        await holder.execute(select(WhatsAppEvent).where(WhatsAppEvent.id == event_id).with_for_update())

        assert await worker.recover_inbound_audio_deliveries() == 0
        blocked = await _claim_row(session_maker, AUDIO_WAMID)
        assert blocked is not None
        assert blocked.last_reason == "event_not_reconciled:locked"
    finally:
        await holder.rollback()
        await holder.close()

    # The lock is gone, so the next pass completes it.
    assert await worker.recover_inbound_audio_deliveries() == 1
    event = await _event_by_key(session_maker, "wa:audio-locked")
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert chatwoot_recorder.attachments == []


async def test_an_event_naming_another_message_is_never_overwritten(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A conflict is reported, not resolved by writing over the evidence."""
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-conflict",
        status="processed",
        whatsapp_message_id=AUDIO_WAMID,
    )
    async with session_maker() as session:
        async with session.begin():
            await session.execute(
                sa_update(WhatsAppEvent)
                .where(WhatsAppEvent.id == event_id)
                .values(chatwoot_message_id=99999, forwarded_chatwoot_conversation_id=78999)
            )
    moment = datetime.now(timezone.utc)
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=moment - timedelta(minutes=59),
    )

    # The event already carries a pair, so the queue does not select it at all —
    # which is itself the protection. Asked directly, the reconciliation refuses.
    assert await worker.recover_inbound_audio_deliveries() == 0
    assert (
        await worker._reconcile_audio_event(
            session_maker,
            event_id=event_id,
            wamid=AUDIO_WAMID,
            conversation_id=CHATWOOT_CONVERSATION_ID,
            message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        )
        == "conflict"
    )
    event = await _event_by_key(session_maker, "wa:audio-conflict")
    assert event.chatwoot_message_id == 99999
    assert chatwoot_recorder.attachments == []


async def test_reconciling_a_vanished_event_is_reported_as_missing(
    session_maker: Any,
    inbound_settings: None,
) -> None:
    """A deleted event is final, and is told apart from a locked one."""
    assert (
        await worker._reconcile_audio_event(
            session_maker,
            event_id=10_000_000,
            wamid=AUDIO_WAMID,
            conversation_id=CHATWOOT_CONVERSATION_ID,
            message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        )
        == "missing"
    )


# ---------------------------------------------------------------------------
# A request that never left is not a lost answer
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raised,expected_reason",
    [
        (httpx.ConnectError("refused"), "not_sent:ConnectError"),
        (httpx.ConnectTimeout("connect timed out"), "not_sent:ConnectTimeout"),
        (httpx.PoolTimeout("no connection available"), "not_sent:PoolTimeout"),
    ],
)
async def test_a_request_that_never_reached_chatwoot_is_a_clean_failure(
    chatwoot_client,
    raised: Exception,
    expected_reason: str,
) -> None:
    """No connection, or none even taken from the pool: nothing was created.

    Releasing the claim lets a later pass deliver the same recording.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.post(_messages_url()).mock(side_effect=raised)

        with pytest.raises(ChatwootAttachmentError) as excinfo:
            await chatwoot_client.send_incoming_attachment(
                CHATWOOT_CONVERSATION_ID,
                attachment=OGG_BYTES,
                filename="a.ogg",
                mime_type="audio/ogg",
                source_id=AUDIO_WAMID,
            )

    assert excinfo.value.outcome_unknown is False
    assert excinfo.value.reason == expected_reason


@pytest.mark.parametrize(
    "raised,expected_reason",
    [
        (httpx.ReadTimeout("read timed out"), "transport_error:ReadTimeout"),
        (httpx.ReadError("connection reset while reading"), "transport_error:ReadError"),
        (httpx.WriteTimeout("write timed out"), "transport_error:WriteTimeout"),
        (httpx.WriteError("broken pipe"), "transport_error:WriteError"),
        (httpx.RemoteProtocolError("server disconnected"), "transport_error:RemoteProtocolError"),
    ],
)
async def test_an_ambiguous_transport_failure_keeps_the_question_open(
    chatwoot_client,
    raised: Exception,
    expected_reason: str,
) -> None:
    """A read timeout means the request WAS sent and the answer was lost.

    A write error or a write timeout means part of the body went out and how
    much of it Chatwoot kept is unknowable. Calling any of these clean is how a
    lost response becomes a second recording in the operator's conversation.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.post(_messages_url()).mock(side_effect=raised)

        with pytest.raises(ChatwootAttachmentError) as excinfo:
            await chatwoot_client.send_incoming_attachment(
                CHATWOOT_CONVERSATION_ID,
                attachment=OGG_BYTES,
                filename="a.ogg",
                mime_type="audio/ogg",
                source_id=AUDIO_WAMID,
            )

    assert excinfo.value.outcome_unknown is True
    assert excinfo.value.reason == expected_reason


async def test_a_refused_connection_lets_the_next_pass_deliver_the_recording(
    session_maker: Any,
    inbound_settings: None,
) -> None:
    """Connection refused, then an ordinary reprocess — one attachment created.

    Against a real ``ChatwootClient``: the first POST cannot connect, so the
    attempt is released and the event fails with a diagnosable reason. The next
    webhook for the same wamid then claims cleanly and delivers. Exactly one
    attachment is created, and the conversation history is never read, because a
    failure that provably created nothing has nothing to reconcile.
    """
    posts = 0

    def post_handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        posts += 1
        if posts == 1:
            raise httpx.ConnectError("connection refused")
        return httpx.Response(201, json={"id": CHATWOOT_AUDIO_MESSAGE_ID})

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        routes = _chatwoot_rest_routes(router)
        routes["messages_post"].mock(side_effect=post_handler)

        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(_audio_message()),
            dedupe_key="wa:audio-connect-refused",
        )
        assert "attachment_not_created:not_sent:ConnectError" in error
        # Released, so the wamid is not blocked by an attempt nobody can settle.
        assert await _claim_row(session_maker, AUDIO_WAMID) is None

        event, provider = await _run_handle_event(
            session_maker,
            _payload(_audio_message()),
            dedupe_key="wa:audio-connect-retry",
        )

    assert posts == 2
    assert not routes["messages_get"].called
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.error is None
    assert provider.sent == []
    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None and claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_a_lost_answer_after_acceptance_never_posts_a_second_time(
    session_maker: Any,
    inbound_settings: None,
) -> None:
    """Chatwoot accepted the upload and the answer was lost on the way back.

    Against a real ``ChatwootClient``: the POST raises a read timeout while the
    attachment is already in the conversation. The reconciliation finds it and
    adopts its id, and a redelivery afterwards is answered from the settled
    attempt — so the POST happens exactly once across the whole sequence.
    """
    posts = 0
    present = [
        {
            "id": CHATWOOT_AUDIO_MESSAGE_ID,
            "conversation_id": CHATWOOT_CONVERSATION_ID,
            "message_type": "incoming",
            "source_id": AUDIO_WAMID,
            "attachments": [{"id": 7, "file_type": "audio"}],
        }
    ]

    def post_handler(request: httpx.Request) -> httpx.Response:
        nonlocal posts
        posts += 1
        raise httpx.ReadTimeout("answer lost")

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        routes = _chatwoot_rest_routes(router, history=present)
        routes["messages_post"].mock(side_effect=post_handler)

        event, provider = await _run_handle_event(
            session_maker,
            _payload(_audio_message()),
            dedupe_key="wa:audio-lost-answer",
        )
        assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
        assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
        assert event.error is None

        redelivered, _ = await _run_handle_event(
            session_maker,
            _payload(_audio_message()),
            dedupe_key="wa:audio-lost-answer-again",
        )

    assert posts == 1
    assert redelivered.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert provider.sent == []
    claim = await _claim_row(session_maker, AUDIO_WAMID)
    assert claim is not None and claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_422_after_saving_audio_survives_an_empty_history_and_redelivery(
    session_maker: Any,
    inbound_settings: None,
) -> None:
    """Chatwoot saves the attachment but its after-commit callback returns 422."""
    saved: list[dict[str, Any]] = []

    def save_then_fail(request: httpx.Request) -> httpx.Response:
        saved.append(_audio_message_row(message_id=CHATWOOT_AUDIO_MESSAGE_ID + len(saved)))
        return httpx.Response(422, json={"error": "callback failed"})

    payload = _payload(_audio_message())
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        routes = _chatwoot_rest_routes(router)
        routes["messages_post"].mock(side_effect=save_then_fail)

        first = await _run_handle_event_like_the_worker(session_maker, payload, dedupe_key="wa:audio-422")
        assert "attachment_outcome_unknown:http_422:absent" in first
        pending = await _claim_row(session_maker, AUDIO_WAMID)
        assert pending is not None and pending.chatwoot_message_id is None

        repeat = await _run_handle_event_like_the_worker(session_maker, payload, dedupe_key="wa:audio-422-repeat")
        assert "outstanding_attempt_unsettled:absent" in repeat
        assert len(routes["messages_get"].calls) == 2
        assert len(saved) == 1

        routes["messages_get"].mock(return_value=_page(*saved))
        await _age_claim(session_maker, AUDIO_WAMID, age=timedelta(minutes=30))
        assert await worker.recover_inbound_audio_deliveries() == 1
        original = await _event_by_key(session_maker, "wa:audio-422")
        assert original.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
        assert original.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
        assert original.status == "processed"
        assert original.error is None

        delivered, provider = await _run_handle_event(session_maker, payload, dedupe_key="wa:audio-422-settled")

    assert delivered.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert delivered.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert len(routes["messages_post"].calls) == 1
    assert len(saved) == 1
    assert provider.sent == []


# ---------------------------------------------------------------------------
# An event left in `processing` has to be finished, not left hanging
# ---------------------------------------------------------------------------


async def test_an_event_stuck_in_processing_is_completed_by_the_proof(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Stop window one: the registry had not recorded the result either.

    The event is in ``processing`` with no error at all — the shape an
    interrupted delivery leaves — and nothing else in the worker ever clears
    it: the stale-``processing`` recovery is scoped in SQL to operator-relay
    payloads. Once the recording is proven, the event is finished: processed,
    timestamped, with its wamid and both Chatwoot ids, and no second POST.
    """
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-stuck-processing",
        status="processing",
        whatsapp_message_id=None,
    )
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(hours=1),
        whatsapp_event_id=event_id,
    )
    chatwoot_recorder.lookup_by_conversation = {
        CHATWOOT_CONVERSATION_ID: IncomingAudioLookup(
            message_id=CHATWOOT_AUDIO_MESSAGE_ID, conclusive=True, reason="found"
        ),
    }

    assert await worker.recover_inbound_audio_deliveries() == 1

    event = await _event_by_key(session_maker, "wa:audio-stuck-processing")
    assert event.status == "processed"
    assert event.processed_at is not None
    assert event.whatsapp_message_id == AUDIO_WAMID
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.error is None
    assert chatwoot_recorder.attachments == []


async def test_a_processing_event_whose_result_was_already_recorded_is_completed(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Stop window two: the registry knows, the event does not.

    The POST was proven and recorded and the process stopped before the event
    was updated. Nothing is read from Chatwoot — the message is already proven —
    nothing is posted, and the event is finished.
    """
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-registry-ahead",
        status="processing",
        whatsapp_message_id=None,
    )
    moment = datetime.now(timezone.utc)
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=moment - timedelta(minutes=59),
    )

    assert await worker.recover_inbound_audio_deliveries() == 1

    assert chatwoot_recorder.lookups == []
    assert chatwoot_recorder.attachments == []
    event = await _event_by_key(session_maker, "wa:audio-registry-ahead")
    assert event.status == "processed"
    assert event.processed_at is not None
    assert event.whatsapp_message_id == AUDIO_WAMID
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID

    # The queue drains: a finished event is not selected again.
    assert await worker.recover_inbound_audio_deliveries() == 0


async def test_a_processing_event_with_somebody_elses_error_keeps_its_status(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """An error this delivery did not write is not this delivery's to clear.

    The ids are still recorded, because the recording really is in that
    conversation — but the status and the error stay exactly as they were, so a
    late audio confirmation cannot launder a problem it knows nothing about.
    """
    other_error = "chatwoot tenant routing failed: invalid_inbox_company_map"
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-processing-other-error",
        status="processing",
        whatsapp_message_id=None,
        error=other_error,
    )
    moment = datetime.now(timezone.utc)
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=moment - timedelta(minutes=59),
    )

    assert await worker.recover_inbound_audio_deliveries() == 1

    event = await _event_by_key(session_maker, "wa:audio-processing-other-error")
    assert event.status == "processing"
    assert event.error == other_error
    assert event.processed_at is None
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.whatsapp_message_id == AUDIO_WAMID
    assert chatwoot_recorder.attachments == []


async def test_an_event_waiting_to_be_picked_up_is_not_marked_processed(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """``received`` means a worker has not handled it yet.

    Completing it would skip the handling it is still waiting for — its
    commands, its consent answers, its acknowledgement. The ids are recorded
    and the status is left alone.
    """
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:audio-still-received",
        status="received",
        whatsapp_message_id=None,
    )
    moment = datetime.now(timezone.utc)
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=moment - timedelta(minutes=59),
    )

    assert await worker.recover_inbound_audio_deliveries() == 1

    event = await _event_by_key(session_maker, "wa:audio-still-received")
    assert event.status == "received"
    assert event.processed_at is None
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID


# ---------------------------------------------------------------------------
# The log contract the deployment greps for
# ---------------------------------------------------------------------------

# The filter the deployment actually watches for inbound-audio trouble. It is
# reproduced here verbatim, as a contract rather than as a convenience: an audio
# refusal that this expression does not match is a refusal nobody sees, which is
# how a customer's recording goes missing in silence. The marker has spaces —
# "inbound audio blocked" — and generalising the media path once composed it
# from a log label and produced "inbound_audio blocked" instead.
OPS_AUDIO_LOG_FILTER = re.compile(r"inbound_audio:|inbound audio blocked|inbound_audio_recovery:")


def _records_matching_the_ops_filter(caplog: pytest.LogCaptureFixture) -> list[str]:
    """The rendered records an operator's filter would actually show."""
    return [record.getMessage() for record in caplog.records if OPS_AUDIO_LOG_FILTER.search(record.getMessage())]


async def test_an_audio_download_failure_is_visible_under_the_ops_log_filter(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A refused media download must show the event id and the technical reason.

    Asserted on the RECORDS, not on ``caplog.text``, so this is about what the
    filter selects rather than about what happens to be somewhere in the output.
    """
    caplog.set_level(logging.DEBUG)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(410, text="expired"))

        error = await _run_handle_event_like_the_worker(session_maker, _payload(_audio_message()))

    assert error == (f"inbound audio failed: media_download_http_410 conversation_id={CHATWOOT_CONVERSATION_ID}")

    shown = _records_matching_the_ops_filter(caplog)
    assert shown, "the deployment's audio log filter matched nothing at all"

    blocked = [message for message in shown if "inbound audio blocked" in message]
    assert len(blocked) == 1
    assert "event_id=" in blocked[0]
    assert "reason=media_download_http_410" in blocked[0]

    # And nothing the filter shows may carry a secret, a signed URL, a phone
    # number or a byte of the recording.
    for message in shown:
        assert ACCESS_TOKEN not in message
        assert "secret-hash" not in message
        assert MEDIA_DOWNLOAD_URL not in message
        assert PHONE_E164 not in message
        assert FROM_PHONE not in message


async def test_an_unproven_audio_recovery_keeps_its_own_filterable_prefix(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``inbound_audio_recovery:`` is the second half of the same filter.

    An attempt the pass could not prove is exactly what an operator goes looking
    for, so the prefix it is logged under is part of the contract too.
    """
    caplog.set_level(logging.INFO)
    moment = datetime.now(timezone.utc)
    await _insert_claim(
        session_maker,
        provider_message_id=AUDIO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
    )
    chatwoot_recorder.lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingAudioLookup(
        message_id=None,
        conclusive=False,
        reason="page_unusable",
    )

    assert await worker.recover_inbound_audio_deliveries() == 0

    shown = _records_matching_the_ops_filter(caplog)
    unproven = [message for message in shown if "inbound_audio_recovery:" in message]
    assert len(unproven) == 1
    assert "still unproven" in unproven[0]
    assert "reason=page_unusable" in unproven[0]


async def test_a_video_refusal_is_not_filed_under_the_audio_marker(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Video keeps a marker of its own, so the two can be watched apart.

    This is the other half of the compatibility requirement: restoring the audio
    marker must not make a clip's refusal look like a recording's.
    """
    caplog.set_level(logging.DEBUG)
    video_payload = _payload(
        {
            "from": FROM_PHONE,
            "id": "wamid.A-CLIP",
            "timestamp": "1700000009",
            "type": "video",
            "video": {"id": MEDIA_ID, "mime_type": "video/mp4"},
        }
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type="video/mp4"))
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(410, text="expired"))

        error = await _run_handle_event_like_the_worker(
            session_maker,
            video_payload,
            dedupe_key="wa:video-marker-split",
        )

    assert error.startswith("inbound video failed: ")
    blocked = [record.getMessage() for record in caplog.records if "blocked" in record.getMessage()]
    assert any("inbound video blocked" in message for message in blocked)
    assert not any("inbound audio blocked" in message for message in blocked)
    assert _records_matching_the_ops_filter(caplog) == []
