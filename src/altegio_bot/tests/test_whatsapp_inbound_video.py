"""Inbound WhatsApp video → one playable Chatwoot attachment.

What this module is about: a customer sends an ordinary MP4, and the operator
gets ONE incoming Chatwoot message with a playable clip in the right
conversation. When the customer typed a caption, it is the body of that same
message, so the words sit next to the player instead of arriving as a second
bubble nobody can associate with the file.

The defect it pins down is silence rather than an error, exactly as for audio.
``extract_message_text`` answers ``""`` for ``type: "video"``, so the worker's
``if text and cmd is None`` branch was never entered: the event was marked
``processed`` with no Chatwoot message id and no destination conversation, and
the clip was never shown to anybody. That is the shape of the real production
event. ``test_video_without_the_video_branch_is_dropped`` keeps it stated rather
than remembered.

Exactly-once is NOT answered by searching Chatwoot. The right to POST comes from
the durable claim in ``whatsapp_inbound_audio_deliveries``, which video reuses
because ``(installation, wamid)`` already identifies one Meta message of any
type; the bounded search only ever settles an attempt that claim says was begun,
and it is always asked about the attachment TYPE the attempt recorded. The two
asymmetric facts that forced that design for audio are unchanged here: a bounded
page walk of a long conversation runs out of budget, and an empty answer moments
after a timed-out POST is not proof that nothing was created.

Every expectation here is derived from a contract — Meta's two-step media API,
Chatwoot's attachment endpoint and its ``file_type`` enum, the project's own
routing rules — never from what the code currently answers. Preconditions are
synthetic fixtures; external HTTP is mocked with ``respx`` under
``assert_all_mocked=True``, so an unmocked real request to Meta or Chatwoot fails
loudly instead of leaking. Each negative scenario carries a sensitivity check:
the guard under test is mutated, the scenario is shown to change, and
``monkeypatch`` rolls the mutation back.

Out of scope here, deliberately: a video sent as ``document``, any container
other than MP4, outbound video, and transcoding.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx
import pytest
import respx
from sqlalchemy import select
from sqlalchemy import text as sa_text

import altegio_bot.chatwoot_client as cc
import altegio_bot.whatsapp_media as wm
import altegio_bot.workers.whatsapp_inbox_worker as worker
from altegio_bot.chatwoot_client import (
    ChatwootAttachmentError,
    ChatwootClient,
    IncomingMediaLookup,
    build_chatwoot_installation_id,
)
from altegio_bot.models.models import (
    WhatsAppEvent,
    WhatsAppInboundAudioDelivery,
    WhatsAppSender,
)
from altegio_bot.providers.base import WhatsAppProvider
from altegio_bot.settings import settings
from altegio_bot.whatsapp_consent import (
    extract_inbound_receipts,
    ledger_state,
    record_inbound_receipts,
)
from altegio_bot.whatsapp_inbound_audio_registry import (
    MEDIA_KIND_AUDIO,
    MEDIA_KIND_VIDEO,
    claim_audio_delivery,
    events_with_inbound_video,
    find_audio_delivery,
)
from altegio_bot.whatsapp_media import (
    INBOUND_VIDEO_MAX_BYTES,
    SUPPORTED_VIDEO_MIME_TYPES,
    InboundMediaError,
    download_inbound_video,
    normalize_video_mime_type,
    safe_video_filename,
)
from altegio_bot.workers.whatsapp_inbox_worker import _extract_actions, handle_event

# ---------------------------------------------------------------------------
# Synthetic world. Nothing is taken from the production deployment: the task
# states that the real conversation (230) and message (14819) ids must not
# decide routing, so no number here is one of theirs.
# ---------------------------------------------------------------------------

PHONE_NUMBER_ID = "PNID-VIDEO-ROUTE"
FOREIGN_PHONE_NUMBER_ID = "PNID-SOMEBODY-ELSE"
FROM_PHONE = "49555333444"
PHONE_E164 = "+49555333444"

VIDEO_WAMID = "wamid.VIDEO-ONE"
MEDIA_ID = "MEDIA-9911"
MP4_MIME = "video/mp4"
MP4_BYTES = b"\x00\x00\x00\x18ftypmp42mp4-clip-bytes"
CAPTION = "Schauen Sie mal, so sieht es jetzt aus"

GRAPH_URL = "https://graph.facebook.com"
API_VERSION = "v21.0"
ACCESS_TOKEN = "META-ACCESS-TOKEN-NEVER-LOGGED"
MEDIA_METADATA_URL = f"{GRAPH_URL}/{API_VERSION}/{MEDIA_ID}"
MEDIA_DOWNLOAD_URL = "https://lookaside.fbsbx.com/whatsapp_business/attachments/?mid=MEDIA-9911&hash=secret-hash"

CHATWOOT_BASE_URL = "https://chatwoot.test"
CHATWOOT_ACCOUNT_ID = 1
CHATWOOT_INBOX_ID = 4201
CHATWOOT_CONVERSATION_ID = 78001
CHATWOOT_VIDEO_MESSAGE_ID = 91001
CHATWOOT_AUDIO_MESSAGE_ID = 91002
CHATWOOT_TEXT_MESSAGE_ID = 91003

INSTALLATION_ID = build_chatwoot_installation_id(CHATWOOT_BASE_URL, CHATWOOT_ACCOUNT_ID)


class _CaptureProvider(WhatsAppProvider):
    """Records any WhatsApp send. An inbound clip must never produce one."""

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


def _video_message(
    *,
    wamid: str = VIDEO_WAMID,
    media_id: object = MEDIA_ID,
    mime_type: object = MP4_MIME,
    caption: object = None,
    from_phone: str = FROM_PHONE,
    context_id: str | None = None,
    video: object = None,
) -> dict[str, Any]:
    video_object: Any
    if video is not None:
        video_object = video
    else:
        video_object = {"id": media_id, "mime_type": mime_type}
        if caption is not None:
            video_object["caption"] = caption
    msg: dict[str, Any] = {
        "from": from_phone,
        "id": wamid,
        "timestamp": "1700000000",
        "type": "video",
        "video": video_object,
    }
    if context_id is not None:
        msg["context"] = {"id": context_id}
    return msg


def _audio_message(*, wamid: str, media_id: str = MEDIA_ID, mime_type: str = MP4_MIME) -> dict[str, Any]:
    """An ``audio`` message whose media is really an MP4 — the regression shape."""
    return {
        "from": FROM_PHONE,
        "id": wamid,
        "timestamp": "1700000002",
        "type": "audio",
        "audio": {"id": media_id, "mime_type": mime_type},
    }


def _text_message(text: str, *, wamid: str) -> dict[str, Any]:
    return {
        "from": FROM_PHONE,
        "id": wamid,
        "timestamp": "1700000001",
        "type": "text",
        "text": {"body": text},
    }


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


def _two_route_payload(
    first: dict[str, Any],
    second: dict[str, Any],
    *,
    first_route: str = PHONE_NUMBER_ID,
    second_route: str = FOREIGN_PHONE_NUMBER_ID,
) -> dict[str, Any]:
    """One webhook, two changes, a business route of its own on each.

    Meta puts ``phone_number_id`` in each change's ``metadata``, so this is how
    a single delivery carries messages that arrived on different numbers — and
    therefore the shape in which one clip is on an accepted route and the other
    is not.
    """
    return {
        "entry": [
            {
                "changes": [
                    {"value": {"metadata": {"phone_number_id": first_route}, "messages": [first]}},
                    {"value": {"metadata": {"phone_number_id": second_route}, "messages": [second]}},
                ]
            }
        ]
    }


def _event(payload: dict[str, Any], *, dedupe_key: str = "wa:video-1") -> WhatsAppEvent:
    return WhatsAppEvent(
        dedupe_key=dedupe_key,
        status="received",
        error=None,
        query={},
        headers={},
        payload=payload,
    )


# ---------------------------------------------------------------------------
# _extract_actions — the video action
# ---------------------------------------------------------------------------


def test_an_mp4_becomes_a_video_action() -> None:
    actions = _extract_actions(_payload(_video_message()))

    assert len(actions) == 1
    action = actions[0]
    assert action["kind"] == "video"
    assert action["media_id"] == MEDIA_ID
    assert action["media_mime_type"] == MP4_MIME
    assert action["whatsapp_message_id"] == VIDEO_WAMID
    assert action["phone_e164"] == PHONE_E164
    assert action["phone_number_id"] == PHONE_NUMBER_ID
    # No caption on this clip, and no text or command either way: a clip must
    # never reach STOP/START/promo.
    assert action["media_caption"] is None
    assert action["text"] == ""
    assert action["cmd"] is None


def test_a_captioned_mp4_carries_its_caption_out_of_band() -> None:
    """The caption is its own field, never ``text``.

    ``text`` is what the command parser reads. Putting a caption there would
    make the body of a video decide consent, so the caption travels beside it.
    """
    actions = _extract_actions(_payload(_video_message(caption=CAPTION)))

    assert actions[0]["media_caption"] == CAPTION
    assert actions[0]["text"] == ""
    assert actions[0]["cmd"] is None


@pytest.mark.parametrize("word", ["STOP", "stop", "START", "Start"])
def test_a_consent_word_in_a_caption_is_not_a_command(word: str) -> None:
    """A clip captioned STOP is a clip.

    Withdrawing a customer's marketing consent because of a word written under
    a video would be a silent, invisible side effect of sending a file. The
    caption is carried as content and ``cmd`` is pinned to None, so the consent
    branches are unreachable from here.
    """
    actions = _extract_actions(_payload(_video_message(caption=word)))

    assert actions[0]["kind"] == "video"
    assert actions[0]["media_caption"] == word
    assert actions[0]["cmd"] is None
    assert actions[0]["text"] == ""


def test_the_same_word_in_a_text_message_is_still_a_command() -> None:
    """Positive control: the consent path itself is untouched and reachable."""
    actions = _extract_actions(_payload(_text_message("STOP", wamid="wamid.T-STOP")))

    assert actions[0].get("kind") is None
    assert actions[0]["cmd"] == "stop"


def test_video_action_carries_its_reply_context() -> None:
    actions = _extract_actions(_payload(_video_message(context_id="wamid.OPERATOR")))

    assert actions[0]["reply_to_provider_message_id"] == "wamid.OPERATOR"


@pytest.mark.parametrize("hostile_video", ["not-a-dict", 42, [], None, {"id": 17}, {"id": "  "}])
def test_malformed_video_object_yields_an_action_without_a_media_id(hostile_video: object) -> None:
    """A malformed ``video`` leaf is narrowed, never crashed on.

    The action is still produced, so the worker fails the event closed with a
    diagnosable reason instead of silently dropping a message the customer
    believes was delivered.
    """
    payload = _payload(_video_message())
    payload["entry"][0]["changes"][0]["value"]["messages"][0]["video"] = hostile_video

    actions = _extract_actions(payload)

    assert actions[0]["kind"] == "video"
    assert actions[0]["media_id"] is None


@pytest.mark.parametrize("hostile_caption", [17, [], {}, True, None])
def test_a_caption_that_is_not_a_string_does_not_become_one(hostile_caption: object) -> None:
    """A non-string caption is carried as-is and narrowed at the worker edge."""
    actions = _extract_actions(_payload(_video_message(caption=hostile_caption)))

    assert actions[0]["kind"] == "video"
    assert actions[0]["text"] == ""


def test_video_keeps_the_positional_join_with_the_inbound_receipts() -> None:
    """``_actions_on_allowed_routes`` joins actions to receipts BY POSITION.

    The two readings of one payload must therefore agree on which messages
    exist. Video changes nothing about that only as long as both walkers keep
    counting it, which is what this asserts.
    """
    payload = _payload(
        _text_message("Hallo", wamid="wamid.T1"),
        _video_message(wamid="wamid.V1"),
        {"from": "not-a-phone", "id": "wamid.BAD", "type": "text", "text": {"body": "x"}},
        _video_message(wamid="wamid.V2", caption=CAPTION),
    )

    actions = _extract_actions(payload)
    receipts = extract_inbound_receipts(payload, observed_at=datetime(2023, 11, 14, 22, 13, 20, tzinfo=timezone.utc))

    assert [action.get("kind") for action in actions] == [None, "video", "video"]
    assert len(receipts) == len(actions)
    assert [receipt.whatsapp_message_id for receipt in receipts] == ["wamid.T1", "wamid.V1", "wamid.V2"]


# ---------------------------------------------------------------------------
# whatsapp_media — normalisation and filename composition
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value,expected",
    [
        ("video/mp4", "video/mp4"),
        ("VIDEO/MP4", "video/mp4"),
        ("  video/mp4  ", "video/mp4"),
        ("video/mp4; codecs=avc1.42E01E", "video/mp4"),
        ("", None),
        ("   ", None),
        (b"video/mp4", None),
        (17, None),
        (None, None),
    ],
)
def test_normalize_video_mime_type(value: object, expected: str | None) -> None:
    assert normalize_video_mime_type(value) == expected


@pytest.mark.parametrize(
    "media_id,mime_type,expected",
    [
        (MEDIA_ID, MP4_MIME, "wa-video-MEDIA-9911.mp4"),
        ("../../etc/passwd", MP4_MIME, "wa-video-etcpasswd.mp4"),
        ('a"\r\nContent-Type: text/html', MP4_MIME, "wa-video-aContent-Typetexthtml.mp4"),
        ("", MP4_MIME, "wa-video-video.mp4"),
        ("___", MP4_MIME, "wa-video-video.mp4"),
    ],
)
def test_safe_video_filename_cannot_carry_a_path_or_a_header_break(
    media_id: str,
    mime_type: str,
    expected: str,
) -> None:
    """The filename is COMPOSED here, never taken from the payload.

    A separator, a quote or a CRLF in the name would be a multipart header
    injection; the character class allows none of them through.
    """
    result = safe_video_filename(media_id, mime_type)

    assert result == expected
    assert not any(ch in result for ch in '/\\"\r\n\x00')


def test_the_video_filename_is_not_the_audio_one() -> None:
    """Two prefixes, so a downloaded file says which kind it is."""
    assert safe_video_filename(MEDIA_ID, MP4_MIME) != wm.safe_audio_filename(MEDIA_ID, "audio/mp4")
    assert safe_video_filename(MEDIA_ID, MP4_MIME).endswith(".mp4")
    assert wm.safe_audio_filename(MEDIA_ID, "audio/mp4").endswith(".m4a")


# ---------------------------------------------------------------------------
# whatsapp_media — the two-step Meta retrieval for a video
# ---------------------------------------------------------------------------


@pytest.fixture
def meta_access(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "whatsapp_access_token", ACCESS_TOKEN)
    monkeypatch.setattr(settings, "whatsapp_graph_url", GRAPH_URL)
    monkeypatch.setattr(settings, "whatsapp_api_version", API_VERSION)


def _metadata_response(
    *,
    mime_type: str | None = MP4_MIME,
    file_size: object = len(MP4_BYTES),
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


async def test_a_video_is_retrieved_in_two_legs_scoped_to_the_route(meta_access: None) -> None:
    """Metadata first, then the short-lived link, both with the same bearer.

    ``phone_number_id`` is the business number the message arrived on — the
    media read is scoped to it, not to whatever number happens to be configured.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        metadata = router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        video = await download_inbound_video(
            media_id=MEDIA_ID,
            phone_number_id=PHONE_NUMBER_ID,
            declared_mime_type=MP4_MIME,
        )

    assert video.content == MP4_BYTES
    assert video.mime_type == MP4_MIME
    assert video.filename == f"wa-video-{MEDIA_ID}.mp4"
    assert video.size_bytes == len(MP4_BYTES)

    metadata_request = metadata.calls.last.request
    assert metadata_request.url.params["phone_number_id"] == PHONE_NUMBER_ID
    assert metadata_request.headers["authorization"] == f"Bearer {ACCESS_TOKEN}"
    assert download.calls.last.request.headers["authorization"] == f"Bearer {ACCESS_TOKEN}"


async def test_the_media_type_meta_reports_is_authoritative_for_a_video(meta_access: None) -> None:
    """Meta's metadata decides; the webhook's own type is only a fallback.

    Here the webhook claims MP4 and the metadata says the media is really an
    audio file. The fallback must not rescue it.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type="audio/ogg"))
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(
                media_id=MEDIA_ID,
                phone_number_id=PHONE_NUMBER_ID,
                declared_mime_type=MP4_MIME,
            )

    assert excinfo.value.reason == "media_unsupported_mime"
    assert not download.called


async def test_video_media_type_falls_back_to_the_webhook_when_metadata_omits_it(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type=None))
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        video = await download_inbound_video(
            media_id=MEDIA_ID,
            phone_number_id=PHONE_NUMBER_ID,
            declared_mime_type="video/mp4; codecs=avc1",
        )

    assert video.mime_type == MP4_MIME


@pytest.mark.parametrize("unsupported", ["video/3gpp", "video/quicktime", "video/webm", "audio/ogg", "image/jpeg"])
async def test_a_container_outside_the_supported_set_is_refused_before_any_byte(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
    unsupported: str,
) -> None:
    """Only MP4 is in scope, and the refusal happens before the download.

    Sensitivity check included: widening the supported set lets the same answer
    through, which proves the refusal is the media-type rule and not a fixture
    that happened to be missing something. ``monkeypatch`` restores the set.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type=unsupported))
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

        assert excinfo.value.reason == "media_unsupported_mime"
        assert not download.called

        monkeypatch.setattr(wm, "SUPPORTED_VIDEO_MIME_TYPES", frozenset({unsupported}))
        mutated = await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)
        assert mutated.content == MP4_BYTES
        assert download.called


async def test_widening_the_video_set_does_not_widen_the_audio_one(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The two acceptance sets are independent, which is the point of having two.

    If one shared set decided both, this mutation would also make an ``audio``
    message accept an MP4 — the exact confusion the per-type check exists to
    prevent.
    """
    monkeypatch.setattr(wm, "SUPPORTED_VIDEO_MIME_TYPES", frozenset({MP4_MIME, "audio/ogg"}))

    # The audio contract is unchanged by that mutation, which is the property
    # under test rather than a background fact: one shared set would have made
    # MP4 acceptable to an `audio` message too.
    assert MP4_MIME not in wm.SUPPORTED_AUDIO_MIME_TYPES
    assert "audio/ogg" in wm.SUPPORTED_AUDIO_MIME_TYPES

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type=MP4_MIME))
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await wm.download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_unsupported_mime"


async def test_a_video_media_type_unknown_on_both_sides_is_refused(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(mime_type=None))
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_unknown_mime"
    assert not download.called


async def test_declared_size_above_the_video_ceiling_is_refused_before_download(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The 16 MiB inbound ceiling, checked on the declared size first.

    Sensitivity check included: with the ceiling raised, the same answer is
    accepted — so the refusal was the limit, not the fixture.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(
            return_value=_metadata_response(file_size=INBOUND_VIDEO_MAX_BYTES + 1),
        )
        download = router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

        assert excinfo.value.reason == "media_too_large"
        assert not download.called

        monkeypatch.setattr(wm, "INBOUND_VIDEO_MAX_BYTES", INBOUND_VIDEO_MAX_BYTES + 2)
        assert (await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)).content == MP4_BYTES


async def test_raising_the_video_ceiling_leaves_the_audio_ceiling_alone(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two independent ceilings, so one type's limit is never the other's."""
    monkeypatch.setattr(wm, "INBOUND_VIDEO_MAX_BYTES", wm.INBOUND_AUDIO_MAX_BYTES * 4)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(
            return_value=_metadata_response(mime_type="audio/ogg", file_size=wm.INBOUND_AUDIO_MAX_BYTES + 1),
        )
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await wm.download_inbound_audio(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_too_large"


async def test_a_video_body_that_exceeds_the_ceiling_mid_stream_is_abandoned(meta_access: None) -> None:
    """The declared size is a cheap refusal; the stream is the real bound.

    The metadata under-reports the size and the response carries no
    ``Content-Length`` at all (chunked), which is exactly the shape a declared
    size cannot protect against. The real 16 MiB constant is used: the body is
    streamed in 1 MiB chunks and must be abandoned, never fully buffered.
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
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_too_large"
    # Abandoned, not buffered to the end: the 17th chunk is the one that trips
    # the 16 MiB limit and the remaining three are never asked for.
    assert chunks_requested == 17


async def test_a_video_content_length_above_the_ceiling_is_refused_without_reading_the_body(
    meta_access: None,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response(file_size=None))
        router.get(MEDIA_DOWNLOAD_URL).mock(
            return_value=httpx.Response(
                200,
                headers={"content-length": str(INBOUND_VIDEO_MAX_BYTES + 1)},
                content=MP4_BYTES,
            )
        )

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_too_large"


async def test_a_video_redirect_to_an_untrusted_host_never_receives_the_token(
    meta_access: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The bearer token can send WhatsApp messages as the salon.

    An untrusted hop is refused BEFORE the request is made, so the header is
    never attached — not even once. Sensitivity check: trusting the host makes
    the same redirect succeed.
    """
    evil = "https://evil-fbcdn.net/clip.mp4"
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(
            return_value=httpx.Response(302, headers={"location": evil}),
        )
        evil_route = router.get(evil).mock(return_value=httpx.Response(200, content=MP4_BYTES))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

        assert excinfo.value.reason == "media_untrusted_download_host"
        assert not evil_route.called

        monkeypatch.setattr(wm, "is_trusted_media_host", lambda host: True)
        assert (await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)).content == MP4_BYTES
        assert evil_route.called


async def test_a_failed_video_download_names_a_reason_and_leaks_nothing(
    meta_access: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A download failure is a named reason, never a token or a signed URL."""
    caplog.set_level(logging.DEBUG)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(401, text="unauthorised"))

        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    haystack = f"{excinfo.value.reason} {caplog.text}"
    assert ACCESS_TOKEN not in haystack
    assert "secret-hash" not in haystack
    assert MEDIA_DOWNLOAD_URL not in haystack
    assert excinfo.value.reason == "media_download_http_401"


async def test_a_video_request_without_a_route_is_refused(meta_access: None) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=None)

    assert excinfo.value.reason == "media_request_incomplete"


async def test_a_video_request_without_a_configured_token_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "whatsapp_access_token", "")

    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        with pytest.raises(InboundMediaError) as excinfo:
            await download_inbound_video(media_id=MEDIA_ID, phone_number_id=PHONE_NUMBER_ID)

    assert excinfo.value.reason == "media_access_not_configured"


def test_only_mp4_is_in_scope_for_this_change() -> None:
    """The supported set is the PR's scope, stated so widening it is a decision."""
    assert SUPPORTED_VIDEO_MIME_TYPES == frozenset({MP4_MIME})


# ---------------------------------------------------------------------------
# ChatwootClient — the attachment POST for a clip, and its caption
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


async def test_the_video_post_is_multipart_with_the_mp4_type_and_the_wamid(chatwoot_client) -> None:
    """Chatwoot takes a file only as an upload, so this leg cannot be JSON.

    The part's declared ``Content-Type`` is what Chatwoot classifies the
    attachment by, so ``video/mp4`` on the part is what makes the operator get a
    player rather than a download link. The boundary is the HTTP client's: it is
    generated together with the body it describes, so composing one here would
    be a second source of truth for the same string.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        route = router.post(_messages_url()).mock(
            return_value=httpx.Response(201, json={"id": CHATWOOT_VIDEO_MESSAGE_ID}),
        )

        message_id = await chatwoot_client.send_incoming_attachment(
            CHATWOOT_CONVERSATION_ID,
            attachment=MP4_BYTES,
            filename="wa-video-MEDIA-9911.mp4",
            mime_type=MP4_MIME,
            source_id=VIDEO_WAMID,
        )

    assert message_id == CHATWOOT_VIDEO_MESSAGE_ID
    request = route.calls.last.request
    content_type = request.headers["content-type"]
    assert content_type.startswith("multipart/form-data; boundary=")
    body = request.content
    assert content_type.split("boundary=", 1)[1].encode() in body
    assert b'Content-Disposition: form-data; name="message_type"\r\n\r\nincoming' in body
    assert f'name="source_id"\r\n\r\n{VIDEO_WAMID}'.encode() in body
    assert b'name="attachments[]"; filename="wa-video-MEDIA-9911.mp4"' in body
    assert b"Content-Type: video/mp4" in body
    assert MP4_BYTES in body
    # Neither a `private` field nor a JSON content type may appear: Chatwoot
    # answers 422 when an incoming message carries `private` at all.
    assert b'name="private"' not in body
    assert "application/json" not in content_type
    assert b'name="content"' not in body
    assert request.headers["api_access_token"] == "cw-token"


async def test_a_caption_rides_on_the_same_message_as_the_clip(chatwoot_client) -> None:
    """One message, one POST: the player and the words the customer typed.

    A second message would leave the operator to associate two bubbles by hand,
    and would double the count the delivery claim is supposed to keep at one.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        route = router.post(_messages_url()).mock(
            return_value=httpx.Response(201, json={"id": CHATWOOT_VIDEO_MESSAGE_ID}),
        )

        await chatwoot_client.send_incoming_attachment(
            CHATWOOT_CONVERSATION_ID,
            attachment=MP4_BYTES,
            filename="wa-video-MEDIA-9911.mp4",
            mime_type=MP4_MIME,
            source_id=VIDEO_WAMID,
            content=CAPTION,
        )

    assert len(route.calls) == 1
    body = route.calls.last.request.content
    assert f'name="content"\r\n\r\n{CAPTION}'.encode() in body
    assert MP4_BYTES in body


# ---------------------------------------------------------------------------
# ChatwootClient — the reconciliation, and why the attachment TYPE is part of it
# ---------------------------------------------------------------------------


def _message_row(
    *,
    message_id: int = CHATWOOT_VIDEO_MESSAGE_ID,
    conversation_id: object = CHATWOOT_CONVERSATION_ID,
    source_id: object = VIDEO_WAMID,
    message_type: object = "incoming",
    attachments: object = None,
) -> dict[str, Any]:
    return {
        "id": message_id,
        "conversation_id": conversation_id,
        "source_id": source_id,
        "message_type": message_type,
        "attachments": [{"id": 1, "file_type": "video"}] if attachments is None else attachments,
    }


def _page(*rows: dict[str, Any]) -> httpx.Response:
    return httpx.Response(200, json={"payload": list(rows)})


async def test_reconciliation_finds_the_clip_this_wamid_already_became(chatwoot_client) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page(_message_row()))

        lookup = await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)

    assert lookup == IncomingMediaLookup(message_id=CHATWOOT_VIDEO_MESSAGE_ID, conclusive=True, reason="found")


@pytest.mark.parametrize("ordinal_file_type", [2, "video"])
async def test_both_shapes_of_the_video_file_type_are_recognised(
    chatwoot_client,
    ordinal_file_type: object,
) -> None:
    """Chatwoot has served ``file_type`` as its enum ordinal and as a string.

    ``video`` is ordinal 2 in Chatwoot's own ``Attachment`` enum, so both
    shapes name the same thing and both must match.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(
            return_value=_page(_message_row(attachments=[{"id": 1, "file_type": ordinal_file_type}]))
        )

        lookup = await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)

    assert lookup.message_id == CHATWOOT_VIDEO_MESSAGE_ID


async def test_an_audio_message_with_the_same_wamid_does_not_prove_a_video(
    chatwoot_client,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The attachment type is part of the question, not a detail of it.

    Adopting an audio message as proof of a video delivery would settle the
    claim, clear the event, and leave the clip undelivered with nothing left in
    the system to notice it. Sensitivity check: making the video predicate
    accept anything turns the same page into a match, so the refusal is the
    type test and not the fixture.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(
            return_value=_page(
                _message_row(
                    message_id=CHATWOOT_AUDIO_MESSAGE_ID,
                    attachments=[{"id": 1, "file_type": "audio"}],
                )
            )
        )

        assert (
            await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)
        ).message_id is None

        monkeypatch.setattr(cc, "_has_video_attachment", lambda message: True)
        mutated = await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)
        assert mutated.message_id == CHATWOOT_AUDIO_MESSAGE_ID


async def test_a_video_message_with_the_same_wamid_does_not_prove_an_audio(chatwoot_client) -> None:
    """And the other way round, so neither scan can be satisfied by the other."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page(_message_row()))

        assert (
            await chatwoot_client.find_incoming_audio_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)
        ).message_id is None


@pytest.mark.parametrize(
    "row_kwargs",
    [
        {"source_id": "wamid.SOMEBODY-ELSE"},
        {"source_id": None},
        {"source_id": 17},
        {"message_type": "outgoing"},
        {"message_type": 1},
        {"message_type": False},
        {"conversation_id": CHATWOOT_CONVERSATION_ID + 1},
        {"attachments": []},
        {"attachments": "not-a-list"},
        {"message_id": 0},
    ],
)
async def test_every_condition_of_the_video_match_is_load_bearing(
    chatwoot_client,
    row_kwargs: dict[str, Any],
) -> None:
    """Each condition alone disqualifies a candidate; none is decorative.

    Positive control follows in ``test_the_unmutated_row_is_a_match``, so this
    parametrised refusal cannot be passing because the row is unreachable.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page(_message_row(**row_kwargs)))

        lookup = await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)

    assert lookup.message_id is None


async def test_the_unmutated_row_is_a_match(chatwoot_client) -> None:
    """Positive control for the parametrised refusals above."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page(_message_row()))

        assert (
            await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)
        ).message_id == CHATWOOT_VIDEO_MESSAGE_ID


async def test_an_absent_clip_in_a_short_page_is_conclusive(chatwoot_client) -> None:
    """A short page proves the walked history ends there and has no match."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=_page())

        lookup = await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)

    assert lookup == IncomingMediaLookup(message_id=None, conclusive=True, reason="absent")


async def test_an_unusable_page_is_inconclusive_and_never_an_absence(chatwoot_client) -> None:
    """A malformed page is never read as "no more messages".

    This is the asymmetry the whole claim design rests on: "I did not see it"
    and "it does not exist" are different statements, and only the first one is
    ever true here.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(return_value=httpx.Response(500, text="boom"))

        lookup = await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)

    assert lookup.message_id is None
    assert lookup.conclusive is False
    assert lookup.reason == "page_unusable"


async def test_two_messages_claiming_one_wamid_are_refused_rather_than_chosen_between(
    chatwoot_client,
) -> None:
    """``source_id`` is not unique on an API inbox, so ambiguity is possible.

    Adopting either id would assert something nobody proved, and posting again
    would make it three.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(_messages_url()).mock(
            return_value=_page(
                _message_row(message_id=CHATWOOT_VIDEO_MESSAGE_ID),
                _message_row(message_id=CHATWOOT_VIDEO_MESSAGE_ID + 1),
            )
        )

        lookup = await chatwoot_client.find_incoming_video_message(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)

    assert lookup.message_id is None
    assert lookup.conclusive is False
    assert lookup.reason == "ambiguous_matches"


# ---------------------------------------------------------------------------
# Worker integration. Meta is a real HTTP exchange through respx; Chatwoot is a
# recorder, so what the worker ASKS of Chatwoot is asserted directly.
# ---------------------------------------------------------------------------


@dataclass
class _ChatwootRecorder:
    conversation_id: int = CHATWOOT_CONVERSATION_ID
    attachment_message_id: int = CHATWOOT_VIDEO_MESSAGE_ID
    # When set, each POST is answered with the next id. Chatwoot gives every
    # message its own id, and a batch of two clips must end up with two.
    attachment_message_ids: list[int] = field(default_factory=list)
    # When set, each conversation resolution is answered with the next id. A
    # delivery whose second message re-resolves routing instead of reusing the
    # proven conversation then lands somewhere visibly different.
    conversation_ids: list[int] = field(default_factory=list)
    # ONE ordered log of everything asked of Chatwoot. Two separate lists —
    # attachments and messages — cannot show that the clip was posted before the
    # text it was sent after, which is exactly the defect this records.
    calls: list[tuple[str, Any]] = field(default_factory=list)
    text_message_id: int = CHATWOOT_TEXT_MESSAGE_ID
    attachment_error: ChatwootAttachmentError | None = None
    # How many POSTs succeed before `attachment_error` starts being raised. 0
    # means every POST raises, which is the original behaviour.
    attachment_error_after: int = 0
    video_lookup_by_conversation: dict[int, IncomingMediaLookup] = field(default_factory=dict)
    audio_lookup_by_conversation: dict[int, IncomingMediaLookup] = field(default_factory=dict)
    attachment_gate: asyncio.Event | None = None
    attachment_entered: asyncio.Event | None = None
    # When set, a message carrying exactly this text raises
    # `asyncio.CancelledError` instead of landing: a worker stopped in the
    # middle of its batch. A BaseException on purpose — that is what a shutdown
    # raises, and it passes through every handler that isolates ordinary
    # failures, so the event transaction rolls back with nothing recorded.
    stop_on_message: str | None = None
    installation_id: str | None = INSTALLATION_ID
    inbox_ids: list[int | None] = field(default_factory=list)
    conversation_calls: list[tuple[str, str | None]] = field(default_factory=list)
    video_lookups: list[tuple[int, str]] = field(default_factory=list)
    audio_lookups: list[tuple[int, str]] = field(default_factory=list)
    attachments: list[dict[str, Any]] = field(default_factory=list)
    created: list[int] = field(default_factory=list)
    messages: list[dict[str, Any]] = field(default_factory=list)
    closed: int = 0

    def next_video_lookup(self, conversation_id: int) -> IncomingMediaLookup:
        if conversation_id in self.video_lookup_by_conversation:
            return self.video_lookup_by_conversation[conversation_id]
        return IncomingMediaLookup(message_id=None, conclusive=True, reason="absent")

    def next_audio_lookup(self, conversation_id: int) -> IncomingMediaLookup:
        if conversation_id in self.audio_lookup_by_conversation:
            return self.audio_lookup_by_conversation[conversation_id]
        return IncomingMediaLookup(message_id=None, conclusive=True, reason="absent")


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
            conversation_id = (
                recorder.conversation_ids.pop(0) if recorder.conversation_ids else recorder.conversation_id
            )
            recorder.calls.append(("conversation", conversation_id))
            return conversation_id

        async def find_incoming_video_message(self, conversation_id: int, source_id: str) -> IncomingMediaLookup:
            recorder.video_lookups.append((conversation_id, source_id))
            return recorder.next_video_lookup(conversation_id)

        async def find_incoming_audio_message(self, conversation_id: int, source_id: str) -> IncomingMediaLookup:
            recorder.audio_lookups.append((conversation_id, source_id))
            return recorder.next_audio_lookup(conversation_id)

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
            recorder.calls.append(("attachment", source_id))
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
                # Held here so a test can decide exactly what a second webhook
                # sees: a claim taken and a POST not yet answered.
                await recorder.attachment_gate.wait()
            if recorder.attachment_error is not None and len(recorder.attachments) > recorder.attachment_error_after:
                raise recorder.attachment_error
            # `attachments` counts POST ATTEMPTS; `created` counts the ones
            # Chatwoot actually answered for.
            created = (
                recorder.attachment_message_ids.pop(0)
                if recorder.attachment_message_ids
                else recorder.attachment_message_id
            )
            recorder.created.append(created)
            return created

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
            if recorder.stop_on_message is not None and content == recorder.stop_on_message:
                raise asyncio.CancelledError("worker stopped")
            recorder.calls.append(("message", content))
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


def _meta_routes(
    router: respx.Router,
    *,
    content: bytes = MP4_BYTES,
    mime_type: str = MP4_MIME,
    file_size: object = "auto",
) -> respx.Route:
    router.get(MEDIA_METADATA_URL).mock(
        return_value=_metadata_response(
            mime_type=mime_type,
            file_size=len(content) if file_size == "auto" else file_size,
        ),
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
    dedupe_key: str = "wa:video-1",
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
    dedupe_key: str = "wa:video-1",
) -> str:
    """Drive one event the way ``process_one_event`` does, failure included.

    The plain helper above lets the exception out of ``session.begin()``, which
    rolls the event row back with it — fine when the assertion is about the
    claim table, which lives in a transaction of its own precisely so it
    survives that. A test about what an operator finds afterwards needs the row
    production would actually have: ``failed``, with the diagnosable reason on
    it. Returns the persisted ``event.error``.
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


async def _write_receipts(session: Any, event: WhatsAppEvent, *, allowed: set[str]) -> None:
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


async def _insert_claim(
    session_maker: Any,
    *,
    provider_message_id: str,
    conversation_id: int,
    attempt_started_at: datetime,
    media_kind: str = MEDIA_KIND_VIDEO,
    inbox_id: int | None = None,
    whatsapp_event_id: int | None = None,
    chatwoot_message_id: int | None = None,
    settled_at: datetime | None = None,
    binds_event: bool = True,
    refused_at: datetime | None = None,
) -> None:
    """Leave behind exactly the row a worker that died mid-attempt would leave."""
    async with session_maker() as session:
        async with session.begin():
            session.add(
                WhatsAppInboundAudioDelivery(
                    chatwoot_installation_id=INSTALLATION_ID,
                    provider_message_id=provider_message_id,
                    chatwoot_conversation_id=conversation_id,
                    chatwoot_inbox_id=inbox_id,
                    attempt_started_at=attempt_started_at,
                    whatsapp_event_id=whatsapp_event_id,
                    chatwoot_message_id=chatwoot_message_id,
                    settled_at=settled_at,
                    media_kind=media_kind,
                    binds_event=binds_event,
                    refused_at=refused_at,
                )
            )


async def _insert_event(
    session_maker: Any,
    *,
    dedupe_key: str,
    status: str = "failed",
    whatsapp_message_id: str | None = None,
    error: str | None = None,
    payload: dict[str, Any] | None = None,
    chatwoot_message_id: int | None = None,
    forwarded_chatwoot_conversation_id: int | None = None,
    received_at: datetime | None = None,
    processing_started_at: datetime | None = None,
) -> int:
    """One stored event. ``processing_started_at`` is NOT derived from a status.

    A worker sets it when it takes an event out of the queue, so a test that
    wants a recovery candidate has to say so — exactly as production does. Left
    out, the row says no worker ever began this delivery, which is what every
    event stored before the column existed says.
    """
    async with session_maker() as session:
        async with session.begin():
            event = WhatsAppEvent(
                dedupe_key=dedupe_key,
                status=status,
                error=error,
                query={},
                headers={},
                payload=payload if payload is not None else _payload(_video_message()),
                whatsapp_message_id=whatsapp_message_id,
                chatwoot_message_id=chatwoot_message_id,
                forwarded_chatwoot_conversation_id=forwarded_chatwoot_conversation_id,
                processing_started_at=processing_started_at,
            )
            if received_at is not None:
                event.received_at = received_at
            session.add(event)
            await session.flush()
            return int(event.id)


async def _event_by_key(session_maker: Any, dedupe_key: str) -> WhatsAppEvent:
    async with session_maker() as session:
        return (
            (await session.execute(select(WhatsAppEvent).where(WhatsAppEvent.dedupe_key == dedupe_key))).scalars().one()
        )


# ---------------------------------------------------------------------------
# The happy paths, through the real worker
# ---------------------------------------------------------------------------


async def test_an_mp4_becomes_one_incoming_attachment_with_both_ids_stored(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, provider = await _run_handle_event(session_maker, _payload(_video_message()))

    assert download.called
    # Exactly one incoming message, carrying the clip and the wamid.
    assert len(chatwoot_recorder.attachments) == 1
    posted = chatwoot_recorder.attachments[0]
    assert posted["conversation_id"] == CHATWOOT_CONVERSATION_ID
    assert posted["attachment"] == MP4_BYTES
    assert posted["mime_type"] == MP4_MIME
    assert posted["filename"] == f"wa-video-{MEDIA_ID}.mp4"
    assert posted["source_id"] == VIDEO_WAMID
    # No caption on this clip, so no body is sent with it.
    assert posted["content"] == ""
    # Nothing is sent back to the customer, and no separate text message is
    # created in Chatwoot either.
    assert provider.sent == []
    assert chatwoot_recorder.messages == []
    # Two clients: one to ask the registry whether an attempt exists (built
    # before routing, so a redelivery costs no conversation and no media) and
    # one routed to the destination. Both closed.
    assert chatwoot_recorder.closed == 2
    # A first delivery asks Chatwoot NOTHING about its own history: the right to
    # post comes from the claim, so conversation length cannot veto it.
    assert chatwoot_recorder.video_lookups == []
    assert chatwoot_recorder.audio_lookups == []

    # The ids are written only after delivery is confirmed, and the
    # Chatwoot-origin marker is left alone.
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.whatsapp_message_id == VIDEO_WAMID
    assert event.chatwoot_conversation_id is None
    assert event.error is None

    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.media_kind == MEDIA_KIND_VIDEO
    assert claim.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert claim.settled_at is not None
    assert claim.whatsapp_event_id == event.id


async def test_a_caption_is_delivered_as_the_body_of_the_same_message(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_video_message(caption=CAPTION)))

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["content"] == CAPTION
    # Still ONE message: the caption did not become a second one.
    assert chatwoot_recorder.messages == []
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


@pytest.mark.parametrize("word", ["STOP", "start"])
async def test_a_clip_captioned_with_a_consent_word_is_still_only_a_clip(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    word: str,
) -> None:
    """The caption is delivered as text and changes no consent state.

    Proven on the ledger itself rather than on the absence of a log line: the
    customer's consent row must be exactly as it was.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, provider = await _run_handle_event(session_maker, _payload(_video_message(caption=word)))

    assert chatwoot_recorder.attachments[0]["content"] == word
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert provider.sent == []

    async with session_maker() as session:
        state = await ledger_state(session, phone=PHONE_E164)
    # Unrecorded: the caption reached Chatwoot and the consent ledger not at all.
    assert state.state is None


async def test_a_clip_in_a_native_reply_lands_in_the_proven_conversation(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Routing is the text path's own, reached through the shared resolver.

    An unknown reply target legitimately stays General, which is what this
    asserts: the clip is delivered, and it is delivered through the same
    destination rules the audio path uses.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(_video_message(context_id="wamid.UNKNOWN-TARGET")),
        )

    assert len(chatwoot_recorder.attachments) == 1
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


async def test_video_without_the_video_branch_is_dropped(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The defect this change removes, stated rather than remembered.

    With the video action suppressed, the event follows the pre-change path
    exactly: ``extract_message_text`` answers ``""`` for a video, the
    ``if text and cmd is None`` branch is never entered, and the event is
    processed with no Chatwoot message and no conversation — the shape of the
    real production event. The mutation is reverted by ``monkeypatch``.
    """
    original = worker._extract_actions

    def without_video_kind(payload: dict[str, Any]) -> list[dict[str, Any]]:
        actions = original(payload)
        for action in actions:
            if action.get("kind") == "video":
                action["kind"] = None
        return actions

    monkeypatch.setattr(worker, "_extract_actions", without_video_kind)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, provider = await _run_handle_event(session_maker, _payload(_video_message()))

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert provider.sent == []
    assert event.chatwoot_message_id is None
    assert event.forwarded_chatwoot_conversation_id is None


# ---------------------------------------------------------------------------
# The refusals, each with its own sensitivity check
# ---------------------------------------------------------------------------


async def test_a_clip_from_another_business_number_is_not_fetched_or_forwarded(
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
            _payload(_video_message(), phone_number_id=FOREIGN_PHONE_NUMBER_ID),
            seed=seed,
        )

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert event.chatwoot_message_id is None
    assert event.forwarded_chatwoot_conversation_id is None
    assert await _claim_row(session_maker, VIDEO_WAMID) is None


async def test_the_same_clip_on_an_accepted_route_is_forwarded(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Positive control for the route filter: the path is reachable."""

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        await _write_receipts(session, event, allowed={PHONE_NUMBER_ID})

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_video_message()), seed=seed)

    assert len(chatwoot_recorder.attachments) == 1
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


async def test_a_missing_media_id_leaves_a_diagnosable_reason(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(_video_message(video={"mime_type": MP4_MIME})),
        )

    assert error == "inbound video failed: missing_media_id"
    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert await _claim_row(session_maker, VIDEO_WAMID) is None


async def test_a_download_failure_leaves_a_reason_and_takes_no_claim(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The media read happens BEFORE the claim, deliberately.

    A stale link must not take a claim it would then have to give back, so a
    failed download leaves no row at all and a later redelivery starts clean.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=_metadata_response())
        router.get(MEDIA_DOWNLOAD_URL).mock(return_value=httpx.Response(410, text="expired"))

        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))

    assert error == (f"inbound video failed: media_download_http_410 conversation_id={CHATWOOT_CONVERSATION_ID}")
    assert chatwoot_recorder.attachments == []
    assert await _claim_row(session_maker, VIDEO_WAMID) is None


async def test_a_successful_download_is_the_positive_control_for_that_failure(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))

    assert error == ""
    assert len(chatwoot_recorder.attachments) == 1


async def test_an_unsupported_container_is_refused_at_the_worker_too(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sensitivity check: widening the set makes the same event deliver."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router, mime_type="video/3gpp")

        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))
        assert error == (f"inbound video failed: media_unsupported_mime conversation_id={CHATWOOT_CONVERSATION_ID}")
        assert not download.called
        assert chatwoot_recorder.attachments == []
        # Recorded as FINAL, so no recovery pass fetches this file again. It is
        # not a delivery and not an attempt in flight: no message id, and a
        # refusal time with the technical reason beside it.
        refusal = await _claim_row(session_maker, VIDEO_WAMID)
        assert refusal is not None
        assert refusal.refused_at is not None
        assert refusal.chatwoot_message_id is None
        assert refusal.last_reason == "media_unsupported_mime"

        # A different wamid, because the refusal above is now RECORDED against
        # the first one: a file refused for what it is stays refused, which is
        # what stops every recovery pass re-fetching it. The mutation is still
        # the acceptance set and nothing else.
        monkeypatch.setattr(wm, "SUPPORTED_VIDEO_MIME_TYPES", frozenset({"video/3gpp"}))
        assert (
            await _run_handle_event_like_the_worker(
                session_maker,
                _payload(_video_message(wamid="wamid.VIDEO-WIDENED")),
                dedupe_key="wa:video-widened",
            )
            == ""
        )
        assert len(chatwoot_recorder.attachments) == 1


async def test_a_clip_over_the_ceiling_is_refused_at_the_worker_too(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sensitivity check: raising the ceiling makes the same event deliver."""
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router, file_size=INBOUND_VIDEO_MAX_BYTES + 1)

        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))
        assert error == f"inbound video failed: media_too_large conversation_id={CHATWOOT_CONVERSATION_ID}"
        assert not download.called
        assert chatwoot_recorder.attachments == []
        # Recorded as FINAL, so no recovery pass fetches this file again. It is
        # not a delivery and not an attempt in flight: no message id, and a
        # refusal time with the technical reason beside it.
        refusal = await _claim_row(session_maker, VIDEO_WAMID)
        assert refusal is not None
        assert refusal.refused_at is not None
        assert refusal.chatwoot_message_id is None
        assert refusal.last_reason == "media_too_large"

        # A different wamid, for the same reason as the unsupported-container
        # check above: the refusal is recorded against the first one.
        monkeypatch.setattr(wm, "INBOUND_VIDEO_MAX_BYTES", INBOUND_VIDEO_MAX_BYTES + 2)
        assert (
            await _run_handle_event_like_the_worker(
                session_maker,
                _payload(_video_message(wamid="wamid.VIDEO-RAISED")),
                dedupe_key="wa:video-raised",
            )
            == ""
        )
        assert len(chatwoot_recorder.attachments) == 1


async def test_a_proven_refusal_from_chatwoot_releases_the_claim(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A 429 proves nothing was created, so the attempt is rolled back.

    Keeping the row would block the redelivery that is supposed to succeed.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError("http_429", outcome_unknown=False)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))

    assert error == (
        f"inbound video failed: attachment_not_created:http_429 conversation_id={CHATWOOT_CONVERSATION_ID}"
    )
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.created == []
    assert await _claim_row(session_maker, VIDEO_WAMID) is None
    # No second POST was attempted in the same pass.
    assert chatwoot_recorder.video_lookups == []


# ---------------------------------------------------------------------------
# Exactly once: a redelivered webhook, a concurrent one, and a lost answer
# ---------------------------------------------------------------------------


async def test_a_redelivered_webhook_creates_no_second_clip(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Meta redelivers inside a NEW envelope, so the wamid is the boundary.

    The second event has its own ``dedupe_key`` and is therefore a different
    row; only the wamid identifies the message across envelopes. The settled
    claim answers it with no Chatwoot request of any kind.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        first, _ = await _run_handle_event(
            session_maker,
            _payload(_video_message()),
            dedupe_key="wa:video-envelope-1",
        )
        assert first.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID

        download_calls_after_first = len(router.calls)
        second, _ = await _run_handle_event(
            session_maker,
            _payload(_video_message()),
            dedupe_key="wa:video-envelope-2",
        )

        # One POST in total, and the redelivery cost no media read at all.
        # Asserted inside the router's own context, which is the only place its
        # call log exists.
        assert len(chatwoot_recorder.attachments) == 1
        assert len(router.calls) == download_calls_after_first
        assert download_calls_after_first == 2
    # The second event adopts the same pair rather than inventing one.
    assert second.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert second.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert second.error is None


async def test_a_concurrent_second_webhook_reconciles_instead_of_posting(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Two deliveries of one wamid in flight at the same time.

    The first holds the claim with its POST unanswered. The second must not
    POST: it reads the conversation the first one chose, exactly once, and when
    the clip is found there it adopts that id.
    """
    chatwoot_recorder.attachment_gate = asyncio.Event()
    chatwoot_recorder.attachment_entered = asyncio.Event()

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)

        first = asyncio.create_task(
            _run_handle_event(session_maker, _payload(_video_message()), dedupe_key="wa:video-race-1")
        )
        await asyncio.wait_for(chatwoot_recorder.attachment_entered.wait(), timeout=5)

        # While the first POST hangs, the clip IS already in Chatwoot — the
        # state a lost answer leaves behind.
        chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
            message_id=CHATWOOT_VIDEO_MESSAGE_ID,
            conclusive=True,
            reason="found",
        )
        second, _ = await _run_handle_event(
            session_maker,
            _payload(_video_message()),
            dedupe_key="wa:video-race-2",
        )

        chatwoot_recorder.attachment_gate.set()
        await asyncio.wait_for(first, timeout=5)

    # Exactly one POST attempt, by the claim holder.
    assert len(chatwoot_recorder.attachments) == 1
    # The second pass reconciled in the ORIGINAL conversation, once.
    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)]
    assert second.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert second.error is None


async def test_an_empty_history_does_not_license_a_second_post(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The asymmetry that the whole design rests on.

    An outstanding attempt plus an ``absent`` answer is NOT permission to post:
    Chatwoot may have accepted the upload and still be committing it. So the
    event fails closed with a diagnosable reason, the claim stays on record for
    the recovery pass, and no second POST happens in between.
    """
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=None,
        conclusive=True,
        reason="absent",
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))

    assert error == (
        f"inbound video failed: outstanding_attempt_unsettled:absent conversation_id={CHATWOOT_CONVERSATION_ID}"
    )
    assert chatwoot_recorder.attachments == []
    # Nothing was even downloaded: a redelivery of a begun attempt costs no
    # media read and no conversation.
    assert not download.called
    assert chatwoot_recorder.conversation_calls == []

    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id is None
    assert claim.last_reason == "outstanding_attempt_unsettled:absent"


async def test_an_outstanding_attempt_whose_clip_is_found_is_settled_without_a_post(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Positive control for the refusal above: the same path can settle."""
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_video_message()))

    assert chatwoot_recorder.attachments == []
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID

    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


async def test_an_audio_message_in_that_conversation_does_not_settle_a_video_attempt(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The reconciliation is asked about VIDEO, so an audio hit is not an answer.

    The recorder answers the audio scan with a match and the video scan with
    ``absent``. The video attempt must stay unsettled: settling it on the audio
    message would clear the event and lose the clip silently.
    """
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
    )
    chatwoot_recorder.audio_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))

    assert "outstanding_attempt_unsettled" in error
    assert chatwoot_recorder.audio_lookups == []
    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)]
    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id is None


async def test_an_ambiguous_422_is_reconciled_in_the_original_conversation(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Chatwoot 4.11.1 answers 422 even after committing the attachment.

    So a 422 is an UNKNOWN outcome, not a failure: the original conversation is
    read once and the clip found there settles the attempt. No second POST.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError("http_422", outcome_unknown=True)
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_video_message()))

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.created == []
    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)]
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.error is None

    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


async def test_an_ambiguous_422_whose_clip_is_not_found_keeps_the_claim(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Not found is not proof of absence, so the claim survives for recovery."""
    chatwoot_recorder.attachment_error = ChatwootAttachmentError("http_422", outcome_unknown=True)
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=None,
        conclusive=False,
        reason="page_unusable",
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))

    assert error == (
        "inbound video failed: attachment_outcome_unknown:http_422:page_unusable "
        f"conversation_id={CHATWOOT_CONVERSATION_ID}"
    )
    assert len(chatwoot_recorder.attachments) == 1
    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id is None
    assert claim.last_reason == "attachment_outcome_unknown:http_422:page_unusable"


async def test_a_recorded_attempt_of_the_other_kind_is_refused_not_adopted(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A wamid can only belong to one message, so this takes a forged id.

    It is refused rather than reasoned about: every branch after it would be
    acting on evidence about a different file. Proven by storing a SETTLED
    audio attempt under this wamid — the one shape that would otherwise make the
    video event adopt somebody else's message id.
    """
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
        media_kind=MEDIA_KIND_AUDIO,
        chatwoot_message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        settled_at=datetime.now(timezone.utc) - timedelta(minutes=4),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        error = await _run_handle_event_like_the_worker(session_maker, _payload(_video_message()))

    assert error == (
        f"inbound video failed: recorded_attempt_kind_mismatch:audio conversation_id={CHATWOOT_CONVERSATION_ID}"
    )
    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.video_lookups == []


async def test_the_same_attempt_recorded_as_video_is_adopted(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Positive control for the mismatch refusal: only the kind differed."""
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=5),
        media_kind=MEDIA_KIND_VIDEO,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=datetime.now(timezone.utc) - timedelta(minutes=4),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False):
        event, _ = await _run_handle_event(session_maker, _payload(_video_message()))

    assert chatwoot_recorder.attachments == []
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


# ---------------------------------------------------------------------------
# The recovery pass, for both kinds in one queue
# ---------------------------------------------------------------------------


async def test_recovery_settles_a_video_attempt_with_the_video_lookup(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A POST that landed while the worker was stopped is finished later.

    The event is brought in line too: its wamid, its Chatwoot pair, its status
    and its own error. The lookup used is the VIDEO one, because that is what
    the attempt recorded.
    """
    monkeypatch.setattr(worker, "SessionLocal", session_maker)
    moment = datetime.now(timezone.utc)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:video-recovered",
        status="failed",
        whatsapp_message_id=None,
        error=f"inbound video failed: attachment_outcome_unknown:http_422 conversation_id={CHATWOOT_CONVERSATION_ID}",
    )
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    assert await worker.recover_inbound_audio_deliveries(session_maker=session_maker) == 1

    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)]
    assert chatwoot_recorder.audio_lookups == []
    assert chatwoot_recorder.attachments == []

    event = await _event_by_key(session_maker, "wa:video-recovered")
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.whatsapp_message_id == VIDEO_WAMID
    assert event.status == "processed"
    assert event.error is None

    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert claim.last_reason is None


async def test_recovery_of_a_video_attempt_never_asks_the_audio_scan(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An audio message under the same wamid must not finish a video attempt.

    The audio scan is given a match and the video scan ``absent``. The pass must
    settle nothing — if the kind were ignored, this would settle the claim with
    the audio message's id and the clip would be lost without a trace.
    """
    monkeypatch.setattr(worker, "SessionLocal", session_maker)
    moment = datetime.now(timezone.utc)
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
    )
    chatwoot_recorder.audio_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    assert await worker.recover_inbound_audio_deliveries(session_maker=session_maker) == 0

    assert chatwoot_recorder.audio_lookups == []
    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id is None
    # The cursor still advanced, so this unprovable attempt cannot starve the
    # rest of the queue.
    assert claim.last_checked_at is not None


async def test_recovery_still_settles_an_audio_attempt_written_before_this_change(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Compatibility with the rows PR #227 already wrote.

    The migration backfills ``media_kind='audio'`` onto every existing row,
    which is what they are. Such an attempt is still finished by the AUDIO scan
    and still clears an ``inbound audio failed:`` error — a video prefix would
    leave the event's error standing.
    """
    monkeypatch.setattr(worker, "SessionLocal", session_maker)
    moment = datetime.now(timezone.utc)
    legacy_wamid = "wamid.LEGACY-AUDIO"
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:legacy-audio",
        status="failed",
        whatsapp_message_id=None,
        error=f"inbound audio failed: attachment_outcome_unknown:http_422 conversation_id={CHATWOOT_CONVERSATION_ID}",
        payload=_payload(_audio_message(wamid=legacy_wamid, mime_type="audio/ogg")),
    )
    await _insert_claim(
        session_maker,
        provider_message_id=legacy_wamid,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        media_kind=MEDIA_KIND_AUDIO,
        whatsapp_event_id=event_id,
    )
    chatwoot_recorder.audio_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_AUDIO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    assert await worker.recover_inbound_audio_deliveries(session_maker=session_maker) == 1

    assert chatwoot_recorder.audio_lookups == [(CHATWOOT_CONVERSATION_ID, legacy_wamid)]
    assert chatwoot_recorder.video_lookups == []

    event = await _event_by_key(session_maker, "wa:legacy-audio")
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert event.whatsapp_message_id == legacy_wamid
    assert event.status == "processed"
    assert event.error is None


async def test_a_video_confirmation_does_not_clear_an_audio_failure(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each kind may only clear its OWN error.

    An event carrying somebody else's failure keeps its verdict and its status:
    a late video confirmation records the ids but must not launder a failure it
    knows nothing about.
    """
    monkeypatch.setattr(worker, "SessionLocal", session_maker)
    moment = datetime.now(timezone.utc)
    foreign_error = "inbound audio failed: media_download_http_500"
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:video-foreign-error",
        status="failed",
        whatsapp_message_id=None,
        error=foreign_error,
    )
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    assert await worker.recover_inbound_audio_deliveries(session_maker=session_maker) == 1

    event = await _event_by_key(session_maker, "wa:video-foreign-error")
    # The ids are recorded, because the delivery really is proven...
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    # ...and the foreign failure is left exactly as it was.
    assert event.error == foreign_error
    assert event.status == "failed"


async def test_the_registry_refuses_a_claim_for_an_unknown_media_kind(session_maker: Any) -> None:
    """An unprovable claim would occupy the key for ever, so it is never taken."""
    assert (
        await claim_audio_delivery(
            session_maker,
            installation_id=INSTALLATION_ID,
            provider_message_id="wamid.NONSENSE",
            conversation_id=CHATWOOT_CONVERSATION_ID,
            media_kind="sticker",
        )
        is None
    )
    assert await _claim_row(session_maker, "wamid.NONSENSE") is None

    # Positive control: the same call with a known kind does take the claim.
    granted = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id="wamid.NONSENSE",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        media_kind=MEDIA_KIND_VIDEO,
    )
    assert granted is not None
    assert granted.granted is True
    assert granted.media_kind == MEDIA_KIND_VIDEO


async def test_a_claim_defaults_to_audio_so_the_existing_call_path_is_unchanged(
    session_maker: Any,
) -> None:
    """The audio path's own call reads exactly as it did before video existed."""
    claim = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id="wamid.DEFAULTED",
        conversation_id=CHATWOOT_CONVERSATION_ID,
    )
    assert claim is not None
    assert claim.media_kind == MEDIA_KIND_AUDIO

    recorded = await find_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id="wamid.DEFAULTED",
    )
    assert recorded is not None
    assert recorded.media_kind == MEDIA_KIND_AUDIO


async def test_one_wamid_can_only_be_claimed_once_across_the_two_kinds(session_maker: Any) -> None:
    """The claim's key is kind-independent, which is why one table serves both.

    A second claim for the same wamid is refused whichever type asks, and the
    answer names the WINNER's kind so the caller can see it is not its own.
    """
    first = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        media_kind=MEDIA_KIND_VIDEO,
    )
    assert first is not None and first.granted is True

    second = await claim_audio_delivery(
        session_maker,
        installation_id=INSTALLATION_ID,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID + 500,
        media_kind=MEDIA_KIND_AUDIO,
    )
    assert second is not None
    assert second.granted is False
    assert second.media_kind == MEDIA_KIND_VIDEO
    # And it names the conversation the WINNER chose, not the one asked for.
    assert second.conversation_id == CHATWOOT_CONVERSATION_ID


# ---------------------------------------------------------------------------
# What must never reach the log
# ---------------------------------------------------------------------------


async def test_the_video_path_logs_no_token_no_signed_url_no_caption_no_phone(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Technical ids, the proven type and the byte count — nothing else."""
    caplog.set_level(logging.DEBUG)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        await _run_handle_event(session_maker, _payload(_video_message(caption=CAPTION)))

    text = caplog.text
    assert ACCESS_TOKEN not in text
    assert "secret-hash" not in text
    assert MEDIA_DOWNLOAD_URL not in text
    assert CAPTION not in text
    assert PHONE_E164 not in text
    assert FROM_PHONE not in text
    assert MP4_BYTES.decode("latin-1") not in text
    # The safe facts ARE there, so the assertions above are not passing because
    # nothing was logged at all.
    assert "inbound_video: forwarded to Chatwoot" in text
    assert "mime=video/mp4" in text
    assert "captioned=True" in text


async def test_a_claim_that_turns_out_settled_is_adopted_without_reading_chatwoot(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The window between the registry read and the claim insert.

    Two passes for one wamid can interleave so that the first finds no attempt
    on record and the second one settles before the first takes its claim. The
    conflicting insert then answers with a message id, and that id is PROOF —
    the clip is already in Chatwoot. Adopting it must cost no request at all:
    reading the conversation to re-learn what the claim just told us would spend
    a Chatwoot page walk under a held event lock on every such race.

    The interleaving is staged by making the registry read answer ``None`` while
    a settled row exists, which is exactly what the losing pass observes.
    ``monkeypatch`` reverts it.
    """

    async def no_attempt_on_record(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(worker, "find_audio_delivery", no_attempt_on_record)
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=datetime.now(timezone.utc) - timedelta(minutes=1),
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=datetime.now(timezone.utc),
    )
    # If the adoption below were replaced by a reconciliation, this is the answer
    # it would get — so the test cannot pass by accident through the lookup.
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=None,
        conclusive=True,
        reason="absent",
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(session_maker, _payload(_video_message()))

    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.video_lookups == []
    assert chatwoot_recorder.audio_lookups == []
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.error is None


async def test_a_video_sent_as_a_document_is_out_of_scope_and_untouched(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The PR boundary, asserted rather than assumed.

    WhatsApp lets a client attach the same MP4 as a ``document``, which arrives
    as ``type: "document"`` with its own leaf. That is a separate task: it needs
    its own answer about the filename the sender chose and about what Chatwoot
    renders. So this change must not pick it up — and it must not crash on it
    either. The event follows the path it followed before, with no media read
    and no attachment.
    """
    document = {
        "from": FROM_PHONE,
        "id": "wamid.DOCUMENT-ONE",
        "timestamp": "1700000003",
        "type": "document",
        "document": {"id": MEDIA_ID, "mime_type": MP4_MIME, "filename": "clip.mp4"},
    }

    actions = _extract_actions(_payload(document))
    # It becomes an ordinary action: no kind, and therefore no media fields for
    # the delivery path to act on.
    assert actions[0].get("kind") is None
    assert "media_id" not in actions[0]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, provider = await _run_handle_event(
            session_maker,
            _payload(document),
            dedupe_key="wa:document-1",
        )

    assert not download.called
    assert chatwoot_recorder.attachments == []
    assert provider.sent == []
    assert event.chatwoot_message_id is None
    assert await _claim_row(session_maker, "wamid.DOCUMENT-ONE") is None


# ---------------------------------------------------------------------------
# One webhook, several messages. The event row represents ONE of them; every
# accepted clip still has to reach the operator.
# ---------------------------------------------------------------------------

SECOND_MEDIA_ID = "MEDIA-9912"
SECOND_METADATA_URL = f"{GRAPH_URL}/{API_VERSION}/{SECOND_MEDIA_ID}"
SECOND_DOWNLOAD_URL = "https://lookaside.fbsbx.com/whatsapp_business/attachments/?mid=MEDIA-9912&hash=other-hash"
SECOND_MP4_BYTES = b"\x00\x00\x00\x18ftypmp42second-clip-bytes"

AUDIO_MEDIA_ID = "MEDIA-AUD-77"
AUDIO_METADATA_URL = f"{GRAPH_URL}/{API_VERSION}/{AUDIO_MEDIA_ID}"
AUDIO_DOWNLOAD_URL = "https://lookaside.fbsbx.com/whatsapp_business/attachments/?mid=MEDIA-AUD-77&hash=aud-hash"
OGG_BYTES = b"OggS\x00\x02voice-note-bytes"

CHATWOOT_SECOND_VIDEO_MESSAGE_ID = 91500


def _second_clip_routes(router: respx.Router) -> respx.Route:
    router.get(SECOND_METADATA_URL).mock(
        return_value=httpx.Response(
            200,
            json={
                "id": SECOND_MEDIA_ID,
                "messaging_product": "whatsapp",
                "url": SECOND_DOWNLOAD_URL,
                "mime_type": MP4_MIME,
                "file_size": len(SECOND_MP4_BYTES),
            },
        )
    )
    return router.get(SECOND_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=SECOND_MP4_BYTES))


def _audio_clip_routes(router: respx.Router) -> respx.Route:
    router.get(AUDIO_METADATA_URL).mock(
        return_value=httpx.Response(
            200,
            json={
                "id": AUDIO_MEDIA_ID,
                "messaging_product": "whatsapp",
                "url": AUDIO_DOWNLOAD_URL,
                "mime_type": "audio/ogg; codecs=opus",
                "file_size": len(OGG_BYTES),
            },
        )
    )
    return router.get(AUDIO_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=OGG_BYTES))


def _voice_message(*, wamid: str, media_id: str = AUDIO_MEDIA_ID) -> dict[str, Any]:
    return {
        "from": FROM_PHONE,
        "id": wamid,
        "timestamp": "1700000004",
        "type": "audio",
        "audio": {"id": media_id, "mime_type": "audio/ogg; codecs=opus", "voice": True},
    }


async def test_a_text_and_a_clip_in_one_delivery_both_arrive(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The defect: a delivery of [text, video] forwarded the text and lost the clip.

    ``handle_event`` drives the rest of its handling from ``actions[0]``, so the
    clip behind the text was never reached. Both messages must arrive, and the
    event row — which has one Chatwoot message id — keeps representing the text,
    which is the message it already represented before this change.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(_text_message("Guten Tag", wamid="wamid.TEXT-1"), _video_message()),
            dedupe_key="wa:text-plus-clip",
        )
        assert download.called

    # The clip reached Chatwoot as its own incoming attachment...
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["source_id"] == VIDEO_WAMID
    assert chatwoot_recorder.attachments[0]["mime_type"] == MP4_MIME
    # ...and the text still went by the ordinary JSON path, unchanged.
    assert [message["content"] for message in chatwoot_recorder.messages] == ["Guten Tag"]

    # The event row still represents its FIRST message, the text.
    assert event.whatsapp_message_id == "wamid.TEXT-1"
    assert event.chatwoot_message_id == CHATWOOT_TEXT_MESSAGE_ID

    # The clip's own exactly-once record is complete. It NAMES the event it
    # arrived in — that link is how its sender is proven when somebody later
    # replies to it — but it does not bind it, so the recovery pass will settle
    # the claim and leave the text's ids on the row untouched.
    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.media_kind == MEDIA_KIND_VIDEO
    assert claim.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert claim.whatsapp_event_id == event.id
    assert claim.binds_event is False


async def test_two_clips_in_one_delivery_become_two_distinct_messages(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """[video A, video B]: both delivered, and B never inherits A's message id.

    Each clip is posted with its own wamid and gets its own Chatwoot message.
    The event binds to A, the message it represents; B is recorded only on its
    own claim. A plain loop over the actions would either stamp B's ids over A's
    or hand B the id Chatwoot gave A.
    """
    chatwoot_recorder.attachment_message_ids = [
        CHATWOOT_VIDEO_MESSAGE_ID,
        CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        first = _meta_routes(router)
        second = _second_clip_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID, caption=CAPTION),
            ),
            dedupe_key="wa:two-clips",
        )
        # Each clip was fetched from Meta on its own media id.
        assert first.called
        assert second.called

    assert len(chatwoot_recorder.attachments) == 2
    assert [posted["source_id"] for posted in chatwoot_recorder.attachments] == [
        "wamid.CLIP-A",
        "wamid.CLIP-B",
    ]
    # Each carries its own bytes and its own caption.
    assert chatwoot_recorder.attachments[0]["attachment"] == MP4_BYTES
    assert chatwoot_recorder.attachments[0]["content"] == ""
    assert chatwoot_recorder.attachments[1]["attachment"] == SECOND_MP4_BYTES
    assert chatwoot_recorder.attachments[1]["content"] == CAPTION
    # Two distinct Chatwoot messages, which is the whole point.
    assert chatwoot_recorder.created == [CHATWOOT_VIDEO_MESSAGE_ID, CHATWOOT_SECOND_VIDEO_MESSAGE_ID]

    # The event represents clip A.
    assert event.whatsapp_message_id == "wamid.CLIP-A"
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.error is None

    claim_a = await _claim_row(session_maker, "wamid.CLIP-A")
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_a is not None and claim_b is not None
    assert claim_a.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID
    # B did NOT inherit A's id, and only A binds the event row.
    assert claim_b.chatwoot_message_id != claim_a.chatwoot_message_id
    assert claim_a.whatsapp_event_id == event.id
    assert claim_b.whatsapp_event_id == event.id
    assert claim_a.binds_event is True
    assert claim_b.binds_event is False


async def test_redelivering_a_two_clip_batch_creates_no_second_attachment(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Meta redelivers the whole delivery; each clip is checked on its own wamid.

    The redelivery is a NEW event row with its own dedupe key, so the wamid is
    the only boundary — and there are two of them here. Neither clip may be
    posted again, and the second event must not cost a media read either.
    """
    chatwoot_recorder.attachment_message_ids = [
        CHATWOOT_VIDEO_MESSAGE_ID,
        CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
    ]
    batch = _payload(
        _video_message(wamid="wamid.CLIP-A"),
        _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        await _run_handle_event(session_maker, batch, dedupe_key="wa:batch-envelope-1")
        assert len(chatwoot_recorder.attachments) == 2
        calls_after_first = len(router.calls)

        second_event, _ = await _run_handle_event(session_maker, batch, dedupe_key="wa:batch-envelope-2")

        # Two POSTs in total, and the redelivery fetched nothing from Meta.
        assert len(chatwoot_recorder.attachments) == 2
        assert len(router.calls) == calls_after_first

    # Both clips are answered from their own settled claims, with no lookup.
    assert chatwoot_recorder.video_lookups == []
    # The redelivered event adopts the pair of the message IT represents.
    assert second_event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert second_event.error is None

    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID


async def test_a_batch_with_one_refused_route_delivers_only_the_allowed_clip(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Per-message route verdicts, which the batch pass must not widen.

    The ingress accepted one business number and refused the other. The refused
    clip is not fetched, not posted and takes no claim; the accepted one is
    delivered exactly as it would be on its own.
    """

    async def seed(session: Any, event: WhatsAppEvent) -> None:
        await _write_receipts(session, event, allowed={PHONE_NUMBER_ID})

    payload = _two_route_payload(
        _video_message(wamid="wamid.CLIP-ALLOWED"),
        _video_message(wamid="wamid.CLIP-REFUSED", media_id=SECOND_MEDIA_ID),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        allowed = _meta_routes(router)
        refused = _second_clip_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            payload,
            dedupe_key="wa:batch-one-refused",
            seed=seed,
        )

        assert allowed.called
        assert not refused.called

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["source_id"] == "wamid.CLIP-ALLOWED"
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID

    assert await _claim_row(session_maker, "wamid.CLIP-ALLOWED") is not None
    assert await _claim_row(session_maker, "wamid.CLIP-REFUSED") is None


async def test_a_recording_and_a_clip_in_one_delivery_both_arrive(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The audio branch returns, so a clip behind it used to be unreachable.

    Audio keeps its rules exactly: it is the delivery's first message, so it
    binds the event and is recorded there. The clip is delivered too, on its own
    claim, with its own media kind.

    Payload order is part of the contract: the recording was sent first, so the
    operator must see it first, and its Chatwoot ids must exist before the clip
    behind it is processed at all.
    """
    chatwoot_recorder.attachment_message_ids = [
        CHATWOOT_AUDIO_MESSAGE_ID,
        CHATWOOT_VIDEO_MESSAGE_ID,
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        audio = _audio_clip_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(_voice_message(wamid="wamid.VOICE-1"), _video_message()),
            dedupe_key="wa:voice-plus-clip",
        )
        assert audio.called

    assert len(chatwoot_recorder.attachments) == 2
    # In payload order: the recording, then the clip.
    assert [posted["source_id"] for posted in chatwoot_recorder.attachments] == [
        "wamid.VOICE-1",
        VIDEO_WAMID,
    ]
    assert chatwoot_recorder.attachments[0]["mime_type"] == "audio/ogg"
    assert chatwoot_recorder.attachments[0]["filename"].endswith(".ogg")
    assert chatwoot_recorder.attachments[1]["mime_type"] == MP4_MIME
    assert chatwoot_recorder.attachments[1]["filename"].endswith(".mp4")

    # The recording is the message the event represents.
    assert event.whatsapp_message_id == "wamid.VOICE-1"
    assert event.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID

    voice_claim = await _claim_row(session_maker, "wamid.VOICE-1")
    clip_claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert voice_claim is not None and clip_claim is not None
    assert voice_claim.media_kind == MEDIA_KIND_AUDIO
    assert voice_claim.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert voice_claim.whatsapp_event_id == event.id
    assert voice_claim.binds_event is True
    assert clip_claim.media_kind == MEDIA_KIND_VIDEO
    assert clip_claim.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert clip_claim.whatsapp_event_id == event.id
    assert clip_claim.binds_event is False
    # Neither message took the other's id.
    assert voice_claim.chatwoot_message_id != clip_claim.chatwoot_message_id


async def test_a_consent_command_and_a_clip_in_one_delivery_both_take_effect(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A clip must not swallow a STOP, and a STOP must not swallow a clip.

    The command rules are unchanged: ``actions[0]`` is the STOP, so the command
    branch runs and logs the line an operator greps for. The clip behind it is
    delivered as its own message, and its caption is still never a command.
    """
    caplog.set_level(logging.INFO)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        await _run_handle_event(
            session_maker,
            _payload(_text_message("STOP", wamid="wamid.STOP-1"), _video_message()),
            dedupe_key="wa:stop-plus-clip",
        )

    # The clip arrived...
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["source_id"] == VIDEO_WAMID
    # ...and the command branch ran for the message that carried the command.
    assert "wa_cmd=stop" in caplog.text
    # The STOP was not forwarded to Chatwoot as ordinary text, exactly as before.
    assert chatwoot_recorder.messages == []


async def test_recovery_settles_each_clip_of_a_batch_on_its_own_wamid(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two unproven clips from one delivery are reconciled separately.

    Each is looked up by ITS OWN wamid, and each settles with the message
    Chatwoot actually holds for it. The clip that owns the event reconciles the
    event row; the other one has no event ids to write and says so.
    """
    monkeypatch.setattr(worker, "SessionLocal", session_maker)
    moment = datetime.now(timezone.utc)

    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:batch-recovery",
        status="failed",
        whatsapp_message_id=None,
        error=f"inbound video failed: attachment_outcome_unknown:http_422 conversation_id={CHATWOOT_CONVERSATION_ID}",
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-A",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-B",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment - timedelta(hours=1),
        whatsapp_event_id=event_id,
        binds_event=False,
    )

    found = {
        "wamid.CLIP-A": CHATWOOT_VIDEO_MESSAGE_ID,
        "wamid.CLIP-B": CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
    }

    class _PerWamid:
        def __init__(self, *, inbox_id: int | None = None, **_: Any) -> None:
            self._inbox_id = inbox_id

        @property
        def installation_id(self) -> str | None:
            return INSTALLATION_ID

        @property
        def inbox_id(self) -> int | None:
            return self._inbox_id

        async def find_incoming_video_message(self, conversation_id: int, source_id: str) -> IncomingMediaLookup:
            chatwoot_recorder.video_lookups.append((conversation_id, source_id))
            message_id = found.get(source_id)
            if message_id is None:
                return IncomingMediaLookup(message_id=None, conclusive=True, reason="absent")
            return IncomingMediaLookup(message_id=message_id, conclusive=True, reason="found")

        async def aclose(self) -> None:
            chatwoot_recorder.closed += 1

    monkeypatch.setattr(worker, "ChatwootClient", _PerWamid)

    assert await worker.recover_inbound_audio_deliveries(session_maker=session_maker) == 2

    # Each clip was asked about by its own wamid.
    assert sorted(source_id for _, source_id in chatwoot_recorder.video_lookups) == [
        "wamid.CLIP-A",
        "wamid.CLIP-B",
    ]

    claim_a = await _claim_row(session_maker, "wamid.CLIP-A")
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_a is not None and claim_b is not None
    assert claim_a.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID

    # Only the clip that owns the event wrote to it.
    event = await _event_by_key(session_maker, "wa:batch-recovery")
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.whatsapp_message_id == "wamid.CLIP-A"
    assert event.status == "processed"
    assert event.error is None


async def test_a_failed_second_clip_does_not_take_the_first_clips_outcome(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One unusable clip must not erase a delivery that succeeded.

    Clip B's media is refused by Meta. A is delivered and keeps the event's
    pair; B leaves a logged, redacted reason tied to the event id. The event's
    verdict belongs to the message the row represents, so it is not rewritten by
    a file that arrived beside it.
    """
    caplog.set_level(logging.INFO)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        router.get(SECOND_METADATA_URL).mock(return_value=httpx.Response(404, text="gone"))
        event, _ = await _run_handle_event(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
            ),
            dedupe_key="wa:batch-second-fails",
        )

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["source_id"] == "wamid.CLIP-A"
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.error is None
    assert await _claim_row(session_maker, "wamid.CLIP-B") is None

    # The loss is recorded against the delivery, with the technical reason and
    # nothing sensitive.
    assert "a clip in a batched delivery was not delivered" in caplog.text
    assert "media_metadata_http_404" in caplog.text
    assert ACCESS_TOKEN not in caplog.text
    assert SECOND_DOWNLOAD_URL not in caplog.text
    assert PHONE_E164 not in caplog.text


async def test_a_failing_first_clip_still_lets_the_second_one_through(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """And the other way round: the event's own failure is raised LAST.

    Clip A is the message the event represents and its media is refused, so the
    event fails closed with A's reason. B is an independent message and is
    delivered anyway — deferring A's raise until every clip has been attempted
    is what keeps one unusable file from costing the operator the others.
    """
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_SECOND_VIDEO_MESSAGE_ID]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(return_value=httpx.Response(404, text="gone"))
        _second_clip_routes(router)
        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
            ),
            dedupe_key="wa:batch-first-fails",
        )

    assert error == f"inbound video failed: media_metadata_http_404 conversation_id={CHATWOOT_CONVERSATION_ID}"
    # B arrived despite A's failure, and took its own claim.
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["source_id"] == "wamid.CLIP-B"
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID
    assert await _claim_row(session_maker, "wamid.CLIP-A") is None


async def test_a_chatwoot_origin_batch_delivers_no_clip_at_all(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A mirror of messages Meta already delivered is the SAME delivery.

    Origin is decided by the markers the Chatwoot webhook stamps — here the
    ``chatwoot:`` dedupe-key prefix — so this is the real shape, not a guess at
    one. Not one clip of the batch may be fetched or posted: the whole point of
    the origin check is that forwarding a mirror back into Chatwoot is how the
    loop starts.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        download = _meta_routes(router)
        second = _second_clip_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
            ),
            dedupe_key="chatwoot:mirror-of-a-batch",
        )

        assert not download.called
        assert not second.called

    assert chatwoot_recorder.attachments == []
    assert event.error is None
    assert await _claim_row(session_maker, "wamid.CLIP-A") is None
    assert await _claim_row(session_maker, "wamid.CLIP-B") is None


async def test_the_same_batch_from_meta_is_the_positive_control(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Only the origin marker differed, so the refusal above was the marker."""
    chatwoot_recorder.attachment_message_ids = [
        CHATWOOT_VIDEO_MESSAGE_ID,
        CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
    ]
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        await _run_handle_event(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
            ),
            dedupe_key="wa:mirror-control",
        )

    assert len(chatwoot_recorder.attachments) == 2


# ---------------------------------------------------------------------------
# Defect 1 — the order of the sends, and the conversation a quote resolves to
# ---------------------------------------------------------------------------

PROVEN_CONVERSATION_ID = CHATWOOT_CONVERSATION_ID
OTHER_CONVERSATION_ID = CHATWOOT_CONVERSATION_ID + 909


async def test_a_text_is_posted_before_the_clip_that_followed_it(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Payload order, asserted on ONE ordered log of Chatwoot calls.

    Two separate lists — the attachments and the text messages — cannot show
    that the clip was posted first, because each of them is in order on its own.
    The interleaved log is what makes the inversion visible, so that is what is
    asserted here.
    """
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(_text_message("Guten Tag", wamid="wamid.TEXT-1"), _video_message()),
            dedupe_key="wa:order-text-clip",
        )

    kinds = [kind for kind, _ in chatwoot_recorder.calls]
    assert kinds.index("message") < kinds.index("attachment")
    assert ("message", "Guten Tag") in chatwoot_recorder.calls
    assert ("attachment", VIDEO_WAMID) in chatwoot_recorder.calls
    # The text's ids were on the row before the clip was processed at all.
    assert event.chatwoot_message_id == CHATWOOT_TEXT_MESSAGE_ID


async def test_a_recording_is_posted_before_the_clip_that_followed_it(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The same for [audio, video], through the same single log."""
    chatwoot_recorder.attachment_message_ids = [
        CHATWOOT_AUDIO_MESSAGE_ID,
        CHATWOOT_VIDEO_MESSAGE_ID,
    ]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _audio_clip_routes(router)
        await _run_handle_event(
            session_maker,
            _payload(_voice_message(wamid="wamid.VOICE-1"), _video_message()),
            dedupe_key="wa:order-voice-clip",
        )

    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [
        "wamid.VOICE-1",
        VIDEO_WAMID,
    ]


async def test_a_clip_quoting_the_text_of_its_own_delivery_uses_that_conversation(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The quote resolves against the PROVEN conversation of the first message.

    Chatwoot is made to answer a second conversation resolution with a different
    id, so a clip that re-resolved its routing instead of adopting the
    conversation the text was just confirmed in would land visibly elsewhere.
    Exactly one conversation is resolved, and the clip is posted into it.
    """
    chatwoot_recorder.conversation_ids = [PROVEN_CONVERSATION_ID, OTHER_CONVERSATION_ID]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(
                _text_message("Sehen Sie das Video", wamid="wamid.TEXT-Q"),
                _video_message(context_id="wamid.TEXT-Q"),
            ),
            dedupe_key="wa:clip-quotes-text",
        )

    assert event.forwarded_chatwoot_conversation_id == PROVEN_CONVERSATION_ID
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["conversation_id"] == PROVEN_CONVERSATION_ID
    # The clip did not open a conversation of its own: it used the proven one.
    assert chatwoot_recorder.conversation_calls == [(PHONE_E164, None)]
    assert OTHER_CONVERSATION_ID not in [posted["conversation_id"] for posted in chatwoot_recorder.attachments]


async def test_a_clip_quoting_the_first_clip_of_its_own_delivery_uses_that_conversation(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """And when the quoted message is itself a clip from the same webhook."""
    chatwoot_recorder.attachment_message_ids = [
        CHATWOOT_VIDEO_MESSAGE_ID,
        CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
    ]
    chatwoot_recorder.conversation_ids = [PROVEN_CONVERSATION_ID, OTHER_CONVERSATION_ID]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        await _run_handle_event(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(
                    wamid="wamid.CLIP-B",
                    media_id=SECOND_MEDIA_ID,
                    context_id="wamid.CLIP-A",
                ),
            ),
            dedupe_key="wa:clip-quotes-clip",
        )

    assert [posted["conversation_id"] for posted in chatwoot_recorder.attachments] == [
        PROVEN_CONVERSATION_ID,
        PROVEN_CONVERSATION_ID,
    ]
    assert chatwoot_recorder.conversation_calls == [(PHONE_E164, None)]


# ---------------------------------------------------------------------------
# Defect 2 — a delivered clip must be quotable, in both directions
# ---------------------------------------------------------------------------


async def _deliver_two_clips(
    session_maker: Any,
    chatwoot_recorder: _ChatwootRecorder,
    *,
    dedupe_key: str = "wa:quotable-batch",
) -> WhatsAppEvent:
    chatwoot_recorder.attachment_message_ids = [
        CHATWOOT_VIDEO_MESSAGE_ID,
        CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
    ]
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        event, _ = await _run_handle_event(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
            ),
            dedupe_key=dedupe_key,
        )
    return event


async def test_a_client_reply_to_the_second_clip_resolves_that_clips_message(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The customer replies in WhatsApp to the second clip.

    The second clip's Chatwoot ids live on its delivery claim and on no event
    row, so before this the reply resolved nothing and lost its target. It must
    now resolve to the SECOND clip's message and conversation — not the first
    clip's, which is the trap a weaker lookup falls into.
    """
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    async with session_maker() as session:
        target = await worker._get_reply_context_target(session, "wamid.CLIP-B", phone_e164=PHONE_E164)

    assert target is not None
    assert target.exact_conversation is True
    assert target.tenant_error is None
    assert target.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID
    assert target.chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID


async def test_a_client_reply_to_the_first_clip_still_resolves_the_first_clip(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Positive control: the two clips are told apart, not merged."""
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    async with session_maker() as session:
        target = await worker._get_reply_context_target(session, "wamid.CLIP-A", phone_e164=PHONE_E164)

    assert target is not None
    assert target.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


async def test_an_operator_reply_to_the_second_clip_resolves_that_clips_wamid(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The operator replies in Chatwoot to the second clip's message.

    The answer must carry the SECOND clip's wamid as its Meta reply context, so
    the customer sees it quoted against the file they actually sent.
    """
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    async with session_maker() as session:
        target = await worker._get_whatsapp_reply_context_target(
            session,
            CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
            chatwoot_conversation_id=CHATWOOT_CONVERSATION_ID,
            phone_e164=PHONE_E164,
        )

    assert target is not None
    assert target.provider_message_id == "wamid.CLIP-B"
    assert target.source == "inbound_media_delivery"


async def test_an_operator_reply_to_the_first_clip_resolves_the_first_clips_wamid(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Positive control for the operator's direction."""
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    async with session_maker() as session:
        target = await worker._get_whatsapp_reply_context_target(
            session,
            CHATWOOT_VIDEO_MESSAGE_ID,
            chatwoot_conversation_id=CHATWOOT_CONVERSATION_ID,
            phone_e164=PHONE_E164,
        )

    assert target is not None
    assert target.provider_message_id == "wamid.CLIP-A"


@pytest.mark.parametrize(
    "wrong_phone",
    ["+49555999888", "+1555000111"],
)
async def test_a_clip_is_never_quotable_by_another_sender(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    wrong_phone: str,
) -> None:
    """The wamid, the installation, the conversation AND the sender must agree.

    A spoofed or malformed ``context.id`` from another number must not resolve
    to this customer's clip, in either direction. The sender is proven from the
    event payload that carries this exact wamid.
    """
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    async with session_maker() as session:
        assert await worker._get_reply_context_target(session, "wamid.CLIP-B", phone_e164=wrong_phone) is None
        assert (
            await worker._get_whatsapp_reply_context_target(
                session,
                CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
                chatwoot_conversation_id=CHATWOOT_CONVERSATION_ID,
                phone_e164=wrong_phone,
            )
            is None
        )


async def test_a_clip_is_never_quotable_from_another_conversation(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A Chatwoot message id only means anything inside its own conversation."""
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    async with session_maker() as session:
        assert (
            await worker._get_whatsapp_reply_context_target(
                session,
                CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
                chatwoot_conversation_id=OTHER_CONVERSATION_ID,
                phone_e164=PHONE_E164,
            )
            is None
        )


async def test_a_clip_is_never_quotable_from_another_installation(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The claim is namespaced, and the namespace is part of the proof.

    Sensitivity check included: restoring the account id resolves the same clip,
    so the refusal is the namespace and not a missing row.
    """
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    monkeypatch.setattr(settings, "chatwoot_account_id", CHATWOOT_ACCOUNT_ID + 7)
    async with session_maker() as session:
        assert await worker._get_reply_context_target(session, "wamid.CLIP-B", phone_e164=PHONE_E164) is None

    monkeypatch.setattr(settings, "chatwoot_account_id", CHATWOOT_ACCOUNT_ID)
    async with session_maker() as session:
        restored = await worker._get_reply_context_target(session, "wamid.CLIP-B", phone_e164=PHONE_E164)
    assert restored is not None
    assert restored.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID


async def test_two_proven_pairs_for_one_clip_keep_the_safe_refusal(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Ambiguity fails closed, exactly as it already did for event rows.

    The claim's unique key means one installation can hold only ONE attempt per
    wamid, so two claims cannot disagree. What can is a claim and an EVENT row
    that name the same wamid with different proven pairs — a shape an older
    audit row can leave behind. Merging the registry into the same ambiguity
    test rather than preferring it is what keeps that from silently resolving to
    whichever source was consulted first: the existing refusal stands, with the
    tenant error and no ids.
    """
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    # An audit row for the same wamid, with a DIFFERENT complete pair.
    await _insert_event(
        session_maker,
        dedupe_key="wa:older-audit-row",
        status="processed",
        whatsapp_message_id="wamid.CLIP-B",
        payload=_payload(_video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID)),
        chatwoot_message_id=CHATWOOT_SECOND_VIDEO_MESSAGE_ID + 1,
        forwarded_chatwoot_conversation_id=OTHER_CONVERSATION_ID,
    )

    async with session_maker() as session:
        target = await worker._get_reply_context_target(session, "wamid.CLIP-B", phone_e164=PHONE_E164)

    assert target is not None
    assert target.exact_conversation is True
    assert target.tenant_error == "ambiguous_prior_inbound_conversation"
    assert target.chatwoot_message_id is None
    assert target.chatwoot_conversation_id is None


async def test_an_agreeing_audit_row_and_claim_are_not_ambiguous(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Positive control: identical pairs from both sources still resolve.

    Only a DISAGREEMENT fails closed. Two sources saying the same thing is the
    ordinary case once an event row and a claim both describe one delivery.
    """
    await _deliver_two_clips(session_maker, chatwoot_recorder)

    await _insert_event(
        session_maker,
        dedupe_key="wa:agreeing-audit-row",
        status="processed",
        whatsapp_message_id="wamid.CLIP-B",
        payload=_payload(_video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID)),
        chatwoot_message_id=CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
        forwarded_chatwoot_conversation_id=CHATWOOT_CONVERSATION_ID,
    )

    async with session_maker() as session:
        target = await worker._get_reply_context_target(session, "wamid.CLIP-B", phone_e164=PHONE_E164)

    assert target is not None
    assert target.tenant_error is None
    assert target.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID
    assert target.chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID


# ---------------------------------------------------------------------------
# Defect 3 — the loss window a crash leaves between two clips
# ---------------------------------------------------------------------------


async def test_the_ordinary_cycle_delivers_the_second_clip_after_a_crash(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A crashed delivery of [video A, video B] finishes on the next pass.

    The state the test starts from is exactly what the crash leaves, and it
    starts BEFORE B's attempt exists: the ingress committed the event, A's claim
    is settled in its own transaction, and B has no claim at all because the
    worker died while fetching its media. The event's own
    ``whatsapp_message_id`` is still NULL, because the worker stamps that inside
    the transaction that rolled back.

    Afterwards: B is delivered exactly once, A keeps the single copy it already
    had and is adopted without a POST, and nothing is sent back to the customer.
    """
    await _seed_sender(session_maker)
    batch = _payload(
        _video_message(wamid="wamid.CLIP-A"),
        _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
    )
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:crashed-batch",
        status="received",
        whatsapp_message_id=None,
        payload=batch,
    )
    settled_at = datetime.now(timezone.utc) - timedelta(minutes=30)
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-A",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        inbox_id=CHATWOOT_INBOX_ID,
        attempt_started_at=settled_at,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=settled_at,
        binds_event=True,
    )
    assert await _claim_row(session_maker, "wamid.CLIP-B") is None

    chatwoot_recorder.attachment_message_ids = [CHATWOOT_SECOND_VIDEO_MESSAGE_ID]
    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        first = _meta_routes(router)
        second = _second_clip_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

        # A's media is never fetched again: its claim already proves it.
        assert not first.called
        assert second.called

    assert stats.failed == 0
    # Exactly one POST in this pass, and it is B's.
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == ["wamid.CLIP-B"]
    # Nothing was sent back to the customer and no text was forwarded.
    assert provider.sent == []
    assert chatwoot_recorder.messages == []

    claim_a = await _claim_row(session_maker, "wamid.CLIP-A")
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_a is not None and claim_b is not None
    # A is untouched: one copy, the same message, the same settle time.
    assert claim_a.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert claim_a.settled_at == settled_at
    # B is now proven, on its own id, bound to nothing.
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID
    assert claim_b.binds_event is False
    assert claim_b.whatsapp_event_id == event_id

    recovered = await _event_by_key(session_maker, "wa:crashed-batch")
    assert recovered.status == "processed"
    assert recovered.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert recovered.whatsapp_message_id == "wamid.CLIP-A"
    assert recovered.error is None


async def test_a_crashed_batch_whose_second_post_is_unproven_is_reconciled_not_repeated(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The other half of the window: B's POST outcome is already unknown.

    Here B's claim exists and is unsettled, which is what a lost response leaves.
    The existing rule must stand ahead of any repeat: the conversation the
    attempt named is read once, and a message found there settles it with no
    second POST.
    """
    await _seed_sender(session_maker)
    batch = _payload(
        _video_message(wamid="wamid.CLIP-A"),
        _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
    )
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:crashed-batch-unproven",
        status="received",
        whatsapp_message_id=None,
        payload=batch,
    )
    moment = datetime.now(timezone.utc) - timedelta(minutes=30)
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-A",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-B",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        binds_event=False,
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        second = _second_clip_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        # B's media is not fetched either: an attempt on record costs no read.
        assert not second.called

    assert chatwoot_recorder.attachments == []
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID

    # And the event still carries the message it represents, not B's.
    recovered = await _event_by_key(session_maker, "wa:crashed-batch-unproven")
    assert recovered.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


# ---------------------------------------------------------------------------
# Defect 4 — one bad extra clip may not rewrite another message's outcome
# ---------------------------------------------------------------------------


async def test_a_proven_chatwoot_refusal_of_the_second_clip_leaves_the_first_intact(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Chatwoot refuses B with 429 after A was delivered.

    A 429 proves nothing was created, so B's attempt is rolled back and a later
    redelivery may try again. What must not change is A: its ids, the event's
    status and its own ``error`` value all stay exactly as A left them.
    """
    caplog.set_level(logging.INFO)
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_VIDEO_MESSAGE_ID]
    chatwoot_recorder.attachment_error_after = 1
    chatwoot_recorder.attachment_error = ChatwootAttachmentError("http_429", outcome_unknown=False)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
            ),
            dedupe_key="wa:b-refused-429",
        )

    # A's outcome owns the event: no error, and the event is not failed.
    assert error == ""
    recovered = await _event_by_key(session_maker, "wa:b-refused-429")
    assert recovered.status == "processed"
    assert recovered.error is None
    assert recovered.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert recovered.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert recovered.whatsapp_message_id == "wamid.CLIP-A"

    claim_a = await _claim_row(session_maker, "wamid.CLIP-A")
    assert claim_a is not None
    assert claim_a.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    # A proven refusal rolls B's attempt back, so a redelivery may retry it.
    assert await _claim_row(session_maker, "wamid.CLIP-B") is None

    # B's reason stays diagnosable, from safe technical facts only.
    assert "a clip in a batched delivery was not delivered" in caplog.text
    assert "attachment_not_created:http_429" in caplog.text
    assert ACCESS_TOKEN not in caplog.text
    assert PHONE_E164 not in caplog.text
    assert SECOND_DOWNLOAD_URL not in caplog.text


async def test_a_routing_refusal_of_the_second_clip_leaves_the_first_intact(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """B's routing is refused after A was delivered.

    A tenant-routing refusal writes its own error and fails the event closed,
    which is right for the message the row represents and wrong for a file that
    arrived beside it. A's ids, the event's status and its ``error`` must
    survive, and B's refusal must still be readable.
    """
    caplog.set_level(logging.INFO)

    # Two audit rows for one wamid with different complete pairs: the
    # disagreement the existing routing refusal exists for.
    for suffix, message_id, conversation_id in (
        ("one", 70001, 71001),
        ("two", 70002, 71002),
    ):
        await _insert_event(
            session_maker,
            dedupe_key=f"wa:ambig-{suffix}",
            status="processed",
            whatsapp_message_id="wamid.AMBIGUOUS",
            payload=_payload(_video_message(wamid="wamid.AMBIGUOUS")),
            chatwoot_message_id=message_id,
            forwarded_chatwoot_conversation_id=conversation_id,
        )

    chatwoot_recorder.attachment_message_ids = [CHATWOOT_VIDEO_MESSAGE_ID]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        second = _second_clip_routes(router)
        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(
                _video_message(wamid="wamid.CLIP-A"),
                _video_message(
                    wamid="wamid.CLIP-B",
                    media_id=SECOND_MEDIA_ID,
                    context_id="wamid.AMBIGUOUS",
                ),
            ),
            dedupe_key="wa:b-routing-refused",
        )
        # Refused before any media was read for B.
        assert not second.called

    assert error == ""
    recovered = await _event_by_key(session_maker, "wa:b-routing-refused")
    assert recovered.status == "processed"
    assert recovered.error is None
    assert recovered.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert recovered.whatsapp_message_id == "wamid.CLIP-A"

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.attachments[0]["source_id"] == "wamid.CLIP-A"
    assert await _claim_row(session_maker, "wamid.CLIP-B") is None

    assert "inbound tenant routing blocked" in caplog.text
    assert "ambiguous_prior_inbound_conversation" in caplog.text
    assert "a clip in a batched delivery was not delivered" in caplog.text


async def test_the_same_routing_refusal_on_the_primary_still_fails_the_event(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Positive control: a refusal of the message the row represents still owns it.

    Only the binding differed, so the isolation above is the binding and not a
    refusal that stopped working.
    """
    for suffix, message_id, conversation_id in (
        ("one", 70001, 71001),
        ("two", 70002, 71002),
    ):
        await _insert_event(
            session_maker,
            dedupe_key=f"wa:ambig-primary-{suffix}",
            status="processed",
            whatsapp_message_id="wamid.AMBIGUOUS",
            payload=_payload(_video_message(wamid="wamid.AMBIGUOUS")),
            chatwoot_message_id=message_id,
            forwarded_chatwoot_conversation_id=conversation_id,
        )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(_video_message(wamid="wamid.CLIP-A", context_id="wamid.AMBIGUOUS")),
            dedupe_key="wa:primary-routing-refused",
        )

    # Under this delivery's own prefix: the refusal is why THIS clip did not
    # land, so a later proof of the same file is what may clear it.
    assert error == "inbound video failed: ambiguous_prior_inbound_conversation"
    assert chatwoot_recorder.attachments == []


# ---------------------------------------------------------------------------
# A stopped worker must still finish the clips it never began
# ---------------------------------------------------------------------------


async def _age_every_attempt(session_maker: Any, *, minutes: int = 30) -> None:
    """The time a restart takes.

    Every recovery pass deliberately ignores work young enough to still be
    running — an attempt by its ``attempt_started_at``, a webhook by its
    ``received_at``, an event by when a worker TOOK it — so a scenario that
    models a worker coming back up has to model the downtime too, on all of
    them.

    ``processing_started_at`` is moved only where a worker really set one. NULL
    means no worker has begun that event, which is a fact about the scenario and
    not a clock to wind back: inventing a value would quietly turn an event that
    is still waiting for its ordinary handler into a recovery candidate.
    """
    async with session_maker() as session:
        async with session.begin():
            await session.execute(
                sa_text(
                    "UPDATE whatsapp_inbound_audio_deliveries "
                    "SET attempt_started_at = now() - make_interval(mins => :mins)"
                ),
                {"mins": minutes},
            )
            await session.execute(
                sa_text("UPDATE whatsapp_events SET received_at = now() - make_interval(mins => :mins)"),
                {"mins": minutes},
            )
            await session.execute(
                sa_text(
                    "UPDATE whatsapp_events "
                    "SET processing_started_at = now() - make_interval(mins => :mins) "
                    "WHERE processing_started_at IS NOT NULL"
                ),
                {"mins": minutes},
            )
            await session.execute(
                sa_text(
                    "UPDATE whatsapp_events "
                    "SET processing_claimed_at = now() - make_interval(mins => :mins) "
                    "WHERE processing_claimed_at IS NOT NULL"
                ),
                {"mins": minutes},
            )


async def _age_the_reservation(session_maker: Any, *, minutes: int) -> None:
    """The time a worker spends on the events before this one in its batch.

    Only the RESERVATION clock moves. Whether anything of this event's own has
    begun is a separate fact about the scenario, and winding that back would
    model something else entirely: a worker that really did start this delivery
    and stopped inside it.
    """
    async with session_maker() as session:
        async with session.begin():
            await session.execute(
                sa_text(
                    "UPDATE whatsapp_events "
                    "SET processing_claimed_at = now() - make_interval(mins => :mins) "
                    "WHERE processing_claimed_at IS NOT NULL"
                ),
                {"mins": minutes},
            )


async def _stop_after_the_first_clip(
    session_maker: Any,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
    *,
    payload: dict[str, Any],
    dedupe_key: str,
    provider: _CaptureProvider,
) -> None:
    """Drive the REAL poll cycle and stop it the way a shutdown does.

    The event starts as ``received`` and ``lock_next_batch`` commits
    ``processing`` itself — nothing here fakes that. The stop is an
    ``asyncio.CancelledError`` raised while the second clip's media is being
    fetched, which is what a shutdown actually raises: it is not an
    ``Exception``, so it passes straight through the handlers that isolate
    ordinary failures, the event transaction rolls back, and the first clip's
    claim survives in the transaction of its own that committed it.
    """
    await _seed_sender(session_maker)
    await _insert_event(session_maker, dedupe_key=dedupe_key, status="received", payload=payload)
    real_download = worker.download_inbound_video

    async def stop_on_the_second_clip(*, media_id: object, **kwargs: Any) -> Any:
        if media_id == SECOND_MEDIA_ID:
            raise asyncio.CancelledError("worker stopped")
        return await real_download(media_id=media_id, **kwargs)

    monkeypatch.setattr(worker, "download_inbound_video", stop_on_the_second_clip)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        with pytest.raises(asyncio.CancelledError):
            await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)
    monkeypatch.setattr(worker, "download_inbound_video", real_download)


async def test_a_stopped_batch_finishes_its_second_clip_after_a_restart(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[video A, video B], stopped between A's proof and B's first attempt.

    Settling A used to mark the whole event ``processed``, after which nothing
    looked at B again: the customer sent two files and the operator got one.

    Across the WHOLE scenario each clip must reach Chatwoot exactly once, and
    after the restart only B's media may be fetched — A's claim already proves
    it. The event keeps the ids of the message it represents, which is A.
    """
    batch = _payload(
        _video_message(wamid="wamid.CLIP-A"),
        _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
    )
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_VIDEO_MESSAGE_ID]
    provider = _CaptureProvider()

    await _stop_after_the_first_clip(
        session_maker,
        chatwoot_recorder,
        monkeypatch,
        payload=batch,
        dedupe_key="wa:stopped-batch",
        provider=provider,
    )

    # Exactly the shape a shutdown leaves behind.
    stopped = await _event_by_key(session_maker, "wa:stopped-batch")
    assert stopped.status == "processing"
    assert stopped.chatwoot_message_id is None
    assert await _claim_row(session_maker, "wamid.CLIP-A") is not None
    assert await _claim_row(session_maker, "wamid.CLIP-B") is None
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == ["wamid.CLIP-A"]

    await _age_every_attempt(session_maker)
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_SECOND_VIDEO_MESSAGE_ID]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        first_media = _meta_routes(router)
        second_media = _second_clip_routes(router)
        recovery = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        control = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

        # Only B is fetched after the restart: A's claim is its proof.
        assert not first_media.called
        assert second_media.called

    assert recovery.batch_videos_continued == 1
    assert control.batch_videos_continued == 0

    posted = [value for kind, value in chatwoot_recorder.calls if kind == "attachment"]
    assert posted.count("wamid.CLIP-A") == 1
    assert posted.count("wamid.CLIP-B") == 1
    assert posted == ["wamid.CLIP-A", "wamid.CLIP-B"]

    # Nothing was sent back to the customer and no text was forwarded.
    assert provider.sent == []
    assert chatwoot_recorder.messages == []

    claim_a = await _claim_row(session_maker, "wamid.CLIP-A")
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_a is not None and claim_b is not None
    assert claim_a.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert claim_a.binds_event is True
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID
    assert claim_b.binds_event is False

    recovered = await _event_by_key(session_maker, "wa:stopped-batch")
    assert recovered.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert recovered.whatsapp_message_id == "wamid.CLIP-A"


async def test_a_stopped_batch_whose_second_post_may_have_landed_is_reconciled_first(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """An attempt on record is reconciled, never continued.

    "Not started" means no attempt exists. Once one does, its POST may already
    have created the message, so the only safe move is the existing
    reconciliation: read the conversation THAT attempt named, for THIS wamid and
    this attachment type.
    """
    await _seed_sender(session_maker)
    batch = _payload(
        _video_message(wamid="wamid.CLIP-A"),
        _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
    )
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:stopped-batch-unproven",
        status="processing",
        payload=batch,
    )
    moment = datetime.now(timezone.utc) - timedelta(minutes=30)
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-A",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-B",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        binds_event=False,
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        first_media = _meta_routes(router)
        second_media = _second_clip_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

        # Neither clip's media is fetched: both have an attempt on record.
        assert not first_media.called
        assert not second_media.called

    assert stats.batch_videos_continued == 0
    assert chatwoot_recorder.attachments == []
    # Asked about B's own wamid, in the conversation its attempt named.
    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, "wamid.CLIP-B")]

    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID


async def test_an_unproven_second_clip_that_is_not_found_keeps_its_attempt(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """An empty answer is not permission to post again.

    Chatwoot may have accepted the upload and still be committing it, so the
    attempt stays on record, unsettled, and no second POST is made.
    """
    await _seed_sender(session_maker)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:stopped-batch-absent",
        status="processing",
        payload=_payload(
            _video_message(wamid="wamid.CLIP-A"),
            _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
        ),
    )
    moment = datetime.now(timezone.utc) - timedelta(minutes=30)
    # A is already proven, so the only open question in this delivery is B.
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-A",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-B",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        binds_event=False,
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=None,
        conclusive=True,
        reason="absent",
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        second_media = _second_clip_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        assert not second_media.called

    assert chatwoot_recorder.attachments == []
    # The attempt is preserved, unsettled, and the pass recorded that it looked:
    # the cursor advanced, so an attempt nobody can confirm cannot starve the
    # queue while it waits for the next answer.
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.chatwoot_message_id is None
    assert claim_b.settled_at is None
    assert claim_b.last_checked_at is not None
    # B's own conversation and wamid were the only thing asked about.
    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, "wamid.CLIP-B")]


async def test_a_stopped_batch_never_continues_a_clip_on_a_refused_route(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The per-message routing verdict survives the restart.

    The ingress refused one business number. That clip must not be fetched by
    the continuation either — the verdict belongs to the message and is not
    re-decided against today's configuration.
    """
    await _seed_sender(session_maker)
    payload = _two_route_payload(
        _video_message(wamid="wamid.CLIP-ALLOWED"),
        _video_message(wamid="wamid.CLIP-REFUSED", media_id=SECOND_MEDIA_ID),
    )
    moment = datetime.now(timezone.utc) - timedelta(minutes=30)
    async with session_maker() as session:
        async with session.begin():
            event = _event(payload, dedupe_key="wa:stopped-batch-refused")
            event.status = "processing"
            session.add(event)
            await session.flush()
            await _write_receipts(session, event, allowed={PHONE_NUMBER_ID})
            event_id = int(event.id)
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-ALLOWED",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        allowed_media = _meta_routes(router)
        refused_media = _second_clip_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

        assert not refused_media.called
        assert not allowed_media.called

    assert stats.batch_videos_continued == 0
    assert chatwoot_recorder.attachments == []
    assert await _claim_row(session_maker, "wamid.CLIP-REFUSED") is None


async def test_continuing_a_clip_never_repeats_the_primary_text_or_its_reply(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A batch whose primary message is a command, stopped before its clip.

    Re-running the webhook would re-forward the text and send the customer a
    second acknowledgement. The continuation delivers the clip and touches
    nothing else: no text in Chatwoot, no send through the provider, and the
    primary message's own verdict left as it was.
    """
    await _seed_sender(session_maker)
    primary_error = "Inbound command not honoured: start_authenticity_unproven"
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:stopped-batch-command",
        status="processing",
        whatsapp_message_id="wamid.STOP-1",
        error=primary_error,
        payload=_payload(_text_message("STOP", wamid="wamid.STOP-1"), _video_message()),
        # A worker DID take this event — it answered the command and then
        # stopped — which is what makes the clip abandoned rather than next.
        processing_started_at=datetime.now(timezone.utc) - timedelta(hours=1),
    )
    # Nothing is seeded for a message the payload does not carry: candidacy now
    # comes from the webhook itself, so the clip in it is enough.
    assert event_id is not None
    await _age_every_attempt(session_maker)

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        assert media.called

    # The clip arrived, once.
    assert stats.batch_videos_continued == 1
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]
    # And nothing else did: no text, no acknowledgement to the customer.
    assert chatwoot_recorder.messages == []
    assert provider.sent == []

    event = await _event_by_key(session_maker, "wa:stopped-batch-command")
    assert event.error == primary_error
    assert event.whatsapp_message_id == "wamid.STOP-1"
    # The clip is not the message this row represents, so it took no ids on it.
    assert event.chatwoot_message_id is None
    clip_claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert clip_claim is not None
    assert clip_claim.binds_event is False


# ---------------------------------------------------------------------------
# The recovery queue must drain
# ---------------------------------------------------------------------------


async def test_a_delivered_extra_clip_leaves_the_recovery_queue(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """[STOP, delivered video]: two passes in a row recover nothing.

    The clip is proven and binds no event, so "the event has no Chatwoot id" is
    its permanent and correct state. Selecting it anyway made every pass report
    it as recovered again — a queue that never drained.
    """
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    primary_error = "Inbound command not honoured: start_authenticity_unproven"
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:queue-stop-plus-clip",
        status="processed",
        whatsapp_message_id="wamid.STOP-1",
        error=primary_error,
        payload=_payload(_text_message("STOP", wamid="wamid.STOP-1"), _video_message()),
    )
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=False,
    )

    first = await worker.recover_inbound_audio_deliveries(session_maker=session_maker)
    second = await worker.recover_inbound_audio_deliveries(session_maker=session_maker)

    assert (first, second) == (0, 0)
    assert chatwoot_recorder.attachments == []
    event = await _event_by_key(session_maker, "wa:queue-stop-plus-clip")
    assert event.status == "processed"
    assert event.error == primary_error


async def test_a_refused_first_clip_and_a_delivered_second_leave_the_queue(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The refused clip is gone from the actions, so the second one is primary.

    It therefore binds the event and its ids are on the row, which is why both
    passes have nothing to do.
    """
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:queue-refused-then-delivered",
        status="processed",
        whatsapp_message_id="wamid.CLIP-SECOND",
        payload=_two_route_payload(
            _video_message(wamid="wamid.CLIP-FIRST"),
            _video_message(wamid="wamid.CLIP-SECOND", media_id=SECOND_MEDIA_ID),
            first_route=FOREIGN_PHONE_NUMBER_ID,
            second_route=PHONE_NUMBER_ID,
        ),
        chatwoot_message_id=CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
        forwarded_chatwoot_conversation_id=CHATWOOT_CONVERSATION_ID,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-SECOND",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_SECOND_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )

    first = await worker.recover_inbound_audio_deliveries(session_maker=session_maker)
    second = await worker.recover_inbound_audio_deliveries(session_maker=session_maker)

    assert (first, second) == (0, 0)
    assert chatwoot_recorder.attachments == []
    event = await _event_by_key(session_maker, "wa:queue-refused-then-delivered")
    assert event.status == "processed"
    assert event.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID


async def test_an_unproven_extra_clip_is_settled_once_and_then_leaves_the_queue(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Unknown outcome, then found in the original conversation: 1 then 0.

    The unsettled branch of the queue is deliberately NOT restricted by
    ``binds_event`` — a file whose POST outcome nobody has proven must be
    reconciled whichever message its event represents. Once proven, it leaves.
    """
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:queue-unproven-extra",
        status="processed",
        whatsapp_message_id="wamid.TEXT-1",
        payload=_payload(_text_message("Hallo", wamid="wamid.TEXT-1"), _video_message()),
    )
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        binds_event=False,
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    first = await worker.recover_inbound_audio_deliveries(session_maker=session_maker)
    second = await worker.recover_inbound_audio_deliveries(session_maker=session_maker)

    assert (first, second) == (1, 0)
    # Reconciled by reading, never by posting.
    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)]

    claim = await _claim_row(session_maker, VIDEO_WAMID)
    assert claim is not None
    assert claim.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID


async def test_a_bound_delivery_still_recovers_its_events_missing_ids(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Negative control for the queue restriction.

    Only ``binds_event`` was narrowed. A proven PRIMARY delivery whose event
    never recorded the pair must still be brought in line — that is the window
    the branch exists for — and still without a POST.
    """
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:queue-bound-primary",
        status="failed",
        whatsapp_message_id=None,
        error=f"inbound video failed: attachment_outcome_unknown:http_422 conversation_id={CHATWOOT_CONVERSATION_ID}",
        payload=_payload(_video_message()),
    )
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )

    first = await worker.recover_inbound_audio_deliveries(session_maker=session_maker)
    second = await worker.recover_inbound_audio_deliveries(session_maker=session_maker)

    assert (first, second) == (1, 0)
    assert chatwoot_recorder.attachments == []

    event = await _event_by_key(session_maker, "wa:queue-bound-primary")
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.whatsapp_message_id == VIDEO_WAMID
    assert event.status == "processed"
    assert event.error is None


# ---------------------------------------------------------------------------
# Continuation without a registry row to start from
# ---------------------------------------------------------------------------

THIRD_MEDIA_ID = "MEDIA-9913"
THIRD_METADATA_URL = f"{GRAPH_URL}/{API_VERSION}/{THIRD_MEDIA_ID}"
THIRD_DOWNLOAD_URL = "https://lookaside.fbsbx.com/whatsapp_business/attachments/?mid=MEDIA-9913&hash=third"
THIRD_MP4_BYTES = b"\x00\x00\x00\x18ftypmp42third-clip-bytes"
CHATWOOT_THIRD_VIDEO_MESSAGE_ID = 91600


def _third_clip_routes(router: respx.Router) -> respx.Route:
    router.get(THIRD_METADATA_URL).mock(
        return_value=httpx.Response(
            200,
            json={
                "id": THIRD_MEDIA_ID,
                "messaging_product": "whatsapp",
                "url": THIRD_DOWNLOAD_URL,
                "mime_type": MP4_MIME,
                "file_size": len(THIRD_MP4_BYTES),
            },
        )
    )
    return router.get(THIRD_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=THIRD_MP4_BYTES))


async def _stop_the_cycle_while_fetching(
    session_maker: Any,
    monkeypatch: pytest.MonkeyPatch,
    *,
    payload: dict[str, Any],
    dedupe_key: str,
    provider: _CaptureProvider,
    stop_on_media_id: str,
    extra_routes: Any = None,
) -> None:
    """Start from ``received`` and let the REAL poll cycle be stopped mid-fetch.

    ``lock_next_batch`` commits ``processing`` itself. The stop is an
    ``asyncio.CancelledError`` raised while one clip's media is being fetched —
    what a shutdown actually raises, and not an ``Exception``, so it passes
    through every handler that isolates ordinary failures and the event
    transaction rolls back with nothing recorded for that clip.
    """
    await _seed_sender(session_maker)
    await _insert_event(session_maker, dedupe_key=dedupe_key, status="received", payload=payload)
    real_download = worker.download_inbound_video

    async def stop(*, media_id: object, **kwargs: Any) -> Any:
        if media_id == stop_on_media_id:
            raise asyncio.CancelledError("worker stopped")
        return await real_download(media_id=media_id, **kwargs)

    monkeypatch.setattr(worker, "download_inbound_video", stop)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        if extra_routes is not None:
            extra_routes(router)
        with pytest.raises(asyncio.CancelledError):
            await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)
    monkeypatch.setattr(worker, "download_inbound_video", real_download)


@pytest.mark.parametrize("primary_text", ["Guten Tag", "STOP"])
async def test_a_batch_with_no_registry_row_still_finishes_its_clip(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
    primary_text: str,
) -> None:
    """[text, B] and [STOP, B], stopped while B was being fetched.

    Nothing was recorded for this webhook at all — the text had been forwarded
    and B's attempt did not exist yet — so a candidate list built from the
    delivery registry could never see it and B was lost for good.

    B must now arrive exactly once, and neither the text nor the answer to the
    command may be repeated: the continuation delivers video and touches
    nothing else. Nothing is seeded here for a message the payload does not
    carry.
    """
    provider = _CaptureProvider()
    await _stop_the_cycle_while_fetching(
        session_maker,
        monkeypatch,
        payload=_payload(
            _text_message(primary_text, wamid="wamid.PRIMARY-1"),
            _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
        ),
        dedupe_key="wa:no-registry-row",
        provider=provider,
        stop_on_media_id=SECOND_MEDIA_ID,
    )

    # Exactly the shape the stop leaves: no row for this webhook at all.
    assert await _claim_row(session_maker, "wamid.CLIP-B") is None
    sends_before = list(provider.sent)
    texts_before = [value for kind, value in chatwoot_recorder.calls if kind == "message"]

    await _age_every_attempt(session_maker)
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_SECOND_VIDEO_MESSAGE_ID]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        second_media = _second_clip_routes(router)
        recovery = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        control = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        assert second_media.called

    assert recovery.batch_videos_continued == 1
    assert control.batch_videos_continued == 0

    posted = [value for kind, value in chatwoot_recorder.calls if kind == "attachment"]
    assert posted.count("wamid.CLIP-B") == 1

    # The text and any acknowledgement are exactly as the first cycle left them.
    assert [value for kind, value in chatwoot_recorder.calls if kind == "message"] == texts_before
    assert provider.sent == sends_before

    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.chatwoot_message_id == CHATWOOT_SECOND_VIDEO_MESSAGE_ID
    assert claim_b.binds_event is False


async def test_a_clip_already_delivered_by_an_earlier_webhook_is_not_a_blocker(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[A delivered earlier, new B]: A's only row belongs to the other webhook.

    So this event has no row of its own either, and the same loss applied. A is
    adopted from its existing claim without a POST and without a media read; B
    is delivered once.
    """
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    earlier_event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:earlier-webhook",
        status="processed",
        whatsapp_message_id="wamid.CLIP-A",
        payload=_payload(_video_message(wamid="wamid.CLIP-A")),
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        forwarded_chatwoot_conversation_id=CHATWOOT_CONVERSATION_ID,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-A",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=earlier_event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )

    provider = _CaptureProvider()
    await _stop_the_cycle_while_fetching(
        session_maker,
        monkeypatch,
        payload=_payload(
            _video_message(wamid="wamid.CLIP-A"),
            _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
        ),
        dedupe_key="wa:redelivered-plus-new",
        provider=provider,
        stop_on_media_id=SECOND_MEDIA_ID,
    )
    await _age_every_attempt(session_maker)
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_SECOND_VIDEO_MESSAGE_ID]

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        first_media = _meta_routes(router)
        second_media = _second_clip_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        assert not first_media.called
        assert second_media.called

    posted = [value for kind, value in chatwoot_recorder.calls if kind == "attachment"]
    assert posted.count("wamid.CLIP-A") == 0
    assert posted.count("wamid.CLIP-B") == 1


async def test_a_transient_meta_failure_leaves_the_clip_for_the_next_pass(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """503 on both attempts of one pass, success on the next.

    A transient Meta failure before any POST must leave NO row, which is what
    keeps the clip on the list. Proving A must not hide B either: the pass that
    settles A is the one that moves the event to ``processed``, and a candidate
    list that depended on that status turned a single 503 into a permanent loss.

    Exactly one copy of each clip in Chatwoot at the end.
    """
    provider = _CaptureProvider()
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_VIDEO_MESSAGE_ID]
    await _stop_the_cycle_while_fetching(
        session_maker,
        monkeypatch,
        payload=_payload(
            _video_message(wamid="wamid.CLIP-A"),
            _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
        ),
        dedupe_key="wa:transient-then-ok",
        provider=provider,
        stop_on_media_id=SECOND_MEDIA_ID,
    )
    await _age_every_attempt(session_maker)

    # Meta is unavailable for the whole first recovery pass. The media layer
    # retries once inside its own budget, so both attempts see the 503.
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        failing = router.get(SECOND_METADATA_URL).mock(return_value=httpx.Response(503, text="try later"))
        first_pass = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        assert len(failing.calls) == 2

    assert first_pass.batch_videos_continued == 0
    # No row: a moment is not an outcome, so the clip is still to be tried.
    assert await _claim_row(session_maker, "wamid.CLIP-B") is None
    # And proving A has already moved the event on, which must not matter.
    settled_event = await _event_by_key(session_maker, "wa:transient-then-ok")
    assert settled_event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID

    chatwoot_recorder.attachment_message_ids = [CHATWOOT_SECOND_VIDEO_MESSAGE_ID]
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        second_pass = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

    assert second_pass.batch_videos_continued == 1
    posted = [value for kind, value in chatwoot_recorder.calls if kind == "attachment"]
    assert posted.count("wamid.CLIP-A") == 1
    assert posted.count("wamid.CLIP-B") == 1


async def test_a_final_format_refusal_is_not_fetched_again_on_every_pass(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The three outcomes told apart: a refusal is final, a moment is not.

    An unsupported container is a property of the file, so it is recorded and
    never fetched again — otherwise every recovery pass spends a Meta request
    to be told the same thing. The refusal also takes the webhook off the
    candidate list, because every clip in it now has a row.
    """
    provider = _CaptureProvider()
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_VIDEO_MESSAGE_ID]
    await _stop_the_cycle_while_fetching(
        session_maker,
        monkeypatch,
        payload=_payload(
            _video_message(wamid="wamid.CLIP-A"),
            _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
        ),
        dedupe_key="wa:final-refusal",
        provider=provider,
        stop_on_media_id=SECOND_MEDIA_ID,
    )
    await _age_every_attempt(session_maker)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        metadata = router.get(SECOND_METADATA_URL).mock(
            return_value=httpx.Response(
                200,
                json={
                    "id": SECOND_MEDIA_ID,
                    "messaging_product": "whatsapp",
                    "url": SECOND_DOWNLOAD_URL,
                    "mime_type": "video/quicktime",
                    "file_size": 10,
                },
            )
        )
        download = router.get(SECOND_DOWNLOAD_URL).mock(return_value=httpx.Response(200, content=b"x"))

        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        calls_after_the_refusal = len(metadata.calls)
        assert calls_after_the_refusal >= 1
        assert not download.called

        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        # Not one more metadata request across two further passes.
        assert len(metadata.calls) == calls_after_the_refusal

    refusal = await _claim_row(session_maker, "wamid.CLIP-B")
    assert refusal is not None
    assert refusal.refused_at is not None
    assert refusal.chatwoot_message_id is None
    assert refusal.last_reason == "media_unsupported_mime"

    # The settle pass must not chase it either: a refusal is not a POST whose
    # result is unknown, so asking Chatwoot for a message that was never sent
    # would answer "absent" on every pass and keep the row in the queue for
    # ever. Aged first, because that queue ignores an attempt young enough to
    # still be running — without the ageing the refusal is simply too new to be
    # selected and this would prove nothing.
    await _age_every_attempt(session_maker)
    chatwoot_recorder.video_lookups.clear()
    assert await worker.recover_inbound_audio_deliveries() == 0
    assert chatwoot_recorder.video_lookups == []

    # And the webhook has left the candidate list.
    assert await _video_candidates(session_maker) == []


async def _video_candidates(session_maker: Any) -> list[int]:
    """The continuation's own candidate list, asked directly.

    With the bounds the pass itself uses, the minimum age included, so this
    answers the same question the production call does rather than a more
    permissive one.
    """
    now = datetime.now(timezone.utc)
    return await events_with_inbound_video(
        session_maker,
        installation_id=INSTALLATION_ID,
        started_before=now - timedelta(seconds=worker._UNSTARTED_BATCH_MIN_PROCESSING_AGE_SEC),
        received_after=now - timedelta(hours=48),
        limit=worker._AUDIO_DELIVERY_RECOVERY_BATCH,
    )


async def test_a_finished_batch_leaves_the_candidate_list(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """[text, B, C] stopped after B: C is continued, then the batch is done.

    Two further cycles must find nothing, and the webhook must be gone from the
    candidate list — otherwise a finished delivery is re-read until the horizon
    expires.
    """
    provider = _CaptureProvider()
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_SECOND_VIDEO_MESSAGE_ID]
    await _stop_the_cycle_while_fetching(
        session_maker,
        monkeypatch,
        payload=_payload(
            _text_message("Drei Sachen", wamid="wamid.TEXT-1"),
            _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
            _video_message(wamid="wamid.CLIP-C", media_id=THIRD_MEDIA_ID),
        ),
        dedupe_key="wa:text-b-c",
        provider=provider,
        stop_on_media_id=THIRD_MEDIA_ID,
        extra_routes=_third_clip_routes,
    )

    # B landed before the stop; C never started.
    assert await _claim_row(session_maker, "wamid.CLIP-B") is not None
    assert await _claim_row(session_maker, "wamid.CLIP-C") is None
    await _age_every_attempt(session_maker)
    assert await _video_candidates(session_maker) != []

    chatwoot_recorder.attachment_message_ids = [CHATWOOT_THIRD_VIDEO_MESSAGE_ID]
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        _second_clip_routes(router)
        _third_clip_routes(router)
        recovery = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        control_one = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)
        control_two = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

    assert recovery.batch_videos_continued == 1
    assert control_one.batch_videos_continued == 0
    assert control_two.batch_videos_continued == 0

    posted = [value for kind, value in chatwoot_recorder.calls if kind == "attachment"]
    assert posted.count("wamid.CLIP-B") == 1
    assert posted.count("wamid.CLIP-C") == 1
    assert [value for kind, value in chatwoot_recorder.calls if kind == "message"] == ["Drei Sachen"]

    assert await _video_candidates(session_maker) == []


async def test_the_limit_boundary_does_not_strand_the_oldest_batch(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """21 candidates against a pass that takes 20.

    The oldest 20 are continued first and then leave the list, so the newest one
    is reached on the next pass. An earlier clip being proven must not be what
    decides it: candidacy is the payload's unrecorded clip, so the 21st webhook
    keeps its turn.
    """
    await _seed_sender(session_maker)
    assert worker._AUDIO_DELIVERY_RECOVERY_BATCH == 20
    base = datetime.now(timezone.utc) - timedelta(hours=2)

    for index in range(21):
        async with session_maker() as session:
            async with session.begin():
                event = _event(
                    _payload(_video_message(wamid=f"wamid.BULK-{index}")),
                    dedupe_key=f"wa:bulk-{index}",
                )
                event.status = "processing"
                # Ascending age: index 20 is the NEWEST, so it is the one the
                # oldest-first limit leaves for the second pass.
                event.received_at = base + timedelta(minutes=index)
                event.processing_started_at = base + timedelta(minutes=index)
                session.add(event)

    assert len(await _video_candidates(session_maker)) == 20

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        first_pass = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        second_pass = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert first_pass.batch_videos_continued == 20
    assert second_pass.batch_videos_continued == 1

    delivered = {value for kind, value in chatwoot_recorder.calls if kind == "attachment"}
    assert delivered == {f"wamid.BULK-{index}" for index in range(21)}
    assert await _video_candidates(session_maker) == []


async def test_a_refused_route_is_never_fetched_by_the_continuation(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The per-message routing verdict survives into the continuation.

    The refused clip is not fetched and takes no row. The webhook does stay a
    candidate, because SQL cannot see the receipts — but every pass costs one
    read of the event and no Meta request at all.
    """
    await _seed_sender(session_maker)
    async with session_maker() as session:
        async with session.begin():
            event = _event(
                _two_route_payload(
                    _video_message(wamid="wamid.CLIP-ALLOWED"),
                    _video_message(wamid="wamid.CLIP-REFUSED", media_id=SECOND_MEDIA_ID),
                ),
                dedupe_key="wa:continuation-refused-route",
            )
            event.status = "processing"
            event.received_at = datetime.now(timezone.utc) - timedelta(hours=1)
            event.processing_started_at = event.received_at
            session.add(event)
            await session.flush()
            await _write_receipts(session, event, allowed={PHONE_NUMBER_ID})

    chatwoot_recorder.attachment_message_ids = [CHATWOOT_VIDEO_MESSAGE_ID]
    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        allowed_media = _meta_routes(router)
        refused_media = _second_clip_routes(router)
        await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        assert allowed_media.called
        assert not refused_media.called

        before = len(refused_media.calls)
        await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        assert len(refused_media.calls) == before

    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == ["wamid.CLIP-ALLOWED"]
    assert await _claim_row(session_maker, "wamid.CLIP-REFUSED") is None


async def test_an_unknown_post_outcome_is_reconciled_and_never_continued(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The third outcome: a POST that may have landed.

    Such a clip has an unsettled row, so the continuation leaves it alone and
    the reconciliation reads the conversation THAT attempt named, by wamid and
    attachment type. An empty answer does not license a second POST.
    """
    await _seed_sender(session_maker)
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    async with session_maker() as session:
        async with session.begin():
            event = _event(
                _payload(
                    _text_message("Hallo", wamid="wamid.TEXT-1"),
                    _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
                ),
                dedupe_key="wa:unknown-outcome",
            )
            event.status = "processed"
            event.received_at = moment
            event.processing_started_at = moment
            session.add(event)
            await session.flush()
            event_id = int(event.id)
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-B",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        binds_event=False,
    )
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=None,
        conclusive=True,
        reason="absent",
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        second_media = _second_clip_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        # Never fetched: the row says a POST may already have happened.
        assert not second_media.called

    assert stats.batch_videos_continued == 0
    assert chatwoot_recorder.attachments == []
    # Asked about B's own wamid, in the conversation its attempt named.
    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, "wamid.CLIP-B")]

    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.chatwoot_message_id is None
    assert claim_b.refused_at is None


@pytest.mark.parametrize(
    "recorded_state,expected_lookups",
    [
        # An unsettled attempt is the settle pass's business, and it reads the
        # conversation once. The continuation must add nothing to that.
        ("unsettled", 1),
        # A refusal is final: nobody reads Chatwoot about it at all.
        ("refused", 0),
    ],
)
async def test_the_continuation_skips_a_recorded_clip_beside_an_unrecorded_one(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    recorded_state: str,
    expected_lookups: int,
) -> None:
    """A webhook that is a candidate BECAUSE of one clip must not touch another.

    The candidate list only knows that some clip has no row; the per-clip check
    is what keeps the pass off the others. Here C has no row — so the webhook is
    a candidate — while B already has one, either a POST whose result is unknown
    or a final refusal. Only C may be fetched and delivered: repeating B's POST
    is how a lost response becomes a second attachment, and re-fetching a
    refusal is the cost this change exists to remove.

    The number of Chatwoot reads is asserted too, and that is the part only this
    check keeps honest. Handing B to the delivery path anyway would not create a
    second attachment — that path finds B's row itself and reconciles instead of
    posting — but it WOULD spend a page walk of the conversation on a file whose
    answer is already written down.
    """
    await _seed_sender(session_maker)
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    async with session_maker() as session:
        async with session.begin():
            event = _event(
                _payload(
                    _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
                    _video_message(wamid="wamid.CLIP-C", media_id=THIRD_MEDIA_ID),
                ),
                dedupe_key=f"wa:mixed-{recorded_state}",
            )
            event.status = "processed"
            event.received_at = moment
            event.processing_started_at = moment
            session.add(event)
            await session.flush()
            event_id = int(event.id)

    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-B",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        binds_event=True,
        refused_at=moment if recorded_state == "refused" else None,
    )
    assert await _video_candidates(session_maker) != []

    chatwoot_recorder.attachment_message_ids = [CHATWOOT_THIRD_VIDEO_MESSAGE_ID]
    chatwoot_recorder.video_lookup_by_conversation[CHATWOOT_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=None,
        conclusive=True,
        reason="absent",
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        second_media = _second_clip_routes(router)
        third_media = _third_clip_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

        # B is never fetched; C is.
        assert not second_media.called
        assert third_media.called

    assert stats.batch_videos_continued == 1
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == ["wamid.CLIP-C"]

    assert len(chatwoot_recorder.video_lookups) == expected_lookups
    assert all(source_id == "wamid.CLIP-B" for _, source_id in chatwoot_recorder.video_lookups)

    recorded_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert recorded_b is not None
    assert recorded_b.chatwoot_message_id is None
    # And the webhook has drained now that both clips have a row.
    assert await _video_candidates(session_maker) == []


# ---------------------------------------------------------------------------
# An unfinished delivery, and an event that is merely NEXT
# ---------------------------------------------------------------------------


async def _run_the_cycle_from_received(
    session_maker: Any,
    *,
    payload: dict[str, Any],
    dedupe_key: str,
    provider: _CaptureProvider,
    routes: Any = None,
) -> None:
    """One ordinary poll cycle over a webhook that is waiting in ``received``.

    The real ``lock_next_batch`` runs, so the event is stamped and committed
    exactly as production stamps it — which is the whole point: a test that set
    ``processing_started_at`` by hand would prove nothing about the worker.
    """
    await _seed_sender(session_maker)
    await _insert_event(session_maker, dedupe_key=dedupe_key, status="received", payload=payload)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        if routes is not None:
            routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)


async def test_a_webhook_still_waiting_for_its_worker_is_not_continued(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """[text A, clip B quoting A], held in ``received`` for longer than the gap.

    The continuation's minimum age is there to keep it off work that may be
    running right now, and the webhook's own age cannot measure that: a delivery
    can wait in the queue for any length of time before a worker takes it. Acted
    on by its age alone, this event lost its order — B was posted first, because
    the recovery pass delivers video and nothing else, and the text it answered
    followed it. B's quote then had no proven message to resolve against.

    So the recovery pass must leave this event alone and the ordinary handler
    must do all of it: A, then B, each once, in one conversation, with the quote
    resolved against the message A became.
    """
    # A second resolution would answer with a different conversation, so a clip
    # that re-resolved routing instead of adopting A's proven one lands visibly
    # elsewhere.
    chatwoot_recorder.conversation_ids = [PROVEN_CONVERSATION_ID, OTHER_CONVERSATION_ID]
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:still-queued",
        status="received",
        payload=_payload(
            _text_message("Sehen Sie das Video", wamid="wamid.TEXT-Q"),
            _video_message(context_id="wamid.TEXT-Q"),
        ),
        # Older than the continuation's minimum age, and nobody has begun it.
        received_at=datetime.now(timezone.utc) - timedelta(minutes=30),
    )
    assert await _video_candidates(session_maker) == []

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

    assert stats.batch_videos_continued == 0
    assert stats.processed == 1
    # The ordinary handler's order, which is the payload's: the text, then the
    # clip that answered it.
    assert chatwoot_recorder.calls == [
        ("conversation", PROVEN_CONVERSATION_ID),
        ("message", "Sehen Sie das Video"),
        ("attachment", VIDEO_WAMID),
    ]
    assert [posted["conversation_id"] for posted in chatwoot_recorder.attachments] == [PROVEN_CONVERSATION_ID]
    assert chatwoot_recorder.conversation_calls == [(PHONE_E164, None)]

    event = await _event_by_key(session_maker, "wa:still-queued")
    assert event.status == "processed"
    assert event.forwarded_chatwoot_conversation_id == PROVEN_CONVERSATION_ID


async def test_a_worker_busy_past_the_gap_keeps_the_event_it_reserved(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """[text A, clip B quoting A], reserved by a worker still on an earlier row.

    ``lock_next_batch`` moves a WHOLE batch to ``processing`` in one committed
    transaction and then walks it one event at a time. So an event can be
    ``processing``, and its webhook hours old, while nothing of its own has
    begun — and that transaction committed long ago, so there is no row lock to
    collide with either.

    What makes this the defect rather than the previous round's: the reservation
    is MORE than the continuation's gap old, because the worker that holds it is
    still busy with the event before this one. A clock stamped at reservation
    time cannot say anything about this event; only one stamped when a worker
    begins THIS event can. Judged by the reservation, the pass acted on a live
    worker's next row and put B in Chatwoot ahead of the text it answered.

    So the pass must skip it, and the worker that reserved it must then deliver
    A and B itself, in that order and once each.
    """
    # A second resolution would answer with a different conversation, so a clip
    # that re-resolved routing instead of adopting A's proven one lands visibly
    # elsewhere.
    chatwoot_recorder.conversation_ids = [PROVEN_CONVERSATION_ID, OTHER_CONVERSATION_ID]
    await _seed_sender(session_maker)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:reserved-by-a-busy-worker",
        status="received",
        payload=_payload(
            _text_message("Sehen Sie das Video", wamid="wamid.TEXT-Q"),
            _video_message(context_id="wamid.TEXT-Q"),
        ),
        received_at=datetime.now(timezone.utc) - timedelta(hours=3),
    )

    # The real reservation, through the real claim — and then the time the
    # worker spends on the event before this one.
    async with session_maker() as session:
        async with session.begin():
            reserved = await worker.lock_next_batch(session, 10)
            assert [int(event.id) for event in reserved] == [event_id]
    await _age_the_reservation(session_maker, minutes=5)

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        # `batch_size=0`: the live worker holds this event, so the pass may only
        # do its recovery half here.
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        assert not media.called

    assert await _video_candidates(session_maker) == []
    assert stats.batch_videos_continued == 0
    assert chatwoot_recorder.calls == []

    # And now the worker reaches it.
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        await worker.process_one_event(event_id, provider)

    assert chatwoot_recorder.calls == [
        ("conversation", PROVEN_CONVERSATION_ID),
        ("message", "Sehen Sie das Video"),
        ("attachment", VIDEO_WAMID),
    ]
    assert [posted["conversation_id"] for posted in chatwoot_recorder.attachments] == [PROVEN_CONVERSATION_ID]

    event = await _event_by_key(session_maker, "wa:reserved-by-a-busy-worker")
    assert event.status == "processed"


async def test_a_reservation_nobody_ever_began_is_handed_back_to_the_handler(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A worker reserved [first text] and [text A, clip B] and died on the first.

    The second event was never begun: its text was not forwarded, no clip was
    fetched, nothing of it was recorded. Only the reservation committed.

    Delivering B here would be the defect — the clip would arrive without the
    text it answers, and the quote would have no proven message to resolve
    against. Leaving it where it is would be the other half of it: the ordinary
    claim takes only ``received``, and the stale-``processing`` recovery is
    scoped to operator-relay payloads, so this webhook would sit in
    ``processing`` for ever and the customer's message would never arrive at
    all.

    So the reservation is handed back once it is old enough that the worker
    holding it is gone, and the ordinary handler does the whole event: A, then
    B, each exactly once, in one conversation.

    The event the worker died INSIDE is the control: its own processing had
    begun, so it is left where it is rather than handed back, because re-running
    it could repeat a message the customer has already had.
    """
    # Three resolutions are legitimate: the event the worker died on, and the
    # text of the one it never reached. A clip that re-resolved routing instead
    # of adopting the conversation its text proved gets the fourth and lands
    # visibly elsewhere.
    chatwoot_recorder.conversation_ids = [
        PROVEN_CONVERSATION_ID,
        PROVEN_CONVERSATION_ID,
        OTHER_CONVERSATION_ID,
    ]
    chatwoot_recorder.stop_on_message = "Erste Nachricht"
    await _seed_sender(session_maker)
    now = datetime.now(timezone.utc)
    await _insert_event(
        session_maker,
        dedupe_key="wa:died-on-the-first-event",
        status="received",
        payload=_payload(_text_message("Erste Nachricht", wamid="wamid.TEXT-FIRST")),
        received_at=now - timedelta(hours=3),
    )
    await _insert_event(
        session_maker,
        dedupe_key="wa:never-begun",
        status="received",
        payload=_payload(
            _text_message("Sehen Sie das Video", wamid="wamid.TEXT-Q"),
            _video_message(context_id="wamid.TEXT-Q"),
        ),
        received_at=now - timedelta(hours=2),
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        with pytest.raises(asyncio.CancelledError):
            await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)
        assert not media.called

    # The shape the stop leaves: reserved, with nothing of its own begun.
    never_begun = await _event_by_key(session_maker, "wa:never-begun")
    assert never_begun.status == "processing"
    assert never_begun.processing_started_at is None
    assert await _video_candidates(session_maker) == []
    # Nothing of either event landed; the stop happened inside the first one's
    # own message, after its conversation had been resolved.
    assert [kind for kind, _ in chatwoot_recorder.calls] == ["conversation"]
    calls_before = list(chatwoot_recorder.calls)

    # The restart, and the time it takes.
    chatwoot_recorder.stop_on_message = None
    await _age_the_reservation(session_maker, minutes=30)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=True)

    # Not by the continuation: by the handler, in the payload's own order.
    assert stats.batch_videos_continued == 0
    assert chatwoot_recorder.calls[len(calls_before) :] == [
        ("conversation", PROVEN_CONVERSATION_ID),
        ("message", "Sehen Sie das Video"),
        ("attachment", VIDEO_WAMID),
    ]
    assert [posted["conversation_id"] for posted in chatwoot_recorder.attachments] == [PROVEN_CONVERSATION_ID]

    recovered = await _event_by_key(session_maker, "wa:never-begun")
    assert recovered.status == "processed"
    assert recovered.forwarded_chatwoot_conversation_id == PROVEN_CONVERSATION_ID

    # And the event the worker DIED INSIDE is not re-run: its own processing had
    # begun, so re-claiming it could repeat a message or an acknowledgement the
    # customer has already had. The continuation finishes files, not webhooks.
    died_inside = await _event_by_key(session_maker, "wa:died-on-the-first-event")
    assert died_inside.status == "processing"
    assert died_inside.processing_started_at is not None
    assert [value for kind, value in chatwoot_recorder.calls if kind == "message"] == ["Sehen Sie das Video"]


async def test_a_handed_back_reservation_is_processed_by_exactly_one_worker(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Two worker runs hold the same event: [STOP, clip B], handed back and re-claimed.

    Handing a reservation back means the worker that died is not the only one
    that may believe it owns the event — a live worker walking a long batch
    holds no lock on the rows it has not reached, so it can arrive after the
    hand-back with the id still in its list.

    Whoever BEGINS the event does the work; the other must find nothing to do.
    Without that, the customer's STOP is answered a second time — the clip would
    not be posted twice, because its claim is final, which is exactly why the
    claim cannot be what guards this.
    """
    await _seed_sender(session_maker)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:two-workers",
        status="received",
        payload=_payload(
            _text_message("STOP", wamid="wamid.STOP-1"),
            _video_message(),
        ),
        received_at=datetime.now(timezone.utc) - timedelta(hours=1),
    )

    # The run that died, and the time that makes its reservation stale.
    async with session_maker() as session:
        async with session.begin():
            assert [int(event.id) for event in await worker.lock_next_batch(session, 10)] == [event_id]
    await _age_the_reservation(session_maker, minutes=30)

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        # The run that takes it back, and does the whole webhook.
        stats = await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)

    assert stats.processed == 1
    posted = list(chatwoot_recorder.calls)
    # A command is answered over WhatsApp, not mirrored into Chatwoot; the clip
    # that arrived with it is.
    assert [kind for kind, _ in posted] == ["conversation", "attachment"]
    assert len(provider.sent) == 1

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        # And now the first run reaches the event it still thinks is its own.
        await worker.process_one_event(event_id, provider)
        assert not media.called

    assert chatwoot_recorder.calls == posted
    assert len(provider.sent) == 1
    event = await _event_by_key(session_maker, "wa:two-workers")
    assert event.status == "processed"


async def test_a_webhook_completed_before_this_feature_is_never_raised(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A delivery that was finished before inbound video existed at all.

    Its payload carries a clip and nothing was ever recorded for it, because
    back then the worker had no video branch to record anything with. That is
    indistinguishable, from the payload alone, from a clip a stopped worker left
    behind — and the difference matters: posting a months-old file into a
    conversation is an operator's decision, not a background pass's.

    ``processing_started_at`` is what separates them, and NULL is what every
    event stored before the column existed says. Zero POSTs, and no Meta request
    either.
    """
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:before-the-feature",
        status="processed",
        payload=_payload(_video_message()),
        received_at=datetime.now(timezone.utc) - timedelta(hours=5),
        processing_started_at=None,
    )

    assert await _video_candidates(session_maker) == []
    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        assert not media.called

    assert stats.batch_videos_continued == 0
    assert chatwoot_recorder.attachments == []
    assert await _claim_row(session_maker, VIDEO_WAMID) is None


# ---------------------------------------------------------------------------
# A continued PRIMARY clip finishes its event
# ---------------------------------------------------------------------------


async def test_a_transient_meta_failure_on_the_primary_clip_still_finishes_the_event(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Meta answers 503, then answers properly on the next pass.

    The clip is the message the event row represents, so when it finally lands
    the row has to say so completely — wamid, both Chatwoot ids, ``processed``
    and a ``processed_at``. Writing only the pair left the event reporting a
    failure that no longer existed, with no wamid for the next reply to resolve
    against.

    Exactly one POST across both passes.
    """
    provider = _CaptureProvider()
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:primary-503",
        status="received",
        payload=_payload(_video_message()),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        failing = router.get(MEDIA_METADATA_URL).mock(return_value=httpx.Response(503, text="try later"))
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)
        assert failing.called

    failed = await _event_by_key(session_maker, "wa:primary-503")
    assert failed.status == "failed"
    assert failed.chatwoot_message_id is None
    assert chatwoot_recorder.attachments == []
    # A moment leaves no row, which is what keeps the clip on the list.
    assert await _claim_row(session_maker, VIDEO_WAMID) is None

    await _age_every_attempt(session_maker)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert stats.batch_videos_continued == 1
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]

    event = await _event_by_key(session_maker, "wa:primary-503")
    assert event.status == "processed"
    assert event.processed_at is not None
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.whatsapp_message_id == VIDEO_WAMID
    assert event.error is None


async def test_a_stop_before_the_primary_clips_first_attempt_finishes_the_event(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The other way in: a real stop while the event's own clip was fetched.

    The event transaction rolls back, so the row keeps ``processing`` with no
    error and no ids at all. The continuation delivers the clip and must leave
    the row complete — otherwise nothing ever takes that event out of
    ``processing``: the stale-``processing`` recovery is scoped to operator
    relay payloads and will not look at it.
    """
    provider = _CaptureProvider()
    await _stop_the_cycle_while_fetching(
        session_maker,
        monkeypatch,
        payload=_payload(_video_message()),
        dedupe_key="wa:primary-stopped",
        provider=provider,
        stop_on_media_id=MEDIA_ID,
    )

    stopped = await _event_by_key(session_maker, "wa:primary-stopped")
    assert stopped.status == "processing"
    assert stopped.processed_at is None
    assert stopped.chatwoot_message_id is None
    assert await _claim_row(session_maker, VIDEO_WAMID) is None

    await _age_every_attempt(session_maker)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        control = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert (stats.batch_videos_continued, control.batch_videos_continued) == (1, 0)
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]

    event = await _event_by_key(session_maker, "wa:primary-stopped")
    assert event.status == "processed"
    assert event.processed_at is not None
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.whatsapp_message_id == VIDEO_WAMID
    assert event.error is None


async def test_a_failure_of_another_operation_survives_both_attempts_at_the_clip(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The webhook's status half failed; its clip is then tried twice: 503, 200.

    A proven file says nothing about the operation that failed, so completing
    the event would report a problem as solved and lose the only record of it.
    The ids are recorded — they are true — and the verdict is not touched.

    The attempt that FAILS is the half this pins down. The delivery path stamps
    its own reason on the event as it fails, and a continuation pass that
    committed that reason overwrote the one the operation that really failed had
    left: after a 503 and then a 200, the event reported a video failure that
    had since succeeded, and the locked voucher header nobody had looked at was
    gone from the record.
    """
    status_error = "whatsapp status update failed: voucher batch header locked"
    real_statuses = worker.apply_delivery_statuses

    async def failing_statuses(session_maker_arg: Any, *, event_id: int) -> str:
        return status_error

    monkeypatch.setattr(worker, "apply_delivery_statuses", failing_statuses)
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:foreign-failure",
        status="received",
        payload=_payload(_video_message()),
        received_at=datetime.now(timezone.utc) - timedelta(hours=1),
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)
        # The status half failed in its own transaction, so the inbound half was
        # skipped: the clip was never even fetched.
        assert not media.called

    monkeypatch.setattr(worker, "apply_delivery_statuses", real_statuses)
    failed = await _event_by_key(session_maker, "wa:foreign-failure")
    assert failed.status == "failed"
    assert failed.error == status_error
    assert await _claim_row(session_maker, VIDEO_WAMID) is None

    await _age_every_attempt(session_maker)

    # Attempt one: Meta is not handing the file over yet.
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        unavailable = router.get(MEDIA_METADATA_URL).mock(return_value=httpx.Response(503, text="try later"))
        first = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        assert unavailable.called

    assert first.batch_videos_continued == 0
    assert chatwoot_recorder.attachments == []
    after_the_failed_attempt = await _event_by_key(session_maker, "wa:foreign-failure")
    assert after_the_failed_attempt.error == status_error
    assert after_the_failed_attempt.status == "failed"

    # Attempt two: the file arrives.
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        second = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert second.batch_videos_continued == 1
    event = await _event_by_key(session_maker, "wa:foreign-failure")
    assert event.error == status_error
    assert event.status == "failed"
    # And the delivery that did happen is on the row.
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID
    assert event.whatsapp_message_id == VIDEO_WAMID

    # And one more pass changes nothing and posts nothing.
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        control = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert control.batch_videos_continued == 0
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]
    settled = await _event_by_key(session_maker, "wa:foreign-failure")
    assert settled.error == status_error
    assert settled.status == "failed"


async def test_a_corrected_inbox_map_lets_the_proven_clip_finish_its_event(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The inbox map was wrong, the operator corrected it, the clip lands.

    The refusal that stopped this delivery is the reason this delivery did not
    happen — not an unrelated operation's failure — so the proof of the same
    file is what answers it. Recorded under the generic routing prefix it looked
    foreign, and the event stayed ``failed``, reporting a map that was no longer
    wrong and carrying no wamid for the next reply to resolve against.

    One POST, and the event ends ``processed`` with the whole truth on it.
    """
    monkeypatch.setattr(settings, "chatwoot_inbox_company_map", "{not-json")
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:bad-inbox-map",
        status="received",
        payload=_payload(_video_message()),
        received_at=datetime.now(timezone.utc) - timedelta(hours=1),
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)
        # Routing is resolved before any media is read, so the file was not
        # fetched for a delivery that had nowhere to go.
        assert not media.called

    refused = await _event_by_key(session_maker, "wa:bad-inbox-map")
    assert refused.status == "failed"
    assert refused.error == "inbound video failed: invalid_inbox_company_map"
    assert chatwoot_recorder.attachments == []
    assert await _claim_row(session_maker, VIDEO_WAMID) is None

    # The operator corrects the map, and the worker comes back.
    monkeypatch.setattr(settings, "chatwoot_inbox_company_map", "{}")
    await _age_every_attempt(session_maker)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert stats.batch_videos_continued == 1
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]

    event = await _event_by_key(session_maker, "wa:bad-inbox-map")
    assert event.status == "processed"
    assert event.processed_at is not None
    assert event.error is None
    assert event.whatsapp_message_id == VIDEO_WAMID
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID

    # The final state survives another pass, and it costs no second POST.
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        control = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert control.batch_videos_continued == 0
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]
    assert (await _event_by_key(session_maker, "wa:bad-inbox-map")).status == "processed"


async def test_continuing_an_extra_clip_leaves_the_primary_messages_result_alone(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """[clip A, clip B]: A is proven and recorded, B is continued now.

    B is not the message this row represents, so none of what it does may reach
    the row — not the ids, not the status, not ``processed_at``. The negative
    control for the completion above.
    """
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    await _seed_sender(session_maker)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:extra-clip-only",
        status="processed",
        whatsapp_message_id="wamid.CLIP-A",
        payload=_payload(
            _video_message(wamid="wamid.CLIP-A"),
            _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
        ),
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        forwarded_chatwoot_conversation_id=CHATWOOT_CONVERSATION_ID,
        received_at=moment,
        processing_started_at=moment,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-A",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )
    before = await _event_by_key(session_maker, "wa:extra-clip-only")
    processed_at_before = before.processed_at

    chatwoot_recorder.attachment_message_ids = [CHATWOOT_SECOND_VIDEO_MESSAGE_ID]
    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        first_media = _meta_routes(router)
        _second_clip_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        # A is proven, so it is not fetched again.
        assert not first_media.called

    assert stats.batch_videos_continued == 1
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == ["wamid.CLIP-B"]

    event = await _event_by_key(session_maker, "wa:extra-clip-only")
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.whatsapp_message_id == "wamid.CLIP-A"
    assert event.processed_at == processed_at_before
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.binds_event is False


# ---------------------------------------------------------------------------
# Fairness: a candidate that can never be fetched must not hold the page
# ---------------------------------------------------------------------------

BLOCKED_MEDIA_ID = "MEDIA-BLOCKED"
BLOCKED_METADATA_URL = f"{GRAPH_URL}/{API_VERSION}/{BLOCKED_MEDIA_ID}"


async def _seed_blocked_candidates(
    session_maker: Any,
    *,
    count: int,
    base: datetime,
    route: str,
    refuse_the_route: bool,
    newer: bool,
) -> None:
    """``count`` candidates whose clip this pass can never deliver.

    They all name one media id on purpose: whether their files would be fetched
    is what each test asserts, and a single mocked route makes that unambiguous.

    ``newer`` places them after the deliverable candidate in arrival order, or
    before it. Both halves matter, because each is the half one fixed sort order
    gets right and the other wrong: taken newest first, a page of these starves
    an older clip; taken oldest first, a page of them starves a newer one. Only
    a queue that remembers what it has already examined survives both.
    """
    for index in range(count):
        async with session_maker() as session:
            async with session.begin():
                event = _event(
                    _payload(
                        _video_message(wamid=f"wamid.BLOCKED-{index}", media_id=BLOCKED_MEDIA_ID),
                        phone_number_id=route,
                    ),
                    dedupe_key=f"wa:blocked-{index}",
                )
                event.status = "processing"
                offset = timedelta(minutes=index + 1)
                event.received_at = base + offset if newer else base - offset
                event.processing_started_at = event.received_at
                session.add(event)
                await session.flush()
                if refuse_the_route:
                    await _write_receipts(session, event, allowed={PHONE_NUMBER_ID})


async def _seed_the_deliverable_candidate(session_maker: Any, *, base: datetime) -> int:
    async with session_maker() as session:
        async with session.begin():
            event = _event(_payload(_video_message()), dedupe_key="wa:deliverable")
            event.status = "processing"
            event.received_at = base
            event.processing_started_at = base
            session.add(event)
            await session.flush()
            return int(event.id)


async def _passes_until_the_clip_is_delivered(
    provider: _CaptureProvider,
    *,
    blocked_route: httpx.Response,
    passes: int = 2,
) -> tuple[int, bool, bool]:
    """Run ``passes`` recovery passes. Returns (clips delivered, allowed asked, blocked asked).

    Two is the claim being made: a full page of candidates this pass can never
    finish may delay a deliverable clip by one pass, never past its window — the
    recovery horizon is measured in days.
    """
    delivered = 0
    allowed_called = False
    blocked_called = False
    for _ in range(passes):
        async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
            allowed_media = _meta_routes(router)
            blocked_media = router.get(BLOCKED_METADATA_URL).mock(return_value=blocked_route)
            stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
            delivered += stats.batch_videos_continued
            allowed_called = allowed_called or allowed_media.called
            blocked_called = blocked_called or blocked_media.called
    return delivered, allowed_called, blocked_called


@pytest.mark.parametrize("blocked_are_newer", [True, False])
async def test_a_deliverable_clip_is_not_starved_by_a_page_of_refused_routes(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    blocked_are_newer: bool,
) -> None:
    """20 webhooks whose clip the ingress refused, and one that can be delivered.

    A refused route is invisible to SQL — the verdict lives in the receipts — so
    those 20 stay candidates for as long as the horizon allows, and no pass will
    ever fetch anything for them. A page is 20, so with any fixed order they
    fill it: newest first starves an older clip, oldest first starves a newer
    one, and a larger page only moves the number at which that happens, because
    the 20 never leave.

    What fixes it is the queue remembering which candidates a pass has already
    examined, so the ones it has not reach the front of the next page. The
    deliverable clip is then one pass away at worst, and its window is days.
    """
    await _seed_sender(session_maker)
    base = datetime.now(timezone.utc) - timedelta(hours=2)
    await _seed_blocked_candidates(
        session_maker,
        count=20,
        base=base,
        route=FOREIGN_PHONE_NUMBER_ID,
        refuse_the_route=True,
        newer=blocked_are_newer,
    )
    deliverable_id = await _seed_the_deliverable_candidate(session_maker, base=base)
    assert len(await _video_candidates(session_maker)) == worker._AUDIO_DELIVERY_RECOVERY_BATCH

    provider = _CaptureProvider()
    delivered, allowed_called, blocked_called = await _passes_until_the_clip_is_delivered(
        provider,
        blocked_route=httpx.Response(200, json={}),
    )

    assert allowed_called
    # Not one Meta request for a clip the ingress refused.
    assert not blocked_called
    assert delivered == 1
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]
    for index in range(20):
        assert await _claim_row(session_maker, f"wamid.BLOCKED-{index}") is None
    assert deliverable_id not in await _video_candidates(session_maker)


@pytest.mark.parametrize("blocked_are_newer", [True, False])
async def test_a_deliverable_clip_is_not_starved_by_a_page_of_unavailable_files(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    blocked_are_newer: bool,
) -> None:
    """The same shape, with 20 files Meta is temporarily refusing to hand over.

    These are allowed and really are tried, and a 503 deliberately leaves no row
    so they stay on the list — which is exactly why they could hold the front of
    a page for ever. The deliverable clip still gets its turn, and the 20 keep
    their claim to one: a moment is not an outcome.
    """
    await _seed_sender(session_maker)
    base = datetime.now(timezone.utc) - timedelta(hours=2)
    await _seed_blocked_candidates(
        session_maker,
        count=20,
        base=base,
        route=PHONE_NUMBER_ID,
        refuse_the_route=False,
        newer=blocked_are_newer,
    )
    deliverable_id = await _seed_the_deliverable_candidate(session_maker, base=base)
    assert len(await _video_candidates(session_maker)) == worker._AUDIO_DELIVERY_RECOVERY_BATCH

    provider = _CaptureProvider()
    delivered, allowed_called, blocked_called = await _passes_until_the_clip_is_delivered(
        provider,
        blocked_route=httpx.Response(503, text="try later"),
    )

    assert allowed_called
    assert blocked_called
    assert delivered == 1
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]
    # A moment is not an outcome: every one of them is still to be tried.
    for index in range(20):
        assert await _claim_row(session_maker, f"wamid.BLOCKED-{index}") is None
    assert deliverable_id not in await _video_candidates(session_maker)


# ---------------------------------------------------------------------------
# A receiving side that refuses the FILE, not the moment
# ---------------------------------------------------------------------------


async def _post_the_clip_and_catch(chatwoot_client, response: httpx.Response) -> ChatwootAttachmentError:
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.post(_messages_url()).mock(return_value=response)
        with pytest.raises(ChatwootAttachmentError) as raised:
            await chatwoot_client.send_incoming_attachment(
                CHATWOOT_CONVERSATION_ID,
                attachment=MP4_BYTES,
                filename="wa-video-MEDIA-9911.mp4",
                mime_type=MP4_MIME,
                source_id=VIDEO_WAMID,
            )
    return raised.value


async def test_a_413_is_a_refusal_of_the_file_itself(chatwoot_client) -> None:
    """Chatwoot read the whole upload and said it is too large.

    This project's own inbound ceiling does not decide it: the receiving side's
    attachment limit can be lower, and only it knows. Nothing was created, and
    the same bytes will be refused identically for ever — so the answer is final
    and the caller may write it down instead of repeating the download and the
    upload on every pass.
    """
    error = await _post_the_clip_and_catch(chatwoot_client, httpx.Response(413, text="Payload Too Large"))

    assert error.reason == "http_413"
    assert error.outcome_unknown is False
    assert error.final_refusal is True


async def test_a_413_that_names_a_time_to_come_back_is_temporary(chatwoot_client) -> None:
    """``Retry-After`` is the server saying so in as many words.

    HTTP allows a 413 to be temporary, and a server that names a time has told
    us which kind this is. The header's value is not parsed: the retry schedule
    belongs to the recovery pass, and all that is read here is that one was
    sent.
    """
    error = await _post_the_clip_and_catch(
        chatwoot_client,
        httpx.Response(413, text="later", headers={"Retry-After": "120"}),
    )

    assert error.reason == "http_413"
    assert error.outcome_unknown is False
    assert error.final_refusal is False


@pytest.mark.parametrize(
    "response,outcome_unknown",
    [
        # A rate limit is the clearest temporary refusal there is.
        (httpx.Response(429, text="slow down"), False),
        # Auth and routing look permanent and are not: a token, a scope or a
        # conversation that is wrong today can be right after a fix, and
        # writing those down as final would drop a customer's file over a
        # misconfiguration.
        (httpx.Response(401, text="no"), False),
        (httpx.Response(403, text="no"), False),
        (httpx.Response(404, text="gone"), False),
        # Chatwoot answers 422 when a callback raises AFTER the message and the
        # attachment were committed, so the outcome is genuinely unknown and
        # nothing about it is a refusal.
        (httpx.Response(422, json={"error": "nope"}), True),
        (httpx.Response(500, text="boom"), True),
        (httpx.Response(503, text="later"), True),
    ],
)
async def test_every_other_failed_post_keeps_its_existing_meaning(
    chatwoot_client,
    response: httpx.Response,
    outcome_unknown: bool,
) -> None:
    """Only 413 was added; the sensitivity check for that narrowness."""
    error = await _post_the_clip_and_catch(chatwoot_client, response)

    assert error.outcome_unknown is outcome_unknown
    assert error.final_refusal is False


async def test_a_file_chatwoot_refuses_is_never_fetched_or_uploaded_again(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """One ordinary cycle, then two recovery passes: one download, one POST.

    Releasing the claim was right for a rate limit and wrong for this: the file
    was fetched from Meta in full and uploaded in full on every single pass, to
    be refused for the same reason each time. Recorded on the claim instead, the
    answer is read before anything is fetched.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError(
        "http_413",
        outcome_unknown=False,
        final_refusal=True,
    )
    provider = _CaptureProvider()
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:chatwoot-refused",
        status="received",
        payload=_payload(_video_message()),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)
        downloads = len(media.calls)
        assert downloads == 1

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.created == []
    failed = await _event_by_key(session_maker, "wa:chatwoot-refused")
    assert failed.status == "failed"
    assert failed.error == (
        f"inbound video failed: attachment_refused:http_413 conversation_id={CHATWOOT_CONVERSATION_ID}"
    )

    refusal = await _claim_row(session_maker, VIDEO_WAMID)
    assert refusal is not None
    assert refusal.refused_at is not None
    assert refusal.chatwoot_message_id is None
    assert refusal.last_reason == "attachment_refused:http_413"

    await _age_every_attempt(session_maker)
    chatwoot_recorder.video_lookups.clear()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        first = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        second = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        # Not one more byte asked of Meta.
        assert not media.called

    assert (first.batch_videos_continued, second.batch_videos_continued) == (0, 0)
    assert (first.audio_deliveries_settled, second.audio_deliveries_settled) == (0, 0)
    # No second POST, and no page walk looking for a message nobody ever sent.
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.video_lookups == []
    assert await _video_candidates(session_maker) == []


async def test_a_recording_chatwoot_refuses_is_delivered_once_it_can_take_it(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A voice note refused with 413, then the same wamid in another webhook.

    The audio path shipped with this behaviour and keeps it: the refusal
    releases the claim, so when the receiving side can take the file — an
    operator raising Chatwoot's attachment limit is exactly how that happens —
    the next envelope of the same message delivers it. Writing the refusal onto
    the claim, which is right for a clip, would have made the recording
    undeliverable for good and the operator's fix pointless.

    One POST per envelope, and the second one lands.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError(
        "http_413",
        outcome_unknown=False,
        final_refusal=True,
    )
    chatwoot_recorder.attachment_message_ids = [CHATWOOT_AUDIO_MESSAGE_ID]
    provider = _CaptureProvider()
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:voice-refused",
        status="received",
        payload=_payload(_voice_message(wamid="wamid.VOICE-1")),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _audio_clip_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)

    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.created == []
    refused = await _event_by_key(session_maker, "wa:voice-refused")
    assert refused.status == "failed"
    assert refused.error == (
        f"inbound audio failed: attachment_not_created:http_413 conversation_id={CHATWOOT_CONVERSATION_ID}"
    )
    # Released, not written down: nothing here says this file may never be sent.
    assert await _claim_row(session_maker, "wamid.VOICE-1") is None

    # Chatwoot can take it now, and Meta redelivers the same message.
    chatwoot_recorder.attachment_error = None
    await _insert_event(
        session_maker,
        dedupe_key="wa:voice-redelivered",
        status="received",
        payload=_payload(_voice_message(wamid="wamid.VOICE-1")),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _audio_clip_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)

    assert len(chatwoot_recorder.attachments) == 2
    assert chatwoot_recorder.created == [CHATWOOT_AUDIO_MESSAGE_ID]
    delivered = await _event_by_key(session_maker, "wa:voice-redelivered")
    assert delivered.status == "processed"
    assert delivered.error is None
    assert delivered.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert delivered.forwarded_chatwoot_conversation_id == CHATWOOT_CONVERSATION_ID

    settled = await _claim_row(session_maker, "wamid.VOICE-1")
    assert settled is not None
    assert settled.media_kind == MEDIA_KIND_AUDIO
    assert settled.chatwoot_message_id == CHATWOOT_AUDIO_MESSAGE_ID
    assert settled.refused_at is None


async def test_a_temporary_refusal_of_the_upload_is_still_retried(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The negative control: the same status, answered as temporary.

    The claim is rolled back, the webhook stays a candidate and the next pass
    delivers the clip — which is what must not be lost in making the permanent
    case permanent.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError(
        "http_413",
        outcome_unknown=False,
        final_refusal=False,
    )
    provider = _CaptureProvider()
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:chatwoot-busy",
        status="received",
        payload=_payload(_video_message()),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)

    assert await _claim_row(session_maker, VIDEO_WAMID) is None

    chatwoot_recorder.attachment_error = None
    await _age_every_attempt(session_maker)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert stats.batch_videos_continued == 1
    assert chatwoot_recorder.created == [CHATWOOT_VIDEO_MESSAGE_ID]
    settled = await _claim_row(session_maker, VIDEO_WAMID)
    assert settled is not None
    assert settled.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert settled.refused_at is None


# ---------------------------------------------------------------------------
# A recorded refusal, met again by an ordinary delivery
# ---------------------------------------------------------------------------

REFUSED_CONVERSATION_ID = CHATWOOT_CONVERSATION_ID + 404


@pytest.mark.parametrize("original_reason", ["media_unsupported_mime", "media_too_large"])
async def test_a_redelivery_of_a_refused_file_costs_nothing(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    original_reason: str,
) -> None:
    """One wamid, two webhook envelopes, and the file was already refused.

    Meta redelivers a webhook when the acknowledgement is lost, so the same
    wamid arrives again as a new event. A refusal row says the answer for this
    file is written down, and reading it is the first thing the delivery path
    does — before routing, before any media and before any page walk. So the
    redelivery costs nothing at all: no download, no history read, no POST.

    Reconciling instead would be worse than wasteful. No POST was ever made, so
    the conversation answers "absent" every time — the one answer that must
    never be read as permission to send.

    The reason reported is the ORIGINAL one, not a fresh verdict: a redelivery
    arriving after the supported set or the ceiling changed must still say why
    this file was refused when it was refused.
    """
    refused_at = datetime.now(timezone.utc) - timedelta(hours=1)
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=REFUSED_CONVERSATION_ID,
        attempt_started_at=refused_at,
        refused_at=refused_at,
    )
    async with session_maker() as session:
        async with session.begin():
            await session.execute(
                sa_text(
                    "UPDATE whatsapp_inbound_audio_deliveries SET last_reason = :reason "
                    "WHERE provider_message_id = :wamid"
                ),
                {"reason": original_reason, "wamid": VIDEO_WAMID},
            )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(_video_message()),
            dedupe_key="wa:refused-redelivery",
        )
        assert not media.called

    assert error == (
        f"inbound video failed: recorded_refusal:{original_reason} conversation_id={REFUSED_CONVERSATION_ID}"
    )
    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.video_lookups == []
    assert chatwoot_recorder.audio_lookups == []
    # Routing was never resolved either: the answer came before that.
    assert chatwoot_recorder.conversation_calls == []

    row = await _claim_row(session_maker, VIDEO_WAMID)
    assert row is not None
    assert row.last_reason == original_reason
    assert row.refused_at == refused_at
    assert row.chatwoot_message_id is None


async def test_an_unproven_attempt_is_still_reconciled_where_it_was_attempted(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The negative control: the same row, without the refusal.

    An attempt whose POST outcome nobody proved is the opposite case, and it
    must keep costing exactly one read — of the conversation THAT attempt named,
    never the one routing resolves today. Making a refusal cheap must not make
    this one silent.
    """
    attempted_at = datetime.now(timezone.utc) - timedelta(hours=1)
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=REFUSED_CONVERSATION_ID,
        attempt_started_at=attempted_at,
    )
    chatwoot_recorder.video_lookup_by_conversation[REFUSED_CONVERSATION_ID] = IncomingMediaLookup(
        message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        conclusive=True,
        reason="found",
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(_video_message()),
            dedupe_key="wa:unproven-redelivery",
        )
        assert not media.called

    assert error == ""
    assert chatwoot_recorder.video_lookups == [(REFUSED_CONVERSATION_ID, VIDEO_WAMID)]
    assert chatwoot_recorder.attachments == []

    row = await _claim_row(session_maker, VIDEO_WAMID)
    assert row is not None
    assert row.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert row.refused_at is None


async def test_a_refusal_recorded_while_this_delivery_was_in_flight_is_adopted(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The same answer, learnt through the claim's own conflict read.

    Two envelopes of one wamid can overlap: this one looked for a recorded
    attempt and found none, resolved routing and fetched the file, and by the
    time it went to take the claim the other caller had recorded the refusal. A
    losing caller is the only one that can see this — a granted claim is a row
    it just inserted itself.

    It is NOT an unknown outcome, and that distinction is the fix: nothing was
    posted, so the conversation must not be read and no POST may follow. The
    original reason is what gets reported.
    """
    refused_at = datetime.now(timezone.utc) - timedelta(minutes=5)
    await _insert_claim(
        session_maker,
        provider_message_id=VIDEO_WAMID,
        conversation_id=REFUSED_CONVERSATION_ID,
        attempt_started_at=refused_at,
        refused_at=refused_at,
    )
    async with session_maker() as session:
        async with session.begin():
            await session.execute(
                sa_text(
                    "UPDATE whatsapp_inbound_audio_deliveries SET last_reason = :reason "
                    "WHERE provider_message_id = :wamid"
                ),
                {"reason": "media_too_large", "wamid": VIDEO_WAMID},
            )

    # Exactly the race: the lookup before routing answers "nothing recorded",
    # and the row is there by the time the claim is attempted.
    async def nothing_recorded_yet(*_: Any, **__: Any) -> None:
        return None

    monkeypatch.setattr(worker, "find_audio_delivery", nothing_recorded_yet)

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        error = await _run_handle_event_like_the_worker(
            session_maker,
            _payload(_video_message()),
            dedupe_key="wa:refused-concurrently",
        )
        # It got as far as fetching the file, which is what made the claim the
        # place this is discovered.
        assert media.called

    assert error == (
        f"inbound video failed: concurrent_refusal:media_too_large conversation_id={REFUSED_CONVERSATION_ID}"
    )
    assert chatwoot_recorder.attachments == []
    assert chatwoot_recorder.video_lookups == []

    row = await _claim_row(session_maker, VIDEO_WAMID)
    assert row is not None
    assert row.last_reason == "media_too_large"
    assert row.refused_at == refused_at
    assert row.chatwoot_message_id is None


async def test_an_event_handed_back_to_the_queue_is_waiting_for_the_handler_again(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """``received`` outranks the timestamp of the run that was interrupted.

    A recovery path that hands an event back to the ordinary queue leaves
    ``processing_started_at`` where the interrupted run put it, because that is
    a record of what happened. The event is nonetheless waiting for the ordinary
    handler again, which will deliver its whole payload in order — so the
    continuation must not reach into it, however old that timestamp is.
    """
    begun_at = datetime.now(timezone.utc) - timedelta(hours=2)
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:handed-back",
        status="received",
        payload=_payload(_video_message()),
        received_at=begun_at,
        processing_started_at=begun_at,
    )

    assert await _video_candidates(session_maker) == []
    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert stats.batch_videos_continued == 0
    assert chatwoot_recorder.attachments == []


# ---------------------------------------------------------------------------
# A candidate somebody else is holding, and a pass that must not wait for it
# ---------------------------------------------------------------------------

HELD_WAMID = "wamid.VIDEO-HELD"
HELD_MEDIA_ID = "MEDIA-HELD"
HELD_METADATA_URL = f"{GRAPH_URL}/{API_VERSION}/{HELD_MEDIA_ID}"

# How long a cycle may take while another transaction holds one candidate row.
# Generous by two orders of magnitude for the work itself, and the only value
# that can tell "walked past it" from "waited for it": a lock wait has no
# deadline of its own, so without a deadline here the test hangs instead of
# failing.
_LOCK_PATIENCE_SEC = 5.0


async def _seed_a_begun_candidate(
    session_maker: Any,
    *,
    dedupe_key: str,
    message: dict[str, Any],
    received_at: datetime,
) -> int:
    """One webhook a worker took and left with its clip undelivered."""
    async with session_maker() as session:
        async with session.begin():
            event = _event(_payload(message), dedupe_key=dedupe_key)
            event.status = "processing"
            event.received_at = received_at
            event.processing_claimed_at = received_at
            event.processing_started_at = received_at
            session.add(event)
            await session.flush()
            return int(event.id)


async def test_a_locked_candidate_does_not_stall_the_pass_or_the_queue(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """One candidate row another transaction holds, and a cycle that must not wait.

    The continuation reads each candidate with ``FOR UPDATE SKIP LOCKED``, so a
    webhook a live worker is inside is correctly left alone. Recording that the
    pass examined it took the opposite stance: an ordinary UPDATE of that same
    row queues behind the holder's lock, with no deadline of its own — and it
    does so inside the recovery pass, which ``run_poll_cycle`` runs BEFORE the
    ordinary batch. So one held row stopped every later clip of the pass AND
    every new webhook in the queue for as long as the holder lived, which for a
    worker walking a long batch is minutes.

    Skipping the row and skipping its stamp are the same decision: a row that
    could not even be read was not examined, so nothing is written for it and it
    stays at the front of the next page.
    """
    await _seed_sender(session_maker)
    base = datetime.now(timezone.utc) - timedelta(hours=2)
    held_id = await _seed_a_begun_candidate(
        session_maker,
        dedupe_key="wa:held-by-somebody",
        message=_video_message(wamid=HELD_WAMID, media_id=HELD_MEDIA_ID),
        received_at=base,
    )
    deliverable_id = await _seed_a_begun_candidate(
        session_maker,
        dedupe_key="wa:deliverable-behind-it",
        message=_video_message(),
        received_at=base + timedelta(minutes=5),
    )
    await _insert_event(
        session_maker,
        dedupe_key="wa:ordinary-queue",
        status="received",
        payload=_payload(_text_message("Guten Tag", wamid="wamid.TEXT-ORDINARY")),
        received_at=base + timedelta(minutes=10),
    )
    # The held row is FIRST in the queue, so the pass meets it before anything
    # else: whatever it does there, it does before the rest of the cycle.
    assert await _video_candidates(session_maker) == [held_id, deliverable_id]

    provider = _CaptureProvider()
    async with session_maker() as holder:
        async with holder.begin():
            locked = (
                await holder.execute(select(WhatsAppEvent.id).where(WhatsAppEvent.id == held_id).with_for_update())
            ).scalar_one()
            assert locked == held_id

            async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
                deliverable_media = _meta_routes(router)
                held_media = router.get(HELD_METADATA_URL).mock(return_value=httpx.Response(200, json={}))
                stats = await asyncio.wait_for(
                    worker.run_poll_cycle(provider, batch_size=10, run_recovery=True),
                    timeout=_LOCK_PATIENCE_SEC,
                )
                assert deliverable_media.called
                # Not one byte asked for the clip of a row somebody else holds.
                assert not held_media.called

            # Both halves of the cycle finished while the lock was still held.
            assert stats.batch_videos_continued == 1
            assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == [VIDEO_WAMID]
            assert stats.processed == 1
            ordinary = await _event_by_key(session_maker, "wa:ordinary-queue")
            assert ordinary.status == "processed"

    # The holder is gone. The row it held never had its turn, so it is still
    # waiting for one — and the clip that was delivered has left the list.
    assert await _video_candidates(session_maker) == [held_id]
    held_event = await _event_by_key(session_maker, "wa:held-by-somebody")
    assert held_event.media_recovery_checked_at is None
    assert await _claim_row(session_maker, HELD_WAMID) is None


# ---------------------------------------------------------------------------
# A clip refused for good: the event has to say so
# ---------------------------------------------------------------------------

_FINAL_413 = f"inbound video failed: attachment_refused:http_413 conversation_id={CHATWOOT_CONVERSATION_ID}"


def _permanently_refusing_chatwoot(recorder: _ChatwootRecorder) -> None:
    recorder.attachment_error = ChatwootAttachmentError(
        "http_413",
        outcome_unknown=False,
        final_refusal=True,
    )


async def test_a_clip_refused_for_good_after_a_stop_fails_its_own_event(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """A stop before the first POST, then Chatwoot refuses the file for good.

    The registry row is the last word on the FILE: nothing was created and
    nothing ever will be, so it is never fetched or uploaded again. The EVENT
    was a different matter. The stop left it ``processing`` with no error, and
    the continuation pass restored exactly the error it found — none — and
    walked away. The webhook was then invisible from every side: no clip in
    Chatwoot, no reason on the row, no ``processed_at``, a status that says a
    worker is still inside it, and no place in the candidate list, which had
    legitimately let it go because the clip HAS a row now.

    So a refusal the registry confirmed is written into the event's own result:
    ``failed``, its reason, its ``processed_at`` and the wamid it is about. The
    Chatwoot message id stays empty, because no message was created.
    """
    provider = _CaptureProvider()
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:refused-after-a-stop",
        status="received",
        payload=_payload(_video_message()),
    )

    # The stop: the process is taken down while the file is being fetched, so
    # before the claim and before any POST. A BaseException on purpose — that
    # is what a shutdown raises, and it passes through every handler that
    # isolates ordinary failures, so the event transaction rolls back with
    # nothing recorded.
    def _taken_down(_request: httpx.Request) -> httpx.Response:
        raise asyncio.CancelledError

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        router.get(MEDIA_METADATA_URL).mock(side_effect=_taken_down)
        with pytest.raises(asyncio.CancelledError):
            await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)

    stopped = await _event_by_key(session_maker, "wa:refused-after-a-stop")
    assert stopped.status == "processing"
    assert stopped.error is None
    assert stopped.processing_started_at is not None
    assert chatwoot_recorder.attachments == []
    assert await _claim_row(session_maker, VIDEO_WAMID) is None

    # The restart, and a receiving side that will not take this file.
    await _age_every_attempt(session_maker)
    _permanently_refusing_chatwoot(chatwoot_recorder)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert stats.batch_videos_continued == 0
    assert len(chatwoot_recorder.attachments) == 1
    assert chatwoot_recorder.created == []
    refused_event = await _event_by_key(session_maker, "wa:refused-after-a-stop")
    assert refused_event.status == "failed"
    assert refused_event.error == _FINAL_413
    assert refused_event.processed_at is not None
    assert refused_event.whatsapp_message_id == VIDEO_WAMID
    # Nothing was created, so there is no Chatwoot message to name.
    assert refused_event.chatwoot_message_id in (None, 0)
    refusal = await _claim_row(session_maker, VIDEO_WAMID)
    assert refusal is not None
    assert refusal.refused_at is not None
    assert refusal.chatwoot_message_id is None

    # And it is over: no further download, no further POST, no further change.
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        media = _meta_routes(router)
        again = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        assert not media.called

    assert again.batch_videos_continued == 0
    assert len(chatwoot_recorder.attachments) == 1
    settled = await _event_by_key(session_maker, "wa:refused-after-a-stop")
    assert (settled.status, settled.error) == ("failed", _FINAL_413)


async def test_a_file_meta_withheld_and_chatwoot_then_refused_keeps_the_refusal(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """Meta answers 503, the file arrives later, and Chatwoot refuses it for good.

    The reason the event carried was this clip's own transient failure — a 503
    that is long over — and the final answer about the same file is what an
    operator has to read instead. Two control passes then change nothing: the
    file is neither fetched nor uploaded again, and the reason stays the last
    one that was true.
    """
    provider = _CaptureProvider()
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:withheld-then-refused",
        status="received",
        payload=_payload(_video_message()),
    )

    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        unavailable = router.get(MEDIA_METADATA_URL).mock(return_value=httpx.Response(503, text="try later"))
        await worker.run_poll_cycle(provider, batch_size=10, run_recovery=False)
        assert unavailable.called

    withheld = await _event_by_key(session_maker, "wa:withheld-then-refused")
    assert withheld.status == "failed"
    assert withheld.error == (
        f"inbound video failed: media_metadata_http_503 conversation_id={CHATWOOT_CONVERSATION_ID}"
    )
    assert chatwoot_recorder.attachments == []
    assert await _claim_row(session_maker, VIDEO_WAMID) is None

    await _age_every_attempt(session_maker)
    _permanently_refusing_chatwoot(chatwoot_recorder)
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert stats.batch_videos_continued == 0
    assert len(chatwoot_recorder.attachments) == 1
    refused_event = await _event_by_key(session_maker, "wa:withheld-then-refused")
    assert refused_event.status == "failed"
    assert refused_event.error == _FINAL_413
    assert refused_event.processed_at is not None
    assert refused_event.whatsapp_message_id == VIDEO_WAMID
    assert refused_event.chatwoot_message_id in (None, 0)

    for _ in range(2):
        async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
            media = _meta_routes(router)
            control = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
            assert not media.called
        assert control.batch_videos_continued == 0
        assert len(chatwoot_recorder.attachments) == 1
        still = await _event_by_key(session_maker, "wa:withheld-then-refused")
        assert (still.status, still.error) == ("failed", _FINAL_413)


async def test_an_extra_clip_refused_for_good_leaves_the_primary_result_alone(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """[clip A, clip B]: A is proven, and B is refused for good now.

    B is not the message this row represents, so a refusal of B may not reach
    the row any more than a delivery of B may: the primary message was
    delivered, and the row has to keep saying so. The negative control for the
    completion above.
    """
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    await _seed_sender(session_maker)
    event_id = await _insert_event(
        session_maker,
        dedupe_key="wa:extra-clip-refused",
        status="processed",
        whatsapp_message_id="wamid.CLIP-A",
        payload=_payload(
            _video_message(wamid="wamid.CLIP-A"),
            _video_message(wamid="wamid.CLIP-B", media_id=SECOND_MEDIA_ID),
        ),
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        forwarded_chatwoot_conversation_id=CHATWOOT_CONVERSATION_ID,
        received_at=moment,
        processing_started_at=moment,
    )
    await _insert_claim(
        session_maker,
        provider_message_id="wamid.CLIP-A",
        conversation_id=CHATWOOT_CONVERSATION_ID,
        attempt_started_at=moment,
        whatsapp_event_id=event_id,
        chatwoot_message_id=CHATWOOT_VIDEO_MESSAGE_ID,
        settled_at=moment,
        binds_event=True,
    )
    before = await _event_by_key(session_maker, "wa:extra-clip-refused")
    processed_at_before = before.processed_at

    _permanently_refusing_chatwoot(chatwoot_recorder)
    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        first_media = _meta_routes(router)
        _second_clip_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)
        assert not first_media.called

    assert stats.batch_videos_continued == 0
    assert [value for kind, value in chatwoot_recorder.calls if kind == "attachment"] == ["wamid.CLIP-B"]

    event = await _event_by_key(session_maker, "wa:extra-clip-refused")
    assert event.status == "processed"
    assert event.error is None
    assert event.processed_at == processed_at_before
    assert event.chatwoot_message_id == CHATWOOT_VIDEO_MESSAGE_ID
    assert event.whatsapp_message_id == "wamid.CLIP-A"
    claim_b = await _claim_row(session_maker, "wamid.CLIP-B")
    assert claim_b is not None
    assert claim_b.refused_at is not None
    assert claim_b.binds_event is False


async def test_another_operations_failure_outranks_a_final_refusal_of_the_clip(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The webhook failed on something else; its clip is then refused for good.

    A refusal of this file says nothing about the operation that really failed,
    so that reason and that verdict stay exactly where they are. Writing the
    413 over them would report a problem as a different problem and lose the
    only record of the first one — and completing the event would report it as
    finished.
    """
    foreign_error = "whatsapp status update failed: voucher batch header locked"
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    await _seed_sender(session_maker)
    await _insert_event(
        session_maker,
        dedupe_key="wa:foreign-failure-then-refusal",
        status="failed",
        error=foreign_error,
        payload=_payload(_video_message()),
        received_at=moment,
        processing_started_at=moment,
    )

    _permanently_refusing_chatwoot(chatwoot_recorder)
    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert stats.batch_videos_continued == 0
    assert len(chatwoot_recorder.attachments) == 1
    event = await _event_by_key(session_maker, "wa:foreign-failure-then-refusal")
    assert event.status == "failed"
    assert event.error == foreign_error
    # Not completed: the operation that failed was never finished.
    assert event.processed_at is None
    refusal = await _claim_row(session_maker, VIDEO_WAMID)
    assert refusal is not None
    assert refusal.refused_at is not None


async def test_an_unknown_post_outcome_in_the_pass_is_only_ever_reconciled(
    session_maker: Any,
    inbound_settings: None,
    chatwoot_recorder: _ChatwootRecorder,
) -> None:
    """The pass POSTs and the answer says nothing about what was created.

    An unsettled row is not a refusal: the attachment may be in Chatwoot. Only
    the reconciliation may decide it, and only by reading the conversation that
    attempt named — so the event is left exactly as the pass found it. Closing
    it here would report a file nobody has looked for as finally lost, and the
    row an operator reads would say the clip can never arrive while it may
    already have.
    """
    chatwoot_recorder.attachment_error = ChatwootAttachmentError(
        "http_422",
        outcome_unknown=True,
        final_refusal=False,
    )
    moment = datetime.now(timezone.utc) - timedelta(hours=1)
    await _seed_sender(session_maker)
    await _seed_a_begun_candidate(
        session_maker,
        dedupe_key="wa:unknown-in-the-pass",
        message=_video_message(),
        received_at=moment,
    )

    provider = _CaptureProvider()
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        stats = await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert stats.batch_videos_continued == 0
    assert len(chatwoot_recorder.attachments) == 1
    unknown = await _claim_row(session_maker, VIDEO_WAMID)
    assert unknown is not None
    assert unknown.refused_at is None
    assert unknown.chatwoot_message_id is None
    # Untouched: not failed for good, not finished, no reason invented.
    event = await _event_by_key(session_maker, "wa:unknown-in-the-pass")
    assert event.status == "processing"
    assert event.error is None
    assert event.processed_at is None
    # The attempt itself looked once, in the conversation it had chosen.
    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)]

    # The next pass asks that same conversation again, and sends nothing.
    await _age_every_attempt(session_maker)
    chatwoot_recorder.attachment_error = None
    async with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        _meta_routes(router)
        await worker.run_poll_cycle(provider, batch_size=0, run_recovery=True)

    assert chatwoot_recorder.video_lookups == [(CHATWOOT_CONVERSATION_ID, VIDEO_WAMID)] * 2
    assert len(chatwoot_recorder.attachments) == 1
    # Still the reconciliation's to decide, and still not a refusal: the row
    # says what was looked for and found, and nothing about the file being
    # undeliverable.
    still_unknown = await _claim_row(session_maker, VIDEO_WAMID)
    assert still_unknown is not None
    assert still_unknown.refused_at is None
    assert still_unknown.chatwoot_message_id is None
    assert still_unknown.last_reason == "attachment_outcome_unknown:http_422:absent"
    after = await _event_by_key(session_maker, "wa:unknown-in-the-pass")
    assert (after.status, after.error, after.processed_at) == ("processing", None, None)
