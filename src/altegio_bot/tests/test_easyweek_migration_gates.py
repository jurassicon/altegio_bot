"""PR-11.1: the fence between a plan and the first mutation.

Two things are proven here, and they are the two that matter most:

1. **No path reaches EasyWeek without the whole gate.** Every single missing
   precondition is tested on its own, because a gate that passes when one of six
   conditions is met is not a gate.
2. **The mutation client's uncertain contract.** A timeout is never retried, a
   429 is, and a permanent 4xx is not.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from email.utils import format_datetime

import httpx
import pytest

from altegio_bot.easyweek_client import (
    EasyWeekAuthError,
    EasyWeekPermanentError,
    EasyWeekThrottledError,
)
from altegio_bot.easyweek_migration.branch_identity import BranchIdentityResult
from altegio_bot.easyweek_migration.canary import CanaryVerdict
from altegio_bot.easyweek_migration.customers import CustomerDirectory
from altegio_bot.easyweek_migration.gates import (
    GATE_APPLY_FLAG_MISSING,
    GATE_BRANCH_IDENTITY_UNPROVEN,
    GATE_CANARY_NOTIFICATION_OBSERVED,
    GATE_CANARY_PROOF_MISSING,
    GATE_CAPTURE_DISABLED,
    GATE_CUSTOMER_DIRECTORY_INVALID,
    GATE_CUTOVER_MISSING,
    GATE_DRY_RUN_ID_MISMATCH,
    GATE_DRY_RUN_ID_MISSING,
    GATE_MANIFEST_INVALID,
    GATE_NATIVE_NOTIFICATIONS_UNCONFIRMED,
    GATE_NOTIFICATIONS_ENABLED,
    GATE_PROCESSING_DISABLED,
    GATE_REVIEWS_ENABLED,
    ApplyGateError,
    EffectiveBotSettings,
    evaluate_apply_gate,
    read_effective_settings,
    require_apply_gate,
)
from altegio_bot.easyweek_migration.manifest import (
    KARLSRUHE_COMPANY_ID,
    RASTATT_COMPANY_ID,
    parse_manifest,
)
from altegio_bot.easyweek_migration.write_client import (
    DEFAULT_REQUESTS_PER_MINUTE,
    EasyWeekMigrationWriteClient,
    EasyWeekUncertainMutation,
    RateLimiter,
    build_booking_request,
)
from altegio_bot.settings import settings
from altegio_bot.tests.test_easyweek_migration_planning import manifest_text

DIGEST = "a" * 64
BOOKING_UUID = "99999999-9999-4999-8999-999999999999"


def production_settings(**overrides) -> EffectiveBotSettings:
    """The state the runbook puts production into before a cutover apply."""
    base = {
        "easyweek_enabled": True,
        "easyweek_processing_enabled": True,
        "easyweek_notifications_enabled": False,
        "easyweek_reviews_enabled": False,
        "easyweek_review_send_enabled": False,
        "easyweek_reminders_enabled": False,
        "easyweek_visit_counter_enabled": True,
    }
    base.update(overrides)
    return EffectiveBotSettings(**base)


@pytest.fixture
def manifest():
    return parse_manifest(manifest_text())


@pytest.fixture
def directory():
    return CustomerDirectory(valid=True, by_phone={"+4915112345678": [BOOKING_UUID]})


def proven_branches(manifest) -> BranchIdentityResult:
    """A branch-identity result standing in for a verified runtime registry."""
    return BranchIdentityResult(
        proven=True,
        proven_branches={KARLSRUHE_COMPANY_ID: "karlsruhe", RASTATT_COMPANY_ID: "rastatt"},
    )


def licensing_canary() -> CanaryVerdict:
    return CanaryVerdict(
        licensed=True,
        source_company_id=KARLSRUHE_COMPANY_ID,
        source_record_id=900001,
        target_booking_uuid=BOOKING_UUID,
    )


def gate(*, manifest, directory, effective=None, **overrides):
    kwargs = {
        "apply_requested": True,
        "native_notifications_confirmed": True,
        "cutover_supplied": True,
        "verified_dry_run_id": DIGEST,
        "computed_plan_digest": DIGEST,
        "manifest": manifest,
        "directory": directory,
        "canary_notification_observed": False,
        "effective": effective or production_settings(),
        "branch_identity": proven_branches(manifest),
        "canary_verdict": licensing_canary(),
    }
    kwargs.update(overrides)
    return evaluate_apply_gate(**kwargs)


# ---------------------------------------------------------------------------
# The gate
# ---------------------------------------------------------------------------


def test_the_full_production_state_passes(manifest, directory):
    result = gate(manifest=manifest, directory=directory)
    assert result.passed
    assert result.failures == []
    require_apply_gate(result)  # does not raise


def test_apply_without_the_apply_flag_is_refused(manifest, directory):
    result = gate(manifest=manifest, directory=directory, apply_requested=False)
    assert not result.passed
    assert GATE_APPLY_FLAG_MISSING in result.failures


def test_apply_is_blocked_when_bot_notifications_are_enabled(manifest, directory):
    result = gate(
        manifest=manifest,
        directory=directory,
        effective=production_settings(easyweek_notifications_enabled=True),
    )
    assert not result.passed
    assert GATE_NOTIFICATIONS_ENABLED in result.failures
    with pytest.raises(ApplyGateError):
        require_apply_gate(result)


def test_apply_is_blocked_when_reviews_are_enabled(manifest, directory):
    result = gate(
        manifest=manifest,
        directory=directory,
        effective=production_settings(easyweek_reviews_enabled=True),
    )
    assert not result.passed
    assert GATE_REVIEWS_ENABLED in result.failures


def test_apply_is_blocked_without_the_native_notification_attestation(manifest, directory):
    """The one condition no code can verify — so it must be stated explicitly."""
    result = gate(manifest=manifest, directory=directory, native_notifications_confirmed=False)
    assert not result.passed
    assert GATE_NATIVE_NOTIFICATIONS_UNCONFIRMED in result.failures


def test_processing_and_webhook_capture_must_stay_ON(manifest, directory):
    """Turning capture off would lose the migration's own events forever (§1.3)."""
    no_processing = gate(
        manifest=manifest, directory=directory, effective=production_settings(easyweek_processing_enabled=False)
    )
    no_capture = gate(manifest=manifest, directory=directory, effective=production_settings(easyweek_enabled=False))
    assert GATE_PROCESSING_DISABLED in no_processing.failures
    assert GATE_CAPTURE_DISABLED in no_capture.failures


def test_the_visit_counter_may_stay_on(manifest, directory):
    """It sends nothing; it records a fact EasyWeek already stated."""
    result = gate(
        manifest=manifest, directory=directory, effective=production_settings(easyweek_visit_counter_enabled=True)
    )
    assert result.passed


def test_apply_is_blocked_without_a_verified_dry_run_id(manifest, directory):
    result = gate(manifest=manifest, directory=directory, verified_dry_run_id=None)
    assert GATE_DRY_RUN_ID_MISSING in result.failures


def test_a_plan_that_changed_since_the_review_is_refused(manifest, directory):
    """New or cancelled source bookings move the digest — re-review, do not proceed."""
    result = gate(manifest=manifest, directory=directory, computed_plan_digest="b" * 64)
    assert GATE_DRY_RUN_ID_MISMATCH in result.failures


def test_apply_is_blocked_without_a_cutover(manifest, directory):
    result = gate(manifest=manifest, directory=directory, cutover_supplied=False)
    assert GATE_CUTOVER_MISSING in result.failures


def test_invalid_configuration_stops_apply_before_any_mutation(manifest, directory):
    bad_manifest = parse_manifest("{not json")
    bad_directory = CustomerDirectory(valid=False, reason="customer_directory_empty")
    result = gate(manifest=bad_manifest, directory=bad_directory)
    assert GATE_MANIFEST_INVALID in result.failures
    assert GATE_CUSTOMER_DIRECTORY_INVALID in result.failures


def test_one_unexpected_canary_notification_halts_every_later_apply(manifest, directory):
    result = gate(manifest=manifest, directory=directory, canary_notification_observed=True)
    assert not result.passed
    assert GATE_CANARY_NOTIFICATION_OBSERVED in result.failures


def test_every_failure_is_reported_at_once(manifest, directory):
    """Three problems should cost one run, not three."""
    result = gate(
        manifest=manifest,
        directory=directory,
        apply_requested=False,
        native_notifications_confirmed=False,
        verified_dry_run_id=None,
        effective=production_settings(easyweek_reviews_enabled=True),
    )
    assert {
        GATE_APPLY_FLAG_MISSING,
        GATE_NATIVE_NOTIFICATIONS_UNCONFIRMED,
        GATE_DRY_RUN_ID_MISSING,
        GATE_REVIEWS_ENABLED,
    } <= set(result.failures)


def test_the_gate_records_the_effective_settings_it_judged(manifest, directory):
    result = gate(manifest=manifest, directory=directory)
    assert result.effective_settings["EASYWEEK_NOTIFICATIONS_ENABLED"] is False
    assert result.effective_settings["EASYWEEK_PROCESSING_ENABLED"] is True


def test_effective_settings_are_read_from_the_running_process(monkeypatch):
    monkeypatch.setattr(settings, "easyweek_notifications_enabled", True, raising=False)
    assert read_effective_settings().easyweek_notifications_enabled is True


# ---------------------------------------------------------------------------
# The mutation client
# ---------------------------------------------------------------------------


def make_client(handler, *, max_attempts=2, sleeps=None):
    async def _sleep(delay: float) -> None:
        if sleeps is not None:
            sleeps.append(delay)

    return EasyWeekMigrationWriteClient(
        api_key="test-key",
        workspace_slug="test-slug",
        transport=httpx.MockTransport(handler),
        sleep=_sleep,
        rate_limiter=RateLimiter(requests_per_minute=6000, sleep=_sleep),
        max_attempts=max_attempts,
    )


def booking_body():
    return build_booking_request(
        location_uuid="11111111-1111-4111-8111-111111111111",
        staffer_uuid="33333333-3333-4333-8333-333333333333",
        service_uuid="44444444-4444-4444-8444-444444444444",
        customer_phone="+4915112345678",
        customer_first_name="Testkundin",
        reserved_on_utc_iso="2026-09-10T12:00:00Z",
        comment="altegio-migration:758285:900001",
    )


async def test_a_successful_post_returns_the_created_uuid():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path.endswith("/bookings")
        return httpx.Response(201, json={"uuid": BOOKING_UUID})

    async with make_client(handler) as client:
        created = await client.create_booking(booking_body())
    assert created.booking_uuid == BOOKING_UUID
    assert created.attempts == 1


async def test_a_timeout_after_post_is_uncertain_and_never_retried():
    """The single most important branch: the booking may exist. Do not send again."""
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        raise httpx.ReadTimeout("timed out", request=request)

    async with make_client(handler) as client:
        with pytest.raises(EasyWeekUncertainMutation):
            await client.create_booking(booking_body())
    assert len(calls) == 1


async def test_a_transport_disconnect_is_uncertain_too():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection reset", request=request)

    async with make_client(handler) as client:
        with pytest.raises(EasyWeekUncertainMutation):
            await client.create_booking(booking_body())


async def test_a_2xx_without_a_usable_uuid_is_uncertain_not_success():
    """Something probably exists; we cannot name it, so we cannot claim it."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(201, json={"ok": True})

    async with make_client(handler) as client:
        with pytest.raises(EasyWeekUncertainMutation):
            await client.create_booking(booking_body())


async def test_429_is_retried_with_bounded_backoff():
    statuses = [429, 201]
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        status = statuses.pop(0)
        if status == 201:
            return httpx.Response(201, json={"uuid": BOOKING_UUID})
        return httpx.Response(429, headers={"Retry-After": "1"})

    async with make_client(handler, sleeps=sleeps) as client:
        created = await client.create_booking(booking_body())
    assert created.attempts == 2
    assert any(delay > 0 for delay in sleeps)


async def test_a_5xx_is_uncertain_and_the_post_is_never_repeated():
    """A 5xx does not prove the booking was not created.

    Gateways, proxies and application handlers all return one *after* a write has
    landed, and EasyWeek publishes no idempotency key for POST /bookings. The
    earlier version retried on the reasoning that "the server answered, so it
    declined to act" — which is how a real customer gets two appointments.
    """
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(503)

    async with make_client(handler) as client:
        with pytest.raises(EasyWeekUncertainMutation):
            await client.create_booking(booking_body())
    assert len(calls) == 1


@pytest.mark.parametrize("status", [500, 502, 503, 504, 599])
async def test_every_5xx_is_uncertain_never_retryable(status):
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(status)

    async with make_client(handler) as client:
        with pytest.raises(EasyWeekUncertainMutation):
            await client.create_booking(booking_body())
    assert len(calls) == 1


async def test_a_5xx_that_already_created_the_booking_is_not_duplicated():
    """The exact failure the retry caused: a side effect behind an error status."""
    created: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        # The fake provider creates the booking and THEN fails to say so.
        created.append({"booking": len(created) + 1})
        return httpx.Response(503)

    async with make_client(handler) as client:
        with pytest.raises(EasyWeekUncertainMutation):
            await client.create_booking(booking_body())
    assert len(created) == 1  # one side effect, not two


async def test_a_permanent_4xx_is_never_retried():
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(422, json={"error": "bad"})

    async with make_client(handler) as client:
        with pytest.raises(EasyWeekPermanentError):
            await client.create_booking(booking_body())
    assert len(calls) == 1


async def test_an_auth_failure_is_never_retried():
    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(403)

    async with make_client(handler) as client:
        with pytest.raises(EasyWeekAuthError):
            await client.create_booking(booking_body())
    assert len(calls) == 1


async def test_the_rate_limiter_paces_below_the_easyweek_budget():
    """60/min is the ceiling; the cutover deliberately sits well under it."""
    assert DEFAULT_REQUESTS_PER_MINUTE < 60

    now = [0.0]
    slept: list[float] = []

    async def _sleep(delay: float) -> None:
        slept.append(delay)
        now[0] += delay

    limiter = RateLimiter(requests_per_minute=60, sleep=_sleep, monotonic=lambda: now[0])
    await limiter.acquire()
    await limiter.acquire()
    assert slept and slept[0] == pytest.approx(1.0)


def test_the_request_body_matches_the_documented_contract():
    """Exactly the documented fields, and none of the invented ones.

    The first version guessed six names out of seven and EasyWeek answered 422.
    This pins the published contract so a rename cannot happen by accident again.
    """
    body = booking_body()
    assert set(body) == {
        "location_uuid",
        "service_uuid",
        "reserved_on",
        "customer_phone",
        "customer_first_name",
        "staffer_uuid",
        "booking_comment",
        "timezone",
    }
    assert body["booking_comment"].startswith("altegio-migration:")


@pytest.mark.parametrize("field", ["staff_uuid", "customer_uuid", "start_time", "duration", "services", "comment"])
def test_the_request_body_carries_none_of_the_rejected_fields(field):
    """The exact shape that earned the 422 never goes out again.

    `duration` and `price` are absent for a reason beyond the 422: this endpoint
    does not accept them at all, so the length and the money come from the
    catalogue service. That is what makes the classifier's custom-price and
    custom-duration refusals load-bearing rather than cautious.
    """
    assert field not in booking_body()


def test_the_migration_never_asks_easyweek_to_pick_a_master():
    """`staffer_uuid` is optional to EasyWeek and mandatory to us.

    Omitting it lets the server auto-assign, and a migration that lets somebody
    else choose who serves the customer is not a migration.
    """
    body = booking_body()
    assert body["staffer_uuid"]


def test_the_client_repr_never_carries_the_api_key():
    client = EasyWeekMigrationWriteClient(
        api_key="super-secret-key",
        workspace_slug="slug",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={})),
    )
    assert "super-secret-key" not in repr(client)
    assert "super-secret-key" not in str(client)


# ---------------------------------------------------------------------------
# Branch identity and canary proof (revision 16 blockers 3 and 4)
# ---------------------------------------------------------------------------


def test_apply_is_blocked_when_branch_identity_was_not_proven(manifest, directory):
    """A check that can be skipped is not a check: `None` means unproven."""
    result = gate(manifest=manifest, directory=directory, branch_identity=None)
    assert not result.passed
    assert GATE_BRANCH_IDENTITY_UNPROVEN in result.failures


def test_apply_is_blocked_when_branch_identity_failed(manifest, directory):
    unproven = BranchIdentityResult(proven=False, failures=["target_branch_slug_mismatch"])
    result = gate(manifest=manifest, directory=directory, branch_identity=unproven)
    assert not result.passed
    assert GATE_BRANCH_IDENTITY_UNPROVEN in result.failures


def test_bulk_apply_is_blocked_without_a_canary_proof(manifest, directory):
    result = gate(manifest=manifest, directory=directory, canary_verdict=None)
    assert not result.passed
    assert GATE_CANARY_PROOF_MISSING in result.failures


def test_bulk_apply_is_blocked_by_an_unlicensed_canary_proof(manifest, directory):
    stale = CanaryVerdict(licensed=False, reason="canary_proof_manifest_changed")
    result = gate(manifest=manifest, directory=directory, canary_verdict=stale)
    assert not result.passed
    assert GATE_CANARY_PROOF_MISSING in result.failures


def test_the_canary_run_itself_needs_no_prior_proof(manifest, directory):
    """The one apply that legitimately has none — it is the run that earns it."""
    result = gate(manifest=manifest, directory=directory, canary_verdict=None, require_canary_proof=False)
    assert result.passed


def test_the_gate_records_what_it_proved(manifest, directory):
    result = gate(manifest=manifest, directory=directory)
    assert result.as_safe_dict()["branch_identity"]["proven"] is True
    assert result.as_safe_dict()["canary"]["licensed"] is True


# ---------------------------------------------------------------------------
# §47 review round 3, item 4: a bounded wait on the booking-creation path
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("max_attempts", [1, 3])
async def test_a_day_long_retry_after_neither_sleeps_nor_reposts(max_attempts):
    """``Retry-After: 86400`` on ``POST /bookings``: both answers are wrong.

    Sleeping on it parks the operator's request for a day. Repeating the POST
    before it elapses sends the very request the rate limiter just refused, and a
    booking creation is the one mutation where a needless repeat can double a
    booking. So the attempt ends as a rate-limited retryable failure: nothing was
    created, nothing was waited for, and the caller may come back later.
    """
    posts: list[int] = []
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(1)
        return httpx.Response(429, headers={"Retry-After": "86400"})

    async with make_client(handler, max_attempts=max_attempts, sleeps=sleeps) as client:
        with pytest.raises(EasyWeekThrottledError):
            await client.create_booking(booking_body())

    assert len(posts) == 1, "the POST was repeated inside a delay the server set"
    assert all(delay < 60.0 for delay in sleeps), f"the client slept on a delay it cannot honour: {sleeps}"


@pytest.mark.parametrize("max_attempts", [1, 3])
@pytest.mark.parametrize("header_form", ["seconds", "http-date"])
async def test_a_day_long_retry_after_on_the_cart_path_behaves_the_same(max_attempts, header_form):
    """The second creation path, with the same rule. Two paths, one behaviour."""
    from altegio_bot.tests.test_easyweek_migration_cart import cart_body

    posts: list[int] = []
    sleeps: list[float] = []
    until = datetime.now(timezone.utc) + timedelta(days=1)
    header = "86400" if header_form == "seconds" else format_datetime(until, usegmt=True)

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(1)
        return httpx.Response(429, headers={"Retry-After": header})

    async with make_client(handler, max_attempts=max_attempts, sleeps=sleeps) as client:
        with pytest.raises(EasyWeekThrottledError):
            await client.create_cart_booking(cart_body())

    assert len(posts) == 1
    assert all(delay < 60.0 for delay in sleeps), f"the client slept on a delay it cannot honour: {sleeps}"


async def test_a_short_retry_after_is_still_honoured_on_the_creation_path():
    """The control: a delay this client will wait for is waited in full and retried."""
    posts: list[int] = []
    sleeps: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        posts.append(1)
        if len(posts) == 1:
            return httpx.Response(429, headers={"Retry-After": "4"})
        return httpx.Response(201, json={"uuid": BOOKING_UUID})

    async with make_client(handler, max_attempts=3, sleeps=sleeps) as client:
        created = await client.create_booking(booking_body())

    assert created.booking_uuid == BOOKING_UUID
    assert len(posts) == 2
    # The server's delay, in full. The rate limiter's own pacing may add a
    # sub-second sleep after it, which is not what this asserts.
    assert sleeps[0] == 4.0
