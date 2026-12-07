"""The schema ``4`` live product check proves full coverage, not the number 43.

Why this group exists
---------------------
Preview #48 is the reported case. The server re-proved five recipients and €50,
and then refused to prepare the freeze on the voucher check alone: the product was
fully connected, but the salon's catalogue no longer held the number of services
pinned on 27.09.2026. The voucher is valid against the WHOLE catalogue, so a
bigger catalogue is the product working, not a product somebody edited — and yet
the pin turned it into a refusal that nothing an operator could do would clear.

``GROWN_CATALOGUE`` below is a SYNTHETIC example, picked only because it is larger
than the pin. No observed count from that preview is recorded here, and nothing in
this group depends on the particular number.

What this group proves, on the server path only
-----------------------------------------------
* matching positive counters pass, at the pinned size and at a larger one alike;
* both counters moving between the preparation and the execution of a plan does
  not invalidate that plan;
* incomplete coverage, a malformed answer, a counter that is not a positive exact
  integer, a drifted OTHER required field and a read that failed each still
  refuse;
* an already frozen batch's signed material, the historical contracts and the
  isolated owner test keep exactly the behaviour they had.

The expectations are derived from the contract above, never from what the code
currently answers: every payload below is built from the product contract's own
facts and then mutated by name.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace

import pytest

from altegio_bot.campaigns.easyweek_voucher_production import ledger
from altegio_bot.campaigns.easyweek_voucher_production.authorisation import stage_digest
from altegio_bot.campaigns.easyweek_voucher_production.baseline import (
    ALL_SERVICES_COUNT_MISMATCH,
    PRODUCTION_BASELINE_TEMPLATE_FACTS,
    SERVICE_COUNT_FIELDS,
    live_coverage_is_relational,
    prove_production_baseline,
)
from altegio_bot.campaigns.easyweek_voucher_production.identity import (
    BASELINE_DRIFT,
    STAGE_CREATE,
    STAGE_FREEZE,
    binding_material,
)
from altegio_bot.easyweek_voucher_production_contract import (
    CURRENT_PRODUCTION_CONTRACT,
    GIFT_PRODUCTION_CONTRACT,
    LEGACY_PRODUCTION_CONTRACT,
    NEW_MAILING_SCHEMA_VERSION,
    new_mailing_contract,
)
from altegio_bot.tests import easyweek_voucher_10eur_fixtures as new
from altegio_bot.tests import easyweek_voucher_production_fixtures as old
from altegio_bot.tests.test_easyweek_voucher_production_mailing import _apply, _plan

GIFT = GIFT_PRODUCTION_CONTRACT

# The catalogue size the owner approved on 27.09.2026, and a SYNTHETIC larger one
# standing in for a catalogue that has grown since. 47 is an example chosen only
# because it is bigger than the pin — no count was recorded from preview #48, and
# every case below would read the same with any other larger number. Both sizes
# are a FULL catalogue; neither is a product edit.
APPROVED_CATALOGUE = 43
GROWN_CATALOGUE = 47


def gift_payload(**changes):
    """One live product read for the gift contract, mutated by field name."""
    return new.template_payload(contract=GIFT, **changes)


def live_proof(payload):
    """The product check exactly as the primary schema 4 mailing path runs it."""
    return prove_production_baseline(payload, contract=GIFT, relational_service_coverage=True)


# ---------------------------------------------------------------------------
# The positive control: this path is reachable at all
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("size", [APPROVED_CATALOGUE, GROWN_CATALOGUE, 1, 1000])
def test_matching_positive_counters_prove_the_live_gift_product(size):
    """Full coverage plus two equal positive integers is a proven product."""
    proof = live_proof(gift_payload(services_count=size, all_services_count=size))

    assert proof.proven, proof.mismatched_fields
    assert proof.mismatched_fields == ()
    assert proof.counters == {"vouchers_count": 0, "activated_vouchers_count": 0}


async def test_the_whole_primary_mailing_path_accepts_a_grown_catalogue(
    session_maker, production_configuration, binding_key
):
    """Preview #48, end to end on the server path: five recipients, €50, ready.

    The positive control for the group. Five is the reported size and €50 the
    reported nominal, and the product read carries a catalogue larger than the pin
    — the synthetic ``GROWN_CATALOGUE`` — so a green plan here is the reported
    refusal gone rather than a refusal nobody triggered.
    """
    count = 5
    run_id, _ = await old.seed_production_preview(session_maker, count=count)
    await new.seed_template_and_sender(session_maker)
    reader = new.FakeReader(
        count=count,
        contract=GIFT,
        template=gift_payload(services_count=GROWN_CATALOGUE, all_services_count=GROWN_CATALOGUE),
    )

    plan = await _plan(
        session_maker,
        reader,
        stage=STAGE_FREEZE,
        request=new.production_request(run_id=run_id, contract=GIFT),
        approval=new.approval_for(count, contract=GIFT),
    )

    assert plan.ready, plan.reasons
    assert plan.snapshot["baseline"]["baseline_proven"] is True
    assert plan.snapshot["baseline"]["mismatched_fields"] == []
    assert plan.snapshot["composition"]["composition_proven"] is True
    assert plan.snapshot["composition"]["recipient_count"] == count
    assert plan.snapshot["composition"]["total_exposure_minor"] == count * GIFT.face_value_minor == 5000
    # A ready plan is not a mailing: nothing is frozen by preparing one.
    assert not (await ledger.load_for_preview(session_maker, campaign_run_id=run_id)).exists


# ---------------------------------------------------------------------------
# A catalogue that moves under a prepared plan
# ---------------------------------------------------------------------------


def test_both_counters_moving_leaves_the_live_fingerprint_alone():
    """The fingerprint covers the configuration, not how many services exist.

    This is what makes a plan survive the gap between preparation and execution:
    the authorisation digest is taken over the baseline block, so a fingerprint
    that moved with the catalogue would invalidate a plan nobody edited.
    """
    approved = live_proof(gift_payload(services_count=APPROVED_CATALOGUE, all_services_count=APPROVED_CATALOGUE))
    grown = live_proof(gift_payload(services_count=GROWN_CATALOGUE, all_services_count=GROWN_CATALOGUE))

    assert approved.proven and grown.proven
    assert approved.digest == grown.digest
    assert approved.as_safe_dict() == grown.as_safe_dict()
    # And it is still a fingerprint of something: a field that IS pinned moves it.
    assert live_proof(gift_payload(activate_after=1)).digest != approved.digest


async def test_a_prepared_plan_survives_both_counters_changing(session_maker, production_configuration, binding_key):
    """Prepare at the pinned size, execute against a larger one: same authorisation.

    Rebuilt the way the executor rebuilds it — a fresh live read, then the plan's
    own ``issued_at`` — so the comparison is the one that actually guards a stage.
    """
    count = 2
    run_id, _ = await old.seed_production_preview(session_maker, count=count)
    await new.seed_template_and_sender(session_maker)
    request = new.production_request(run_id=run_id, contract=GIFT)
    approval = new.approval_for(count, contract=GIFT)
    reader = new.FakeReader(
        count=count,
        contract=GIFT,
        template=gift_payload(services_count=APPROVED_CATALOGUE, all_services_count=APPROVED_CATALOGUE),
    )

    prepared = await _plan(session_maker, reader, stage=STAGE_FREEZE, request=request, approval=approval)
    assert prepared.ready, prepared.reasons

    # The catalogue grew while the operator was reading the plan. Full coverage
    # held throughout: both numbers moved together.
    reader.template = gift_payload(services_count=GROWN_CATALOGUE, all_services_count=GROWN_CATALOGUE)
    rebuilt = await _plan(session_maker, reader, stage=STAGE_FREEZE, request=request, approval=approval)

    assert rebuilt.ready, rebuilt.reasons
    assert rebuilt.digest_for(prepared.issued_at) == prepared.digest

    # And the guard is not simply blind: a real product edit still breaks it.
    reader.template = gift_payload(is_single_charge=False)
    edited = await _plan(session_maker, reader, stage=STAGE_FREEZE, request=request, approval=approval)
    assert not edited.ready and BASELINE_DRIFT in edited.reasons
    assert edited.digest_for(prepared.issued_at) != prepared.digest


# ---------------------------------------------------------------------------
# What still refuses
# ---------------------------------------------------------------------------


def test_incomplete_coverage_refuses_whatever_the_counters_say():
    """``is_connected_all_services`` is the fact the relaxation depends on.

    Equal, positive, plausible counters do not make a partial product whole: a
    voucher the owner promised against the whole catalogue must not be issued
    against a subset of it.
    """
    proof = live_proof(
        gift_payload(
            is_connected_all_services=False,
            services_count=GROWN_CATALOGUE,
            all_services_count=GROWN_CATALOGUE,
        )
    )

    assert not proof.proven
    assert "is_connected_all_services" in proof.mismatched_fields


@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({"services_count": 0, "all_services_count": 0}, id="zero"),
        pytest.param({"services_count": -1, "all_services_count": -1}, id="negative"),
        pytest.param({"services_count": GROWN_CATALOGUE}, id="only-one-moved"),
        pytest.param({"all_services_count": GROWN_CATALOGUE}, id="only-the-other-moved"),
        pytest.param({"services_count": True, "all_services_count": True}, id="bool-is-not-a-count"),
        pytest.param({"services_count": 47.0, "all_services_count": 47.0}, id="float-is-not-a-count"),
        pytest.param({"services_count": "47", "all_services_count": "47"}, id="string-is-not-a-count"),
        pytest.param({"services_count": None, "all_services_count": None}, id="null"),
    ],
)
def test_a_counter_that_is_not_a_positive_matching_integer_refuses(changes):
    proof = live_proof(gift_payload(**changes))

    assert not proof.proven
    assert ALL_SERVICES_COUNT_MISMATCH in proof.mismatched_fields


@pytest.mark.parametrize("missing", SERVICE_COUNT_FIELDS)
def test_an_absent_counter_is_unknown_rather_than_relaxed(missing):
    """Dropping the pin did not drop the requirement that the field be there."""
    payload = gift_payload()
    del payload[missing]

    proof = live_proof(payload)

    assert not proof.proven
    assert missing in proof.mismatched_fields


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(None, id="no-body"),
        pytest.param([], id="a-list"),
        pytest.param("", id="a-string"),
        pytest.param({}, id="an-empty-object"),
        pytest.param({"uuid": LEGACY_PRODUCTION_CONTRACT.template_uuid}, id="another-product"),
    ],
)
def test_a_malformed_product_answer_proves_nothing(payload):
    proof = live_proof(payload)

    assert not proof.proven
    assert "uuid" in proof.mismatched_fields
    assert proof.counters is None


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("uuid", LEGACY_PRODUCTION_CONTRACT.template_uuid),
        ("is_enabled", False),
        ("is_online", True),
        ("is_single_charge", False),
        ("cost", GIFT.face_value_minor),
        ("value", LEGACY_PRODUCTION_CONTRACT.face_value_minor),
        ("validity", None),
        ("validity", 2),
        ("forces_activation", False),
        ("activate_after", 1),
        ("activate_at", "2026-12-01T00:00:00Z"),
        ("is_connected_all_branches", False),
        ("branches_count", 2),
        ("all_branches_count", 4),
        ("goods_count", 1),
    ],
)
def test_another_required_field_moving_still_refuses(field, value):
    """Only the two counters were relaxed. Every other frozen fact still pins."""
    proof = live_proof(gift_payload(**{field: value}))

    assert not proof.proven
    assert field in proof.mismatched_fields


@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({"vouchers_count": 1, "activated_vouchers_count": 2}, id="more-activated-than-issued"),
        pytest.param({"vouchers_count": None}, id="unreadable"),
        pytest.param({"activated_vouchers_count": -1}, id="negative"),
    ],
)
def test_an_unusable_counter_pair_is_not_evidence(changes):
    """Unchanged: a counter that cannot be read is not a zero."""
    proof = live_proof(gift_payload(**changes))

    assert not proof.proven
    assert proof.counters is None


async def test_a_failed_product_read_blocks_the_step(session_maker, production_configuration, binding_key):
    """An unread product is an unproven one, and it says so without a drift list.

    The distinction matters to the operator message: no field FAILED here, the
    settings could not be checked at all.
    """
    run_id, _ = await old.seed_production_preview(session_maker, count=1)
    await new.seed_template_and_sender(session_maker)
    reader = new.FakeReader(count=1, contract=GIFT, template=RuntimeError("EasyWeek said nothing"))

    plan = await _plan(
        session_maker,
        reader,
        stage=STAGE_FREEZE,
        request=new.production_request(run_id=run_id, contract=GIFT),
        approval=new.approval_for(1, contract=GIFT),
    )

    assert not plan.ready and BASELINE_DRIFT in plan.reasons
    baseline = plan.snapshot["baseline"]
    assert baseline["baseline_proven"] is False
    assert baseline["mismatched_fields"] == []
    assert baseline["counters_readable"] is False
    assert not (await ledger.load_for_preview(session_maker, campaign_run_id=run_id)).exists


# ---------------------------------------------------------------------------
# What this change was not allowed to touch
# ---------------------------------------------------------------------------


async def test_a_batch_frozen_before_the_catalogue_grew_still_creates(
    session_maker, production_configuration, binding_key
):
    """A batch frozen under 43/43 goes on working after the catalogue grows.

    The compatibility case that matters, because it is the one a deployment can
    actually be in: a schema 4 batch was frozen against the catalogue of the day,
    its signed product material names 43 of 43, and then the salon added services.
    Its remaining stages must still be authorisable, and its signed material must
    still be the bytes it was frozen with.
    """
    count = 1
    run_id, _ = await old.seed_production_preview(session_maker, count=count)
    await new.seed_template_and_sender(session_maker)
    request = new.production_request(run_id=run_id, contract=GIFT)
    reader = new.FakeReader(
        count=count,
        contract=GIFT,
        template=gift_payload(services_count=APPROVED_CATALOGUE, all_services_count=APPROVED_CATALOGUE),
    )

    frozen = await _apply(
        session_maker,
        reader,
        stage=STAGE_FREEZE,
        request=request,
        approval=new.approval_for(count, contract=GIFT),
    )
    assert frozen.outcome == "frozen", frozen.reasons
    batch_id = frozen.batch["batch_id"]
    request = replace(request, batch_id=batch_id)
    reader.orders.update(await new.marker_orders(session_maker, batch_id=batch_id))

    # The salon added four services after the freeze.
    reader.template = gift_payload(services_count=GROWN_CATALOGUE, all_services_count=GROWN_CATALOGUE)
    plan = await _plan(session_maker, reader, stage=STAGE_CREATE, request=request)

    assert plan.ready, plan.reasons
    # The signed product material is the frozen one, 43 of 43 included.
    assert plan.snapshot["product_contract"] == GIFT.digest_material()
    assert plan.snapshot["product_contract"]["template_facts"]["services_count"] == APPROVED_CATALOGUE
    snapshot = await ledger.load(session_maker, batch_id=batch_id)
    assert snapshot.exists and snapshot.schema_version == NEW_MAILING_SCHEMA_VERSION
    assert snapshot.product_contract_version == GIFT.version


def test_the_signed_product_material_is_byte_for_byte_what_it_was():
    """A frozen batch's HMAC and plan digests must not move under it.

    The pinned facts stay the product contract's own, 43/43 included, because
    they are inside the signed material of every schema 4 batch already written.
    The relaxation lives in the LIVE check, which is not signed over.
    """
    material = GIFT.digest_material()

    assert material["template_facts"]["services_count"] == APPROVED_CATALOGUE
    assert material["template_facts"]["all_services_count"] == APPROVED_CATALOGUE
    assert material["template_facts"]["is_connected_all_services"] is True
    assert material["baseline_version"] == "2026-10-09-gift-10eur-43"
    assert (
        hashlib.sha256(json.dumps(material, sort_keys=True, default=str).encode("utf-8")).hexdigest()
        == "8aca92c78d939b44a610aa3d467eb90102118eda9c895f1251082a12e67593b5"
    )


def test_a_frozen_batchs_voucher_mac_domain_is_unchanged():
    """The MAC material of schema 4 is the one already issued vouchers carry."""
    bound = binding_material(
        batch_id=48,
        slot=1,
        schema_version=NEW_MAILING_SCHEMA_VERSION,
        frozen_digest="f" * 64,
        recipient_basis="manual",
        manual_policy="zero_bookings",
        source_proof_digest=None,
        customer_uuid="00000000-0000-4000-8000-000000000001",
        product_contract_version=GIFT.version,
        message_contract_code=GIFT.message_code,
    )

    assert bound == (
        "easyweek_voucher_production_mailing_v1:48:1:v4:"
        "42380a3a475756880d0bf47e233ec186029cd064be4849fa0ee9efab296c3a8f"
    )


def test_the_historical_baseline_record_still_reads_43():
    """§41.9's own frozen facts are history and are not edited to stay green."""
    assert PRODUCTION_BASELINE_TEMPLATE_FACTS["services_count"] == APPROVED_CATALOGUE
    assert PRODUCTION_BASELINE_TEMPLATE_FACTS["all_services_count"] == APPROVED_CATALOGUE


@pytest.mark.parametrize("contract", [LEGACY_PRODUCTION_CONTRACT, CURRENT_PRODUCTION_CONTRACT])
def test_schemas_one_to_three_keep_their_pinned_catalogue(contract):
    """The relaxation is schema 4's. A paid contract still demands 43/43."""
    assert not live_coverage_is_relational(contract.request_schema_version)

    grown = new.template_payload(contract=contract, services_count=GROWN_CATALOGUE, all_services_count=GROWN_CATALOGUE)
    proof = prove_production_baseline(
        grown,
        contract=contract,
        relational_service_coverage=live_coverage_is_relational(contract.request_schema_version),
    )

    assert not proof.proven
    assert set(SERVICE_COUNT_FIELDS) <= set(proof.mismatched_fields)
    # The approved catalogue still passes, so this is a pin rather than a break.
    assert prove_production_baseline(
        new.template_payload(contract=contract),
        contract=contract,
        relational_service_coverage=live_coverage_is_relational(contract.request_schema_version),
    ).proven


def test_the_isolated_owner_test_keeps_the_pinned_catalogue():
    """The owner test shares the gift contract and NOT the mailing path.

    It calls the check with no relaxation at all, which is the default, so its
    behaviour is decided here rather than by which contract it happens to use.
    """
    grown = gift_payload(services_count=GROWN_CATALOGUE, all_services_count=GROWN_CATALOGUE)

    assert live_coverage_is_relational(NEW_MAILING_SCHEMA_VERSION)
    assert not prove_production_baseline(grown, contract=GIFT).proven
    assert prove_production_baseline(gift_payload(), contract=GIFT).proven


def test_the_stage_digest_still_covers_the_baseline_block():
    """The relaxation must not have taken the product out of the authorisation."""
    snapshot = {"product_contract": GIFT.digest_material(), "baseline": {"baseline_proven": True}}
    other = {"product_contract": GIFT.digest_material(), "baseline": {"baseline_proven": False}}
    issued_at = old.PERIOD_START

    assert stage_digest(stage=STAGE_FREEZE, snapshot=snapshot, ledger_state={}, issued_at=issued_at) != stage_digest(
        stage=STAGE_FREEZE, snapshot=other, ledger_state={}, issued_at=issued_at
    )


def test_the_gift_contract_is_the_one_a_new_mailing_uses():
    """Stated, so the group cannot silently be about an unused product.

    Every case above selects its product through ``GIFT``; if a new mailing ever
    stopped being schema 4, this group would be testing a contract nobody issues.
    """
    assert GIFT.request_schema_version == NEW_MAILING_SCHEMA_VERSION == "4"
    assert new_mailing_contract() is GIFT_PRODUCTION_CONTRACT
    assert GIFT.free_issue and GIFT.face_value_minor == 1000
