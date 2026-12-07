"""The versioned 43/43 baseline the §42 production mailing compares against.

Its own record, not a borrowed one
----------------------------------
§41.9 already settled the principle and it applies here unchanged: a baseline is
the configuration a phase was actually proved against, and two phases are
allowed to disagree. The §37.2 manual canary keeps ``2026-09-15-42`` at 42/42
because that is what it really ran on; §41 carries ``2026-09-27-43`` because the
catalogue moved before it ran.

This phase reads the same template and the same owner-approved 43/43 catalogue
as §41, and it still gets its own constant and its own copy of the frozen facts.
The separation is structural, not a coincidence of values: the day these two
phases legitimately disagree, neither should be editing the other's history to
stay green.

The one rule that matters
-------------------------
It does not adapt. A template reading 42 is not "close enough" and is not
quietly accepted as the new normal: it is a product somebody edited while a €15
payment was pending, and the only safe response is to stop and let a human
decide. Moving this baseline is a code change a reviewer sees, never something
this module infers from a response.

Two things are checked that a field-by-field comparison alone would miss:

* ``services_count`` and ``all_services_count`` must be EQUAL. Each matching its
  own literal already implies it, but stating the relationship separately is
  what catches a future baseline edited on one line and not the other.
* the counters must be exact non-negative integers with
  ``activated_vouchers_count <= vouchers_count``. A counter that cannot be read
  is not a zero.

The one catalogue size that is not pinned
-----------------------------------------
The primary mailing path of the free gift certificate — request schema ``4`` —
asks the two service counters a RELATIONSHIP instead of a literal, and nothing
else about this module changes. The owner's rule for that product is coverage,
not arithmetic: the voucher is valid against the whole catalogue, so a branch
that gained a service is the salon working.

Preview #48 is why. The server confirmed the composition — five recipients and
50 EUR — and then refused to prepare the freeze on the voucher check alone,
because the live catalogue no longer held the pinned number of services. No
operator action could clear that: the product was not edited, and a count is not
a setting anybody can put back. The number this module's tests use for a grown
catalogue, 47/47, is a SYNTHETIC example chosen to be larger than the pin; it is
not a reading taken from that preview and nothing here depends on its value.

So on that path ``is_connected_all_services`` must be exactly ``True``, both
counters must be present, exact, positive and equal, and their size is
EasyWeek's. The pin stays everywhere else, including on the isolated owner test,
which issues the same product through a different path.

The relaxation is deliberately kept out of the signed material.
``ProductionVoucherContract.template_facts`` still reads 43/43 and still goes
into every frozen batch's product contract and every voucher MAC; it is the LIVE
comparison and the LIVE fingerprint that leave the pair out. That is what lets a
catalogue change between a plan's preparation and its execution without
invalidating the plan, while the bytes already signed stay exactly as signed.

Redemption stays out of scope. Nothing here — or anywhere in §42 — reads, stores
or can prove that a voucher was applied to a booking; that remains an
owner-reported manual observation.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final

from altegio_bot.easyweek_voucher_canary.plan import (
    frozen_template_mismatches,
    immutable_template_digest,
    template_counters,
)
from altegio_bot.easyweek_voucher_production_contract import (
    LEGACY_PRODUCTION_CONTRACT,
    NEW_MAILING_SCHEMA_VERSION,
    ProductionVoucherContract,
    is_current_fixed_contract,
)

# This phase's own baseline label. The VALUE matches §41's because the catalogue
# has not moved since; the CONSTANT is separate because the phases are.
PRODUCTION_BASELINE_VERSION: Final = "2026-09-27-43"

# Every frozen field of the template, as the owner-approved live configuration
# reads it on 27.09.2026.
PRODUCTION_BASELINE_TEMPLATE_FACTS: Final[dict[str, Any]] = LEGACY_PRODUCTION_CONTRACT.template_facts()

# Stated relationships, checked on top of the field-by-field comparison. The
# names are what a report may print; the observed values stay in EasyWeek's UI.
ALL_SERVICES_COUNT_MISMATCH: Final = "services_count_vs_all_services_count"
ALL_SERVICES_FLAG: Final = "is_connected_all_services"
ALL_BRANCHES_FLAG: Final = "is_connected_all_branches"

# The two fields the relational mode judges as a relationship instead of against
# a pinned catalogue size. Named once, because the live check and the live
# fingerprint have to leave out exactly the same pair.
SERVICE_COUNT_FIELDS: Final = ("services_count", "all_services_count")

# Which request schemas prove coverage relationally on the primary mailing path.
#
# Only the free gift certificate's schema. The historical 15 EUR contract and the
# paid 10 EUR one keep their literals: they were proved against a 43-service
# catalogue and their batches are signed over it.
RELATIONAL_COVERAGE_SCHEMAS: Final = frozenset({NEW_MAILING_SCHEMA_VERSION})


def live_coverage_is_relational(schema_version: str) -> bool:
    """Does this request schema's LIVE check prove coverage without a pin?

    Asked by the path, never assumed from the contract. The isolated owner test
    issues the very same gift product and must keep refusing a catalogue the
    owner has not seen, so the relaxation belongs to the primary mailing path
    that calls this — not to the contract object both of them share.
    """
    return schema_version in RELATIONAL_COVERAGE_SCHEMAS


@dataclass(frozen=True)
class ProductionBaselineProof:
    """What one exact template GET said, compared with the approved baseline."""

    proven: bool
    baseline_version: str
    # Field NAMES only. A value belongs in the EasyWeek UI, not in a ticket.
    mismatched_fields: tuple[str, ...] = ()
    counters: dict[str, int] | None = None
    digest: str | None = None

    def as_safe_dict(self) -> dict[str, Any]:
        return {
            "baseline_version": self.baseline_version,
            "baseline_proven": self.proven,
            "mismatched_fields": list(self.mismatched_fields),
            "counters_readable": self.counters is not None,
            "counters": dict(self.counters or {}),
            "template_config_digest": self.digest,
        }


def prove_production_baseline(
    template_payload: object,
    *,
    contract: ProductionVoucherContract = LEGACY_PRODUCTION_CONTRACT,
    relational_service_coverage: bool = False,
) -> ProductionBaselineProof:
    """Compare one template response with the approved baseline.

    Returns names and booleans. Nothing here decides what to do about a drift:
    that is the caller's refusal to make, and the operator's decision to take.

    ``relational_service_coverage`` says which question the two service counters
    are asked. Pinned, the default, is the historical one: each must equal the
    literal the phase was proved against, so a catalogue of 42 or 47 is a product
    somebody edited. Relational asks what the owner's rule actually is — the
    voucher is valid against the WHOLE catalogue — so
    ``is_connected_all_services`` must be exactly ``True``, both counters must be
    present, be exact positive integers and be equal to each other, and their
    SIZE is EasyWeek's business. Nothing else is relaxed by it, and the mode is
    chosen by the caller: see :func:`live_coverage_is_relational`.
    """
    pinned_facts = contract.template_facts()
    # What the LIVE comparison and the LIVE fingerprint cover. Deliberately not
    # the same dictionary as the signed material: ``template_facts`` is inside
    # every frozen batch's product contract and every voucher MAC, and those bytes
    # may not move. Relaxing the live view is what this parameter does.
    live_facts = (
        {name: value for name, value in pinned_facts.items() if name not in SERVICE_COUNT_FIELDS}
        if relational_service_coverage
        else pinned_facts
    )
    mismatched = list(
        frozen_template_mismatches(template_payload, facts=live_facts, expected_template_uuid=contract.template_uuid)
    )

    # The two service counts must agree with each other, not only with their own
    # literals. A baseline edited on one line and not the other would otherwise
    # pass field-by-field and describe a template nobody approved.
    template = template_payload if isinstance(template_payload, dict) else {}
    if is_current_fixed_contract(contract.request_schema_version):
        # An omitted activation setting is unknown, even when the required
        # value is null. Historical baselines retain their original semantics.
        #
        # Asked over the PINNED names, so dropping the counters' literals did not
        # drop the requirement that EasyWeek state them at all: an answer with no
        # ``services_count`` is unknown, not unlimited.
        mismatched.extend(name for name in pinned_facts if name not in template and name not in mismatched)
    services = template.get("services_count")
    all_services = template.get("all_services_count")
    if type(services) is not int or type(all_services) is not int or services != all_services:
        if ALL_SERVICES_COUNT_MISMATCH not in mismatched:
            mismatched.append(ALL_SERVICES_COUNT_MISMATCH)
    elif relational_service_coverage and services <= 0:
        # Nothing pins the size any more, so the one claim a count must support —
        # that there is a catalogue to be valid against — is checked here. A
        # pinned contract gets this from its literal and is left alone.
        if ALL_SERVICES_COUNT_MISMATCH not in mismatched:
            mismatched.append(ALL_SERVICES_COUNT_MISMATCH)

    counters = template_counters(template_payload)
    digest = immutable_template_digest(template_payload, facts=live_facts)

    return ProductionBaselineProof(
        proven=not mismatched and counters is not None,
        baseline_version=contract.baseline_version,
        mismatched_fields=tuple(mismatched),
        counters=counters,
        digest=digest,
    )


__all__ = [
    "ALL_BRANCHES_FLAG",
    "ALL_SERVICES_COUNT_MISMATCH",
    "ALL_SERVICES_FLAG",
    "PRODUCTION_BASELINE_TEMPLATE_FACTS",
    "PRODUCTION_BASELINE_VERSION",
    "RELATIONAL_COVERAGE_SCHEMAS",
    "SERVICE_COUNT_FIELDS",
    "ProductionBaselineProof",
    "live_coverage_is_relational",
    "prove_production_baseline",
]
