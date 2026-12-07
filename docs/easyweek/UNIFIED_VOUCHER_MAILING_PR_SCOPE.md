# Unified voucher mailing: bounded PR contract

Status: owner-approved scope, 2026-12-07. Implementation on the development branch.
Branch: `feature/easyweek-unified-voucher-mailing`.
Base: `d0db286631425a7d4917725244360bf7e264bff4` (main, merged PR #225).
Canonical owner decision: local integration plan §48, revision 53. The plan
and AGENTS.md remain local-only; this document is the tracked scope reference.

## Outcome and boundary

One Ops page lets an operator create a preview, review live recipient checks,
choose follow-up, and explicitly authorise one mailing. The server then freezes
the list, creates vouchers, pays for them and sends messages in sequence. The
page shows durable progress. Administrators see the context of new accepted
messages as private Chatwoot notes in the appropriate customer conversation.

Limit the new launch path to the already authorised EasyWeek Karlsruhe 322579
`new_clients_monthly` schema 4 product: EUR 10 face value, EUR 0 issue price.
Keep the existing earned/manual rules, recipient editor and visit-history
checks, including other configured workspace locations. Other branches retain
their preview capabilities but gain no new sending authority. Existing batches
remain on their existing contracts; none are retroactively enrolled.

## Evidence used to define the work

Read-only production inspection on 2026-12-07 found the following:

- Deployed Git revision matches the base above; Alembic head is `b39fa5e682d1`.
- Batch 2, preview 48, has five Meta-accepted messages with exact message IDs.
  None has a matching row in `chatwoot_outbound_mirrors`. This is absence of
  registry evidence, not an exhaustive search of all Chatwoot conversations.
- Its consumed DELIVER approval 9 has NULL `followup_rule`; it has no schedule.
  The three follow-up flags are enabled. Flags alone do not select a schedule.
- Current UI renders scheduling only when enabled and reveals it only while
  DELIVER is the next available stage. It is hidden before PAY and after send.
- Primary and follow-up voucher paths both use `VoucherDeliveryClient` directly.
  They do not invoke the existing `ChatwootHybridProvider` note path. Deployed
  sender/dispatch/UI file hashes match the inspected local source.
- Both voucher executors have only `altegio_bot_default`; the API also has
  `chatwoot_default`. The inspected primary executor has Chatwoot enabled,
  credentials configured, host `rails`, and no configured branch inbox map.
  No Chatwoot/Meta/EasyWeek API writes or reads were performed for this inspection.

## A. Unified operator page

Use existing Ops authentication, forms, endpoints/domain functions and rendering
patterns. Do not introduce a frontend framework or redesign unrelated Ops pages.
The normal path stays on one page: period/branch, preview, recipient checks,
follow-up choice, launch summary, then stage progress and results.

Creating a preview automatically starts the existing composition check. It
does not freeze or cause external mutations. Preserve reasons and editing;
edits invalidate stale readiness and provide a clear recheck action. Refresh
must rediscover the same draft/preview/batch/workflow, not create another.

Show follow-up immediately, persist the draft selection and require an explicit
choice of no follow-up or one of the two existing audiences plus start/end days.
Show a configuration refusal rather than silently dropping a selected schedule.
Keep the selected rule or “No follow-up” visible after launch as well.

Move standing explanations and technical details into expandable help. Always
show blocking reasons and next steps, recipients, nominal and issue amounts,
stage progress, independent accepted/delivered/read counts, follow-up and STOP.
Retain the approved voucher terms in the message/confirmation.

## B. One bounded server authorisation

This new path explicitly supersedes separate operator confirmations for FREEZE,
CREATE, PAY and DELIVER. The existing manual stage API and historical approvals
retain their semantics. Do not simulate operator clicks in JavaScript or make
the worker invent independent approvals without a persisted parent authority.

The final visible “Send to N recipients” action is the single confirmation of
the displayed list, branch/period, nominal and issue totals, message and chosen
follow-up. It binds actor/session, provider/company, preview, exact identities,
basis and slots, product/issuer/account/sender, message contract, follow-up rule
and expiry. Recheck on the server; empty or unproven composition cannot launch.
Changing composition or settings invalidates the offered confirmation.

Persist the authority and execution state before acknowledging launch. Derive
stage authority narrowly from that immutable parent and retain existing live
proofs, per-item claims, attempts, ledgers and anti-replay checks. Do not extend
the existing 30-minute primary authorisation horizon silently. The separately
authorised follow-up keeps its existing later window from each original attempt.

Run FREEZE -> CREATE -> PAY -> DELIVER in the dedicated voucher executor, without
an open browser. A terminal operation status alone is not proof of success.
Advance only after proven successful prerequisites. STOP, expired authority,
material drift, errors, partial or unknown outcomes stop unsafe continuation
and show the actual stage/item reason. Preserve safe reconciliation and explicit
reauthorisation on the same batch. No automatic mutation retries or refunds.

The chosen follow-up is bound at the one overall confirmation. Create its linked
schedule atomically with authorised DELIVER before the first Meta POST, without
a second operator decision. Preserve both audiences, windows, exact route and
signed receipt proof, consent/STOP, booking guards, normal-reply policy and the
one-follow-up-attempt limit. Off means no schedule. Failed/expired workflows
must not produce an unbound schedule or silently change its audience.

## C. Private Chatwoot context for these new messages

Mirror new primary messages from this workflow and their follow-ups only after
Meta acceptance is proven. Use private notes, never a second public/outgoing
customer message. Include mailing reference, message kind, time and readable
offer/message context, with a clearly labelled placeholder for the voucher code.
Do not persist/log the code or a raw rendered body containing it. Do not invent
delivery or read status from acceptance. Mirror notes must not trigger relay or
be treated as customer consent/replies.

Reuse `ChatwootClient`, routing helpers and the scoped exact-message mirror
registry. Preserve the documented unconfigured-map fallback; do not introduce
a new inbox architecture. Keep per-message copy status durable and visible in
Ops separately from delivery. A Chatwoot failure never replays Meta, CREATE or
PAY. Reprocessing must not duplicate a note. Reconcile an ambiguous note write
before any repost; if absence cannot be proven, report copy status as unknown.
A narrow voucher-specific pending/failed/unknown copy record is allowed; a
general notification broker is outside scope.

Attach only the voucher services that actually call Chatwoot to the existing
internal overlay. Update the runbook and existing Compose contract coverage;
preserve the network requirements of all other services. Surface configuration
problems before launch and runtime copy failures separately afterwards. Do not
change production or use real messages as tests during implementation.

## Acceptance matrix and review stopping rule

1. Chromium covers the one-page normal path, no-follow-up and both existing
   follow-up choices, visible blockers and persistence after page reload.
2. PostgreSQL 16 covers duplicate confirmations/concurrent claims and process
   interruption at stage boundaries. There is one batch/schedule and no duplicate
   voucher, payment or Meta attempt. Work does not depend on the open tab.
3. Expiry, STOP, drift, invalid composition and partial/unknown outcomes prevent
   unauthorised continuation. A selected disabled follow-up is never discarded.
4. Existing follow-up window, consent, bookings, route/receipt and one-attempt
   protections remain enforced through the new launch path.
5. Primary and follow-up acceptance produce the correct private note and exact
   registry binding. Reprocessing and ambiguous/failing Chatwoot responses do
   not duplicate a note or replay a customer send; voucher codes stay absent.
6. Existing batches, links/manual stages, owner test, other branches, Altegio
   and generic EasyWeek fences remain intact. Any new migration preserves data,
   upgrades PostgreSQL 16 and refuses destructive rollback with new evidence.

Use focused synthetic regressions through the production entry points. Run the
required tiers in `docs/ops/test_suite_tiers.md` and the actual CI workflow,
including dedicated gates, PostgreSQL 16, Chromium, Ruff, diff checks and the
protected attribution check. Run the legacy tier if shared/legacy behaviour is
touched. Do not weaken tests/markers or CI. Run `graphify update .` after code
changes and clean up only the Docker resources created for the task.

Review blockers require a reproducible breach of this contract, an existing
safety invariant affected by the change, or required CI. Give the relevant
acceptance item, reproduction and risk. Independent pre-existing defects and
optional improvements are separate work. After this matrix passes, the PR is
ready; a new feature requires a new owner decision.

Explicitly excluded: new send branches/products/templates/amounts, segmentation
or eligibility changes, retroactive schedules, historical Chatwoot repair,
broader retries/refunds, a general workflow engine, new analytics/exports,
redesign of all Ops, customer migrations or a Chatwoot subsystem rewrite.

## Implementation handoff

Work locally with synthetic data. Production diagnosis above does not authorise
production access or writes during implementation. Leave verified changes
uncommitted; report checks, git status and a concise diff, and supply an English
commit message in its own fenced block. Do not create a commit automatically.
