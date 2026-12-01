# EasyWeek campaign readiness after PR-15

PR-15 adds a read-only customer booking-history guard to the proven subset. Existing
Altegio campaigns keep their current preview, send-real, loyalty, follow-up,
retry and reporting paths. EasyWeek campaign sending is **not enabled**.

## Expected state

An EasyWeek preview creates a completed `CampaignRun` and durable recipient
snapshots from processed `booking-succeeded` evidence. It reads only local
EasyWeek rows. The separate preflight uses reviewed EasyWeek GETs only. EasyWeek send-real, resume, retry and
follow-up requests remain refused. A late EasyWeek campaign/newsletter job is
made terminal before template/sender lookup, CRM or loyalty access, Outbox
creation, Meta, Chatwoot, or an attempt increment.

Transport configuration is necessary but not sufficient. Readiness resolves
the provider, location and booking page, sender, DB-first Meta template,
language, segment source, live guard and supported job types as one scope. A
configured URL, sender and template cannot substitute for delivery authorization.
The segment source remains `easyweek_booking_succeeded_local_proven_subset`;
the live guard is `easyweek_customer_booking_history_reproof`, while supported
EasyWeek job types remain empty and `campaign_execution_not_authorized` keeps
global readiness false.

## Preview and coverage

Use the existing campaign preview entry point with `provider=easyweek`, one
registry-backed `company_id` and a half-open UTC period. The resulting run meta
contains `segment_completeness=proven_subset`, coverage counters and PII-free
reason counts. It contains no raw EasyWeek payload.

The counters distinguish seen/normalized succeeded events, missing or
non-first current/source visits totals, missing or mismatched domain identity,
service/category/phone/opt-out/future-booking exclusions, eligible evidence
rows, unique clients, duplicates and conflicting first-visit evidence.

The observed baseline had 265 of 300 EasyWeek clients without a proven current
`visits_total`. They are not treated as new: missing history is unknown, never
zero. A past `starts_at` only places an already proven succeeded booking in the
period; it does not prove attendance by itself.

## Durable source-event retention

An eligible EasyWeek preview recipient keeps its referenced
`easyweek_events` row as durable source proof. The manual event-retention
procedure in `capture_runbook.md` therefore skips every old event referenced by
an EasyWeek `CampaignRecipient` and reports the retained count separately.

Discarding, hiding or soft-deleting a preview does not physically delete its
`CampaignRecipient` audit rows, so it does not release the referenced source
events. Physically deleting campaign audit history, defining its retention
period or releasing those events is outside PR-14 and requires a separate,
explicitly authorised task.

## Read-only preflight

Run one bounded re-proof from the application environment:

```bash
uv run python -m altegio_bot.scripts.easyweek_campaign_preflight PREVIEW_RUN_ID --limit 50
```

The command reads eligible recipient snapshots, then sequentially reads the
source booking, its exact customer card, and every fixed-size page of
`GET /bookings?customer_uuid=...`. Requests and pages are paced and bounded.
The safe report separates `live_guard_ready` from
`delivery_authorized=false` and `ready_for_send=false`; it contains counters,
page count, reason distribution and `truncated`, but no UUID or customer PII.
It never changes recipient status or attempts and never creates jobs/outbox. A
truncated result proves only the inspected slice. The command deliberately
exits non-zero because this eligibility proof cannot grant send permission.

`GET /customers/{uuid}` does not provide `visits_total`, and the Public API has
no usable `/customers/{uuid}/bookings` endpoint. The proof therefore reconciles
the complete, strictly paginated booking filter above and verifies every row
belongs to the same EasyWeek customer card. It requires exactly one completed,
non-canceled visit and no active future booking. This is not an import or
reconstruction of historical Altegio visits.

## Zero counter reported by a delivery

A processed `booking-succeeded` may carry the JSON integer `0` in
`visits_total`. The counter is still refused — `Client.easyweek_visits_total`
stays NULL and the normalizer keeps rejecting the value — but the preview no
longer loses the person.

**Where the row is.** Open the preview, then **Recipients**
(`/ops/campaigns/<run_id>/recipients`). The row is `skipped`, its basis is
`auto`, and its reason reads: «EasyWeek подтвердил завершение визита, но передал
счётчик 0. Первый визит требует проверки». Filter by the stable code
`easyweek_campaign_source_visits_total_zero` to list only these. The run meta
counts them twice: `zero_visits_total_reported_events` is deliveries and
`zero_visits_total_unique_clients` is people, so a replayed webhook does not
inflate the number of cards to review.

The row is reviewed and excluded. It is not in the active audience, it does not
change the voucher nominal, and it carries no source proof. Its basis reads
`auto` because that is the default for every non-manual row, so the screens show
«первый визит не доказан» beside it and the recipients JSON answers
`first_visit_proof_recorded: false`. It claims no confirmed visit in an allowed
service category either, because none was ever checked for it. A person the
segmenter already proved, or already excluded for a reason of its own, keeps
that verdict: this row only exists for somebody who would otherwise have no row.

`total_records_in_period` on that row is the count the field's name promises —
this client's distinct, non-deleted records starting inside the campaign's
half-open period, counted in SQL. Two different bookings in the period read as
2; one booking delivered twice reads as 1. It is never a count of zero-counter
deliveries.

**Which delivery the row is about.** The preview records it when it creates the
row: the event id, the record id and the booking's identity, stored in the
recipient's own snapshot and deliberately **not** in the five source-proof
columns. Opening the row re-proves that chain and nothing else, so a
zero-counter delivery that arrives later cannot become the source of a row that
was written about a different visit. If the preview saw two different
zero-counter bookings for one card, it records that too and the check refuses as
ambiguous rather than picking one. A row from before this path existed has no
binding, and the check says «источник не установлен» instead of guessing. The
binding is never written onto an existing, manual or frozen row afterwards.

**Which delivery the contact comes from.** Recorded in the same snapshot, as its
own two fields, because "which delivery carried the counter" and "which delivery
carried the contact" are different questions. A zero-counter delivery often
carries no phone at all, so the preview also looks at the other processed
deliveries of that same booking — a repeat of it, or its `booking-created` /
`booking-updated` — and takes a contact only from one that proves the same
branch, the same booking UUID, the same numeric booking id and the same numeric
customer id. It stores how many different contacts those deliveries carried and,
when the one contact came from a sibling delivery, which delivery that was. The
number itself is **not** stored. One contact is usable; none means the identity
cannot come from this route; more than one means the deliveries contradict each
other about who this is, and the check refuses rather than choosing. A delivery
that arrives after the preview supplies nothing, because the binding was already
decided.

Those sibling deliveries are read **once per preview**, for every zero-counter
booking in it together, and only the fields the rule needs. The predicate —
this booking's UUID plus `status = 'processed'` — is served by no index the
schema has: the only index on `booking_uuid` is
`ix_easyweek_events_pending_booking`, which is partial on the two non-terminal
statuses. So the read costs one pass over the deliveries whatever is asked of
it, and asking once instead of once per person is the whole difference. A plan
on 20 000 synthetic deliveries reads 606 shared buffers for 40 bookings at once,
and the same 606 for one booking alone.

A row that does **not** carry the contact count — one created before that field
existed — is refused with its own reason: «в строке нет доказательства
единственности контакта». The number on the card cannot distinguish a booking
whose single delivery captured one contact from one whose deliveries disagreed,
so it does not authorise a lookup. Such a row is still checked normally when a
stored numeric-to-UUID correspondence identifies the person: that basis needs no
contact at all. Old rows are never rewritten, and the count is never re-derived
from deliveries that arrived afterwards.

**How to check the history.** Press **🔎 Проверить историю** on that row. The
server takes the run id and the recipient id only, and re-derives the branch,
the period, the client and the originating booking from its own rows; a customer
UUID or phone number sent by the browser is refused. One operator gets one check
at a time. The identity comes from one of the two routes §44.2 allows: the
stored numeric-to-UUID correspondence, or — when there is none — the contact
**one of that booking's deliveries captured**, resolved across the whole
workspace to exactly one customer and then read back directly. The current
owner of the booking is never used to supply a missing identity.

The correspondence is read **workspace-wide**, through the same rule the webhook
bridge uses: one customer UUID may legitimately hold cards in several proven
branches, so a correspondence stored on another branch's card identifies the same
person here. That case is checked and works, and the same numeric id with the
same UUID in two branches stays allowed. The correspondence is checked in **both
directions**: two different UUIDs against one numeric customer id is a conflict,
and so is one UUID carrying two different numeric customer ids — the second is
the same contradiction read the other way round, and the webhook bridge has
always refused it. So is a live answer naming a different customer than the
stored correspondence does — the case where the Karlsruhe card has no UUID,
another branch says `N → A`, and the phone and the current booking both point at
`B`.

For the contact route, local cards are consulted as well as the workspace: a
card anywhere here that carries the same number for a different numeric customer
means our own records already disagree about whose number it is, and the check
stops before the number is sent anywhere. Two cards on the number inside the
branch remain «по этому контакту больше одной карточки».

Every network call is a window, and the webhook bridge writes while they are
open, so the local facts are read again after the lookup, **after the source
booking read**, **before every page of the history** and **after the history
read**. The page guard matters because the history reader proves the card with a
`GET` of its own before the first page: a conflict written during that read must
not be followed by a page request, and one that becomes visible between pages
ends the walk there.

Each page guard runs **after** the pace delay, immediately before the request,
because the delay is where a concurrent writer gets its time: asking first and
waiting afterwards proved something about a moment that had passed. The client's
retry delay is the same window one level down — a `Retry-After` the server chose
can be seconds long, and the repeat is a second `GET` of the same page — so the
check installs a barrier the client asks after that delay and before the repeat
request. A change already saved by then means the repeat never goes out. The
barrier is installed for the duration of this one read and removed again, and a
caller that installs none sees no change at all.

That barrier reads our own rows from inside an HTTP call, so its failures are
reported as ours and not as EasyWeek's. A database error there gives the
route's standing answer «База недоступна: результат не подтверждён»
(`manual_batch_database_unavailable`) instead of a card-format or
incomplete-history reason, and a deadline that expires over that SQL gives
«проверка не успела завершиться на нашей стороне после ответа EasyWeek» — the
branch had answered, with a 429, and was waiting to be asked again. In both
cases the repeat request is not sent and no visit count is shown. A deadline
that expires while an answer is genuinely being waited for still reads as
EasyWeek not answering.

A connection that cannot be **opened** reads the same way, and it is the more
likely failure in production: the server refusing one client too many, the
database endpoint not listening after a restart, or a connect that never
completes. None of those arrives as a database error of the kind an open session
raises, so each used to be reported as a card that could not be read, an
incomplete history, or — for the connect that timed out — as EasyWeek not
answering. All three now give the same «База недоступна» answer, with no repeat
request and no visit count, because that is what happened: nothing was
concluded, and nobody needs to look at a branch for it.

A correspondence that appeared mid-call and names somebody else, a UUID since
bound to another numeric customer, a second card that has taken the proven
UUID, a local card that now claims the number, or a card whose contact has
changed all stop the check.

So does a change to the **source record itself**. Each recheck re-proves the
exact record the preview bound the row to — read by its id, never replaced by
another record that happens to fit — through the segmenter's own rule: provider,
branch, booking UUID and numeric id, the customer id on both the record and the
card, not deleted, and a start inside the campaign's half-open period. A webhook
that moves the booking to another client leaves both cards and both UUIDs
untouched, so this is the only check that sees it, and the refusal reads «исходное
событие больше не относится к этому клиенту» with the stable detail
`zero_visit_check_source_record_changed`.

A conflict found before the pages stops the check before anybody's booking
history is read at all; one found during the last page is caught by the check
after the read, which stops a confirmation already known to be out of date from
reaching the operator — the count is not shown, and the row stays as it was. All
of these are short reads of our own rows: no transaction and no lock is held
across an HTTP call. Other consumers of the shared history module pass no guard
and read exactly as they did before.

The diagnostic's phone lookup is also stricter than the migration one about
coverage. Page parameters and metadata must be consistent, `per_page` stable,
every page before the last one full, the rows must add up to the declared total,
and every row must be a distinct customer. On top of that the declared size,
page count and total must describe a listing that can exist: with `per_page` 100
and `total` 1 there is exactly one page, no page may hold more rows than its
size allows, no page may be empty while the total says something is left, and no
page may arrive after the rows have already added up. A `total: 2` listing that
repeats one UUID is indeterminate here — the row never shown may be a second
person on that number — and so is an empty first page followed by one card at
`total: 1`, or an extra empty page after the only card. A correct empty answer
(`total: 0`) is a complete answer, not a coverage complaint: the customer is
simply absent. The client never sends a page size, so a `per_page` that is not
an integer — a string `"100"` — is treated as unknown rather than refused, and
the structural rules still have to hold. The direct card read is checked too, and
its two failures are kept apart: a 200 whose body is not a readable card — `{}`
included — is a format problem, while a readable card for a different customer
is an identity conflict. That holds for both of the direct card reads: the one
the lookup makes and the one the history reader repeats before the first page.
Both reads use the UUID and phone on the customer card returned by
`EasyWeekClient.get_customer()`. A `data` field inside that card may be
null or hold metadata. It supplies neither identity nor contact evidence.

That repeat read can also answer with the same customer and a **different
number**, and where the identity was proven from the contact a delivery
captured, the number is the proof: the refusal is «контакт клиента в EasyWeek
изменился, прежнее совпадение больше не доказывает личность», no history is
read, and no count is shown. The JSON reason is `zero_visit_check_contact_proof_stale`
with detail `zero_visit_lookup_card_contact_changed` and `pages_read: 0`.
Only an explicit contradiction counts — the `phone`
key present and normalising to something else, a cleared `phone: null`
included — and the comparison uses the project's own normalizer, so a different
spelling of the same number is not a contradiction. A body that does not mention
`phone` says nothing about it. Where a stored numeric↔UUID correspondence proved
the identity, a changed number is allowed on its own, exactly as §44.2 says. The
decision is made from the answer already in hand: no extra request, and no
number, UUID or response body reaches Ops or a log. The migration lookup and the manual Add keep their own contract — one
UUID listed twice is one customer, and that listing above still resolves for
them — unchanged.

It then reads the source booking and that customer's complete booking history,
read-only, within one deadline that covers the local checks and the network
together.

A successful answer states the counter the delivery carried (0), the number of
completed non-canceled visits in the full API history, what became of the exact
source booking, whether anything is booked ahead, the moment it was read, and
the state of the row as the server saw it while checking. The source booking's
state is reported in its own words, because "in the history" and "counted as a
completed visit" are two different facts: it is either completed and not
canceled (counted), found but canceled, found but not finished, or not in the
history at all.

Kinds of refusal, and they mean different things:

- «не удалось подтвердить» — we will not say whose history this is. The source
  event or its record no longer attributes to this person (detail
  `zero_visit_check_source_record_changed` when the record itself moved,
  was deleted or left the period), the booking has been reassigned, the
  identity is unproven, or one contact resolves to more than one card.
- «конфликт идентификаторов клиента» — the workspace or the API contradicts
  itself about who this numeric customer is: two UUIDs on one numeric id, one
  UUID on two numeric ids, a local card claiming the number for somebody else,
  or a card read answering about a different customer. Repeating the check
  cannot settle it; the cards have to be looked at.
- «в строке нет доказательства единственности контакта» — the row predates the
  contact count and has no stored correspondence either. Only a new preview can
  give that row a basis; the check never guesses one.
- «контакт клиента в EasyWeek изменился» — the identity rested on the contact a
  delivery captured, and the card has since explicitly stopped carrying that
  number. Not a retry: the number is not coming back, and a stored
  correspondence is what would make the person identifiable without it.
- «не удалось проверить историю» — the history itself could not be trusted:
  incomplete pagination, or a listing whose coverage could not be proven.
- «EasyWeek отказал в запросе» — a permanent 4xx (401, 403, 404, 422). **Not**
  offered as a retry: retrying cannot work.
- «интеграция с EasyWeek не настроена на сервере» — no API key, no workspace
  slug, or an unusable base URL. Nobody was asked anything, so this is ours and
  not a branch's; no retry helps until the server is configured.
- «EasyWeek вернул ответ неожидаемого формата» — a 200 whose body is not the
  promised shape. Also not a retry.
- «временно не удалось проверить историю» — a 429, a 5xx or a timeout, the
  workspace listing included: a request that was made and not answered in time
  is EasyWeek's side, and this is the one family worth repeating.
- «проверка не успела завершиться на нашей стороне; EasyWeek не запрашивался» —
  the one deadline expired while reading our own rows. EasyWeek was never asked,
  so the message does not say EasyWeek failed to answer.
- «проверка не успела завершиться на нашей стороне после ответа EasyWeek» — the
  deadline expired between calls, after EasyWeek had answered: a slow database
  during an identity recheck, say. Neutral on purpose — EasyWeek did answer, and
  the check still did not finish, so no count is shown.

An unavailable history is never shown as zero visits, and no count appears for
an answer that was not read.

The check writes nothing: no status, no reason, no counter, no consent, no UUID,
no phone, no entitlement. It holds no database lock while the API is read.
Having looked at the row grants nothing — automatic eligibility still requires a
source and current `visits_total` of exactly 1 with a paired timestamp, and
reading the API produces neither. The screen says so on every answer, and a
refusal says only that this check changed nothing: if another tab has already
included the person, the refusal reports that decision instead of claiming the
row is still excluded.

**What a manual decision means.** If an operator decides to include the person,
use the existing single **Add recipient** with their phone number. The same row
becomes `operator_manual_selection`, its original verdict is kept in
`auto_excluded_reason`, and no second row is created. It is recorded as a
person's decision, not as a proven first visit: the source-proof columns stay
NULL and a database CHECK keeps them that way. A matching opt-out still blocks
the addition, and a frozen or already-used preview still refuses it. The §44
list mode «предыдущий визит в Altegio / ноль записей EasyWeek» does not apply to
this case.

## Live visit history before a new preview publishes its audience

A counter inside a webhook is a claim about a moment that has passed. The number
of visits a person has made is a property of their whole history, and only
EasyWeek holds that. So for every new `new_clients_monthly` preview, each
locally proven candidate is re-proven against a read-only GET of its own source
booking and of its customer's complete booking list **before** the automatic
audience is written.

**The case this exists for.** One customer, two different completed and
non-cancelled October bookings. EasyWeek delivered `booking-succeeded` for the
first with `visits_total=0` and for the second with `visits_total=1`. Both were
stored, and the local pre-selection took the second delivery for a first visit:
on its own terms it is a textbook proof — source counter 1, current counter 1,
paired timestamp. The full history showed two completed visits and nothing
booked ahead, so the voucher was about to go to somebody who had already come
back.

**What the live check requires.** The source record is bound by its exact
booking UUID and the registry's `location_uuid`; the customer comes from that
booking's own `customer.uuid` and is re-read directly; the history is that one
card's workspace-wide booking list, read to the end under the existing
pagination contract. Clients are never joined by name or by a matching phone
number. A reassigned booking or an ambiguous identity gives no right to include
the row.

**Whose history it is.** A booking can move to another customer after the
original event. The preview compares the current booking owner with the
recipient's stored EasyWeek UUID and the workspace's numeric↔UUID bindings.
It checks both directions of the binding whenever the local numeric ID is
available. A duplicate or conflicting binding blocks the row.

For an older card with no independent UUID binding, §44.2 requires the phone
captured in that booking's own delivery. The local identity check finishes
before the preview waits for a read permit or calls EasyWeek. Across all pages
of the workspace phone lookup, the metadata and distinct rows must account for
the full declared result. Exactly one customer must hold the number, and that
UUID must match the current booking owner. The direct card read, the independently
captured number, and the address that will actually appear in the preview must
all agree. A missing first name in the listing is acceptable for this identity
check. Two customers sharing a phone cannot identify which customer owns the
visit.

With an independently established UUID binding, a new phone can be used for a
new preview when the current EasyWeek card confirms that address. The final
check before freezing an earned recipient also verifies the outgoing address
from the snapshot. It reads the complete workspace phone listing and the
matching card, including when the customer's UUID is already bound. Two distinct
customers sharing a number block the row. If two pages repeat the same UUID for
a declared total of two, the listing is incomplete and the row also stays
blocked. A proven change to the same customer's number is supported when the
new preview and the current unique destination agree.
If the snapshot, local client and bound card agree on a number too short for
the lookup, Ops shows `customer_phone_unusable` with local origin. The search
stops before its GET. Earlier reads and confirmed visit counts remain visible.

The preview and the final earned-recipient check read the UUID and phone
directly from the customer card returned by `EasyWeekClient.get_customer()`.
The client has already removed the HTTP envelope. A `data` field inside the
card can be null or contain other fields without affecting the decision.
An outer response of `{"data": null}` contains no card and blocks admission.
If the final card identifies a different customer or fails to confirm the
destination phone, Ops retains the visit counts and blocks the composition.

The final booking GET checks the booking and owner UUIDs on the object returned
by `EasyWeekClient.get_booking()`. The client unwraps the response once. A valid
booking can carry an extra `data: null` field alongside its UUID. An outer
response of `{"data": null}` contains no booking and fails the check.

On the final booking GET, a different booking UUID produces
`easyweek_campaign_booking_uuid_mismatch`. For the requested booking, a
missing customer UUID produces `easyweek_campaign_source_customer_uuid_unproven`
and a different customer produces `easyweek_campaign_source_booking_owner_changed`.
If the same owner is present but other booking fields changed, Ops shows
`easyweek_campaign_source_booking_changed_during_check`. Each refusal blocks
the composition and retains the visit counts established earlier in the check.

| Reason on the row | What the check established |
| --- | --- |
| `easyweek_campaign_source_booking_owner_changed` | The current booking owner conflicts with the established binding, or the owner changed during the voucher recheck. |
| `easyweek_campaign_candidate_identity_ambiguous` | The available bindings or the workspace results cannot identify a unique matching customer. |
| `easyweek_campaign_candidate_identity_listing_incomplete` | The customer listing could not establish complete coverage or supplied unusable data. |
| `easyweek_campaign_candidate_contact_not_confirmed` | The required phone is missing or the listing, direct card and intended address disagree. |

These decisions occur before the history is used to admit the recipient. A
temporary provider failure retains its API reason and retry status. An explicit
provider cooldown retains the throttling reason. Visit counts remain unknown
when the customer's booking history has not been read.

Then, as of one server moment:

* exactly one completed, non-cancelled visit **as of the cutoff** in the whole
  available history, and it must be the source visit;
* that source visit inside the selected branch's calendar period;
* no active future booking.

"As of the cutoff" is part of the rule, not a detail. A row whose visit has not
started yet cannot be a visit that has happened, whatever flag it carries — the
provider may answer a minute or an hour after the cutoff was taken, and by then
a booking for tomorrow can already read as completed. Counting it would make the
snapshot depend on how long the read queued, and two rows of one preview could
be judged against two different "nows". Such a row is not lost: it still starts
after the cutoff, so it is an active future booking and is reported as one.

**One rule, at creation and at the re-check.** The §44.4 live guard applies the
same classification as preview creation, from the same code: the same counting,
the same cutoff handling, the same period boundaries, the same identity chain
and the same order of refusals. Before this it counted completed visits over the
whole history and asked neither whether the single visit was the source visit
nor whether it fell inside the campaign's period — so a preview could refuse a
row that the guard would then pass, and an operator had no way to tell which
answer was real. The one difference is deliberate: the re-check's cutoff is its
own moment, because §44.4 asks what is true now.

Visits before the period, returns inside the month, and returns between the end
of the month and the moment the preview is created all count — including at
another branch of the same workspace and for another service. A cancellation
proves nothing, and neither does a start time that has merely passed.

**Period boundaries, time zone and cutoff.** The period is the half-open
`[period_start, period_end)` the run was created with, used as absolute
instants — the same two values the local pre-selection matched `Record.starts_at`
against, so the two phases cannot disagree about which month a visit belongs to.
One server moment, taken before anything is read, is the cutoff for the whole
preview; the moment each row's history was actually read is recorded separately,
per row.

Those two instants are now the branch's own month. The form sends the two
calendar days an operator picked, and the server resolves them in the branch's
zone (`EASYWEEK_BRANCH_TZ`, Europe/Berlin by default): local midnight of the
first day, inclusive, to local midnight of the day after the last, exclusive.
The browser cannot do this — the right offset is the branch's, not the
operator's laptop's, and the two ends of a month that changes to winter time sit
at different offsets. Before this the form sent `T00:00:00Z`…`T23:59:59Z`, which
for a German branch is two in the morning on the first to one in the morning on
the first of the next month: a visit at half past midnight on 1 November counted
as an October first visit, and one at one in the morning on 1 October did not.
Daylight saving needs no special case, because each boundary is resolved on its
own date and everything downstream compares instants.

A request that carries both representations and makes them disagree is refused
rather than silently resolved one way, and "agree" is exact: the instants sent
must BE the interval those days name, in one of the two shapes this campaign has
used — the branch's own bounds, or the legacy `00:00:00Z`…`23:59:59Z`. Anything
else is a 422, including the plausible near-misses: a UTC-midnight half-open pair,
and an end resolved at the month's starting offset for an October that changes
offset halfway through. Comparing only the UTC dates let both through and the
server then stored instants the caller never sent, which is a silent substitution
for everybody except the Ops form.

The calendar fields are refused outright for a non-EasyWeek request. A request
that carries only instants — every other consumer of the endpoint, Altegio
included — keeps the contract it had, with no resolution applied to it.

**And every EasyWeek screen names those two days.** The new-mailing form, the
campaign page («Календарный период филиала»), the voucher preparation and freeze
pages, the batch listing, the booking report and the voucher report all print
`2026-10-01..2026-10-31`
for a full Karlsruhe October, and `2026-10-05..2026-10-09` for a range. They used
to take the first ten characters of the stored instant, which for a correctly
bounded October is `2026-09-30`: the period was right and the label named the
previous month, which is worse than either. The instants are still shown in full
beside them, because a reader checking a boundary needs them.

The branch calendar is EasyWeek's, and only EasyWeek's. An Altegio run gets no
calendar row and no `period_first_day`/`period_last_day`: stating a branch
calendar about a run that was never created under one would describe it with the
wrong rule, and Altegio's own screens and every other consumer of the API read
exactly what they always did.

**One voucher per customer and campaign period.** The production batch
header stores the interval the operator froze. Both the old UTC form
(first day at `00:00:00Z`, last day at `23:59:59Z`) and the branch-local form
(local midnight through midnight after the last day) can represent the same
calendar days. Other intervals keep their exact instants. The snapshot batch
and manual canary continue to use their own entitlement ledgers.

FREEZE checks the header period for every selected customer, once in the plan
and again under the customer locks before reserving a slot. A prior header
covering the same days blocks a second voucher. The unique index on the slot
protects concurrent reservations.

A historical slot for 1–28 October may already occupy the UTC key for
1–31 October because an earlier writer used the duration to infer a full
month. Its header still records 1–28 October. In that case a genuine 1–31
October wave uses the equivalent branch-local key for that customer. Other
customers in the same batch use the normal UTC key when available. Both keys
are derived from the chosen days, and the historical slot and its signed
batch keep their original values.

**Where the facts are.** The run meta carries `live_history_check` with the
cutoff, the start and end of the live phase, and counters that are deliberately
not fewer: `history_candidates`, `history_checked_candidates`,
`history_not_attempted`, `history_verified_first_visit`,
`history_proven_exclusions` and `history_unverified_candidates`. "Checked" is
decided by whether a request **actually started** for that row, which is counted
rather than inferred from the reason code: a row whose branch had left the
registry, or whose client could not even be constructed, has a perfectly definite
reason and nobody ever asked EasyWeek anything about it, while a row that began
reading and ran out of time was very much asked. Totals built on the reason code
claimed verification in the first case and denied it in the second.

So a row the phase never reached is `history_not_attempted` and is never added
to the checked ones, and "unverified" is "we read and could not conclude", never
added to the proven exclusions. Those totals and the per-row answers reconcile:
`history_candidates` equals the number of rows carrying a check, and each of the
three outcome counters equals the number of rows in that state.

The attempt is counted where it actually happens: immediately before the request
is handed to the transport, the client's own repeats included. Counted at the
caller it was counting intentions — a call the quota refused before it reached the
network looked like a request, and three attempts behind one call looked like one.
So a row refused before its permit shows zero attempts and no GET, and one retry
shows two. The number of requests and the number of CHECKED CLIENTS are separate
figures and are reported separately.

Per-row JSON records `requests_started` across stages and retries.
`response_received` refers to the **deciding stage**. A 404 or 429 received
at that stage records an EasyWeek response and its HTTP status. A transport
timeout records an attempt with no response. A completed booking GET followed by
a local database connection refusal records that GET and the reason
`easyweek_campaign_local_database_unavailable`, with local origin and no
provider response to the deciding check. The preview withholds this row and
retains independently verified rows. Failure to open the shared client records
zero GETs for every candidate.

After HTTP 429 or 503, a deadline or a local quota limit can stop the next
attempt during the retry delay or the permit wait. If the repeat never left,
the row keeps the received HTTP status and reports why it stopped. Once a new
GET starts, its own outcome determines the response fields. A repeat that
times out on the wire has no response, even if the previous GET returned 503.
After retries are exhausted, the voucher screen and recipients JSON show a
temporary provider error for a received HTTP error. A transport timeout shows
that the deciding read received no response.

When a row's own `Retry-After` rules out a repeat, it records
`fact_source=easyweek` and its own HTTP status. When another request imposes
a pause that rules out the row's next GET, the row records `fact_source=local`.
The following examples start with a successful booking GET and show the
recipients JSON for the row waiting to read the customer card.

| When the shared cooldown blocks the next GET | `requests_started` | `response_received` | `http_status` |
| --- | --- | --- | --- |
| Before the first card GET | 1 | false | null |
| After the card GET timed out, before its retry | 2 | false | null |
| After the card GET returned HTTP 503, before its retry | 2 | true | 503 |

Older snapshots may contain `requests_started: null` and a default
`fact_source: "easyweek"` even when the reader could not open. The display
preserves unknown attempts when the saved fields cannot settle the question.
A proved source booking or a returned page establishes an earlier read. A
saved 404 reason establishes a response at that stage. A duplicate booking UUID
detected while parsing a history page also establishes receipt of that page.
The HTTP status stays unknown when the snapshot did not record it. A successful
earlier page alone says nothing about the response to the next GET. Losing the
branch from the registry before any GET establishes that the row was never requested.
Opening a historical snapshot reads its saved evidence without modifying it.

The key is recorded for every new EasyWeek preview, including one with nobody to
verify, which then says `history_candidates: 0`. That is why the key's absence
means something on its own: a snapshot with no `live_history_check` at all was
created before this check existed. A screen that collapsed the two would
describe a historical snapshot as a verified empty audience. Each row carries its
own PII-free facts — visit counts in, before and after the period, the
future-booking state, the reason and the read moment — in the recipient's own
snapshot, on excluded rows as well as published ones, so an exclusion can be
investigated without reading anybody's history again.

**What the operator sees, and the four answers they must be able to tell apart.**
On the preview page, on `/ops/campaigns/<run_id>/recipients` and in the
recipients JSON (`history_check`), built once on the server so the three cannot
disagree:

* «В периоде кампании — 2 завершённых визита. Активная будущая запись: нет.»
* «В периоде кампании — 1 визит, после окончания периода клиент вернулся ещё
  раз (1 визит).»
* «Есть активная будущая запись.»
* «Историю не удалось проверить: <причина>. Число завершённых визитов
  неизвестно. Активная будущая запись: не проверено.»

The future-booking state has three values — `present`, `absent` and
`unchecked` — and a visit count is printed only when a complete history was
actually read. An unverified row never shows a count of zero, and it is never
shown in the colour of a row that was checked and refused. The same tri-state
now runs through the voucher delivery proof: a refusal about the number of
completed visits no longer carries `active_future_booking_present`, which was a
reason derived from a default rather than from evidence.

**Check stages.** All surfaces use the server's `stage`. A verified recipient
has `verified`. A proven business exclusion has `proven_exclusion`. An
in-flight read that expired has `timed_out`. A row with zero requests has
`not_attempted` unless local evidence already proved an exclusion.
`unverified` covers inconclusive reads and older snapshots whose saved fields
cannot establish whether a request was made.
The badges on the recipients page and in the recipients table follow those
values, so "we never asked" is never drawn like "we asked and were refused".

**«Проверить состав» says the same things, in three separate blocks.** The
composition check in «Ваучеры» shows, per row:

* **Причина** — the reason as it was DECIDED, in the vocabulary it was decided
  in, plus the system that decided it ("по локальным данным" or "по ответу
  EasyWeek"). This phase translates every reason into its own vocabulary, twice
  counting the production phase, so without this an operator read
  `customer_history_incomplete` for an unprovable identity and could not tell
  our own records from the provider's answer. Both are carried through
  unchanged — `origin_reason` and `origin_source` — rather than re-derived,
  because a translated code cannot be worked back;
* **Известно локально** — the local chain's own findings, including a future
  booking this workspace already has a record of
  (`easyweek_campaign_future_booking_known_locally`), which may appear after the
  preview was published. A row the local chain decided carries facts of its own
  now: it says "решено по локальным данным, без запросов к EasyWeek" and names
  the reason, where before it arrived with no history data at all and the screen
  reported that as "no historical check data" — sending whoever read it to look
  at EasyWeek for an answer that was never there;
* **Подтверждено EasyWeek** shows the completed history, the visit counts before,
  during and after the period, the future booking state and the check time.
  «EasyWeek ответил не полностью» identifies an incomplete provider response.
  «Попытка чтения EasyWeek» identifies a request whose response was unavailable.
* **Не проверено** — what the read did not establish, including how many requests
  a timed-out read had made.

They used to be printed as one list, where "our own records show a booking ahead"
looked exactly like "EasyWeek says there is a booking ahead" — two findings an
operator acts on completely differently. It is the same server-side view the
preview screens use, so one screen cannot say "proven" where another says "not
verified".

The cases an operator must be able to tell apart there: two visits in the chosen
month; a return after the month; the source visit moved out of the period (for
example a single October visit that the provider now places on 2 November, while
the local record still says October — refused as
`easyweek_campaign_source_visit_outside_period`, with "0 in the period, 1 after
it"); the source booking and its row in the history disagreeing about time or
state (`easyweek_campaign_source_booking_state_mismatch`, whose sentence now
reaches the screen — every counter looks ordinary in that case, so a sentence
built from the numbers alone said nothing about the cause); an active future
booking; and a history that could not be read, which prints no number at all.

A row no live read covered **says so**: «Исторических данных о проверке нет:
живая сверка истории эту строку не покрывала.» Blank was worse than wrong — a
blank cell next to a candidate row reads as a clean result. Historical approvals
and digests are unaffected: these facts are shown to the operator and are not
part of anything signed.

**Labels mean what they say.** The local segmenter's durable proof is named as
local evidence («локальное доказательство сегментатора») on every screen,
because since this check it is no longer the whole answer — whether EasyWeek's
own history agrees is a separate column. Four states stay distinct: local
evidence recorded, a first visit confirmed by the live read, a proven exclusion,
and a check that did not complete.

**Reliability.** Every EasyWeek read happens outside the write transaction, with
no lock held — the identity lookup included, which opens its own short read-only
session between requests. The publication of the rows and the counters is one
transaction. The phase is bounded in time, in pagination, in per-candidate time
and in concurrency, with a process-wide gate so that two operators creating
previews for two different branches share one workspace quota. `Retry-After` and
the retry schedule belong to the client. A 429, a timeout, a 5xx, an incomplete
history, a changed identity or a database failure all withhold the row, each
with its own stable reason; a proven business exclusion and a technical
uncertainty are never reported as the same thing.

**The read allowance.** EasyWeek allows 60 requests a minute per key, and the
key is one workspace's: previews for two branches created at the same moment,
the voucher stages and a webhook's own lookup all spend from the same 60.
Concurrency does not bound that — two reads at a time, half a second each, is a
hundred and twenty a minute — so a process-wide sliding-window limiter counts
every GET that leaves this process, the client's own retries included, and keeps
a margin below the documented ceiling (`WORKSPACE_READ_BUDGET_PER_MINUTE`). When
the next permit is further away than the phase may wait, the row is withheld as
`easyweek_campaign_api_quota_exhausted` — a temporary inability to read, never a
malformed response and never a fact about the customer.

**Queueing for a permit is not EasyWeek being slow.** Three reads for each of
twenty-one people is sixty-three requests against a fifty-a-minute window, so
somebody always waits — and a per-candidate READ timeout that counted that wait
expired on most of a perfectly healthy preview. The wait is therefore handed back
to that timeout as it happens, while the phase's own overall budget is unchanged:
that is the bound §47.1 asks for and it stays where it was. Every actual GET
spends exactly one permit, pages and the client's own retries included.

**`Retry-After` is honoured, not shortened, in either form.** A server-provided
delay used to be clamped to the client's ten-second ceiling and then slept on, so
`Retry-After: 60` was answered by a repeat request at the tenth second — against
a key that had just been throttled. The ceiling is now a limit on **waiting**,
not on the value: a longer delay abandons the attempt and the row is withheld as
`easyweek_campaign_api_throttled`, which says the workspace is rate-limiting
rather than that a request failed. Shorter delays are waited out in full. Both
forms RFC 9110 allows are understood — delta-seconds and an HTTP-date — because a
server picks the form, and a client that understood only one read the other as
"no instruction at all" and went straight back to its own backoff.

**Concurrent previews share the workspace cooldown.** Time spent waiting for
a permit or for a provider-requested delay pauses the per-customer read timer.
The overall preview deadline keeps running. If a longer preview is already
waiting and the known cooldown reaches or exceeds a second preview's deadline,
a row waiting for a concurrency slot, quota permit or retry delay records
`easyweek_campaign_api_throttled`. Each row retains its own number of GETs
already started. The waiting row starts no further GET. A row that received the
429 counts that GET. A waiting row retains the throttling reason if either
its own read timer or the overall preview deadline expires before it processes
the cooldown notification. If either deadline expires while the row is awaiting
an HTTP response to a GET on the wire, the row records
`easyweek_campaign_history_check_timed_out`.

**Migration stops on a long booking-creation cooldown.** For both single-booking
and cart creation, a 429 with a delay greater than ten seconds (given in seconds
or as an HTTP date) ends the creation attempt immediately. Bulk apply records
the rejected row as `failed` with reason `easyweek_rate_limited` and halts before
claiming or posting the next ready row. Short delays are honoured when a retry
remains. A positive delay on the last allowed attempt also halts bulk apply.

The retry hook a caller installs to pay for its repeats lives in a context
variable, per task, not on the client. One client is shared — one per preview,
and two previews run against one workspace at once — so an attribute was a single
slot for all of them: the second caller's `with` block overwrote the first's, and
restoring "the previous value" on exit is only correct while the blocks nest,
which across concurrent tasks they do not. One preview then spent permits on
another's deadline, or on none at all.

**Logs.** Every URL this phase builds names a human: `/bookings/{uuid}`,
`/customers/{uuid}`, `?customer_uuid=...`. The transport loggers are silenced
and scrubbed before the HTTP client is constructed, not merely before the first
request — a client can log while it connects — so no identifier reaches a
container log on either a successful or a failed read.

**A publication that cannot commit.** A refused flush, a lost connection or a
cancelled task used to leave the run `running` for ever. The failure alone does
not say what happened: a connection lost before `COMMIT` wrote nothing, one lost
during it may have written everything. So the state is read rather than assumed.
If the commit turns out to have landed, the snapshot is reported as published,
because that is what the database holds. If it did not, the run is settled to
`failed` with `campaign_preview_publication_rolled_back`. Only `running` is ever
changed, and only to `failed`: a run another process has finished, failed or
re-queued is left exactly as it is. After a confirmed rollback there is no
hanging run and no partial audience — the publication is one transaction, so
either every row and counter is there or none is.

Cancellation takes the same path, and now from **every** stage from the moment
the `running` row has an id: the commit that creates it and the closing of the
session that created it included, then segmentation, the wait for a read permit
and a live GET.

That first window is a real one. The id is recorded after the flush and before
the commit, and the guard starts there, because a cancellation delivered inside
the commit or while the creating session closed used to leave a committed
`running` run with nobody holding its id — the one state nothing downstream can
settle. What actually happened is read rather than guessed: if the commit landed,
the run is settled to a terminal status; if it rolled back, there is nothing to
find and nothing to do. It used to be caught only around the final transaction, and a
cancellation is a `BaseException` that walks straight through `except Exception`
— so a task cancelled while a request was in flight left the run `running` for
ever, with no snapshot, no failure and nothing for an operator to retry. Such a
run is settled to `failed` with `campaign_preview_cancelled`, which is its own
reason because nothing was written and nothing was rolled back: there is no
partial audience to look for, only a run that was stopped. The settlement is
shielded, so the cancellation that reached the caller does not also abort the
read that decides the status, and it is idempotent — the publication's own
handler may already have settled the run, in which case this one finds a
terminal status and changes nothing.

**What this does not change.** The manual basis `operator_manual_selection`, the
zero-counter diagnostic and its separate history check, the protection against
issuing a voucher twice, the fences and the separate send authorisation all
continue to apply. A client whose delivery reported the counter `0` is not moved
into the audience by any of this. Earlier previews are not recalculated, and a
snapshot created before this check simply carries no facts — which every screen
reports as "not checked" rather than as a failure. Verifying the composition at
preview time does not replace the §44.4 re-check before freezing and sending.

## Creating a new mailing in Ops: EasyWeek only

`/ops/campaigns/new-clients` opens in EasyWeek mode and the operator chooses one
branch from the server-side registry. The template lookup and the preview
request both name `easyweek` explicitly. The provider select, the Altegio
cabinet select, the loyalty-card type, the follow-up block, the Run button and
the progress panel are removed, not hidden — together with the background reads
that hung off them, so the page no longer asks for Altegio card types,
templates or previous-period loyalty cards when it loads.

The two period fields are calendar days, inclusive at both ends, and they are
sent as days: the server resolves them in the branch's own zone, as described
above. A preview opened from history prefills them from the branch-local days
the server derived, not from the first ten characters of the stored instant —
for a correctly bounded October that string is 30 September.

A new Altegio mailing cannot be created from Ops through any path. The campaign
list and the run detail page no longer offer Run, Run from preview or Run again,
and an old `?from_preview=<id>` link to an Altegio run explains itself and links
to that run's own history instead of filling the form. An EasyWeek
`?from_preview=<id>` link still opens its snapshot read-only, with the branch and
period frozen, and starts no new history check: opening a historical snapshot
shows what it was published on. A fresh composition check, with its own
timestamp, is the one in «Ваучеры».

Everything about reading history is unchanged: the campaign list and its
provider filter, direct links, recipients, reports, progress and every stored
Altegio value. The loyalty-card cleanup endpoints
(`/ops/campaigns/outstanding-cards`, `/ops/campaigns/bulk-delete-cards`) and
every other campaign API are untouched; only the panel that drove them from this
form is gone. The UI change grants no new authority to issue vouchers or to send
in any branch.

## Read-only voucher evidence

The only confirmed Public API voucher-template identity is UUID
`49bc000c-c3a6-47c7-bdfd-b8ccd3ae2677`. Numeric dashboard identity is not an
API identity. An administrative edit page is not a customer purchase URL and
must never be placed in a job, outbox row or Meta parameter.

The readiness probe uses only reviewed GET operations:

- `/workspace`;
- `/locations`;
- `/voucher-templates`;
- `/voucher-templates/{voucher_template_uuid}` with the exact confirmed UUID.

The observed template is connected to all three branches, not Karlsruhe only.
It is disabled for online sales. Website or marketplace visibility does not
override that fact. The API supplied no proven customer-facing purchase URL,
and the application does not synthesize one.

`cost=1500` and `value=1500` in EUR are shown as an observed €15 monetary
nominal. Text containing `10%` is not machine-readable discount proof.
`validity=null` is reported as `unproven_or_unlimited_per_api`. Template and
voucher counters do not prove an issuance contract.

## Non-persistent calculation evidence

A separate operator command proves that the officially non-persistent
`POST /orders/calculate` returns a supported invoice for one €15 voucher line
and persists nothing. It is documented in
`voucher_contract_evidence_runbook.md`.

It is a manual command and nothing else: `GET /ops/campaigns/new-clients/readiness`
stays GET-only and never issues that POST, not even with
`include_gift_card=true`. It never follows a redirect, so it can never reach the
persistent order endpoint. Its `exit 3` means UNKNOWN and must not be wired to an
automatic re-run; `--help` exits `2`, so only a confirmed run with a proven
report can return `0`. A green run is momentary operator evidence, is stored
nowhere, and is not send authorization — `issue_contract_ready`,
`delivery_authorized` and `ready_for_send` stay `false` in every report, and
`gift_card_online_sales_disabled`, `gift_card_public_url_unproven`,
`gift_card_semantics_unproven`, `gift_card_issue_contract_unproven` and
`campaign_execution_not_authorized` are unchanged by it.

## Required evidence before a later send PR

The next separately authorized PR must prove gift-card issue/sale semantics,
then implement the write path and controlled delivery. It requires:

- a supported way to issue or sell one customer voucher;
- idempotent write identity;
- a customer-facing purchase URL or an individual voucher code;
- reconciliation after an unknown write result;
- exact product semantics and any required branch restriction;
- a controlled canary with an explicit rollback/reconciliation procedure.

Until every relevant proof exists, EasyWeek campaign and gift-card send-real
remain fail closed.

## Development boundary

Do not run production commands, authenticated production probes, CRM mutations,
voucher/POS writes, or customer sends while developing or reviewing PR-15.
Validation uses local tests and a disposable PostgreSQL 16 instance only.
