# Production EasyWeek voucher mailing — runbook (fixed €10 gift product)

The working mode for new mailings: a real operator-curated list, **one €10 voucher per
recipient**, issued for **€0 through Aktionsgutscheine**, one WhatsApp message each.
New mailings use schema `4`; existing schema `1`–`3` retain their original prices,
accounts, authorizations and bindings. See §15 for the owner-approved free-issue
change and the isolated browser test. Every stage is confirmed separately, in
the browser. There is no control that runs two stages, and there will not be one.

The voucher is single use, valid for one month **from activation**, with any
unused balance forfeited. Receiving the WhatsApp message does not start or
restart the term. Approval TTL remains a separate 30-minute authorization rule.

**The voucher term is EasyWeek's responsibility (plan §45.4, owner decision of
08.10.2026).** This replaces the former rollout blocker, under which the absence
of issued-voucher dates refused CREATE, PAY and DELIVER for every schema 3
mailing.

* **Who answers for the term.** EasyWeek controls validity, the remaining balance
  and redemption. The product contract — single use, one month from activation,
  unused balance forfeited — is proven against the product and stated in the
  approved message. That is the condition the recipient is promised.
* **What the application does NOT do.** It does not prove the activation instant
  or the expiry boundary of an individual issued code, and it never reports that
  it did. Reports name the responsible party instead:
  `issued_voucher_validity: provider_managed` for schema 3/4, `not_applicable` for
  the historical €15 contracts, `not_required_for_refund` for a refund. The old
  `issued_validity_capability_proven` boolean is gone rather than set to `true`.
* **What an artifact without dates means now.** A correct issued voucher that
  carries no activation or expiry field is the ordinary case. It does not block
  CREATE, PAY or DELIVER, and it does not raise `reconciliation_required`.
* **What still refuses a send.** A supported, unambiguous statement from EasyWeek
  that the voucher is unusable — `is_expired: true`, `status: "expired"`, or an
  `expires_at` / `valid_until` already in the past — refuses DELIVER with
  `voucher_production_voucher_expired`, at both boundaries: when the stage plan is
  built and again on the last order read before the send claim. Undocumented
  provider fields are not invented, and a future date is still not a proof.
* **Different from "cannot read it".** An order or voucher line that cannot be
  read, or a code that does not match its binding, is refused by the order,
  payment, artifact and binding checks — `voucher_production_order_unproven`,
  `voucher_production_order_not_paid`, `voucher_production_artifact_unproven`,
  `voucher_production_binding_mismatch`. That is a separate answer from "this
  artifact carries no optional date", and an external API failure is never
  positive evidence.
* **No substitutes.** Nothing replaces a term here: not the age of a preview or a
  batch, not the CREATE or PAY instant, not an arbitrary limit in hours or days,
  not a manual per-code date confirmation, and not a mandatory diagnostic before
  each mailing. The 30-minute approval TTL stays a check on how fresh a
  permission is and is never read as a voucher's term.

Every other guard is unchanged: the exact product and nominal, UUID-first
identity, the paid-order proof, composition and opt-out, the exact APPROVED Meta
template, HMAC binding, the financial CHECK constraints, entitlement and dedupe,
approval binding to operator/stage/batch/slots, one attempt per slot, and no
refund after a send claim.

Read `docs/easyweek/INTEGRATION_PLAN.md` §§42–45 before the first action.
§44 adds UUID-first customers, a checked phone list and mixed earned/manual batches.

> **This runbook does not authorise anything.** Each real payment and each real
> Meta POST happens only after the owner approves that specific stage and the
> voucher text and terms. A previous approval never carries over to the next
> stage, to the next batch, or to the next month.

**Who does what**

| | |
| --- | --- |
| **Administrator**, once per deployment | §§1–4: variables, migration, the executor, the post-deploy checks |
| **Operator**, every mailing | §§5–9: the whole process, in a browser, with no commands at all |

§43 replaced the CLI as the way a mailing is run. `freeze`, `create`, `pay`,
`deliver` and `refund` on the command line now **refuse** with
`voucher_production_cli_mutation_closed` and do nothing. `status`, `plan` and
`reconcile` still read and still diagnose — see §10.

---

## 0. What this costs and what can go wrong

| | |
| --- | --- |
| Value per recipient | New schema 4: €10 (1000 minor units); historical schema 3: €10; historical schema 1/2: €15 |
| Issue price per recipient | New schema 4: €0; historical schema 3: €10; historical schema 1/2: €15 |
| Total nominal exposure | Actual eligible `recipient_count × face value`, equal to what the operator confirmed; **not a cash receipt** |
| Total issue price | New schema 4: €0, separately displayed and bound to authorization |
| Maximum Meta messages | one per slot, one attempt each, for the lifetime of the row |

**There is no recipient ceiling, and the operator states the size.** A ceiling
invented here would be this tool deciding how large a real campaign may be, and
one an environment variable could raise would not be a ceiling at all. What
replaces it is an arithmetic identity confirmed before the freeze:

```
approved_exposure_minor = expected_recipient_count * 1000
```

Both numbers must describe the full active snapshot exactly. A wrong count or a
wrong total refuses the **whole** freeze: nothing is truncated to the number that
was typed, nobody is dropped, and the tool never picks a number for anybody.

**A mailing can end up partial, and that is by design.** Slots are walked in slot
order and the first outcome that cannot be proven stops every slot after it **in
that batch**. A realistic bad day on a list of twenty is: nine created and paid,
one unknown, ten never attempted at all. The mailing page says exactly that, per
recipient, and the batch stays halted until a human resolves the one that went
wrong. Other mailings are unaffected.

**Batches are plural.** One preview is frozen into at most one batch, ever;
`campaign_run_id` is UNIQUE. Slot numbers repeat across batches by design — a
slot is a position inside one frozen composition, never a global identifier.

**One voucher per person per campaign period.** The entitlement key is
`provider + company + campaign + customer UUID + both period bounds`, unique
across all production batches in PostgreSQL. The same person in two previews for
the same wave is refused; in a different wave they are allowed, because that is
what a monthly campaign means. **The preview period is the entitlement, not the send date.** A manual
Altegio addition may sit in a later campaign preview; its operator attestation
is shown separately and does not assert a first visit in that preview period.
Do not change the period, basis or provider to evade an existing conflict.
This is not universal protection against historical gifts across providers.

---

## 1. Administrator: environment

Both compose files are in use; every command below runs in the `altegio-api`
container.

```bash
cd /opt/altegio_bot
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml ps
```

### 1.1 The variables this phase reads

All empty or false by default. **The operator never edits any of them**, and they
are not changed between mailings.

| Variable | Meaning |
| --- | --- |
| `EASYWEEK_VOUCHER_PRODUCTION_MAILING_ENABLED` | the production fence. False ⇒ production stages refuse before any HTTP request, the read-only plan included. The separately fenced isolated owner test in §15 requires this fence to stay false |
| `EASYWEEK_VOUCHER_PRODUCTION_MAILING_STAFFER_UUID` | **the one approved issuer** — see §2 |
| `EASYWEEK_VOUCHER_PRODUCTION_MAILING_ACCOUNT_UUID` | the approved POS account: Aktionsgutscheine for new schema 4, Card for historical schema 3. A mismatched account refuses; no fallback or name-based selection |
| `EASYWEEK_VOUCHER_DELIVERY_HMAC_KEY` | ≥32 bytes; binds each issued code to its batch and slot |
| `EASYWEEK_VOUCHER_DELIVERY_HMAC_KEY_ID` | names which key produced a stored MAC |
| `EASYWEEK_VOUCHER_PRODUCTION_EXECUTOR_ENABLED` | this deployment runs the dedicated executor — see §3 |
| `EASYWEEK_VOUCHER_PRODUCTION_EXECUTOR_POLL_SEC` | how long the executor sleeps on an empty queue (default `2.0`) |

**Do not rotate `EASYWEEK_VOUCHER_DELIVERY_HMAC_KEY` or its key id for this
phase.** Historical bindings must stay verifiable; the key id is what lets an old
MAC be checked against the key that made it.

Ops authentication must be configured, because the new controlling actions
require a real browser session:

| Variable | Meaning |
| --- | --- |
| `OPS_USER` | the Ops account the operator logs in as |
| `OPS_PASS` | its password |
| `OPS_SECRET` | the key the session cookie and the CSRF token are derived from |

With `OPS_USER` or the signing key unset, every voucher-mailing action refuses
with `voucher_production_ops_session_required`. That is deliberate: the Ops
cabinet's historical door allows an unconfigured deployment through for read-only
pages, and a machine nobody finished setting up is the last place a voucher purchase
should be possible.

`EASYWEEK_VOUCHER_PRODUCTION_EXECUTOR_ENABLED=true` is **not** a second fence and
authorises nothing. With it true and the mailing fence false, every stage still
refuses. What it says is that this deployment runs an executor, so a confirmation
will be picked up rather than parked in a queue nobody drains.

Turning on the §36, §37.2 or §41 fence does **not** turn on this one, and this
one does not reopen any of them.

Two things keep working with the fence **closed**, deliberately:

- **status and every page**, because the moment you most need to read what a
  halted mailing left behind is just after an emergency `false`;
- **the delivery webhook**, because `delivered` and `read` are facts about
  messages that have *already* been sent, and dropping them would silently
  corrupt the record of a mailing that really happened.

---

## 2. Administrator: the one approved issuer

Every production voucher is sold by **one** EasyWeek staffer — the owner of all
the salons — whoever the client is, whoever served them, and whoever is logged
into Ops. The UI says so (*«Ваучеры оформляются от Юлии Мюллер»*) and offers no
way to choose or type a staffer.

Set `EASYWEEK_VOUCHER_PRODUCTION_MAILING_STAFFER_UUID` to the approved staffer's
EasyWeek UUID. **Placeholder in this document on purpose** — the real value lives
in the server's environment and in the owner's own records, and is deliberately
not in this repository, in any example, in any fixture or in any log line:

```
EASYWEEK_VOUCHER_PRODUCTION_MAILING_STAFFER_UUID=<approved-issuer-uuid>
```

### 2.1 What "approved" means here, and why a valid UUID is not enough

Eight people work at the Karlsruhe branch. Seven of them have a UUID that passes
every other check in this phase — the branch proof, the account proof, the
template proof and the live staffer listing all stay green while the vouchers are
issued by somebody the owner did not approve.

So the configured value is canonicalised and fingerprinted:

```
SHA-256( "easyweek-voucher-production-issuer-v1:" + str(UUID(configured_value)) )
```

and compared against a constant in the source
(`campaigns/easyweek_voucher_production/issuer.py`). Exactly one UUID on earth
satisfies it. This is an **identity pin**, not a secret, not authorisation and
not the voucher HMAC, and it is deliberately not a second editable environment
value: an expected fingerprint an administrator could set is a pin that pins
nothing. Changing the approved issuer is an owner decision and a line somebody
changes in that file, in a diff a reviewer reads.

Writing the UUID in upper case, in braces or without hyphens is the same
identity — it is canonicalised before hashing, so a cosmetic rewrite is not a
drift.

### 2.2 What is checked, every stage

| Check | Failure code |
| --- | --- |
| something is configured | `voucher_production_staffer_unconfigured` |
| it is the approved issuer | `voucher_production_issuer_not_approved` |
| they still belong to this location, from a **complete** catalogue walk | `voucher_production_issuer_membership_missing` |
| the UUID appears once, not twice | `voucher_production_issuer_membership_ambiguous` |
| the walk could be proven complete at all | `voucher_production_issuer_membership_incomplete` |

The last one is **unknown, not absent**. An unreadable or unprovable catalogue
blocks new stages rather than being read as "they have left": treating unknown as
absence would block a correct mailing, and treating it as presence would let an
unprovable identity sell vouchers. The catalogue is walked **once per stage**, not
once per recipient.

Any of these blocks new FREEZE, CREATE, PAY and DELIVER, for zero external calls.

### 2.3 What the issuer rule deliberately does not touch

- **An allowed pre-send refund.** A refund sells nothing and sends nothing, so it
  must not be stranded because the staffer setting was emptied, corrected or
  pointed at somebody new since the freeze. It keeps its own guards: the frozen
  order, the payment account, the fence, the MAC binding and the absence of any
  send claim.
- **Historical batches, orders and bindings.** A frozen batch keeps the staffer it
  was frozen with, forever. There is no automatic re-attribution.
- **Status, readback and reconciliation.** These stay available when the pin
  fails.
- **The payment account and the WhatsApp sender.** Separate concepts; choosing an
  issuer does not change either.
- **Who authorised the action.** The audit records the Ops account and a digest of
  its session separately from the EasyWeek issuer. With one shared Ops
  credential that identifies the **account and the session, not a person** —
  every audit row says so in `identification_limit`.

---

## 3. Administrator: migration and the executor

### 3.1 Migration

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run alembic current
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run alembic upgrade head
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run alembic heads
```

**What to check.** `alembic heads` must print exactly ONE revision and
`alembic current` must equal it. Do not compare either against a literal written
into this runbook: later phases add revisions, and a hard-coded head here would
send somebody looking for a drift that is simply the next PR.

For the repository state this phase ships with, that single head adds four tables
on top of §42's three:

| Table | What it holds |
| --- | --- |
| `easyweek_voucher_production_approvals` | one immutable plan per offer: the principal, the batch, the stage, the exact target slots, the count, the money, and its own expiry |
| `easyweek_voucher_production_operations` | the durable record that an approval was spent. UNIQUE on `approval_id` |
| `easyweek_voucher_production_stop_requests` | the operator's stop, one row per batch |
| `easyweek_voucher_production_audit` | who did what, when, to which plan and operation |

**Run the migration with the fence still closed.** The tables are created empty;
nothing about deploying them starts a mailing.

### 3.2 The dedicated executor

A confirmed stage is **not** executed inside the HTTP request that confirmed it.
It is stored in PostgreSQL first, and a separate **supervised service** runs it:
`altegio-easyweek-voucher-executor`, defined in `docker-compose.yml` next to the
other workers.

It is not something anybody runs by hand. A stage over a real list takes minutes
and must survive the request that confirmed it, the tab that was closed and the
process that was restarted — and an interactive `docker compose exec` gives it none
of that: the work dies with the terminal, and nobody can tell "still running" from
"died silently".

Start it with the rest of the stack:

```bash
cd /opt/altegio_bot
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml up -d altegio-easyweek-voucher-executor
```

Check it is up, and read its log:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml ps altegio-easyweek-voucher-executor
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml logs --tail 50 altegio-easyweek-voucher-executor
```

Set `EASYWEEK_VOUCHER_PRODUCTION_EXECUTOR_ENABLED=true` for the API as well, so the
UI knows a confirmation can be picked up. **That flag is a statement about the
deployment, not a health check**: it means "this deployment runs an executor", never
"one is alive this second". An executor that is down shows up as an operation
sitting in `queued` on the mailing page — that, and the service's own status, are
the real evidence.

**Supported topology: one API container and ONE executor, with no rolling
deploy.** The executor relies on that: a `running` operation it finds at start-up
cannot belong to a live process, so it marks every one of them `interrupted`
before taking new work. If a second executor were deployed by mistake, the
database still stops them both running one stage — the claim is
`FOR UPDATE SKIP LOCKED` plus a compare-and-set — but the supported shape is one.

It is deliberately **not** the generic campaign worker. That worker's purpose is
to retry what it finds, which is right for an idempotent job and catastrophically
wrong here: EasyWeek publishes no write idempotency key and Meta will deliver
twice. This executor has **no retry path at all** — no backoff, no attempt
ceiling, no requeue. There is no transition from `running` or `interrupted` back
to `queued` anywhere in the schema or the code.

#### Stopping and draining it

A SIGTERM is checked **between** operations, never during one, so a stage that is
mid-flight finishes and records its outcome. The service declares
`stop_grace_period: 120s` for that reason.

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml stop altegio-easyweek-voucher-executor
```

**If a stage outlasts the grace period** Docker kills it. That is not a lost
mailing and it is not a silent one: whatever each slot reached is already in the
per-item ledger, and the operation reads `interrupted` on the mailing page. It is
never retried — resolve it with «Сверить с EasyWeek» and then a fresh confirmation
for what is provably untouched (§9.4).

To stop a mailing **without** stopping the service, use the operator's own control
in §8 — final for a €10 mailing, a pause for a historical one. That is the ordinary way, and the only one
that leaves no operation in doubt.

---

## 4. Administrator: post-deploy checks with the fence CLOSED

Nothing here creates a batch, a voucher, a payment or a message. Do all of it
before the fence is opened.

1. `alembic heads` prints one revision, and `alembic current` equals it (§3.1).
2. Open `/ops/voucher-mailings` in a browser. Expect the page to render, the
   readiness panel to list the blockers by code, and the issuer line to read
   *«Ваучеры оформляются от Юлии Мюллер»*.
3. Request the same page **without logging in**. Expect a redirect to the login
   form, not the page.
4. With the fence closed, press nothing — but confirm the readiness panel names
   `voucher_production_disabled`. No value of any secret appears anywhere on the
   page; readiness is reported as reason codes only.
4a. On the same page, confirm the §45.4 wording and the absence of the replaced
   claims. Expect to read *«Срок действия и погашение контролируются EasyWeek»*
   and that the application does not confirm each code's activation and expiry
   dates. Expect **not** to find `voucher_production_validity_capability_unproven`,
   `voucher_production_validity_unproven`, the phrase about issuing and payment
   being closed, or any `issued_validity_capability_proven` /
   `issued_validity_proven` field. This is a read of the page only.
4b. Open an existing mailing page, if one exists, and confirm the stop control
   reads *«Остановить рассылку окончательно…»* for a €10 batch. **Do not press
   it.** Its dialog is what explains the terminality; reading the button label is
   the whole check here.
5. Confirm a mutating CLI command refuses and does nothing:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run python -m altegio_bot.scripts.easyweek_voucher_production_mailing create --preview-run-id 1 --batch-id 1 --apply --plan-digest x --plan-issued-at 2026-01-01T00:00:00+00:00 --confirm x
```

Expected: `"reasons": ["voucher_production_cli_mutation_closed"]`,
`"external_effect_attempted": false`, exit code 4.

This is the answer **whether the fence is open or shut**. Whether the CLI may
mutate is a property of the command, not of the deployment, so the closure is
checked before the fence — otherwise this smoke would come back
`voucher_production_disabled`, which proves the fence works and says nothing about
the closure you were checking.

6. Confirm the executor service is up and idle:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml ps altegio-easyweek-voucher-executor
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml logs --tail 30 altegio-easyweek-voucher-executor
```

Expect exactly one container, `running`, with an idle log and no queued operations.
Its own status is the evidence that it is alive — the `..._EXECUTOR_ENABLED` flag only
says this deployment runs one.

7. Confirm exactly one executor is supervised, not several:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml ps --format '{{.Service}}' | sort | uniq -c | grep voucher-executor
```

Expect the count to be `1`. Two overlapping executors are not a supported topology:
each interrupts the other's running operations at start-up.

**Then, and only then:** open the fence as a separate, deliberate administrative
step. Opening it creates nothing by itself — every stage still requires its own
confirmation in the UI.

**The first real mailing requires the owner's separate agreement**, and each
irreversible stage of it requires the owner's agreement again. Rendering a page
or seeing a green readiness panel is not that agreement.

---

## 5. Operator: prepare the audience

Everything from here on happens in the browser. No commands, no SSH, no digests,
no timestamps, no ids to type, no `.env`, no container restarts.

1. Build or open an editable EasyWeek Karlsruhe `new_clients_monthly` preview.
   Its automatic `earned_first_visit` candidates keep their source proofs.
   Historical canaries and frozen previews remain locked.
2. To add the transitional Altegio audience, paste one phone per line in
   **«Добавить список: предыдущий визит в Altegio»**. Explicitly confirm the previous Altegio visit and
   assignment to Karlsruhe, then press **«Проверить список»**.
3. Read every result: addable, already present, duplicate, absent customer,
   ambiguous identity, nonempty/unproven history, branch conflict, opt-out or
   missing data. The server accepts only existing external EasyWeek customers
   with exactly zero bookings in this mode — cancelled and future bookings also
   exclude. A timeout is not an empty history.
4. The check changes no Client or recipient. Confirm the exact shown eligible
   subset separately. The server repeats live checks and adds the entire subset
   atomically with counters. A changed fact means check again; it never leaves
   half an unnoticed list. Refresh/double-click returns the same applied result.
5. Existing earned/manual candidates stay unchanged. Ordinary single Add uses
   the same identity resolver; the additional checkbox assigns a missing local
   card to Karlsruhe. It retains historical manual semantics and does not silently
   enable the new zero-booking policy. Remove/Restore retain basis and audit.
6. Both `earned_first_visit` and `operator_manual_selection` may be in one batch.
   Unknown and owner-test bases refuse the whole mailing. Earned is re-proven
   against source/customer/history; manual is the operator's decision, with the
   typed zero-booking policy shown only where it was explicitly applied.

The campaign period and manual rationale are different facts. Declaring an
Altegio visit does not prove its first-visit status, its branch or past gifts.
The UI shows automatic/manual counts, readiness of composition, administrative
mailing fence and executor configuration separately. A preview is not permission
to send. Generic campaign Send remains closed.

Then open **Ops → 🎁 Ваучеры** (`/ops/voucher-mailings`). The preview appears
under «Можно подготовить» with its period and its active count, and
**«Подготовить рассылку»** leads to it. The link carries the id; nothing has to be
copied anywhere.

---

## 6. Operator: freeze the list

On the preparation page:

1. Press **«Проверить состав»**. The page immediately shows a spinner and
   *«Проверяем состав… проверка идёт на сервере, ожидание не более N с»*, where N is
   the page's own limit. The check re-proves every recipient against EasyWeek one at
   a time — two provider reads for a manual row, three under the zero-booking
   policy, four for an earned one — so on a list of thirty-odd people it is tens of
   seconds, not a moment. Thirty-four manual recipients were measured at 24.73 s.

   N is a ceiling on the WAIT, not an estimate of how long this list will take, and
   it is deliberately not derived from the audience. A number derived from the
   audience would be wrong the moment somebody edited the preview in another tab,
   and the page would have no way to learn the new one.

   While it runs, the other controls are disabled and any previous result stops
   counting: a confirmation prepared earlier disappears, because it described a list
   that is being re-read. A second press does nothing; there is one check in flight
   at a time, and preparing a step takes the same lock.
2. The server bounds the read itself, scaled to the audience in front of it: a fixed
   allowance plus a per-recipient one, capped so it is never open-ended. The page
   waits for that cap plus a transport margin, which is one number from the same
   policy and covers every bound the server can choose. So **editing the preview in
   another tab needs no page reload**: add or remove recipients, press the check
   again, and the wait already covers the new audience. A check the server completes
   is never reported to the operator as a lost connection.
3. The check always ends — on success, on a refusal, on an authorisation error, on
   a server error, on an unreadable answer, on a lost connection, and on a wait that
   ran out. The deadline covers the whole answer, headers and body, so a response
   that stops half way through ends the wait too. Each outcome says what happened and
   leaves **«Проверить состав»** pressable again; nothing re-checks by itself.

   A wait that ran out means this browser stopped listening. It does not mean the
   server stopped, so nothing is claimed about what it did: the previous list stays
   on screen marked stale, no confirmation is available, and the next step is to
   press the check again. `voucher_production_composition_read_timeout` is the
   server's own version of the same answer — the read did not finish inside its
   budget, so the composition is **unknown** rather than empty.
4. On success the page shows the campaign period, the exact number of recipients,
   €10 each for a new mailing, the total, and **who each recipient is** — name and
   the preview row they came from. A row that refused before its identity could be
   proven is still named, from the preview the operator curated, and the screen says
   that is where the name came from. Checking the list is a read: it never arms the
   confirmation and never creates anything.
5. Read the period. It is the campaign wave, not the month of sending. Manual additions
   retain their own operator rationale rather than claiming an earned first visit.
6. Read the message and the voucher's terms, shown lower on the page. The voucher
   code is an explicit placeholder (`XXXX-XXXX-XXXX`); a real code is never
   displayed anywhere, at any stage.
7. If the list is wrong, go back to the preview editor and change it there, or
   exclude a single problematic recipient from this page — see §6.1. After the
   freeze the composition cannot change.
8. Type the number of recipients and the total in euro, exactly as shown, and
   press **«Проверить и зафиксировать»**. The server compares both against the
   live snapshot and refuses the whole freeze on any mismatch.
9. A confirmation panel states what will happen. Press **«Подтвердить»**.

   A confirmation only applies to the audience that was on screen when it was
   prepared. If the list is re-read, a recipient is excluded, or the plan is refused
   in between, the confirmation goes away and pressing it sends nothing — the page
   asks for a fresh check and a fresh plan instead. That is checked at the moment of
   confirming, not merely by greying the button out, and the server re-proves
   everything regardless.

The freeze writes the batch locally. **No money moves and no message is sent.**

### 6.1 When the check refuses: finding the row and excluding it

A check refuses **as a whole** — a part of a list is a different mailing from the
one an operator was looking at — and it now shows the whole list anyway, so the
row behind the refusal can be found and dealt with.

Each line says which of three it is: **Проверен**, **Не прошёл проверку**, or
**Не проверен**. The last one means the check stopped before reaching that row, so
nothing about it was established; it is never shown as passed. A failing line
carries the reason in plain Russian plus its technical code, which is what goes
into a ticket. Above the table: how many active rows the preview has, how many
passed, and how many failed or were not checked.

Reasons that belong to the batch rather than to one person — an entitlement already
taken by another mailing, a preview already consumed, an unusable run — are listed
separately under «Общие причины отказа, не отнесённые к одной строке». They are
deliberately not attached to a client: blaming whoever is listed first is how the
wrong person gets excluded.

Two things the screen will not do. It will not report «0 получателей» when it
could not read the audience — a lost EasyWeek read, a closed fence or a database
error says the composition is **unknown** and keeps the previous list marked
stale. And the sum shown for a problematic list is labelled as not being an
approved amount: the freeze still requires the whole remaining list to pass.

To drop one recipient from this mailing, press **«Исключить из этого preview»** on
their row. A confirmation names the person and their preview row and states what
the action does: the **client card is not deleted**, no booking or voucher is
touched, and only this preview's composition changes. Pressing it twice is the same
exclusion.

After an exclusion the shown result and the prepared confirmation stop being valid
and the page says so. Press **«Проверить состав»** again to see the remaining list,
its new count and its new total. Nothing is frozen, created, paid or sent
automatically, and there is no "allowed subset" the page builds on its own.

If the answer to an exclusion is lost, the page says the result is **unknown** and
asks for the list to be re-read. It does not claim success, does not claim failure,
and never repeats the request by itself.

A preview that a voucher batch is already frozen onto, or that a canary holds,
refuses the exclusion server-side with
`voucher_production_recipient_not_excludable`. That answer is produced under the
run's own row lock, so it holds against a freeze happening in another tab.

The freeze runs on the executor like every other step, so for a moment there is a
confirmed operation and no batch yet. The page says so and waits; when the batch
exists it takes you to it. **Refreshing or logging in again resumes watching the
same operation** rather than offering a second freeze — if the page shows a step in
progress, that step is yours and it is already running. A freeze the executor
refuses is reported as refused, with its reason, and creates nothing.

### 6.2 When the voucher PRODUCT is what failed

Preparing the freeze also re-reads the voucher product live and compares it with
the approved contract. That check is about the product in EasyWeek, not about the
people in the preview, and the page now answers accordingly.

If the product check is the **only** thing that failed, and the server re-proved
this exact list while building the plan — same composition digest, non-empty — the
page says which voucher settings did not pass, **by field name**:

> Проверку не прошли настройки ваучера: одноразовое списание (is_single_charge).
> Список и сумма остаются проверенными, подтверждение фиксации недоступно.
> Исправьте настройки ваучера в EasyWeek и нажмите «Проверить и зафиксировать»
> снова — состав перепроверять не нужно.

The names are the server's own; no observed value is shown, because the value
belongs on EasyWeek's screen and not in a ticket. Each gloss states what the check
**requires**, never what it saw — the page is not given the values, so it cannot
say which way a setting is wrong. `services_count_vs_all_services_count` covers an
absent count, a count that is not a whole number, a count of zero and two counts
that disagree, and reads:

> счётчики услуг: требуются целые значения больше нуля, равные между собой
> (services_count_vs_all_services_count)

If the product could not be read at all — EasyWeek unreachable, an unusable
answer, unreadable counters — no setting is named, because none was shown to have
failed, and the page asks for the step to be prepared again rather than for a fix:

> Настройки ваучера не удалось проверить. Список и сумма остаются проверенными,
> подтверждение фиксации недоступно. Повторите подготовку шага — нажмите
> «Проверить и зафиксировать» снова; состав перепроверять не нужно.

In both cases the checked list and its total **stay checked**: nothing about the
audience was called into question, so an operator does not have to re-read
thirty-odd recipients to get back to where they were. There is still nothing to
confirm — a checked list is not an authorisation — and no approval, batch or
operation is created. With a named setting, correct it in EasyWeek first; with a
read that failed, simply press **«Проверить и зафиксировать»** again, since the
next read may succeed. Either way the step is prepared from the list already on
screen.

The older protection is unchanged for everything else. A refusal that names any
further reason, a list the server did not re-prove, and a digest that does not
match the one on screen all mark the shown composition as no longer current and
ask for a fresh check — a reason code cannot say whether the other reason was
about the audience, so the page does not guess.

---

## 7. Operator: create, pay, deliver — three separate confirmations

The mailing page offers one next step at a time. Each has its own confirmation
panel naming **what this press does**:

| Step | What the confirmation states |
| --- | --- |
| **«Создать ваучеры»** | how many vouchers will be created, and for how much. No payment happens at this step |
| **«Оплатить ваучеры»** | how many will be paid and the exact sum — irreversible after any send |
| **«Отправить сообщения»** | how many messages will be sent, one attempt each, no money |

Each panel also shows the **whole mailing's** size and cost beside the step's own
numbers, so a part is never mistaken for the total. After a partial run the step's
numbers are the remainder — nine of twenty paid means the next payment is for
eleven, and the panel says eleven.

**Finishing a step does not authorise the next one.** There is no control that
runs create → pay → deliver, and the stop between them is the point.

While a step runs the page shows progress and says that the page may be closed:
the work is in PostgreSQL and the executor is doing it. A refresh, a second tab, a
new login or a different device all show the same operation. Pressing a
confirmation twice does not run anything twice — the second press is told that the
step was already accepted.

### What the progress means

Four different facts, never merged:

| Field | What it means |
| --- | --- |
| «Исполнение шагов завершено» | every slot's stage sequence has ended |
| «Meta приняла» | Meta accepted the request |
| «Подтверждена доставка» | a webhook confirmed `delivered` |
| «Прочитано» | a webhook confirmed `read` |

**"Completed" does not mean the messages were delivered, and it certainly does not
mean they were read.** The §41 production run ended with one recipient at `read`
and one at `provider_accepted` — a normal and honest outcome, not a fault. Only
the read counter means somebody has seen their voucher. Webhooks keep arriving
after a step ends and after the fence is closed, so read these again the next day
before drawing conclusions.

### 7.1 The compact report, and who booked afterwards

**«Отчёт»** — next to each mailing in the list, and linked from the top of the
mailing page — opens a compact screen with six numbers and one row per recipient.
Everything technical is folded into **«Подробности»** on each row. It is a read:
it reaches neither EasyWeek nor Meta, it writes nothing, and pressing «Обновить»
twenty times does the same nothing. The steps, the stop, **«Сверить с EasyWeek»**
and the per-recipient refund stay on the mailing page, unchanged.

The full contract is `docs/easyweek/VOUCHER_MAILING_BOOKING_REPORT.md`. What an
operator needs to know while reading the screen:

* **«Записался после отправки»** means one thing only: a new booking was created
  somewhere in this EasyWeek workspace after a send the application can prove
  left it. It is **not** proof that the advert worked, that the person came, that
  anything was paid, or that the voucher was used.
* **Any service, any branch of the workspace.** The mailing's own geography is
  unchanged — this is the analytics scope, not a wider mailing.
* **The window is the campaign's own**, counted from the attempted send, and only
  when that same send has Meta's acceptance or a delivered/read webhook. An
  attempt with no acceptance reads «недостаточно данных», never zero. The page
  prints the number it used; 30 days is what a campaign gets when nobody states
  anything else, and a campaign created with 7 or 60 is reported with 7 or 60.
  If the campaign carries no usable value the page says so and counts nothing.
* **A late acceptance callback does not move the start of the window.**
* **Accepted, delivered and read overlap.** A read message was also delivered and
  also accepted. They are not parts of a total.
* **No read callback is not "unread"**, and a delivery or read time is when the
  confirmation was recorded, not when the customer acted.
* **A cancellation does not erase the fact.** The row keeps «записался» and shows
  the booking's current state: активна / отменена / завершена / неизвестно. One
  `booking-created` never means the customer visited. Webhook order is not
  business order, so a cancellation delivered before its own creation still
  reads «отменена»; when a cancellation and a completion both arrive and
  nothing orders them, the state is «состояние неизвестно» with the reason
  «порядок событий не доказан».
* **The date in the table is the date the booking was CREATED**, labelled
  «Создана: …» under the column «Созданные записи». It is not a visit date and
  not the next appointment: the report has no confirmed appointment time.
* **Four different answers**, told apart on purpose: запись найдена; записей не
  обнаружено по доступным данным; недостаточно данных; отправки ещё не было. The
  absence of a webhook is not proof that there was no booking.
* **The coverage block** says how many new bookings were observed per configured
  branch and over which period. A zero means "nothing observed here", not a
  proven absence. Branch coverage beyond Karlsruhe is not yet proven, so read
  that block before drawing conclusions about the other branches.
* **Before a freeze, or before a send**, the page says so instead of drawing the
  preview as a completed mailing. For an unfrozen preview «Получателей» is the
  preview's own count of active recipients, marked as not yet frozen.
* Times are in the salon's zone (`OPS_LOCAL_TZ`, `Europe/Berlin`), named once at
  the top. No voucher code, UUID or raw payload is on the screen.

---

## 8. Operator: stopping

**On a new €10 mailing the stop is final (§45.4).** The button reads
«Остановить рассылку окончательно…», the page explains what it ends before you
confirm the dialog, and once saved the mailing's CREATE, PAY and DELIVER are over.
A historical €15 mailing keeps the older «Остановить после текущего запроса»
pause described at the end of this section.

It takes effect at the **next** per-recipient claim, atomically.

What it does **not** do, on either contract:

- it does not cancel a request that is already on the wire. That request's answer
  — including "unknown" — is recorded as it arrives, and later delivery webhooks
  are still applied;
- it does not annul an issued voucher and it does not refund anything;
- it does not delete orders or ledger rows, and it does not release an
  entitlement;
- it does not block status, webhooks, reconciliation or an allowed pre-send
  refund;
- it does not issue a replacement voucher, and it is not a way to start the same
  mailing again around dedupe.

Pressing it twice is the same stop; there is no stronger stop to escalate to.
Closing the tab, refreshing the page or signing in again is **not** a stop, and
does not cancel a mailing either.

The banner for a final stop is deliberately different both from the pause and
from an unknown outcome, because what you do next differs: after a final stop
there is nothing to continue, after a pause continuing is a fresh confirmation,
and an unknown needs a readback first. The banner also says, in the same breath,
that stopping did not annul the issued vouchers and did not return any money.

**After a final stop** these still work, from the same page: reading the state,
delivery webhooks, **«Сверить с EasyWeek»**, and a separately confirmed allowed
pre-send refund of a specific recipient. No stage button is offered, and the
server refuses one anyway.

Refusals you may meet, and all of them are the system protecting the stop:

| Reason | What it means |
| --- | --- |
| `voucher_production_stop_terminal` | this €10 mailing was stopped for good. Nothing resumes it: not a new plan, not a new confirmation, not a step that was already queued, not a restart, not a reconcile and not a refund. Reconciliation and an allowed refund are still available |
| `voucher_production_stop_active` | historical contracts only: the step you are confirming was prepared **before** the stop. A plan from before a stop cannot be the decision to carry on past it — prepare the step again and confirm that |
| `voucher_production_operation_in_flight` | another step of this mailing is still running. Wait for it to finish, then prepare the next one |

So a second browser tab holding a step prepared earlier cannot lift your stop, and
confirming something in one tab cannot resume a step that is already running in
another.

**Historical €15 mailings (schema 1/2) only — continuing after a pause** is a
fresh plan and a fresh confirmation for the slots that plan authorises. That
confirmation is what lifts the stop; there is no separate "resume" button, because
continuing must be a decision rather than a toggle. Successful and attempted
actions are never repeated.

---

## 9. Operator: unknown outcomes, reconciliation and refunds

### 9.1 An unknown outcome

The first outcome that cannot be proven stops every slot after it in that batch.
The page says so, marks the mailing as needing reconciliation, and offers
**«Сверить с EasyWeek»**. What it does **not** offer is a retry: for a send, an
unknown may mean the customer is already holding the code.

1. Press **«Сверить с EasyWeek»**. It performs reads only and records what it
   read.

   If it answers `voucher_production_reconcile_busy`, a step of this mailing is
   executing right now. That is not a failure: a readback exists to reinterpret
   claims left behind by a process that died, and doing it to a live one would move
   the row out from under a request whose answer is still on its way. Wait for the
   step to finish — the page shows when it has — and press it again.
2. If reconciliation resolves the slot, the mailing continues from a fresh,
   confirmed plan for the slots that are provably untouched.
3. If it does not resolve, stop and escalate. Creating a second batch to get
   around an unknown is not a recovery — it is a second mailing, and the
   entitlement rule refuses it anyway.

### 9.2 A draft left open in EasyWeek

A CREATE whose answer was lost may have left an open draft in the POS. The mailing
page shows **«Нужно закрыть draft в EasyWeek: да»** when that is possible, and the
draft must be closed **by hand in EasyWeek** — this project has proven no
cancellation API and does not invent one. Afterwards press
**«Сверить с EasyWeek»** so the ledger records what is actually there.

### 9.3 A refund

A **«Вернуть оплату»** button appears next to a recipient only while a refund is
allowed: the slot is paid and **nothing was ever sent for it**. The server enforces
the same rule independently — a refund after any send claim or attempt is refused
by the plan, by the claim and by a CHECK constraint, because returning the money
for a code somebody is already holding is worse than losing the voucher amount.

A refund is one named recipient of one named mailing, with its own confirmation —
and the confirmation **names the client**, not only the slot number, so there is no
way to return the wrong person's money by misreading a row.

Which rows offer the button comes from the server's own rule rather than from the
page's idea of it, so what you can press and what the server will accept are the
same list.
It stays available when the batch is halted — a halt is exactly when an untouched
paid slot most needs its money back — and when the issuer configuration has
changed or disappeared.

### 9.4 Interrupted

If the executor died mid-stage, the operation reads **«прервано — нужна сверка»**.
This is terminal and is never retried: a slot may hold a committed claim whose
request went out. Reconcile, then confirm a fresh plan for what is provably
untouched.

**«Прервано» means a possible external effect, and nothing else means it.** A
failure that happens while the stage is still being re-proven — Meta unreachable
while the exact approved template is read back, for instance — is a plain
refusal: the operation finishes, it names its reason, and there is nothing to
reconcile. If a pre-send failure ever shows as «прервано», or an operation sits
in «выполняется» for ten minutes and then turns into it, that is a defect to
report rather than a mailing to reconcile.

A Meta read that times out, is refused or is cut short therefore reads as
`voucher_production_template_unproven` — the same answer as a template that is
not approved, because in both cases this evaluation did not prove the approval.
Press the stage button again to build a fresh plan; nothing retries by itself,
and no token, URL or provider message appears in the answer.

---

## 10. What the CLI is still for

Read-only, and most useful exactly when the acting path is blocked.

Every mailing, newest first:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run python -m altegio_bot.scripts.easyweek_voucher_production_mailing status
```

One mailing in full:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run python -m altegio_bot.scripts.easyweek_voucher_production_mailing status --batch-id BATCH
```

`status` reads the durable ledger with no HTTP at all, and works with the fence
closed. `plan --stage ...` performs reads only and writes nothing. `reconcile`
reads the outside world back and records what it read.

**How to read the amounts in a `status` report.** The report distinguishes what
it is ABOUT from the default:

| Field | What it means |
| --- | --- |
| `voucher_unit_price_minor`, `approval_arithmetic` | the subject of this report: a named batch's own frozen amount, or, with no batch named, the current contract |
| `default_voucher_unit_price_minor`, `default_product_contract_version` | the **nominal value** and version for a new mailing — €10, whatever this report is about |
| `voucher_issue_price_minor`, `default_voucher_issue_price_minor` | subject/default issue price, distinct from nominal value; new schema 4 is zero |
| each row of `batches[]` | that batch's own `voucher_unit_price_minor` and `total_exposure_minor` |

So a named historical batch reads €15 in the subject and €10 in the default; a
named new batch reads €10 in both; an empty ledger and the mixed list of every
batch read €10, with each listed row carrying its own amount. A report has never
been the place to look up a batch's money — the batch's own row is — but it must
not state last contract's nominal as this one's, which is what an earlier build
did whenever no batch was named.

`freeze`, `create`, `pay`, `deliver` and `refund` refuse. There is no flag that
reopens them, `--apply` included. The internal executor is not an exception to
this: it runs a stored, authorised UI action, never a command somebody typed.

---

## 11. Closing the fence afterwards

Set `EASYWEEK_VOUCHER_PRODUCTION_MAILING_ENABLED=false` in the environment file
first.

Then recreate **both** the API and the executor. Two things matter here.

**A plain `docker compose restart` is not enough and must not be used:** `restart`
stops and starts the existing container, which keeps the environment it was created
with, so the fence would still read `true` inside it while the file on disk says
`false`. The environment is only re-read when the container is created again.

**Recreating only the API is not enough either.** The executor is a separate
container with its own copy of the environment, and it is the process that actually
performs a stage. An API recreated with the fence shut would refuse new
confirmations while an executor still holding `true` went on executing anything
already queued.

```bash
cd /opt/altegio_bot
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml up -d --no-deps --force-recreate altegio-api altegio-easyweek-voucher-executor
```

`--no-deps` keeps this to those two services; `--force-recreate` is what makes the
new environment take effect.

Then verify the value **inside each container**, not in the file:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api printenv EASYWEEK_VOUCHER_PRODUCTION_MAILING_ENABLED
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-easyweek-voucher-executor printenv EASYWEEK_VOUCHER_PRODUCTION_MAILING_ENABLED
```

Expected output from both, exactly:

```
false
```

Anything else — `true`, or no output at all — means the fence is still open in that
container or the variable is not set as intended. Do not stop here; fix it and
verify again.

Pages, `status` and the delivery webhooks keep working with the fence closed, so
the mailing state stays readable afterwards.

---

## 12. Limits and rollback of the new infrastructure

### 12.1 Limits worth knowing

- **The executor is a single point of execution.** If the service is not running,
  confirmations stay `queued` and nothing happens. The confirmation refuses up
  front when `EASYWEEK_VOUCHER_PRODUCTION_EXECUTOR_ENABLED` is false, but that
  flag means "this deployment runs one", never "it is alive this second". An
  executor that died shows up as an operation sitting in `queued` on the mailing
  page, and as a stopped container in `docker compose ps`.
- **A fence change must reach the executor too.** It is a separate container with
  its own copy of the environment; recreating only the API leaves it running on the
  old settings. See §11.
- **A rolling deploy is not supported.** The executor interrupts every `running`
  operation it finds at start-up, which is correct for one executor and wrong for
  two overlapping ones.
- **Approvals expire after 30 minutes**, measured from when the plan was issued.
  Queue time is not reading time: an operation picked up after that is refused
  with zero external effects and needs a new plan and a new confirmation.
- **A shared Ops account cannot distinguish people.** The audit records the
  account and a digest of the session, and says so.
- **Any ledger change between a plan and its confirmation refuses the stage.**
  That is safe and occasionally inconvenient: the answer is to plan again.

### 12.2 Rollback

**Historical §43 scopes below.** On a §44 deployment, first read §14. The new
migration refuses these targets while new identity/proof/plan/v2 ledger data
exists. A database backup is not permission to erase that data.


Two different operations get called "the rollback", and they remove different
things. Decide which one is wanted before running anything.

The §43 chain is three revisions, in this order:

```
e2c7b4f16a83  →  a4f1c9d26b70  →  c7e3b8a14f29
```

* `a4f1c9d26b70` created the four §43 tables.
* `c7e3b8a14f29` added `stop_generation_at_plan` to the approvals table, with its
  `>= 0` CHECK constraint.

| | **Scope A — the stop-generation fix** | **Scope B — all of §43** |
|---|---|---|
| Target revision | `a4f1c9d26b70` | `e2c7b4f16a83` |
| Schema change | drops `stop_generation_at_plan` and its CHECK | drops all four §43 tables |
| What is lost | which stop each stored plan was built under | every approval, operation, stop request and audit row |
| Mailing still possible afterwards | yes, on the matching older application | **no** |

**`alembic downgrade -1` is scope A, and this runbook used to describe it as scope
B.** One step back from the §43 head `c7e3b8a14f29` lands on `a4f1c9d26b70`: the
four tables stay exactly where they are, and only the stop-generation column and its
constraint go. Counting steps is how that sentence became wrong — the count was
right when there was one §43 revision and silently meant something else as soon as
there were two — so every command below names its target revision instead. The chain
is deliberately **not** re-pointed to make `-1` mean something tidier: rewriting
published revisions is a far worse problem than a longer command.

#### The order matters

The schema and the application version have to move together, and the application
must not be serving across the gap: this version's code reads
`stop_generation_at_plan` on every plan and every confirmation, so it cannot run on
a database where that column has already been removed.

1. Close the fence (§11), so nothing new can be confirmed.
2. Let any operation in flight finish, or stop the executor and treat what it was
   doing as `interrupted` and in need of a readback (§10).
3. Stop **both** application containers. Nothing serves while the schema moves.
4. Back the database up.
5. Run the downgrade **from the image that is deployed right now**. It is the only
   one that contains the revision scripts the database is currently stamped with; an
   older image cannot walk down from a revision it has never heard of.
6. Only then deploy the older application version.
7. Verify, before anything is opened again.

#### Steps

```bash
cd /opt/altegio_bot
```

Stop the two application containers (PostgreSQL stays up — the migration needs it):

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml stop altegio-api altegio-easyweek-voucher-executor
```

Back up. This is not optional for either scope, and for scope B it is the only copy
of the authorisation history that will exist afterwards:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec postgres sh -c 'pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc -f /tmp/voucher-rollback.dump'
```

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml cp postgres:/tmp/voucher-rollback.dump ./voucher-rollback.dump
```

Then **one** of the two downgrades.

Scope A — undo the stop-generation fix only:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml run --rm --no-deps altegio-api uv run alembic downgrade a4f1c9d26b70
```

Scope B — undo all of §43:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml run --rm --no-deps altegio-api uv run alembic downgrade e2c7b4f16a83
```

Now deploy the application version that matches the schema just restored — for
scope A the commit before this fix, for scope B the commit before PR-20 — and bring
the stack back up with the fence still closed.

#### Verify before opening anything

The stamped revision must be the target, not the head:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml run --rm --no-deps altegio-api uv run alembic current
```

The four §43 tables: four of them after scope A, none after scope B.

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec postgres sh -c "psql -U \$POSTGRES_USER -d \$POSTGRES_DB -t -c \"SELECT count(*) FROM information_schema.tables WHERE table_name IN ('easyweek_voucher_production_approvals', 'easyweek_voucher_production_operations', 'easyweek_voucher_production_stop_requests', 'easyweek_voucher_production_audit')\""
```

The stop-generation column: `0` after either scope.

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec postgres sh -c "psql -U \$POSTGRES_USER -d \$POSTGRES_DB -t -c \"SELECT count(*) FROM information_schema.columns WHERE table_name = 'easyweek_voucher_production_approvals' AND column_name = 'stop_generation_at_plan'\""
```

The historical ledgers, which neither scope touches. Expected: `5`, in both.

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec postgres sh -c "psql -U \$POSTGRES_USER -d \$POSTGRES_DB -t -c \"SELECT count(*) FROM information_schema.tables WHERE table_name IN ('easyweek_voucher_production_batches', 'easyweek_voucher_production_batch_items', 'easyweek_voucher_production_batch_attempts', 'easyweek_voucher_snapshot_batches', 'easyweek_voucher_canary_ledger')\""
```

Going forward again is `alembic upgrade head`, after the application version that
matches it is deployed, in that order for the same reason.

#### What a rollback costs

No §35–§42 table, row, constraint or HMAC binding is referenced by the §43 tables
and every foreign key points the other way, so the historical ledgers and the frozen
production batches survive both scopes intact. That is the part that is safe.

What scope B destroys is the record of **who authorised what**: the approvals, the
operations, the stop requests and the audit rows all go, and a `pg_dump` file is
then the only evidence that a mailing was ever authorised by anybody. It is a
decision to abandon that history, not a maintenance step, and it belongs to backing
out this PR rather than to operating it. Scope A costs much less — the stop
generation each stored plan was built under — and that is still a fact an
investigation of a stop might want, so the backup is taken either way.

With §43 rolled back there is **no supported way to run a mailing**: the CLI
mutations stay closed and no flag reopens them. A rollback is a decision to stop
mailing, not a way back to the terminal process.

---

## 13. What this does not do

- **Redemption is not tracked.** Nothing here records whether a voucher was ever
  applied to a booking. The ledger models issue, payment, delivery and the webhook
  statuses, and stops there. Owner-reported manual evidence that a voucher was
  used is exactly that — not a fact this system can prove.
- **No scheduler and no retry.** No generic campaign runner, `MessageJob`, Outbox
  row, scheduler, retry, resume or follow-up is involved at any point. The
  executor runs one confirmed stage and stops.
- **No automatic audience import.** The list comes from the preview editor, by
  hand.
- **One branch, one campaign, one amount, one template.** Karlsruhe,
  `new_clients_monthly`, €15, `kitilash_ka_new_client_voucher_v1` in German, three
  BODY parameters.
- **Owner-test and unknown bases are refused.** Earned and manual are served
  together with distinct per-recipient proofs under §44.
- **No staffer choice.** One approved issuer, configured on the server (§2).
- **§41 and the historical canaries are untouched.** Their rows, constraints and
  HMAC bindings are exactly as they were, and their recipients are excluded from
  this phase.
- **The number of Altegio cards on a phone is not evidence.** One person may hold
  several legacy Altegio cards across branches and several inside one branch. The
  count establishes nothing about identity and no longer refuses a composition, and
  there is no ceiling on it. Those cards are still read for one thing: a matching
  opt-out on any of them blocks the recipient. They are never merged, renamed,
  rebound or given a UUID to clear a refusal.
- **Excluding a recipient is not deleting anybody.** It is a soft removal from one
  preview — `skipped` / `manual_removed`, with the basis, the typed bindings and
  the audit trail kept. No Client, EasyWeek customer, booking, voucher, order,
  ledger row or entitlement is touched, and there is no restore workflow here.
- **Voucher validity is not proven here, and not claimed (§45.4).** EasyWeek owns
  the term, the balance and redemption. This application does not read an
  individual issued code's activation instant or expiry boundary, and no report
  says otherwise. A supported invalidity signal from the provider still refuses a
  send.
- **A STOP is not a cancellation of what already happened.** On the €10 contract
  it ends further execution for good, and that is all: no refund, no remote
  cancellation, no deletion, no entitlement release, no replacement voucher.

Nothing about a successful mailing authorises a campaign. Every report keeps
saying `campaign_send_authorized=false`, `bulk_delivery_authorized=false` and
`ready_for_send=false`, and they stay false until a separate PR says otherwise.


## 14. §44 identity, migration and closed-fence smoke

No new environment setting or HMAC rotation is needed. `f6a8d2c91b47` follows
`c7e3b8a14f29`; its successor `d8b4e6a29c13` was the §44 head (see §14 for the
new product migration). Together they provide:

- typed EasyWeek customer UUID, unique per provider and branch on Client, nullable numeric ID only for
  such a UUID identity, and time of operator branch assignment;
- recipient manual policy plus API-check and operator-attestation timestamps;
- private, operator/session/preview-bound list plans (15-minute TTL);
- version 2 mixed composition and per-item policy/source proof fields.

The customer API does not prove numeric ID. A local card created here leaves it
NULL; no ID is invented, no Altegio card is converted, and the visit count stays
NULL. Adoption requires a captured phone independently matched by full lookup
and direct customer GET, or a previously stored numeric/UUID binding, as well as
the current booking/location proof. A current booking alone cannot prove who
owned an old captured event: bookings can be reassigned. Missing captured phone
and name are never borrowed from the current customer. Proven phone changes and
explicit clears preserve the identity and opt-out audit. A clear withdraws queued
reminders; omitted phone does not clear it. Frozen mailing contacts never change
silently.

One workspace customer can have distinct Client cards in supported branches.
Real branch-proven webhooks reuse/create the card for that branch without moving
another branch's card, jobs or counters. Manual Add still refuses a foreign-only
identity; mailing remains Karlsruhe-only. Ordinary numeric ingestion with no
phone and no competing UUID identity needs no voucher API and creates no
addressless messages. Manual creation fails closed if the branch contains an
unresolved numeric-only card without phone: a distinct identity cannot yet be
proved. Later captured contact evidence allows adoption of the same card.
Identity conflicts remain recoverable without a duplicate card. Opt-outs survive.

The successor migration changes only the UUID unique constraint, preserving all
rows and ledgers. Its downgrade refuses before DDL when a UUID has multiple
branch cards. Do not delete or merge real cards to force that downgrade. The
historical f6 migration and its own populated-downgrade guards are unchanged. No reminders, planner, messages or external customers are created by Add.

Old manual recipients keep policy NULL. Old batches and HMAC bindings retain
version 1 semantics; deploying version 2 gives an old approval no extra authority.
Basis, policy, source and customer drift refuse continuation. A new EasyWeek
booking after PAY blocks DELIVER for the stage; the frozen list and total stay
unchanged. Use reconciliation and the existing per-item pre-send refund when
allowed. Do not remove a frozen recipient or create a replacement batch.

**List limits protect the API, not the size of a mailing:** 16 KiB / 200 input
lines / 100 distinct phones per check, at most two reads in parallel, 15 seconds
per contact and 90 seconds per list, for both Check and Confirm; three checks
per minute per operator. Both stages preserve input order and finish or cancel
all reads before applying writes. A real timeout reports `manual_batch_timeout`,
with no partial Clients/recipients; it does not mean identity/history changed.
Multiple separately confirmed lists can extend the same editable preview. The
server retains no raw API payload; applied plans discard contact material, and
expired plan contact material is cleared during subsequent list preparation.
An expired check must be repeated. With a shared Ops account audit identifies
that account/session, not a distinct human.

**Rollout:** close the mailing fence; stop/drain application and executor together;
back up; apply the new migration and matching application; start one API and one
executor. No rolling deploy and no automatic data import. Before opening the fence:

1. Verify one Alembic head and current revision matches it.
2. Log into Ops and open an editable preview with automatic candidates. Verify
   the automatic/manual counts, period, identity/composition status, administrative
   fence, executor state and working transition to «Ваучеры».
3. Confirm the bulk form offers the two explicit operator attestations and separate
   check/add actions. A check, if separately authorised against real contacts,
   performs only GET and does not alter recipients. Rendering the form needs no
   provider reads. Do not confirm real additions merely to test deployment.
4. The mailing page must name the closed administrative fence; attempting a new
   stage cannot execute it. Status, existing delivery webhooks and readable ledgers
   remain available. Generic send-real stays closed.
5. Check no unexpected queued operation or migration-created Client/recipient exists.
   No real FREEZE/CREATE/PAY/DELIVER is needed for this smoke.

**Rollback:** a downgrade to `c7e3b8a14f29` is allowed only while no new UUID
identities, policy proofs, list plans or version 2 batches exist. Otherwise it
fails before removing any column/table with `PR-21 downgrade refused`. Even a
Client whose numeric ID has since been learned still has UUID identity evidence;
that evidence cannot be erased by downgrade. Preserve the database, close the
fence and use a reviewed forward fix. Do not delete rows to make downgrade pass.
On an unused installation only, with both application processes stopped and a
backup secured, the administrator can explicitly target the parent:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml run --rm --no-deps altegio-api uv run alembic downgrade c7e3b8a14f29
```

Deploy the matching older application only after successful schema rollback.
Historical §43 rollback scopes in §12.2 remain documentation of that phase;
they do not override the §44 data-preservation guard.

## 14. Scoped §45 rollout: new €10 single-use monthly product

**Historical paid schema 3 rollout.** The following configuration and diagnostic
describe `cost=value=1000` through Card. They remain relevant to existing schema 3
records, not to new free gifts. For new schema 4 deployment follow §15; do not
change the live product back to €10 cost to satisfy a historical diagnostic.

This section supersedes the €15 product examples above **only for new schema 3
production mailings**. Historical schema 1/2 remain €15, with their original
message and byte-for-byte HMAC material. Product version
`easyweek-production-10eur-v1` is distinct from request schema `3`. Existing
preview IDs, rows and campaign code `new_clients_monthly` are reused unchanged.
Do not create a replacement preview to get the new amount or evade a conflict.

The new product is API UUID `0ffb0346-57b8-475e-9c22-152dd23e25ca` in the existing
Kitilash workspace, EUR, Karlsruhe. Required settings: cost/value integer1000,
quantity1, enabled, offline, **single charge true**, validity integer1,
forced activation, activate_after0, activate_at null, all3 branches/all43
services, goods0. Counters must be valid and advance consistently; they need
not stay zero. The last supplied reading had single charge **false**, so this
prerequisite is not yet met. An administrator must change it in EasyWeek and
then verify it; the application performs no settings mutation. The old €15
product being disabled with counters3/3 is historical evidence, not a blocker
for the new product and not permission to re-enable it.

The approved issuer, Card payment account and sender remain unchanged. No new
secret, amount override or HMAC key rotation is required. Never print `.env`,
tokens, voucher codes, customer details or raw API responses into a ticket.

### 14.1 Required evidence before opening the fence

1. EasyWeek new product meets the exact settings above. This is not established
   merely by deploying code. The read-only command below compares every pinned
   field and prints mismatch **names** and counters only.
2. Meta `kitilash_ka_new_client_voucher_10eur_v2` is live **APPROVED**, German,
   MARKETING, POSITIONAL, three BODY parameters and no other components. BODY
   must exactly match the new local contract, including one month **from
   activation**, single use and forfeited balance. PENDING/REJECTED/other text
   block. No fallback to `10eur_v1` or the historical €15 template exists.
3. **The issued voucher's term is EasyWeek's to answer for, and that is no
   longer a blocker (§45.4).** The evidence is unchanged: existing readings
   confirm code/template/value/price only; the official [Get POS order
   documentation](https://developers.easyweek.io/docs/api-reference/endpoints/orders/get-order/)
   provides no populated voucher date example, and the [template documentation](https://developers.easyweek.io/docs/api-reference/endpoints/voucher-templates/list-voucher-templates/)
   distinguishes product definitions from issued vouchers. What changed is the
   owner's decision about what follows from it.

   The application therefore does not prove an individual code's activation
   instant or expiry boundary, and it must never report that it has. A correct
   issued artifact with no activation or expiry field does not block CREATE, PAY
   or DELIVER and does not raise `reconciliation_required`. Reports print
   `issued_voucher_validity: provider_managed`; there is no
   `issued_validity_capability_proven` field to look for and nothing is pinned to
   `true` in its place.

   DELIVER still refuses `voucher_production_voucher_expired` on a supported
   invalidity signal — `is_expired: true`, `status: "expired"`, or a past
   `expires_at` / `valid_until` — checked both when the stage plan is built and
   on the last order read before the send claim. Future-looking fields are not a
   positive proof, undocumented fields are not interpreted, and there is no flag
   that turns any of this off.

   Read-only `status`, the diagnostics commands, `reconcile` and an allowed
   pre-send `refund` work as before. Historical schema 1/2 batches keep their own
   €15 contract and are not reinterpreted.

The diagnostics below remain available and remain **optional**: they describe
what the provider returns, they are not a precondition for a mailing, and
running one proves no voucher's dates. Use an **already existing**, separately
authorized order; never create or pay a production voucher to test a deployment.

Commands below are for the administrator to run with specific approval. They
were not run against production during development:

```bash
# GET only: fixed new product, field-name mismatches and counters; no personal data.
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run python -m altegio_bot.scripts.easyweek_voucher_10eur_diagnostics
```

```bash
# Optional existing new-contract batch/slot: GET exact recorded order.
# B and S are local ledger identifiers, not a customer ID or voucher code.
# Outputs only candidate date-field types, never code, dates or customer values.
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run python -m altegio_bot.scripts.easyweek_voucher_10eur_diagnostics --batch-id B --slot S
```

The second command cannot produce a positive validity proof and does not need
to: it prints candidate field **types** plus `term_responsibility:
provider_managed` and an `invalidity_reason` that is `null` when EasyWeek has
said nothing. A successful process exit means the product baseline read
succeeded, not that DELIVER is ready. Never paste a raw order GET.

### 14.2 Migration and local template reconciliation

Keep the mailing fence **false**. Stop/drain API and executor together, take the
normal backup, deploy matching application images, migrate, and restart one API
plus one executor. Do not perform a rolling deployment. Use the maintenance
sequence in §3 with head `e7c2a4f19b86` (parent `d8b4e6a29c13`); verify exactly
one head and `alembic current` equals it. The migration does not open the fence,
change configuration, create recipients, freeze a batch or queue an operation.

Create/approve the exact Meta template administratively if necessary. The
following explicit new selector preserves the historical command default and
the old `new_client_voucher` row:

```bash
# Read-only dry run; live Meta contract must prove out.
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run python -m altegio_bot.scripts.reconcile_easyweek_voucher_template --company-id 322579 --contract production-10eur-v2
```

```bash
# Explicit local DB template write after another successful live Meta check.
# Does not create/edit a Meta template and does not issue/send a voucher.
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run python -m altegio_bot.scripts.reconcile_easyweek_voucher_template --company-id 322579 --contract production-10eur-v2 --apply
```

Inspect the existing preview in authenticated Ops before/after upgrade. Verify
period, counts, earned/manual basis, manual policy, original exclusions and
operator attestations. The supplied preview #44 had16 earned and18 manual
recipients for September2026, hence34000 minor units if all34 remain eligible.
That is an example only: live checks may refuse changed eligibility. Do not edit
recipients or period to make the example sum match. New Ops must show €10,
single use, one month from activation, the exact new message and computed
exposure. Historical batches must still show their €15 amounts and old message.

Status inspection does not need provider HTTP and is safe with the fence closed:

```bash
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec altegio-api uv run python -m altegio_bot.scripts.easyweek_voucher_production_mailing status
```

Confirm no unexpected queued operations; closed fence and executor availability
are separate indicators. Do not click real FREEZE/CREATE/PAY/DELIVER as a smoke
test — a real external effect is not a smoke test. The fence stays **false**
through development and deployment; opening it afterwards is a separate
administrator decision taken after acceptance, and opening it creates no batch,
voucher, payment or message by itself. Every financial and sending stage still
needs its own fresh Ops confirmation, and the separate FREEZE → CREATE → PAY →
DELIVER confirmations are unchanged: this phase adds no control that runs two of
them. Loss of eligibility, opt-out, product/Meta drift or a supported invalidity
signal stops the appropriate new effect. Reconciliation and a proven pre-send
refund remain possible; a send claim still forbids a refund. Unknown outcomes and
replay retain §43 rules; STOP follows §45.4 below for the €10 contract.

### 14.2.1 The operator STOP is terminal on the €10 contract (§45.4)

For request schema 3 an explicit operator STOP **ends** that batch's execution.
It is not a pause, and the page says so before the press and after it.

* Nothing resumes the batch: not a freshly built plan, not a new confirmation,
  not an operation that was already queued, not a restart, not a reconcile and
  not a refund. The refusal is `voucher_production_stop_terminal` and it is
  enforced where a stage is planned, where an approval is confirmed, and in the
  executor's own per-item claim, which checks it atomically under the batch
  header's row lock.
* Terminality is derived from the batch header's own `request_schema_version`
  plus the stored stop row. No request payload can name an older schema to get
  the slots back, and there is no new table or column.
* Historical schema 1/2 batches keep the §43.6 pause: a stop there is lifted by a
  fresh plan confirmed in knowledge of it.
* Closing the tab, refreshing the page, signing in again and restarting a
  container are **not** a STOP and do not cancel a mailing.
* A STOP is not a cancellation of a request already on the wire. A success or an
  unknown outcome is recorded as what it was, later delivery webhooks are still
  applied, and no slot is marked unsent, refunded or cancelled on EasyWeek's side
  to make the report tidier.
* STOP performs no refund, no remote cancellation, no order deletion, no ledger
  deletion and no entitlement release. It never issues a replacement voucher and
  never starts a new mailing around dedupe.
* After a STOP these remain available: reading state, delivery webhooks,
  reconciliation, and a separately confirmed allowed pre-send REFUND. The
  interface states plainly that execution stopped and that this does **not** mean
  issued vouchers were annulled or money returned.
* No new secret, environment variable or override is introduced by any of this.

### 14.3 Rollback boundary

With API/executor stopped and backup secured, downgrade to d8 is safe only if
there are no schema3 batches or approvals. Otherwise it refuses **before any
DDL**, preserving all new data. Close the fence and use a reviewed forward fix;
never delete rows or convert1000 to1500 to force a downgrade. Existing previews,
historical ledgers, HMACs and €15 sums are preserved through upgrade/re-upgrade.

Positive full-lifecycle tests run on the real production functions with the
external APIs mocked. §45.4 removed both synthetic validity fixtures — nothing
models a capability as answered and nothing replaces the validity boundary with
a function that returns success — so the positive path is the ordinary artifact,
dates and all absent. Tests with mocked APIs still prove wiring only: they do
not establish that a real mailing was sent and are not a readiness claim.

## 15. Free €10 gifts and the isolated owner test

The owner approved this follow-up on 09.10.2026. It differs from the paid
contract in canonical plan §45.1: new requests use schema `4`, product contract
`easyweek-production-gift-10eur-v1`, issue price **0**, face value **1000** minor
units and the approved **Aktionsgutscheine** account. The canonical plan is not
silently rewritten; its additive amendment requires separate owner approval.
Existing schema 1/2/3 retain their original contract and recovery semantics.

The same EasyWeek product UUID, Julia Müller issuer, sender, Meta template
`kitilash_ka_new_client_voucher_10eur_v2` and local template
`new_client_voucher_10eur_v2` remain in use. Single use, one month from activation,
forfeited remainder and provider-managed validity are unchanged. Account names
are display labels, never identity proof: the configured canonical UUID must
match the approved pin and occur exactly once in the branch's live account list.

### 15.0 The live product check on this path: coverage, not 43 services

On the **primary mailing path for schema `4`** the live product read is required
to show full coverage, and the catalogue SIZE is no longer pinned:

| Field | What the live check requires |
| --- | --- |
| `is_connected_all_services` | exactly `true` |
| `services_count` | present, exact positive integer |
| `all_services_count` | present, exact positive integer |
| the two counts | equal to each other |

Preview #48 is why. The server re-proved five recipients and €50 and then refused
to prepare the freeze on the voucher check alone: the product was fully connected,
but the live catalogue no longer held the number of services pinned on 27.09.2026,
and nothing an operator could do would clear that — the product was not edited,
and a count is not a setting anybody can put back. The gift voucher is valid
against the **whole** catalogue, so the owner's rule is coverage; a branch that
gained a service is the salon working, not a product somebody edited.

Where this document and the tests write `47/47` for a grown catalogue, that is a
**synthetic example**, picked only because it is larger than the pin. It is not a
reading taken from preview #48, and no rule below depends on its value.

Everything else still pins. A partial product refuses whatever the counts say, an
absent or unreadable count is **unknown** rather than unlimited, a count of zero or
a non-integer refuses, and every other frozen field — enabled, offline, single
charge, issue price, nominal, validity, activation, branches, goods, product UUID
— refuses on any difference. A product read that fails blocks the step.

Three things this does **not** change:

* **Schemas `1`–`3`.** The historical 15 EUR contract and the paid 10 EUR one keep
  their pinned 43 of 43 exactly as canonical plan §45.1 states it, with their own
  prices, accounts, bindings and recovery.
* **The isolated owner test** of §15.3. It issues the same gift product through its
  own path and keeps the pinned catalogue, so it still refuses a product
  configuration the owner has not seen.
* **Anything already signed.** The product contract's frozen facts still read 43 of
  43 and still go into every schema `4` batch's signed product material, its
  voucher MACs and its historical baseline label `2026-10-09-gift-10eur-43`. Only
  the live comparison and the live fingerprint leave the pair out — which is also
  what lets the catalogue change between preparing a step and executing it without
  invalidating the plan. Where an approval no longer matches a freshly rebuilt
  plan, it is refused as before and the operator confirms again in Ops.

The owner-approved amendment of 07.12.2026 in canonical plan §46.1 defines this
live coverage rule for the primary Karlsruhe mailing path under schema `4`.
The historical rules in §45.1 remain in place.

### 15.1 Two amounts, not a discount or an accounting promise

| Fact | New gift contract |
| --- | --- |
| Voucher face value | €10 per recipient |
| Voucher issue price / POS voucher line price | €0, exact integer zero |
| Approved nominal exposure | Actual recipient count × €10 |
| Total issue price | €0, independently bound to the batch and approval |
| Approved account for issuance | Aktionsgutscheine |

For 33 recipients this is **€330 nominal and €0 issue price**, not a €330 cash
receipt. The count is not a constant: it is checked again against the actual
composition. Zero issue price never permits an empty audience or zero nominal
confirmation. Amount, issuer, customer and account cannot be overridden by the
browser. No negative price, synthetic discount or compensating transaction is
introduced.

The owner's manual UI test and supplied read-only evidence demonstrate a voucher
issued for €0 and redeemed against a €10 service, with €0 paid to the account.
They do **not** demonstrate an application API issuance. The service invoice still
has a €10 total and a €10 voucher payment: this is not a €0-priced service, nor
proof of unchanged revenue, commission, tax or accounting reports. Review those
reports with the salon's accounting owner before rollout; this PR only separates
issuance price from nominal and pins the appropriate account.

### 15.2 Administrator deployment, with sending closed

1. Preserve the environment and database backups. Stop API and the dedicated
   executor for the coordinated migration/deployment; do not use rolling versions.
   Keep `EASYWEEK_VOUCHER_PRODUCTION_MAILING_ENABLED=false` and
   `EASYWEEK_VOUCHER_OWNER_TEST_ENABLED=false` in both containers.
2. Upgrade to the one Alembic head. Migration `b4d7f1c90ae2` separates the issue
   price from nominal, backfilling historical rows with their original paid
   amounts. `c9e7a34d6210` adds the isolated singleton test record. Neither migration
   edits previews, recipients, historical signed material or HMACs.
3. Set `EASYWEEK_VOUCHER_PRODUCTION_MAILING_ACCOUNT_UUID` to the approved
   Aktionsgutscheine UUID from the owner's verified diagnostics. Do not use the
   dashboard's numeric account id or infer identity from its name. Keep the Julia
   issuer setting and existing HMAC key/id unchanged. Recovery of older contracts
   still needs their original account, not a replacement pin.
4. Recreate both services so their environment is actually re-read. Exactly one
   executor is supported. A plain `restart` does not load changed environment.
5. Check revisions and service state; these commands do not issue anything:

```bash
cd /opt/altegio_bot
git log -1 --format='%H %s'
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml ps altegio-api altegio-easyweek-voucher-executor postgres
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec -T altegio-api /app/.venv/bin/alembic heads
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec -T altegio-api /app/.venv/bin/alembic current
docker compose -f docker-compose.yml -f docker-compose.chatwoot-internal.yml exec -T altegio-api /app/.venv/bin/python -m altegio_bot.scripts.easyweek_voucher_production_mailing status
```

Expected head/current: `c9e7a34d6210`. The default report has nominal 1000, issue
price 0 and the gift product version. An empty batch placeholder or an explicitly
selected historical batch is not the new default product. Check preview #44 is
still editable and its period, automatic/manual basis and recipient rows are
unchanged. Do not freeze it merely to smoke-test deployment.

### 15.3 One real application test, entirely through Ops

The test is **one-ever for this installation**, not one per configured UUID. It
has an isolated durable row and no campaign, entitlement, recipient or delivery
row. Changing configuration, reopening a page, restarting containers or repeated
clicks cannot replenish a consumed CREATE/PAY attempt. Do not delete its evidence
to test again.

After the owner explicitly approves this real one-customer test, the administrator
sets the following in `easyweek.env`, identically for API and executor:

```dotenv
EASYWEEK_VOUCHER_PRODUCTION_MAILING_ENABLED=false
EASYWEEK_VOUCHER_PRODUCTION_EXECUTOR_ENABLED=true
EASYWEEK_VOUCHER_OWNER_TEST_ENABLED=true
EASYWEEK_VOUCHER_OWNER_TEST_CUSTOMER_UUID=<verified-owner-test-customer-uuid>
```

Replace the placeholder privately with the exact approved test customer's UUID,
not a phone or a production audience member. Existing issuer/account configuration
must also be correct. Never paste `.env`, a bearer token or a voucher code into a
report. Recreate both containers; no secret generation or HMAC rotation is needed.

1. Log into Ops, open **Ваучеры**, follow **Тест бесплатного сертификата**
   (`/ops/voucher-gift-test`). It displays one certificate, nominal €10, issue price
   €0, Aktionsgutscheine and Julia Müller. There is no customer selector or DELIVER.
2. Press **Подготовить CREATE**. The loading indicator means live read checks are
   running; this does not create a voucher. Read the amounts, then separately
   press **Подтвердить только этот шаг**. Only the dedicated executor may perform
   the one CREATE. Wait for `open`; the next stage does not run automatically.
3. Press **Подготовить PAY**, read the separate confirmation and confirm only
   this step. The executor sends the one payment request to the pinned account
   and reads the exact order back. Success is `paid` with code presence confirmed,
   not merely a zero balance. No code is displayed or logged and no Meta message
   is sent.
4. In EasyWeek inspect this test customer's issued voucher and order. Verify
   nominal €10, issue price €0, correct issuer/account, valid voucher and no false
   positive cash receipt. If needed, perform the separately approved manual
   redemption against a test booking and inspect both the service invoice and
   finance reports. Do not use a real mailing recipient for the test.
5. Close `EASYWEEK_VOUCHER_OWNER_TEST_ENABLED` and recreate both services after
   the test. Production mailing stays false until a separate decision to send.

**Refusals and ambiguity.** A zero-priced `open` order is not paid. Unknown,
contradictory, reverted or cancelled state, missing nominal/code, nonzero funding
or discount and unreadable results cannot count as success. An unexpectedly
already-paid CREATE is blocked: the approved account binding has not been proven
and a second PAY must not be forced. A timeout/crash preserves an unknown outcome,
never triggers automatic repetition and never grants another CREATE. Use
**Сверить с EasyWeek** for bounded GET-only reconciliation; this records evidence
but does not reissue or repay anything. If reconciliation cannot prove the exact
order, keep the test blocked and investigate; no delete/reset workaround.

**Остановить тест навсегда** is terminal, including before a queued mutation starts.
A request already in flight can still finish and its truthful result remains
visible. Read-only reconciliation stays available after STOP. There is no test
refund, automatic cancellation or replacement certificate.

### 15.4 Production and rollback boundary

A green isolated test is not authorization for a real audience. Only after owner
acceptance, with the isolated test closed, may the administrator separately open
the production fence. Recheck the existing preview in Ops, check nominal and zero
issue totals, then confirm FREEZE → CREATE → PAY → DELIVER individually. All
identity, opt-out, exact APPROVED Meta template, entitlement, HMAC, one-attempt and
terminal STOP checks still apply. Generic send-real, Outbox and follow-up remain
closed; no other provider or branch is opened.

Downgrades refuse before destructive DDL if either new gift batches/approvals or
the singleton test record exist. An unconsumed approval and a test stopped before
issuance are still evidence. Close the fences, retain the records and use a
reviewed forward fix. Do not convert zero to a paid price, delete rows or rotate
keys to force rollback.

## 16. Unsubscribes and proven delivery failures (PR-22.1)

The contract for these lives in `VOUCHER_FOLLOWUP_CONSENT_EVIDENCE.md`. Three
things changed that an operator of this mailing should know:

**`стоп` is now an unsubscribe**, equal to `stop` in every respect, and every
message of a webhook delivery counts rather than only the first. An unsubscribe
is now durable without a client card, survives a card being created or replaced
and a number change, and is checked at the one shared veto point this mailing
already passes through — so a refused recipient is refused in the composition
read, the freeze and the per-item claim alike, with its own reason code.

**A `failed` callback is now recorded** as a fact about the original send, bound
to that send's frozen sender and recipient route. It is evidence, not permission:
it re-opens nothing, the one-attempt limit is untouched, and no retry exists.
`send_rejected` on its own is still not proof — this mailing writes that status
for its own parameter refusal too.

A callback is only `confirmed` when its delivery's signature was verified **and**
the route matches the one that slot's single attempt froze. Without either it is
kept as `unproven` and marks nothing, so on a deployment with no
`META_APP_SECRET` the failure evidence will read `unproven` rather than
`confirmed`. Meta's own rejection of the POST keeps its own contract — this
process watched it happen — and is confirmed without any webhook signature.

**Before any follow-up is considered**, run the historical reconciliation dry
and read its report, then apply it as a separate explicit step:

```bash
uv run python -m altegio_bot.scripts.reconcile_whatsapp_consent
```

```bash
uv run python -m altegio_bot.scripts.reconcile_whatsapp_consent --apply
```

It writes nothing without `--apply`, makes no external request, replays nothing,
and reports what it could not establish. Applying it can make people newly
unsendable whose later resubscribe cannot be proven; the dry run states that
count first.

The report's numbers describe what the writes did, and four of them are worth
reading together: `written` is refusals that really landed, `superseded` is
**snapshots** the run declined because a proven opt-in for that address had been
observed after the snapshot's own moment, `cards_converged` is how many
`Client.wa_opted_out` flags the run brought into line with a refusal it wrote,
and `newly_suppressed_addresses` counts people who were sendable before the run
and are not after it. A rerun is a no-op; a stored STOP newer than the refusal
already in force is applied again on purpose, to move the boundary a later
resubscribe has to beat, and is reported as a no-op because nothing about the
person's state changed.

A run writes each refusal in two steps — the ledger first, then the card flags
it locked — so a refusal is durable even if the second step fails. The next run
finishes the card half: an address whose ledger already refuses is still checked
against its cards, and one that is still marked sendable is repaired without
writing the evidence again. `card_recovery` counts those, which is how a repeat
of the evidence is told apart from a repair of the flags. A card that is moved onto a refused number by the
ordinary client import carries the refusal itself, so it does not wait for a
reconciliation at all.

Live STOP processing locks matching cards, then queued marketing jobs, then
consent addresses. The job set is selected for the whole delivery in id order;
only those jobs can be cancelled in that transaction, with their current scope
and queued status re-checked. The Altegio planner uses the same id order for all
existing system jobs of its record/company, in every status, before cancellation
or dedupe upserts. Cancellation keeps its original scope and queued-only rule;
the wider lock set also covers rows a later upsert can touch or revive.

Outbox uses the same id order when returning a claimed batch's remainder after
token expiry: it locks the supplied ids still in `processing`, without skipping
locked rows, and returns only those ids to `queued` after re-checking their
status. Both steps stay in one transaction, so this return cannot take the
planner's job locks in the opposite order.

The live projection's card lock is `FOR NO KEY UPDATE`: it blocks other card
writes but permits an Outbox insert's foreign-key reference to finish. This
avoids a cycle through a running job that the booking planner must lock.
Booking writers finish their job changes and HTTP requests before settling
consent. Jobs created or made eligible after selection are outside the
cancellation set. Outbox's final card check rejects a send when the card refusal
is already committed at that check; this protocol does not retract an external
send that has already begun. Historical reconciliation does not cancel jobs.

`superseded` never applies to a stored STOP message. A refusal somebody sent is
not stale because of when this process received it — a signed START sent at
10:10 can arrive at 10:30 behind a STOP received at 10:20 — so a stored STOP
whose timestamp cannot be read is applied, recorded as being of unknown order
and therefore unliftable, exactly as it would be if the inbox worker had reached
it first. The two paths cannot answer differently about one message.

Note: with `META_APP_SECRET` unconfigured, no resubscribe can lift a refusal in
the new ledger, because no signature is checked and an unverified START grants
nothing. Such a START is no longer acknowledged either — confirming a
subscription the ledger refused would be worse than silence — and the reason is
recorded on the stored event as `start_authenticity_unproven`. The card flag of
somebody with no ledger refusal at all keeps its historical behaviour, so an
ordinary resubscribe still works for them. Configuring the secret is what makes
a resubscribe work for everybody.

What a customer is told always describes the state that settled for their
number, and only when one of their accepted messages asked for it. A delivery
carrying both commands therefore gets the unsubscribe confirmation when the
refusal wins and the subscription confirmation when a proven, strictly newer
START wins; a command the ledger did not honour gets silence and a reason on the
event. An acknowledgement never leaves through a sender route this deployment
does not accept, even when another message in the same delivery arrived on one
that it does.

A refusal whose own event time could never be established — every refusal
projected from a legacy card flag, and any STOP whose timestamp Meta sent
unparseably — cannot be lifted by a START at all, because "strictly newer" has no
answer. Those people are unsubscribed for good as far as this mailing is
concerned; an operator who needs to reverse one has to do it deliberately, as a
data change, not through a message.

At that stage no follow-up audience, text, confirmation, ledger or send existed,
and none was reachable by a flag. Section 17 is what changed since.

## 17. Follow-up PREVIEW (PR-22.2) — and what is still not implemented

The contract lives in `VOUCHER_FOLLOWUP_PREVIEW_CONTRACT.md`. Read it before
using this section on a production audience.

### Implemented now

One screen per original mailing, reached from that mailing's own page:
«Повторное сообщение: предпросмотр». On it an operator selects one or more of
the three groups of the original mailing's recipients, states explicitly how much
time must have passed since the original send attempt, reads the exact repeat
text with placeholders, and presses one button to check the composition. The
answer is how many people are eligible, who is excluded, who could not be
established, and the reason for each in words.

The result is stored as an immutable, versioned snapshot. Pressing the button
again adds the next version and leaves the previous one exactly as it was.

What the server proves before anybody is included: the batch is one of the fixed
€10 products of schema 3/4 — composed from earned visits, from an operator's
manual selection or from both — with the branch's own confirmed sender and no
terminal stop; the recipient is still the same person on the same number the
original attempt actually went to, proven through the link their own basis
carries; the delivered or read status they are selected by carries recorded
proof of a verified callback on that frozen route; the chosen minimum interval
has passed, measured from the proven original attempt; the original order is
read back and its voucher proven, including a real check of the stored MAC
against the code the order carries **and** a proven settlement — a paid state
with every published amount equal to what that order's own schema contracts,
because a code that exists is not an order that was paid for; the §46.4 consent
aggregate allows it, and no refusal of theirs — sent from any number they are
known by, at any branch — is sitting unaccounted in the stored-event backlog;
the person has not replied since; and the bookings say nothing against it — no
booking **created** after the attempt (from the captured creation deliveries,
cancelled ones included, and every booking the live read can see needs a proven
creation before "nothing new" may be asserted) and no active booking ahead
(from the live, fully paginated history), across every configured branch of the
workspace.

Everything unestablished is reported as «не установлено» with its own reason,
never as eligible. A saved result is shown as current only while it is young
**and** the message contract, the policy and the source batch are still the ones
it was computed under **and** nothing blocks a follow-up right now; otherwise it
is shown as a historical result that needs recomputing, and a text that has
changed since is not passed off as the text that composition was built with.

Reading the page re-proves those three things and nothing else — opening a screen
does not re-read anybody's consent, replies, voucher or bookings, because that is
the explicit «Проверить состав» action. So the green state names what it checked
and says in the same breath that the composition was not recomputed, every saved
number is printed with the moment it was computed, and the page never claims that
the recipients or their count are confirmed now. To learn the current count,
recalculate.

### What this step is NOT

**This step does not send.** Checking the composition has no send button, no send
confirmation, no endpoint, no queue, no job and no executor, and no path through
the generic dispatch, the Outbox or the old follow-up worker. A stored preview
authorises nothing: it is evidence of what was true at its check time, it expires
after 24 hours, and it neither spends nor reserves a send attempt. The original
mailing's ledger, its one-attempt limit, its stop rules and its booking report
are untouched.

Sending is the SEPARATE scenario of §18, behind its own fence, with its own
confirmation and its own executor. It re-proves every condition again rather
than trusting this snapshot.

Reading a preview changes nothing. A check that fails leaves the previous
snapshot visibly stale rather than looking current — on the open page too, the
moment the refusal or the transport failure comes back, without waiting for a
reload.

### Before this is used on a production audience

Five things, none of them done by this stage:

1. **Finish the historical consent reconciliation** of section 16. At the last
   diagnosis supplied by the owner it was **not** finished: the stored-event
   scan was incomplete and unapplied, and the suppression table was empty. **An
   empty suppression table is not proof of consent.** This is a separate
   mandatory owner step, and no number from that diagnosis is built into the
   code.

   The preview protects itself in the meantime: it scans the unaccounted stored
   events for the recipients it is about, blocks anybody whose refusal is
   sitting there unprocessed, and reports «не установлено» for everybody if that
   scan cannot be completed. That is a fail-closed precondition, not a
   replacement for running the projection.
2. **Verify the approved Karlsruhe template and its local row.** The
   `kitilash_ka_new_client_voucher_followup_v1` German MARKETING template
   has one positional BODY. Follow §18.2 to transition the previously
   installed row or install it once. Preview requires a live exact match.
3. **Decide the failure-admissibility policy.** The shipped
   `followup-failure-policy-v1` admits nothing, so the group «Подтверждённая
   ошибка» yields zero by design. A waiting time and a list of permitted Meta
   error codes have not been invented here; they are an owner decision, and a
   permanent block, a policy restriction, an unknown reason and an unresolved
   sender or template problem can never be admitted whatever that decision is.
4. **Expect a small audience from mailings sent before this deploy.** A
   `delivered`/`read` status now records its §46.3 proof — the verified
   signature and the matching route — beside the slot's own transition, but only
   for callbacks that arrive from now on. Slots of an older mailing have a
   status and no proof, so a preview reports them as «не установлено». That is
   the honest answer; the owner decides whether to wait for proven callbacks or
   to confine the first follow-up to a mailing sent after this deploy.

   From now on a positive callback is also not lost when it overtakes the write
   that records the message id: a signed `delivered`/`read` whose identifier
   nothing owns yet is kept and then bound by the very commit that records that
   identifier, which also advances the slot. An unsigned one is still not kept,
   and a foreign route still proves nothing.

   And a slot no longer keeps a confirmed delivery failure that a proven success
   for the same message has contradicted. Whichever of the pair this deployment
   read first, the success stands, the failure stays in the audit as a conflict
   with its reason and route intact, and the slot records that a confirmation
   was made and then withdrawn. An unsigned or foreign-route callback cannot
   withdraw anything, a failure with no success beside it keeps its
   confirmation, and neither the failed group's policy nor the mailing's attempt
   count is affected.

   That withdrawal now also reaches the pair the slot's RANK hid. The slot's
   status only ever moves forward, and the proof of a callback is a separate
   fact about that callback. Asking for the proof only when the status moved
   tied them together: a signed `delivered` on the frozen route, arriving after
   an unproven `read` had already walked the slot to the higher rank, was
   refused by the monotonicity rule and discarded with its proof — and the slot
   went on asserting a delivery failure about a message Meta had signed for. The
   proof is now recorded for every callback whose exact message id belongs to
   the slot, whether or not the rank moved. The rank still never walks
   backwards, an unproven callback still proves nothing, and a message id this
   phase does not own is still untouched.
5. **Sending is a separate stage** (PR-22.3, §18 below): the one-shot execution
   claim, the terminal tombstones, the dedicated executor and the follow-up
   callbacks all live there, in their own ledger and behind their own fence. The
   source and dedupe contract they claim against starts here — at most one
   included row per source slot, per canonical customer uuid and per original
   entitlement within one preview version — and §18 extends it across runs.

### Migration

One additive revision, `b7d41f9c0a52`, over `a1c4e7b25d80`. Three new tables and
nothing else — the two preview tables and
`easyweek_voucher_production_delivery_receipts`: no existing column altered, no
consent row, delivery fact, attempt counter, HMAC byte or financial value
touched. Its downgrade refuses, before any DDL, while any preview or any
delivery receipt is stored.

## 18. Follow-up SEND (PR-22.3) — operation, and what is still required first

The contract lives in `VOUCHER_FOLLOWUP_SEND_CONTRACT.md`. Read it before using
this section on a production audience. Section 17 above is the preview this acts
on; nothing here replaces it.

**Nothing in this section is a production send.** The fence below is closed by
default and the prerequisites in §18.7 are not satisfied.

### 18.1 Administrator: deployment with sending CLOSED

Two new variables, both default `false`, and they are read only by the follow-up
path:

```
EASYWEEK_VOUCHER_FOLLOWUP_SEND_ENABLED=false
EASYWEEK_VOUCHER_FOLLOWUP_EXECUTOR_ENABLED=false
```

`EASYWEEK_VOUCHER_PRODUCTION_MAILING_ENABLED` does **not** open the follow-up.
It is not consulted anywhere in this path, so a deployment that is running the
original mailing still refuses every follow-up plan, every confirmation and
every claim by name. There is no third flag and no combination that sends.

One new service, one instance, no rolling deploy:

```bash
cd /opt/altegio_bot && docker compose up -d --build altegio-easyweek-voucher-followup-executor
```

It is a supervised service rather than something run with `exec`: a run over a
real audience must survive the request that confirmed it, the tab that was
closed and the process that was restarted, and `exec` gives it none of that.
Starting the container authorises nothing.

Why one instance: at start-up it interrupts every run that claims to be
`running`, which is correct for a single executor — such a row can only belong
to a dead process — and wrong for two overlapping ones. Every row such a run
left `claimed` becomes `unknown`, never `planned`: the attempt was spent before
the POST, so the message may already have reached a real person.

The migration is additive and goes in before the application:

```bash
cd /opt/altegio_bot && docker compose --profile ops run --rm migrate
```

### 18.2 Administrator: the one controlled local template row

The application never creates this row. No migration, no startup hook and no
shared seed adds it, and `reconcile_easyweek_voucher_template` serves other
contracts and must **not** be run as a tool for the follow-up.

What has to be true afterwards: exactly **one** row for
`provider='easyweek'`, this branch's `company_id`, code
`new_client_voucher_followup_v1`, language `de`, carrying the Meta name
`kitilash_ka_new_client_voucher_followup_v1` and the exact approved body, and it
must be `is_active`. An inactive duplicate is not ignored — it makes the contract
unproven, which is what the application reports.

For Karlsruhe (322579), run the following in Bash from the deployed checkout
after the new application is up, before checking the audience. The default
`transition` requires the single active row with its expected Meta name. It
updates only the known previous BODY and accepts an already exact new row.
If a read-only inspection confirms there is no scoped row, use the same block
with `action=install` for first installation. Both operations refuse duplicates
(including inactive ones), unexpected content and wrong identities. A conflict
or lock timeout aborts the transaction. Inspect the cause before retrying.

```bash
(
  set -eu
  cd /opt/altegio_bot
  action=transition
  compose() {
    docker compose -p altegio_bot -f docker-compose.yml -f docker-compose.chatwoot-internal.yml "$@"
  }
  for service in altegio-api altegio-easyweek-voucher-followup-executor; do
    compose exec -T -w /app "$service" /app/.venv/bin/python -B -c '
from altegio_bot.settings import settings
if settings.easyweek_voucher_followup_send_enabled or settings.easyweek_voucher_followup_executor_enabled:
    raise SystemExit("STOP: a follow-up flag is enabled")
'
  done
  compose exec -T -e "PGOPTIONS=-c lock_timeout=3s -c statement_timeout=10s -c easyweek.template_action=$action" \
    postgres sh -c 'exec psql -X -1 -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f -' \
    < docs/easyweek/karlsruhe_followup_template.sql
)
```

The SQL holds a table lock because the scope index is not unique. It verifies
one exact active row before commit. The operation does not edit anything in Meta.
In Ops open the original Karlsruhe batch → **Повторное сообщение: предпросмотр**,
verify **Текст повторного сообщения: подтверждён**, select groups and an
interval, and use only **Проверить состав**. The flags stay off. For batch 1,
check the saved preview and the zero attempts in a read-only transaction:

```sql
BEGIN READ ONLY;
SELECT version, template_meta_verified, included_count, excluded_count, unknown_count
FROM easyweek_voucher_followup_previews WHERE batch_id = 1 AND company_id = 322579
ORDER BY version DESC LIMIT 1;
SELECT (SELECT count(*) FROM easyweek_voucher_followup_runs WHERE source_batch_id = 1) AS runs,
       count(*) AS send_rows, coalesce(sum(attempt_count), 0) AS attempts
FROM easyweek_voucher_followup_sends WHERE source_batch_id = 1;
ROLLBACK;
```

A live Meta read still has to prove the exact APPROVED contract afterwards. The
local row is one half; the application proves the other half in the evaluation
that uses it, every time, because an approved template can be paused between two
page loads.

### 18.3 Operator: prerequisites before the audience is opened

* the unsubscribe reconciliation of §16 applied, and reviewed with no external
  effects. A stored `source_gaps` is not proof that an old event's authenticity
  was recovered;
* the delivery evidence of §16 read, knowing what it does and does not prove.
  The receipts table being empty does **not** permit using old `delivered` /
  `read` timestamps as proof: there is no historical replay and no positive
  evidence is manufactured from an old status;
* the interval chosen by the owner, explicitly, in days. There is no default
  anywhere and none is invented;
* the groups chosen deliberately. The confirmed-failure group currently yields
  an honest zero, because `followup-failure-policy-v1` admits no cause;
* an empty audience is a correct result, not a reason to loosen anything.

### 18.4 Operator: preview, then the separate confirmation

On the mailing's follow-up page, in order:

1. tick the groups and type the interval — nothing is selected by default and an
   empty selection is not «all»;
2. **«Проверить состав»**. This stores a preview version. It sends nothing and
   spends nothing, and running it again adds the next version;
3. **«Подготовить отправку»**. This re-proves the batch, the message contract,
   the live Meta approval and the sender, and states the exact number of
   messages the next button can produce. That number is narrower than the
   preview's included count on purpose: a recipient whose one extra attempt is
   already accounted for is left out here rather than discovered later. It still
   sends nothing and spends nothing, and it expires in ten minutes;
4. read the panel: the count, the groups, the interval, the template and the
   expiry. **«Подтвердить и отправить»** creates the run. **«Отмена»** cancels
   preparation only before confirmation starts and spends nothing. During
   confirmation it is unavailable; use the run's STOP after its state is known;
5. the dedicated executor does the work. Closing the tab, pressing twice,
   opening a second tab and reloading do not produce a second run or a second
   message.

What the confirmation is bound to: the operator, this one action, the preview
version and its composition digest, the exact slots, the count, the groups, the
interval, the full template identity and body digest, the policy version, the
branch sender, the frozen composition and the source batch's stop generation.
Change any of them and a new confirmation is required.

The expiry remains the time shown in the panel. If it passes while the request
checks prerequisites or waits, that pending offer cannot create a run; prepare
again. A repeated request for an already confirmed offer still reads its
existing run.

### 18.5 Operator: reading the result

The page shows the first message and the follow-up **separately**, slot by slot:

| Follow-up state | What it means |
| --- | --- |
| запланировано | reserved; nothing spent yet |
| принято провайдером | Meta took responsibility. **Not** delivery |
| доставлено / прочитано | a proven callback said so |
| отказ провайдера | Meta refused the request itself; the attempt is spent |
| ошибка доставки | a proven `failed` callback about this message |
| результат неизвестен | the attempt is spent and the result is not proven |
| исключено | lost eligibility before the attempt, or was not part of the prepared offer; nothing spent |
| остановлено | terminal stop; nothing spent, and it blocks for good |

«Прочтение не подтверждено» never means «did not read»: a device can be
configured never to send a read receipt, and the page says so next to the group.
A follow-up outcome is never shown as a statistic of the original mailing.

### 18.6 Operator: stopping, and an unknown outcome

**An unknown confirmation** means the application cannot yet prove whether the
run was saved. A lost database acknowledgement can occur after it was saved,
just as an HTTP answer can be lost. Do not treat this as cancellation or confirm
again to recover it. The application reads the saved state; if that read is
unavailable, follow the page's recovery instruction. Once the run is visible,
its STOP can stop remaining work. This uncertainty does not by itself prove
whether any message attempt has been spent.

**Stopping** is available while the run is queued, running or finished, and with
the fence closed. It is terminal: it tombstones every recipient the run has not
started, and a new run, a new preview, a new group selection and a new template
cannot reopen them. A request already in flight cannot be promised cancelled —
its row keeps its own honest outcome, and the report shows both moments. Nothing
clears a follow-up stop, and a later START does not resume one.

**An unknown outcome** means the attempt was spent and the result is not proven.
There is no resend: not by confirming again, not by restarting the executor, not
by a new run, not by a new preview. What is available is reconciliation of facts
— a later proven callback about that exact message id still binds and still moves
the row forward. If nothing ever arrives, the row stays `unknown`, honestly.

An **interrupted** run means the executor died while holding the lease. Its
claimed rows are recorded as `unknown` and the run is terminal. A human decides
what to do next; nothing retries.

### 18.7 Limits and rollback

Section 19 covers the one optional scheduled follow-up. The remaining limits
apply to repeating chains, several follow-up waves per original recipient,
automatic resends after an error, more branches,
any financial operation, any change to Altegio campaigns, a new redemption
engine, and follow-up attribution in the booking report.

**Rollback of the application** is ordinary: set
`EASYWEEK_VOUCHER_FOLLOWUP_SEND_ENABLED=false`, recreate the API, and stop the
follow-up executor. Every action then refuses by name. Nothing is lost and
nothing is retried.

**Rollback of the schema** is deliberately refused while facts exist whose loss
would allow a second message:

* a **spent attempt** — the only record that stops a new run claiming the same
  recipient again;
* a **terminal stop tombstone** — an operator's decision that this person gets
  no follow-up to this mailing;
* a stored follow-up **callback** — the signature it was proven with is stripped
  from the stored event and cannot be recovered.

The downgrade refuses **before any DDL** in each case, naming which fact and how
many, and the tables are locked first so a concurrent writer cannot land between
the count and the drop. With none of those present — only reservations and
skipped rows — the rollback is exactly as available as it was, and the re-upgrade
leaves one Alembic head.

### 18.8 Migration

Two additive revisions. `c3f8a95d2e14`, over `b7d41f9c0a52`, adds four tables
and nothing else — the approvals, the runs, the per-recipient sends and the
follow-up callbacks. `d4a1c6b87e03`, over it, adds one nullable column,
`offered_source_item_ids` on the approvals, which pins the exact rows an offer
covered.

No existing column is altered, and no consent row, delivery fact, attempt
counter, HMAC byte, financial value or schema 3/4 rule is read or rewritten.

Both downgrades refuse before any DDL while a fact would be lost that could let
a second message reach somebody: a spent attempt or a terminal tombstone for the
tables, and — for the column — the pinned identities of an offer that could
still be CONFIRMED, meaning pending **and inside its ten-minute TTL**.
At `expires_at` the offer is already expired, in both confirmation and rollback
checks.

An offer whose TTL has run out does **not** block the rollback. It cannot be
confirmed, and after a rollback and a fresh upgrade it stays unconfirmable:
its TTL is unchanged and the original signed identities are not restored.
The refusal may be reported by signature validation before the expiry or offer
checks. So the safe path is simply to wait: an
abandoned preparation clears the way on its own within ten minutes, with no
approvals deleted by hand and without running a send in order to roll back.
A consumed approval never blocks it either.

### 18.9 What changed after the review rounds

The operator-visible corrections are:

* **an unknown answer to a confirmation is no longer reported as a refusal.**
  A proxy error, a truncated body or a dropped connection means the result is
  UNKNOWN: the page says so, reads the saved state and shows the run and its
  stop button if one was created. It never confirms again by itself. If the
  status cannot be read at all, the page says it does not know rather than
  claiming there is no send. This also covers a lost acknowledgement after a
  successful database commit;
* **a stop of the ORIGINAL mailing now stops the follow-up atomically.** The
  claim takes that batch's header before it reads the stop, which is the same
  lock `request_stop` takes. A source stop committed before the attempt boundary
  prevents that attempt; an already claimed request retains its actual outcome.
  A stop that lands mid-run also tombstones every row the run had not started;
* **the confirmation is bound to the exact rows the offer covered.** A recipient
  who becomes eligible again between «Подготовить отправку» and «Подтвердить»
  is NOT added: they are listed as `followup_not_offered` and wait for the next
  offer. Prepare again if you want them in;
* **the template and the sender are re-proven before every single attempt.**
  Switching the local template row off, editing its body, a Meta template that
  is paused or pending, a sender switched off or repointed — any of them stops
  the next recipient, with a readable reason, mid-run;
* **what moved during the external checks is seen.** A read receipt, a customer
  reply, an identity change or an unsubscribe arriving while a recipient's
  bookings were being read now excludes them. Booking evidence is also checked
  after waiting for the claim's locks: a newly captured booking excludes that
  recipient before an attempt is spent. A change assigning a previously foreign
  booking to the recipient, or leaving its holder unproven, also invalidates
  the cached history and excludes the row without spending an attempt. This
  includes a new lifecycle delivery with the same payload as an older one,
  and a delivery allocated a lower local ID but committed after the history
  was read. An identical creation retry for an identified booking is harmless.
  If two creation deliveries both leave empty JSON and the new one cannot be
  ruled out as foreign, the recipient is skipped with no attempt spent.
  Conversely, a reschedule by a proven new holder does not exclude the person
  who created that booking before the mailing and no longer has it in their list;
* **two prepared offers cannot both become runs.** The loser reads
  `followup_run_already_active`;
* **a terminal stop can no longer be lost.** A recipient another run already
  accounts for is reported as such instead of aborting the stop;
* **a proven delivery failure after «принято провайдером» now shows as
  «ошибка доставки»**, with its reason, in the per-row table and in the
  counters. A proven `delivered`/`read` still outranks a later failure;
* **the first confirmation on a mailing shows its run immediately** — status,
  counters and the stop button appear without a reload, and the stop button
  addresses that run. A confirmation whose answer is lost is read back from the
  durable state; it never resends.

## 19. Scheduling one follow-up with a new Karlsruhe voucher mailing

Deploy with `EASYWEEK_VOUCHER_FOLLOWUP_SCHEDULER_ENABLED=false`. Verify the
effective values separately in the API and the dedicated follow-up executor.
Editing an env file takes effect when a container is recreated. A later
deployment can therefore apply a value that is already true on disk. Review the
historical refusal dry-run, any source gaps, the primary send route and signed
receipt evidence before enabling this mode. Enabling the scheduler requires
the separate send permission and a configured dedicated executor as in §18.

In Ops, open the new Karlsruhe batch and prepare DELIVER. To authorise a repeat,
check the scheduling option, select the audience and enter the opening and
closing offsets (whole days, 1 ≤ start < end ≤ 365). Review the template, maximum
recipient count and window before confirming DELIVER. To send only the original
vouchers, leave the option unchecked. An eligible slot can receive its repeat
automatically after its own opening time. There is no second confirmation.

If a primary DELIVER operation ends before attempting some of its positions,
prepare and explicitly confirm a new DELIVER for those still eligible. Its offer
shows a new follow-up maximum. The prior permission stays in the audit history.
A spent attempt or a terminal stop still prevents another send.

Open the batch's follow-up page to see the schedule. Slot windows appear once the
source attempt has a time. Times include the Karlsruhe offset. The page updates
the schedule while positions await checks or a claimed POST awaits its outcome.
A failed status read preserves the last displayed counters.
Reopen the page to see receipts that arrive after execution finishes.

Read the status, reason, spent attempts and provider outcome separately. The
executor looks up the original number across the full EasyWeek workspace and
checks the current card for the approved UUID. If that card now has another
number, the position is excluded. An incomplete lookup holds the position.
A customer saying “Danke” may still get a follow-up. STOP, a new booking or an
active future booking blocks it. A closed window stays closed across downtime. Use the schedule
stop control to cancel the remaining positions, including before a first run.
The stop control remains available when sending is disabled. Stopping an older
schedule also stops each still-pending position it shares with a later approval.
The page and the status endpoint show that decision immediately, even when the
worker is off or the window has yet to open. If EasyWeek later returns a
booking for a check that was in progress, Ops keeps the operator's stop,
its time and the spent-attempt count. The other schedule's independent
positions keep their own decisions. A terminal stop also closes the covered
source positions to manual follow-up.
After an upgrade, compare the time shown for a shared position with the first
operator stop that covered its original voucher. A later worker check or
another stop on that position preserves the first decision. Each schedule
header still shows its own stop time. The executor can release an interrupted
check on a stopped position while a different recipient's window is still open.
For an older worker's late exclusion, both the page and its JSON report show
the earlier operator stop when the position spent zero attempts. A decision
completed before the stop retains its reason and time.

A positive Retry-After from EasyWeek or the Meta template list pauses
subsequent Karlsruhe checks and claims. This includes a Meta 503 with that
header. The pause ends at the moment the provider named: a header giving an
HTTP-date is an absolute instant, resolved on the same reading of the clock
that records the response time, so a minute stays a minute however long the
body, the cleanup or the accounting write takes. A date already in the past
names no moment and leaves the ordinary recheck. Received throttling headers establish the pause even when reading the
response body fails. A message POST records its answer before closing the HTTP
client, including a successful response without a pause. After a transient
database error or connection pool timeout the executor retries the local
write using the original response time and deadline. If the shared deadline
still cannot be committed, the live worker retains it and retries that
database write with a delay. No repeat provider request is needed. Stopping the
schedule that received the response preserves the shared pause.
For each scheduled provider request the executor registers a token and two
independent database sessions. If one disconnects, other workers defer new
checks and claims while the response is outstanding. While a response is
outstanding and no deadline is readable yet, the deferral is not an
instruction: those positions keep the time they were already due at, so the
deadline the provider actually sent is honoured from its own moment. A position
deferred like this can therefore be selected two seconds later if that is what
the response said. A deadline that has already passed by the time the reader is
finished with the client behaves the same way: the position is checkable by the
next pass, inside its original window, whose closing time stays exclusive. A
delay of zero or a past date names no moment, so those keep the ordinary
five-minute recheck. A five-minute delay in the check cannot release a GET or POST
while the provider's deadline is still unknown. When the writer records the
deadline and closes its registration, a competing worker checks that deadline
before starting its request. If both sessions disconnect,
the first observation of their loss starts a three-minute recovery interval.
A worker that still owns the request can reset the interval with its heartbeat.
A PostgreSQL restart or a gap of more than 90 seconds between observations
starts the interval again. Retiring a registration takes that registration's
own continuous observations: an observation the maintenance could not take,
because another session held the row, does not let the same maintenance discard
it a moment later. Following a crash, keep a healthy scheduler polling
for the full interval so it can release the orphan. A worker cut off from the
database for that whole interval can also lose its token. The maintenance
fences the owner too: an executor whose own check retires its registration
starts no request under it, and Ops shows the spent attempt with its refusal
reason and no provider call. Ordinary passes carry this recovery forward even
when no position is due and no claim is stale, so a process that died on the
last position of all does not leave a registration outstanding. When no
registration needs recovery, an idle pass leaves the admission locks available
to the worker checking a due recipient.
A complete response retires its reservation before the transport closes.
Removing the closed row is optional: if that delete cannot be written the pass
continues and a later reservation sweeps it, while a failure to close the
registration or to publish a received deadline still stops the pass.
A task cancelled while the shared pause is being written still records the
deadline, the HTTP status the provider returned, the time it was read and the
one spent attempt; only that local write may repeat. A cancellation after the
status line and before the body is complete keeps the same facts, including for
an interrupted 200 and a 503 with no delay. Without a proven message ID the
outcome stays unknown, the POST is never repeated, and Ops and its JSON show
one spent attempt with that HTTP status after recovery. A request that produced
no answer records no status and no deadline, and its outcome stays unknown.
The schedule's **Ответ Meta** column shows the recorded HTTP status and the time
of the response in Karlsruhe. That time is the moment the transport read the
status line, while the position's own last-update time is when this worker
wrote the row, which is never earlier and is read where that write happens —
after the accounting connection and the message lock have been handed over.
The twenty minute receipt window is measured from that write. A write that
lands past it makes the executor reread the retained signed journal for this
exact message and route, which is how a signed permanent failure that arrived
while the write was waiting still excludes the next voucher for that customer
with zero POSTs. Inside the window nothing is rechecked, because the ingress
keeps such a receipt itself. Reading the body, an interrupted or cancelled read, closing the
client and waiting for the accounting pool all come after it and do not move
it, and the shared pause of a `Retry-After` is measured from the same moment.
After a timeout without a response, the status JSON returns null for both
`http_status` and `http_response_at`.
The deadline is stored in
`easyweek_voucher_followup_pauses`. The source schedule's `cooldown_until`
is updated when its row is available. To determine when work can resume,
use the latest deadline in either table, including stopped schedules.
A lock on the source schedule can remain in place past expiry while other
eligible schedules resume. Apply revision `b39fa5e682d1` and update all
scheduled executors before enabling scheduled work. Its parent introduced
the shared pause table. The new revision records recovery observations and
preserves existing cooldowns. Operators rolling back to `78602abed419`
must let outstanding requests finish or recover before stopping the workers.
The downgrade refuses to discard any pending publication. Published deadlines
survive that downgrade.
For a rollback to revision `23dc1f9e7a64`, stop
scheduled executors first. The downgrade refuses to proceed while a registered
publisher or its witness is still connected. It transfers each schedule's
longest published deadline to its original column and preserves its stopped state.
A template GET returning 429
without a waiting time starts a five-minute pause. Releasing a connection
after reading a complete Meta 200 preserves the returned message ID. An HTTP
200 with a damaged gzip header, body or trailer appears as unknown, with one
spent attempt and no recorded ID. The check covers every member of the
compressed response. Use receipt reconciliation for spent attempts.
Workers share the deadline reported by the reader, including
while the first worker is waiting to retry or after its schedule is stopped.
A read already in flight can finish. The next page, retry or check waits for
the pause to end, subject to the position's original closing time. After
committing permission for its one POST, the worker checks the closing time and
runtime flags again. If the window has closed, a flag is off or the worker
observes a shared pause before the POST, Ops shows the spent attempt and its
refusal reason.

After an interruption, check the spent attempt and its provider outcome.
Recovery closes the attempt to a worker that has yet to start the POST. If the
POST was admitted before recovery, its late successful response can still
supply the exact Meta message ID. For 20 minutes from the claim, the inbox
can retain early signed receipts on its route until the ID arrives. For a
later response, recovery can match retained signed webhook events by that
exact ID. The next voucher for the same customer, sender and recipient waits
with zero attempts while a primary send, a manual follow-up claim or an
admitted scheduled POST awaits its result, or while a journal check is pending.
This includes a concurrent primary claim for the same customer and route.
A queued signed read or delivery that could change a previous primary or
follow-up failure holds the next position until the inbox settles the facts.
The same rule covers failures recovered from signed duplicates in the journal.
Revision `23dc1f9e7a64` indexes processed signed status events for this
release's historical failure checks. The upgrade builds the index concurrently.
Existing delivery facts and stop decisions are read in place. This includes
previous manual follow-ups where the old ledger retained the unverified first
copy of a failed, delivered or read status. If an otherwise matching signed
primary failure has an indeterminate timestamp, the next position waits with
zero attempts.
When reviewing a wait, check which receipt established each delivery or read
on the original voucher. The inbox now records the source event when it
first sets the timestamp. An unverified event or an explicit foreign route
cannot contradict a verified failure. A timestamp from an older release can
still lack a provable source.

For a previous follow-up, check the recorded failure, read and delivery
individually. A later delivery cannot supply the missing evidence for an
earlier read. If evidence is missing or the journal limit prevents ordering
the events, Ops shows an uncertain delivery failure and zero attempts. A
separately proven permanent refusal on another message for that customer
and route remains an exclusion.
The historical lookup shares one limit of 256 full projection rows and one
limit of 256 full webhook payloads across the messages it checks. A webhook
covering several messages uses one payload slot. On overflow, a webhook
reporting only `sent` for the message under review counts toward its history
and its retention can be checked by ID. Delivery for a different message in
the same webhook is considered only for that message. A status the handler does
not process, or one about another message, is part of no history even though
the hashed identifier key carries it; that key only preselects webhooks to
inspect. Statuses are read where the webhook puts them in a list, as the
handler reads them: a bare `statuses` object beside a proper list for another
message belongs to no history either. The one payload limit
also covers the proof of which callback stamped a delivered or read counter,
and each webhook is read once; retention after it was read does not unprove it.
The limit counts distinct webhooks, so one already read for another mark costs
nothing more, while an old unsigned failure needing both a signed repeat and
the unverified callback that stamped its counter is charged for two.
That limit is divided across the whole check: a failure already stored with a
verified signature needs no journal read, so the single webhook proving what
stamped its counter is reserved before the journal lookup selects histories.
The executor prioritises evidence of a permanent failure, and asks whether a
history fits the whole limit rather than an equal share of it, sampling each
readable history on its own and re-reading each of them in its own statement.
The overflow starts at the limit itself, not at twice it. When the limit cannot
hold all of them, it reads the one a retained signed webhook can speak for: a
webhook reporting a failure for that exact message, with that message's own
code and on its own route, because a permanent code in a stored projection is
only a hint, a signed `sent` or `delivered` — on that message or on another one
in the same webhook — proves no failure, and a failure Meta reported for
another address cannot account for this one. The journal read chooses the same
way, so a history of signed deliveries does not take the transfer a history of
signed confirmations needed. A stored failure that recorded no provider time,
or one its own projection already contradicts with a proven read on the same
message and route, is not preferred either: nothing a signed webhook reports
could still confirm it. The compact statement behind this choice asks only
about the codes in question, so unrelated codes on another message cannot
crowd it out and reset every preference at once. The decision therefore
does not depend on which identifier sorts first. Full projections are fetched
by the identifiers the compact sample chose, so a fact
another transaction stores between the two reads neither discards another
message's provable veto nor turns it into an uncertain one. Statuses are
compared as the webhook handler normalises them, so case and ordinary or
Unicode spacing cannot change a decision.
When the remaining budget cannot establish an outcome, Ops reports an uncertain
failure unless another message supplies a proven veto.
A webhook that reports nothing but `sent` on a message counts toward the size
of that message's history and is not read: nothing this check asks can be
answered from it, and whether it is still retained is checked by its identifier
alone. A webhook this check has already read counts for every message it names,
and a later retention does not unprove what was read. For a delivered or read
counter whose own source webhook is gone, its receipt row still proves the
signature and route it was addressed to, so a permanent failure already proven
in its own projection still excludes the recipient; where no such row was left
either, the position waits.
Each history is re-read on its own, and a webhook read for one of them still
names every message of the lookup it reports on. If an inbox envelope is
retained away between selecting the journal IDs and reading their contents,
only the messages that envelope accounted for become uncertain — including one
whose own turn to read it had not yet come; a surviving exact signed permanent
failure on another message still excludes the position. For an early signed callback
without a Meta timestamp, the response and binding records can identify which
callback wrote the stored timestamp. That binding time is a local write: never
earlier than the provider's answer, nor earlier than the arrival of the event
it records. Rows an older release wrote are read in their own shape, where one
instant answered, projected and bound, so the arrival ordering is not asked of
them; such a row still identifies its binding, nothing rewrites it, and its own
code then decides — a proven temporary failure lets the next eligible position
proceed, a permanent one excludes the recipient, and anything less keeps the
position waiting. Binding time cannot establish whether a read preceded the failure.
Complete the upgrade of the primary voucher and follow-up executors before
enabling automatic follow-up. Both participate in the same route-level
ordering. For an older failure with a subsequent signed success, compare
the two provider timestamps on the same message and route. A temporary
failure strictly before the success can clear this particular hold. Missing
times, contradictory evidence or a historical lookup exceeding its bound
keep the position waiting.
After the check succeeds, a confirmed permanent failure excludes the next send. A signed
failure with a missing part of the route keeps it waiting when the known parts
match. The check ignores an explicitly foreign route. Delivery and
read require both route digests. A separately accepted signed webhook can
confirm a previously unverified failure for either the original voucher or its
follow-up. A signed failure dated after a signed read remains a contradiction
when the inbox receives those events in reverse order. For a previous follow-up
the executor also compares already stored signed facts on the same route, so
older decisions can be checked without replaying the inbox. If the response is lost, the attempt stays
spent and its outcome stays unknown.

A pending read receipt or failure for a relevant WhatsApp message can also put a
position on hold. The executor checks again after the inbox worker has processed
the event, while the position's window is open. In the narrow audience, a
confirmed read then excludes the position. In the broader audience, the other
eligibility checks still apply. One webhook can carry several statuses and
inbound messages. A failure processing any part keeps the event pending for
this check, even when the inbox worker has already saved this customer's signed
receipt. The position may expire while the inbox event awaits resolution.

An authenticated GET to `/ops/voucher-mailings/{batch_id}/followup/status`
returns the same schedule information. For database diagnostics, run the following
in a read-only transaction on the intended database. For stopped positions the
counts are grouped by the effective reason and time, as shown in Ops. The
query returns counts without
phones, client or provider message IDs, message contents or credentials.

```sql
BEGIN READ ONLY;
SET LOCAL statement_timeout = '5s';
WITH positions AS (
    SELECT i.schedule_id, i.status, coalesce(i.reason_code, f.reason_code) AS reason,
           i.checked_at, coalesce(f.attempt_count, 0) AS attempts, s.stopped_at,
           min(s.stopped_at) OVER (PARTITION BY i.source_item_id) AS first_stop
    FROM easyweek_voucher_followup_schedule_items i
    JOIN easyweek_voucher_followup_schedules s ON s.id = i.schedule_id
    LEFT JOIN easyweek_voucher_followup_sends f ON f.schedule_item_id = i.id
), decisions AS (
    SELECT *, first_stop IS NOT NULL AND attempts = 0 AND (
        status IN ('waiting', 'checking')
        OR (status = 'stopped' AND reason = 'schedule_stopped' AND stopped_at > first_stop)
        OR (status IN ('excluded', 'expired', 'unknown') AND checked_at > first_stop)
    ) AS inherited_stop
    FROM positions
), effective AS (
    SELECT schedule_id, attempts, CASE WHEN inherited_stop THEN 'stopped' ELSE status END AS status,
           CASE WHEN inherited_stop THEN 'followup_terminally_stopped'
                WHEN status = 'stopped' THEN reason END AS stop_reason,
           CASE WHEN inherited_stop THEN first_stop
                WHEN status = 'stopped' THEN checked_at END AS position_stopped_at
    FROM decisions
)
SELECT s.id, s.source_batch_id, s.audience_mode, s.start_days, s.end_days,
       s.authorized_count, s.stopped_at, p.status, p.stop_reason, p.position_stopped_at, count(*) AS positions,
       sum(p.attempts) AS spent_attempts
FROM effective p
JOIN easyweek_voucher_followup_schedules s ON s.id = p.schedule_id
GROUP BY s.id, p.status, p.stop_reason, p.position_stopped_at
ORDER BY s.id DESC, p.status, p.position_stopped_at, p.stop_reason;
ROLLBACK;
```

To suspend future automatic claims, disable the scheduler flag. To stop a
specific authorisation permanently, use its stop control. A spent attempt is
never reset for a retry. The schema downgrade refuses to erase schedules or
a live primary offer carrying an automatic rule; keep the additive schema
when disabling the feature after real use.

When testing a permitted rollback on an unused installation, the scheduling
migrations wait for readers of the voucher tables before taking an inbox index
lock. A rollback ending at `e5b249c8130f` restores the original pending-status
index used by that release. Webhook inserts may wait while that index is built.
Continuing directly to `d4a1c6b87e03` with the current migrator removes the
scheduling indexes and their helper function on an installation eligible for
that downgrade.

If the signed-history index build is interrupted at `c7de1084af92`,
check `pg_index.indisvalid` for `public.ix_wa_signed_processed_status_message_keys`.
Retrying `upgrade head` with this release's migrator rebuilds an invalid
index and reuses a valid one. For an approved rollback to c7 after an
interrupted build, first let the upgrade finish and record `23dc1f9e7a64`,
then downgrade to c7 with the same migrator. Voucher and inbox rows are
preserved in both directions.

### 19.1 Recovering a partial e5 upgrade

If the concurrent index build finishes but a later table lock times out,
Alembic can still report `e5b249c8130f`. Before selecting a release or
rollback target, run this catalog query in a read-only transaction on the
intended database.

```sql
SELECT v.version_num, l.indisvalid AS legacy_index_valid,
       pg_get_indexdef(l.indexrelid) AS legacy_index,
       k.indisvalid AS keys_index_valid, pg_get_indexdef(k.indexrelid) AS keys_index,
       to_regprocedure('public.wa_status_id_keys_v1(jsonb)') IS NOT NULL AS has_keys_function
FROM public.alembic_version AS v
LEFT JOIN pg_catalog.pg_index AS l
  ON l.indexrelid = to_regclass('public.ix_wa_pending_delivery_status')
LEFT JOIN pg_catalog.pg_index AS k
  ON k.indexrelid = to_regclass('public.ix_wa_pending_status_message_keys');
```

The original e5 release expects a valid `ix_wa_pending_delivery_status`
partial B-tree on the inbox event ID. Its predicate selects pending events
containing delivery statuses. Both the GIN index and the helper function are
absent. An e5 stamp with a missing B-tree, valid GIN and present helper
identifies the interrupted upgrade described here. A bare `downgrade
e5b249c8130f` at that stamp succeeds without restoring the B-tree. The old
release would subsequently fail to drop the missing index on downgrade to d4.

For an approved return to the original e5 release, keep the scheduler
disabled, allow the blocking transaction to finish and run the following
with the **current release's migrator** against the same database. Use one
migration process at a time. The upgrade completes f6, which gives Alembic a
revision from which it can execute the downgrade that restores the B-tree.

```bash
uv run alembic upgrade f6b3c19d275a &&
  uv run alembic downgrade e5b249c8130f
```

Repeat the catalog query. Switch to the original release only when the
revision and indexes match the original e5 state described above. For any
other index definition, invalid index or unexpected revision, inspect the
migration error before switching. A manual stamp cannot repair an index.
If continuing the upgrade instead, the current migrator can resume with
`upgrade head` once the lock clears. If the intended target is d4, the
current migrator can downgrade directly on an unused installation. Existing
guards protect recorded authorisations and live offers.

## 20. One page, one confirmation: the unified Karlsruhe voucher mailing

This section describes the operator path added for the already authorised
Karlsruhe `322579` `new_clients_monthly` schema `4` gift product: face value
€10, issue price €0, Aktionsgutscheine till. It does not open any other branch,
product, template, audience or amount, and it changes nothing about existing
mailings. The tracked boundary and acceptance contract is
`docs/easyweek/UNIFIED_VOUCHER_MAILING_PR_SCOPE.md`.

### 20.1 What replaces what

For this path only, the four separate operator confirmations of FREEZE, CREATE,
PAY and DELIVER are replaced by **one** confirmation of the whole chain. The
per-stage API, the numeric mailing page and every historical approval keep their
previous meaning exactly; a batch that already exists is not enrolled in the new
path and keeps its own per-stage buttons.

The two paths never act on one mailing at the same time. While a chain is
running over a preview, the per-stage offer endpoint refuses with
`voucher_chain_already_running`, and a stage approval the chain derived cannot
be spent by the browser at all.

### 20.2 Operator: the page

Open **Ваучерные рассылки → Новая рассылка — одна страница**, or the
"Подготовить и отправить" link beside a completed preview. The page is
`/ops/voucher-mailings/unified`; with a preview it is
`/ops/voucher-mailings/unified?preview_run_id=<id>`.

1. **Параметры и preview.** The branch is fixed. Enter the first and last day of
   the campaign period and press "Создать preview". The page then reopens itself
   with the new preview's id. Reloading that address rediscovers the same
   preview, batch and chain; it never creates another.
2. **Состав и суммы.** The live composition check starts by itself. It is a
   read: it freezes nothing, issues nothing and reaches no customer. Each row
   carries its own reason; the batch-level blockers are listed apart from them.
   Excluding a recipient invalidates the shown composition, and "Перепроверить
   состав" is the way back to a confirmable one.
3. **Повторное сообщение (follow-up).** Visible from the start and required:
   either "Без follow-up" or one of the two existing audiences plus the window
   in whole days (1 ≤ start < end ≤ 365). The choice is kept with the page's
   draft and is shown again in the launch summary and after the launch. The
   new preview inherits the answer shown in the tab that creates it. If another
   tab edits the shared draft, its whole answer remains available there. The
   page shows missing local configuration. When a group is selected, launch
   also checks the exact approved Meta follow-up template before saving the
   chain. Failure leaves the selected group visible and blocks the launch.
4. **Проверьте и отправьте.** Above the button: branch, period, the proven
   recipient count, the nominal sum, the issue price separately with its till,
   and the chosen follow-up. The button reads "Отправить N получателям". One
   press authorises FREEZE → CREATE → PAY → DELIVER.
5. **Прогресс.** The four stages, the chain's state, the delivery counters
   (accepted / delivered / read, counted separately), the Chatwoot copy state
   (separately from delivery), STOP and the per-recipient table.

Pressing the button twice, reloading, closing the tab, opening a second tab or
restarting the browser cannot produce a second chain, a second batch, a second
schedule or a second external attempt. The work runs in the dedicated executor.
The page gives each explicit confirmation its own identifier. If the launch
response is lost, a retry from that confirmation uses the same identifier.
The same confirmation returns the existing chain even after it stops or
expires. A different confirmation submitted while the chain is active is
refused. A pre-FREEZE expiry or refusal allows a fresh composition check and
a new explicit confirmation. An operator STOP is final for that preview.

### 20.3 What the single confirmation binds

The server writes one durable authority before it acknowledges the launch. It
binds the Ops account and session, the provider and company, the preview, the
exact recipients by slot and preview row, the two sums, the product contract,
the pinned issuer, the till, the sender line, the approved message contract, the
follow-up answer and one expiry.

The authority expires after 30 minutes. It covers the start of every derived
stage and each new mutation claim. An in-flight request keeps its independently
recorded result. Further work stops with `voucher_production_plan_expired`.
After FREEZE, continuing is a readback plus a new explicit decision on the
same batch through the numeric mailing page's existing reconcile and per-stage
confirmations. The workflow's batch link is recorded with FREEZE, so it is
available even if the executor exits before reporting the outcome. STOP is
available as soon as a chain exists. Before FREEZE it stops the chain directly.
After FREEZE it uses the batch's existing STOP and recovery path. Review and
confirm any refund on the numeric mailing page.

The next stage is derived only when the previous one's operation completed with
a full outcome **and** the ledger independently shows every authorised slot in
the state the next stage reads from. A terminal operation status alone is not
proof. `partial`, `unknown`, `stopped`, `refused`, `expired` and `interrupted`
stop the chain, as do STOP, an expired authority and material drift. The chain
has no path back to running: nothing retries a CREATE, a PAY or a Meta POST, and
nothing refunds automatically. When the next stage is refused before it starts,
the unified page shows the blocked stage separately from the last attempt.

### 20.4 Administrator: the Chatwoot context of these messages

Once Meta acceptance is proven, the mailing owes the administrator a **private
note** in the customer's existing conversation: the mailing reference, the kind
of message, the acceptance time and its approved offer text. The primary copy
replaces the voucher code with `XXXX-XXXX-XXXX`; the follow-up uses its own
code-free text. The real code is never stored, logged or put
in a note. The note is not a second message to the customer, does not trigger
relay and is never consent or a reply.

Copy state is durable and shown in Ops separately from delivery:

* `создано` — Chatwoot answered with both ids and the exact Meta message id is
  recorded in the existing mirror registry;
* `ожидает записи` — the note is owed and not yet attempted;
* `не удалось` — a named refusal, for example an unconfigured Chatwoot. If no
  note POST was armed, the executor can retry after a persisted delay;
* `не подтверждено` — Chatwoot may or may not hold the note. **Nothing reposts
  on this state.** Before POST the executor records the Chatwoot scope, inbox and
  conversation. A lost response or a worker exit leaves that state available for
  a registry check and a bounded scan of the same conversation. Missing proof
  leaves the copy unknown. Matching readback restores the exact registry link.

Retry delay starts at 30 seconds and doubles up to one hour. An unknown note
can continue to be checked after transient read failures and executor restarts.
Once POST intent is recorded, recovery only reads the pinned conversation.

A Chatwoot failure never replays a Meta POST, a CREATE or a PAY, and never turns
a successful send into a delivery error. Reprocessing the same acceptance finds
the existing row instead of creating a second note.

Copy readiness requires a usable Chatwoot installation scope and a valid
branch inbox or the configured default inbox when the branch map is empty.
Copy processing verifies the recipient against the actual Meta attempt before
opening a Chatwoot conversation. Contact and conversation lookups must succeed
before it uses an existing conversation. It requires an exact contact match
and a unique open conversation in the selected inbox. If none is open, it can
reopen the uniquely most recent thread after confirming the server's response.
Failed or ambiguous lookups cannot cause it to create a conversation.
The voucher path logs the status of Chatwoot failures without the provider
response body.

### 20.4.1 What the strict note route refuses, and why

The voucher note path verifies the contact before it writes to a thread.
It leaves the copy unposted when:

* the listing or creation response lacks a usable conversation owner, or the
  owner differs from the contact the search found;
* the most recent closed thread has no usable `created_at`. "The newest closed
  one" is only a choice when there is a time to compare; an absent time used to
  read as zero and silently won that comparison;
* creating a contact would require assuming that an incomplete search proved
  absence. Creation requires `current_page=1` and `has_more=false`. Chatwoot's
  `count` checks the size of the returned page. An exact match can be used if
  the search reports no contradiction or incompleteness.

None of this touches the other Chatwoot callers: the general outbound mirror
keeps its previous, more forgiving reads.

The worker orders ready copy work by when it became due, using the creation
time for a first attempt and the persisted retry time for later attempts.
Ties use the note ID. An ambiguous POST still permits only readback.

### 20.4.2 Stopping while the status read is failing

STOP is available as soon as the launch response or the reopened page identifies
the running chain. A pending or failed status request leaves STOP available.
If the STOP response is lost, the operator can repeat it before the next status
response. A stage that has already started may finish, and a request already
sent to EasyWeek or Meta may complete successfully. Ops shows the actual outcome.

A second executor that replays a stage which had already finished gets that same
operation and its atomically bound batch back, and the chain is NOT halted over
it — retrieving what already happened is a statement about the past. Whether the
NEXT stage may start is still decided by STOP, the unchanged 30-minute horizon
and the composition, on the ordinary pass.

If a concurrent FREEZE offer finds that a batch appeared in the meantime, the
executor checks the binding of the batch to this chain and its FREEZE operation
before treating the refusal as final. A proven concurrent FREEZE leaves the
chain to advance from the saved state on the next pass.

### 20.5 Administrator: Compose topology

The dedicated voucher executor now calls the Chatwoot API, so it belongs on the
internal route with the services that already do. The follow-up executor does
**not** call Chatwoot — it records the copy state its own accepted messages owe,
and this executor drains that state — so its networks are unchanged, as are
every other service's.

Use the shared setup in `docs/ops/chatwoot_internal_route.md` §4 with
`targets=(altegio-easyweek-voucher-executor)` for a change to this service
alone. Follow §9 for an environment-only recreation and §§10–12 for
verification. Use the approved deployment procedure to install the new code
and migration before these checks. Confirm both `altegio_bot_default` and
`chatwoot_default`, internal hostname resolution, and an authenticated
read-only Chatwoot request. Verify mirroring by looking for the private note
from the next normally authorised mailing.

A configuration problem is visible on the page **before** a launch; a runtime
copy failure is visible afterwards, separately from delivery.

### 20.6 Rollback of the new tables

The migration `c5d1b7a94e38` adds `easyweek_voucher_mailing_workflows`,
`easyweek_voucher_mailing_workflow_stages` and
`easyweek_voucher_chatwoot_notes`. The stage table links a derived approval
to its workflow. An approval without that link keeps its original operator
confirmation contract.

The downgrade refuses, before any DDL and without deleting anything, while any
chain authorisation, derived stage approval or recorded copy state exists. Those
are records of real decisions and real messages; resolve them deliberately
rather than rolling back over them.
