from typing import Any

from pydantic import SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# Hard allowlist of job types that may be routed to text inside the 24h window.
# This must only contain appointment / service notification types — never campaign
# or marketing job types — because the text-success path returns early before the
# shared campaign post-send backfill logic that runs at the bottom of _run_job_logic.
BOT_TEXT_INSIDE_24H_ALLOWED_JOB_TYPES: frozenset[str] = frozenset(
    {
        "record_created",
        "record_updated",
        "record_canceled",
        "reminder_24h",
        "reminder_2h",
    }
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        # Отсутствующий файл pydantic-settings молча пропускает, поэтому
        # easyweek.env опционален. Правее — выше приоритет: значения из
        # easyweek.env перекрывают одноимённые из .env.
        env_file=(".env", "easyweek.env"),
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "altegio_bot"
    env: str = "dev"

    database_url: str
    altegio_webhook_secret: str

    whatsapp_provider: str = "dummy"
    allow_real_send: bool = False
    stop_worker_on_token_expired: bool = False

    whatsapp_access_token: str = ""
    meta_wa_phone_number_id: str = ""
    meta_waba_id: str = ""

    whatsapp_graph_url: str = "https://graph.facebook.com"
    whatsapp_api_version: str = "v20.0"

    whatsapp_webhook_verify_token: str = ""

    whatsapp_allowed_phone_number_ids: str = ""
    meta_app_secret: str = ""

    altegio_api_base_url: str = "https://api.alteg.io/api/v1"
    altegio_api_accept: str = "application/vnd.api.v2+json"
    altegio_partner_token: str = ""
    altegio_user_token: str = ""
    loyalty_card_type_id: str = ""

    # Ops-cabinet access
    ops_token: str = ""
    ops_user: str = ""
    ops_pass: str = ""
    # Secret used to sign session cookies. Falls back to ops_pass when not set.
    ops_secret: str = ""

    # marketing_only | all
    wa_optout_policy: str = "marketing_only"

    # template | text | auto
    # template: always use Meta templates (except STOP/START acks)
    # text:     always use free-form text (dev/testing only)
    # auto:     templates for business-initiated, text for conversational
    whatsapp_send_mode: str = "auto"

    # Meta circuit breaker outage fallback.
    # closed means Meta sends are paused; open means sends are allowed.
    # The guard worker opens the circuit only after a successful Meta metadata
    # probe. Delivery retry below is separate and only handles WhatsApp
    # status=failed webhooks after Meta already accepted a message.
    meta_circuit_breaker_enabled: bool = True
    meta_circuit_probe_initial_delay_seconds: int = 300
    meta_circuit_probe_backoff_seconds: list[int] = [300, 600, 900, 1800]
    meta_circuit_probe_max_delay_seconds: int = 1800
    meta_circuit_pause_requeue_delay_seconds: int = 300
    meta_circuit_probe_timeout_seconds: int = 10
    meta_circuit_probe_lease_seconds: int = 60

    outbox_delivery_retry_enabled: bool = True

    @field_validator("meta_circuit_probe_backoff_seconds", mode="before")
    @classmethod
    def parse_meta_circuit_probe_backoff_seconds(cls, v: Any) -> list[int] | Any:
        if isinstance(v, str):
            raw = v.strip()
            if not raw:
                return []
            if raw.startswith("["):
                return v
            return [int(part.strip()) for part in raw.split(",") if part.strip()]
        return v

    # Minutes after which a "processing" job is considered stuck
    ops_stuck_minutes: int = 15

    # Warn if failed outbox messages in 24h exceed this number
    ops_failed_warning_threshold: int = 10

    # Local timezone for display (IANA name)
    ops_local_tz: str = "Europe/Berlin"

    # The calendar an EasyWeek branch's own day is measured in (IANA name).
    #
    # Deliberately NOT `ops_local_tz`, which says which zone the Ops screens
    # PRINT times in and may be set to the operator's own. A campaign month is a
    # property of the salon: October begins when October begins at the branch,
    # and §47 decides which visits fall in the wave by that. Every branch in the
    # EasyWeek registry is a German salon, so one value covers them all; a
    # deployment that adds a branch elsewhere sets this.
    easyweek_branch_tz: str = "Europe/Berlin"

    # Temporary auto-suppression for wa error code 131026
    # (undeliverable recipient / WA unreachable).
    # After `threshold` failures within `window_days`, automated sends to
    # that phone are skipped and logged as status='canceled'.
    wa_131026_suppression_enabled: bool = True
    wa_131026_suppression_threshold: int = 2
    wa_131026_suppression_window_days: int = 14

    # Stricter marketing/follow-up suppression. On top of the transactional
    # 131026 threshold above, marketing job types (MARKETING_JOB_TYPES in the
    # outbox worker, incl. newsletter_new_clients_followup) are suppressed if the
    # phone has ANY undeliverable/suppression history within a longer cooldown:
    #   * a 131026 or 131049 WhatsApp delivery failure;
    #   * a previous suppressed_131026 / suppressed_131049 canceled outbox row.
    # A single prior occurrence is enough (conservative). Transactional reminders
    # keep the 14-day threshold rule above. Override: MARKETING_SUPPRESSION_*.
    marketing_suppression_enabled: bool = True
    marketing_suppression_cooldown_days: int = 90

    # Максимальное число параллельных CRM-запросов при сегментации кампании.
    # Защищает от перегрузки Altegio API. Переопределяется через env:
    #   CAMPAIGN_CRM_MAX_CONCURRENCY=8
    # Значение обязано быть >= 1; 0 или отрицательное — ошибка при старте.
    campaign_crm_max_concurrency: int = 8

    @field_validator("campaign_crm_max_concurrency")
    @classmethod
    def validate_campaign_crm_max_concurrency(cls, v: int) -> int:
        if v < 1:
            raise ValueError(
                f"campaign_crm_max_concurrency должен быть >= 1, получено {v}. "
                "Проверьте переменную окружения CAMPAIGN_CRM_MAX_CONCURRENCY."
            )
        return v

    # Auto-follow-up historical safety window (worker-only).
    # The automatic follow-up worker must not backfill very old due runs after
    # first deployment. If a run's followup_due_at (= completed_at +
    # followup_delay_days) is older than this many days, the worker stamps it
    # `skipped_historical` instead of planning/sending.
    # Manual /followup/plan and /followup/run-now endpoints are NOT affected.
    # Override via env: AUTO_FOLLOWUP_MAX_DUE_AGE_DAYS=7
    auto_followup_max_due_age_days: int = 7

    # Chatwoot integration
    chatwoot_enabled: bool = True
    chatwoot_base_url: str = ""
    chatwoot_api_token: str = ""
    chatwoot_inbox_id: int = 0
    chatwoot_account_id: int = 0
    chatwoot_webhook_secret: str = ""

    # Rotatable identity of the Chatwoot INSTALLATION behind chatwoot_base_url.
    #
    # Chatwoot message and conversation ids are only meaningful inside one
    # installation and one account: a fresh database behind the same URL with the
    # same account id restarts those numeric ids, so a stored
    # wamid -> Chatwoot Message.id mapping from the old installation could match a
    # completely unrelated new message. The durable mirror registry therefore
    # namespaces every row by CHATWOOT_BASE_URL + CHATWOOT_ACCOUNT_ID + this
    # generation token, and refuses any row whose namespace differs.
    #
    # Rules:
    #   * non-secret. Never put the API token or any other credential here.
    #   * stable across ordinary restarts and redeploys — it must NOT be derived
    #     from anything ephemeral, or every restart would orphan the mapping.
    #   * changed deliberately, and only when the Chatwoot installation or account
    #     behind the same URL is replaced (new database, restored dump, migrated
    #     account). Bumping it retires every mapping row of the old generation.
    #   * empty (default) means "no valid scope": the registry is then inert —
    #     nothing is written, every read is a miss, and reactions fall back to the
    #     legacy bounded scan and the visible quote. This is the rollout switch.
    # Example: CHATWOOT_INSTALLATION_GENERATION=2026-09-27-primary
    chatwoot_installation_generation: str = ""

    # Optional X-Forwarded-Proto value for outgoing Chatwoot API calls.
    # Empty (default) — header is not sent, behaviour unchanged.
    # "https" — required for verified internal Docker routes (e.g.
    # CHATWOOT_BASE_URL=http://rails:3000): Rails answers 301 to plain
    # internal HTTP without this header. Allowed values: "http", "https".
    # Invalid values never add the header (warning is logged instead),
    # so a typo cannot change request semantics.
    chatwoot_api_forwarded_proto: str = ""

    # Controls whether an inbound WhatsApp reply gets a visible text quote in the
    # Chatwoot message body, in addition to the native reply metadata sent via API.
    # fallback_only (default) — rely on Chatwoot's native reply UI when native
    #   metadata is sent (same-conversation target with a Chatwoot message id);
    #   add the visible quote only in fallback cases: bot/automation targets
    #   without a native Chatwoot id, cross-conversation targets, and missing
    #   targets. (A bot/automation row that does carry a native id in the same
    #   conversation is native, not fallback.)
    # always — always add a visible body quote, even when native metadata is sent.
    chatwoot_reply_context_visible_quote_mode: str = "fallback_only"

    # Meta-first cutover: route Chatwoot operator replies through
    # altegio_bot → Meta instead of relying on Chatwoot WhatsApp inbox.
    # Default False (safe). Enable only after verifying no double-send risk.
    chatwoot_operator_relay_enabled: bool = False

    # One provider-scoped JSON mapping for both Chatwoot directions:
    # inbox_id -> {provider, company_id}. Required when multiple tenants share
    # one WA phone_number_id. Integer-only values are recognized as the legacy
    # schema but fail closed for branch routing because they cannot prove CRM
    # provider identity.
    # Example: {"8":{"provider":"altegio","company_id":758285}}
    # If empty (default) — routing falls back to phone_number_id only.
    # If non-empty and inbox_id not found — relay is fail-closed.
    chatwoot_inbox_company_map: str = "{}"

    # ---------------------------------------------------------------------------
    # Operator relay closed-window mode (24h WhatsApp customer service window)
    # ---------------------------------------------------------------------------
    # Controls behaviour when the 24h Meta customer service window is closed.
    #
    # private_note_only (default) — blocks the Meta send, adds a Chatwoot private
    #   note to the operator, and creates a canceled OutboxMessage for audit.
    #   Safe default: no risk of violating Meta's session rules.
    #
    # reopen_template — sends an approved Meta template instead of the free-form
    #   text, allowing the operator to re-engage. Requires REOPEN_TEMPLATE_NAME.
    chatwoot_operator_closed_window_mode: str = "private_note_only"
    # Name of the approved Meta template to send when mode=reopen_template.
    # Must be non-empty when chatwoot_operator_closed_window_mode=reopen_template.
    chatwoot_operator_reopen_template_name: str = ""
    chatwoot_operator_reopen_template_language: str = "de"
    # Controls which params are sent to the template.
    # none         — params = []
    # contact_name — params = [contact_name]
    chatwoot_operator_reopen_template_param_mode: str = "contact_name"
    # When True, adds a private Chatwoot note explaining the window was closed
    # and the original message was not delivered directly.
    chatwoot_operator_reopen_private_note_enabled: bool = True

    # An operator-relay Outbox left in 'sending' longer than this is treated as
    # a stale/interrupted attempt: recovery moves it to 'unknown' (manual review,
    # never an automatic resend). Kept generous so a slow-but-live Meta call is
    # not misclassified; tests lower it to force the stale path.
    chatwoot_operator_relay_stale_sending_seconds: int = 900

    # An operator-relay event stuck in 'processing' with NO Outbox for longer
    # than this had its durable prepare interrupted before any provider side
    # effect; recovery returns it to 'received' so the next poll re-prepares it.
    # Must be > 0 in production so a currently-processing event is never reset.
    chatwoot_operator_relay_stale_processing_seconds: int = 300

    # Bounded batch size for each operator-relay recovery scan (stale processing,
    # queued resume, stale sending), so recovery never becomes a tight full scan.
    chatwoot_operator_relay_recovery_batch_size: int = 50

    # How often the production poll loop runs the operator-relay recovery cycle
    # (in addition to once at worker startup).
    chatwoot_operator_relay_recovery_interval_seconds: int = 60

    @field_validator("chatwoot_reply_context_visible_quote_mode")
    @classmethod
    def validate_reply_context_visible_quote_mode(cls, v: str) -> str:
        allowed = {"fallback_only", "always"}
        if v not in allowed:
            raise ValueError(
                f"chatwoot_reply_context_visible_quote_mode must be one of "
                f"{sorted(allowed)!r}, got {v!r}. "
                "Check CHATWOOT_REPLY_CONTEXT_VISIBLE_QUOTE_MODE."
            )
        return v

    # PR-7.2. Where a customer's inbound WhatsApp message is shown, and whether
    # an operator reply typed in General may resolve a branch sender.
    #   context  — today's behaviour: reply/reaction context decides, otherwise
    #              General; a General operator reply stays blocked.
    #   affinity — context first, then the proven-tenant resolver; only real
    #              NO_EVIDENCE falls back to General.
    #   general  — one-inbox display rollback. Inbound is shown in General, but
    #              an operator reply still has to PROVE a tenant before a sender
    #              is chosen; it never means "pick the first sender".
    # Consumed by altegio-whatsapp-inbox-worker only.
    # PR-10. Google review links for EasyWeek review_3d, keyed by EasyWeek
    # company_id: {"<location_id>": "https://g.page/r/<token>/review"}.
    #
    # Its OWN variable on purpose. Not a field of EASYWEEK_LOCATION_MAP, which
    # gates lifecycle and reminders wholesale — a typo in a review link must not
    # take booking confirmations down with it. Not GOOGLE_MAPS_REVIEW_LINKS,
    # which is Altegio's and keyed by an Altegio company id sharing an integer
    # space with EasyWeek location ids.
    #
    # Consumers: altegio-easyweek-inbox-worker (planning) and
    # altegio-outbox-worker (send-time re-proof).
    easyweek_google_review_links: str = ""

    chatwoot_inbound_routing_mode: str = "context"

    @field_validator("chatwoot_inbound_routing_mode")
    @classmethod
    def validate_inbound_routing_mode(cls, v: str) -> str:
        allowed = {"context", "affinity", "general"}
        if v not in allowed:
            # Fail fast: a silent fallback would route customer messages to a
            # branch nobody chose, and the operator would never know.
            raise ValueError(
                f"chatwoot_inbound_routing_mode must be one of "
                f"{sorted(allowed)!r}, got {v!r}. "
                "Check CHATWOOT_INBOUND_ROUTING_MODE."
            )
        return v

    # PR-7.4 production hotfix: single-inbox operator relay.
    #
    # A customer who writes FIRST has no provider/company affiliation at all,
    # so the affinity resolver correctly answers NO_EVIDENCE and the operator's
    # General reply dies as `general_affinity_no_evidence`. Emptying the branch
    # map does not fix it either: every branch sender shares one Meta
    # phone_number_id, so the legacy fallback ends in `ambiguous_sender`.
    #
    # This is the id of the ONE WhatsAppSender such a reply may use. It is
    # never a search hint: the row is read by primary key and then PROVED —
    # active, same phone_number_id as the relay AND as META_WA_PHONE_NUMBER_ID,
    # valid provider/company pair. No LIMIT 1, no min(id), no row order.
    #
    # 0 (default) — off; every relay decision stays exactly as it is today.
    # A positive value is honoured ONLY together with an unconfigured
    # CHATWOOT_INBOX_COMPANY_MAP, CHATWOOT_INBOUND_ROUTING_MODE=general, and a
    # reply written in exactly CHATWOOT_INBOX_ID. Any other combination is a
    # configuration fault and fails closed before Meta is called.
    #
    # Consumed by altegio-whatsapp-inbox-worker only. Automatic MessageJob
    # sends keep their own provider-scoped sender selection.
    chatwoot_single_inbox_operator_sender_id: int = 0

    @field_validator("chatwoot_single_inbox_operator_sender_id")
    @classmethod
    def validate_single_inbox_operator_sender_id(cls, v: int) -> int:
        if v < 0:
            # Fail fast: a negative id is a typo, and quietly reading it as
            # "off" would hide a rollback the operator believes is armed.
            raise ValueError(
                "chatwoot_single_inbox_operator_sender_id must be 0 (off) or a "
                "positive WhatsAppSender id. "
                "Check CHATWOOT_SINGLE_INBOX_OPERATOR_SENDER_ID."
            )
        return v

    @field_validator("chatwoot_operator_closed_window_mode")
    @classmethod
    def validate_closed_window_mode(cls, v: str) -> str:
        allowed = {"private_note_only", "reopen_template"}
        if v not in allowed:
            raise ValueError(
                f"chatwoot_operator_closed_window_mode must be one of "
                f"{sorted(allowed)!r}, got {v!r}. "
                "Check CHATWOOT_OPERATOR_CLOSED_WINDOW_MODE."
            )
        return v

    @field_validator("chatwoot_operator_reopen_template_param_mode")
    @classmethod
    def validate_reopen_param_mode(cls, v: str) -> str:
        allowed = {"none", "contact_name"}
        if v not in allowed:
            raise ValueError(
                f"chatwoot_operator_reopen_template_param_mode must be one of "
                f"{sorted(allowed)!r}, got {v!r}. "
                "Check CHATWOOT_OPERATOR_REOPEN_TEMPLATE_PARAM_MODE."
            )
        return v

    @model_validator(mode="after")
    def validate_reopen_template_config(self) -> "Settings":
        if self.chatwoot_operator_closed_window_mode == "reopen_template":
            if not self.chatwoot_operator_reopen_template_name:
                raise ValueError(
                    "CHATWOOT_OPERATOR_REOPEN_TEMPLATE_NAME must be non-empty "
                    "when CHATWOOT_OPERATOR_CLOSED_WINDOW_MODE=reopen_template"
                )
            if not self.chatwoot_operator_reopen_template_language:
                raise ValueError(
                    "CHATWOOT_OPERATOR_REOPEN_TEMPLATE_LANGUAGE must be non-empty "
                    "when CHATWOOT_OPERATOR_CLOSED_WINDOW_MODE=reopen_template"
                )
        return self

    # ---------------------------------------------------------------------------
    # WhatsApp promo / secret-word funnel
    # ---------------------------------------------------------------------------
    # Comma-separated secret words that trigger the promo flow.
    # Matched after normalisation: strip, lowercase, punctuation removed.
    promo_secret_words: str = "aktion,angebot,rabatt"
    # Internal campaign identifier stored on every PromoLead row.
    promo_campaign_name: str = "welcome_discount"
    # Discount value shown to the customer.
    promo_discount_amount: float = 15.0
    # 'fixed' (Euro) | 'percent'
    promo_discount_type: str = "fixed"
    # Expiration mode: 'issued_plus_days' | 'calendar_month'
    promo_validity_mode: str = "issued_plus_days"
    promo_validity_days: int = 30
    # Online booking URL included in every promo reply.
    promo_booking_url: str = "https://n813709.alteg.io/"
    # Gate for the full promo lead funnel (PromoLead creation + loyalty API).
    # Default False: sends a safe informational reply only, no DB lead row.
    # Enable only after loyalty API integration is production-ready.
    promo_lead_funnel_enabled: bool = False
    # Optional external new-client eligibility check via Altegio CRM history.
    # Default False: keep local-only behaviour and make no Altegio API call.
    # When True, any Altegio visit/record for the WhatsApp phone blocks issuance.
    promo_check_new_client_in_altegio: bool = False
    # Optional async promo eligibility flow.
    # Default False keeps the current sync MVP-1 promo lead behaviour.
    promo_async_eligibility_check_enabled: bool = False

    # ---------------------------------------------------------------------------
    # Promo loyalty card issuance (requires promo_lead_funnel_enabled=True)
    # ---------------------------------------------------------------------------
    # Altegio card type ID to assign to promo loyalty cards.
    promo_loyalty_card_type_id: str = ""
    # Altegio discount program ID stored on the PromoLead for future visit apply.
    promo_discount_program_id: str = ""
    # JSON mapping company_id (str) → location_id (int).
    # Example: PROMO_LOCATION_ID_BY_COMPANY={"1": 12345, "42": 67890}
    promo_location_id_by_company: str = "{}"
    # Gate for loyalty card issuance via Altegio API.
    # Default False: PromoLead created but no Altegio loyalty card issued.
    # Requires promo_lead_funnel_enabled=True and all promo_loyalty_* settings set.
    promo_issue_loyalty_card_enabled: bool = False
    # Smoke-test gate for the confirmed card issuance endpoint:
    #   POST /loyalty/cards/{location_id}  (response: id, number)
    # Default False: _attempt_loyalty_card_issue() is blocked until True.
    # Set True only after a successful smoke test against a real Altegio account
    # in a non-production environment.
    # This flag is SEPARATE from promo_altegio_client_api_verified, which guards
    # the unconfirmed client lookup/create endpoints.
    promo_loyalty_card_api_verified: bool = False
    # Gate for the UNCONFIRMED client lookup/create endpoints:
    #   GET  /clients/{company_id}?phone=...
    #   POST /clients/{company_id}
    # Default False: get_or_create_altegio_client() raises before making any HTTP
    # call until this is explicitly set True.
    # Set True only after manually verifying endpoint shape and payload in a
    # non-production environment.
    promo_altegio_client_api_verified: bool = False

    # ---------------------------------------------------------------------------
    # Promo discount application to visits (requires promo_lead_funnel_enabled=True)
    # ---------------------------------------------------------------------------
    # Master gate. Default False: no discount is applied to bookings.
    # Enable only after promo_apply_discount_api_verified is also True.
    promo_apply_discount_enabled: bool = False
    # Smoke-test gate for discount-apply API calls.
    # Default False: API call is blocked even when promo_apply_discount_enabled=True.
    # Set True only after completing a smoke test in a non-production environment.
    #
    # record_price_override mode: gates PUT /record (smoke-tested May 2026 ✓).
    # loyalty_program mode:       gates POST /visit/loyalty/apply_discount_program
    #                             (UNCONFIRMED endpoint — source: developer discussion).
    promo_apply_discount_api_verified: bool = False
    # Comma-separated Altegio service IDs eligible for the promo discount.
    # If empty: discount is never applied automatically (fail-closed).
    # Example: PROMO_ALLOWED_SERVICE_IDS=12345,67890
    promo_allowed_service_ids: str = ""
    # Discount-apply implementation mode.
    # 'record_price_override': PUT /record to change service price directly.
    #   This is the confirmed-working approach (smoke-tested May 2026).
    # 'loyalty_program': legacy POST /visit/loyalty/apply_discount_program endpoint
    #   (kept for backward compatibility with existing tests and smoke scripts).
    # Any other value raises ValueError at startup.
    promo_apply_mode: str = "record_price_override"
    # Gate for the existing-booking apply automation.
    # Default False: promo_apply_existing_booking jobs are never created.
    # Requires promo_apply_discount_enabled=True to have any effect when True.
    promo_apply_existing_booking_enabled: bool = False

    # ---------------------------------------------------------------------------
    # Network-aware promo lead application
    # ---------------------------------------------------------------------------
    # When True: if no same-company PromoLead is found for a booking, search for
    # an active lead across all companies listed in promo_network_company_ids.
    # Default False: preserves the existing same-company-only behaviour.
    promo_network_apply_enabled: bool = False
    # Comma-separated list of Altegio company IDs allowed for cross-company apply.
    # Both the lead's company and the record's company must be in this list.
    # If empty while promo_network_apply_enabled=True: cross-company apply is
    # fail-closed (no discount applied).
    # Example: PROMO_NETWORK_COMPANY_IDS=758285,1271200
    promo_network_company_ids: str = ""

    @field_validator("promo_apply_mode")
    @classmethod
    def validate_promo_apply_mode(cls, v: str) -> str:
        allowed = {"record_price_override", "loyalty_program"}
        if v not in allowed:
            raise ValueError(
                f"promo_apply_mode must be one of {sorted(allowed)!r}, got {v!r}. "
                "Check the PROMO_APPLY_MODE environment variable."
            )
        return v

    # Human-readable list of services eligible for the promo discount.
    # Shown in issued/already-issued WhatsApp replies to guide the customer.
    # Leave empty → service block omitted (backward-compatible).
    # Example: PROMO_ALLOWED_SERVICES_DISPLAY_TEXT=Haarschnitt, Coloration, Keratin
    promo_allowed_services_display_text: str = ""

    # Publicly accessible image URLs for newsletter template IMAGE HEADER components.
    # Meta Cloud API requires a permanent URL it can fetch and cache at send time.
    # Leave empty → worker fails the job fast (no silent blank-header send).
    meta_newsletter_monthly_header_image_url: str = ""
    meta_newsletter_followup_header_image_url: str = ""

    # ---------------------------------------------------------------------------
    # Bot templates: send text inside open 24h WhatsApp customer window
    # ---------------------------------------------------------------------------
    # When enabled, bot notifications of whitelisted job types are sent as
    # free-form text if the customer wrote within the last 24 hours.
    # Otherwise Meta templates are used as before.
    # Default False — safe: no behaviour change until explicitly enabled.
    bot_template_text_inside_24h_enabled: bool = False
    # Comma-separated job types eligible for text-inside-24h routing.
    # Must be non-empty when bot_template_text_inside_24h_enabled=True.
    bot_template_text_inside_24h_job_types: str = (
        "record_created,record_updated,record_canceled,reminder_24h,reminder_2h"
    )
    # When True: if the text send fails with a deterministic Meta policy/window
    # error, fall back to the original Meta template automatically.
    # When False: no automatic fallback — use normal retry behaviour.
    bot_template_text_inside_24h_fallback_enabled: bool = True

    @model_validator(mode="after")
    def validate_bot_text_inside_24h_config(self) -> "Settings":
        tokens = [t.strip() for t in self.bot_template_text_inside_24h_job_types.split(",") if t.strip()]
        if self.bot_template_text_inside_24h_enabled and not tokens:
            raise ValueError(
                "BOT_TEMPLATE_TEXT_INSIDE_24H_JOB_TYPES must be non-empty "
                "when BOT_TEMPLATE_TEXT_INSIDE_24H_ENABLED=true"
            )
        # Hard allowlist — validate always so misconfiguration is caught before rollout,
        # regardless of whether the feature is currently enabled.
        unsupported = set(tokens) - BOT_TEXT_INSIDE_24H_ALLOWED_JOB_TYPES
        if unsupported:
            raise ValueError(
                f"BOT_TEMPLATE_TEXT_INSIDE_24H_JOB_TYPES contains unsupported job types: "
                f"{sorted(unsupported)!r}. "
                f"Allowed: {sorted(BOT_TEXT_INSIDE_24H_ALLOWED_JOB_TYPES)!r}"
            )
        return self

    # ---------------------------------------------------------------------------
    # EasyWeek integration (PR-1: сырой capture вебхуков, без обработки)
    # ---------------------------------------------------------------------------
    # Мастер-флаг поверхности. False (по умолчанию) — POST /webhooks/easyweek
    # отвечает 404: до go-live эндпоинт неотличим от несуществующего маршрута.
    easyweek_enabled: bool = False
    # Общий секрет из query-параметра ?token= в URL вебхука. Пустое значение
    # держит эндпоинт закрытым (403) даже при easyweek_enabled=true — fail-closed.
    easyweek_webhook_secret: str = ""

    # --- PR-2: read-only Public API v2 (клиент + операторская проба) ----------
    # Все четыре значения намеренно имеют безопасные пустые/дефолтные значения:
    # easyweek.env опционален, поэтому его отсутствие НЕ должно ломать импорт
    # приложения, API-контейнер или Altegio-воркеры. Наличие ключа и slug
    # проверяется только в момент создания клиента / запуска пробы.
    #
    # Bearer-ключ. SecretStr, а не str: обычный repr/str модели настроек попадает
    # в дампы конфигурации, трейсбеки и диагностический вывод, и обычная строка
    # утекла бы туда целиком. SecretStr печатается как '**********', а реальное
    # значение достаётся только явным .get_secret_value() в клиенте.
    easyweek_api_key: SecretStr = SecretStr("")
    # Значение обязательного заголовка ``Workspace``.
    easyweek_workspace_slug: str = ""
    # Pinned base URL публичного API v2 (см. INTEGRATION_PLAN §1.1).
    easyweek_api_base_url: str = "https://my.easyweek.io/api/public/v2"
    # --- PR-4: normalizer / easyweek_inbox_worker ----------------------------
    # THREE independent gates, all fail-closed by default. They are separate on
    # purpose: production already runs with EASYWEEK_ENABLED=true so the capture
    # endpoint works, and a worker gated on that same flag would start chewing
    # through the whole captured backlog the moment PR-4 is deployed.
    #
    #   easyweek_enabled                -> ONLY the public capture endpoint
    #   easyweek_processing_enabled     -> ONLY claiming/normalising captured rows
    #   easyweek_notifications_enabled  -> creating EasyWeek MessageJob rows of
    #                                      every type, PLUS (since PR-12) the
    #                                      send side of retention only
    #
    # That third line was "ONLY creating MessageJob rows" until PR-12, and the
    # correction matters operationally. On the SEND side the flag gates exactly
    # `repeat_10d` and `comeback_3d`: with it false those two are not claimed and
    # not sent. It is NOT a send fence for EasyWeek lifecycle, `reminder_24h` /
    # `reminder_2h` or `review_3d` — each of those answers to its own contract
    # and its own fence — and it does not touch Altegio at all. Reading it as a
    # global stop is how an operator concludes that messaging is paused when
    # queued lifecycle and reminder jobs are still going out; the emergency stop
    # for the whole EasyWeek queue is §8.2 of the activation runbook.
    #
    # Turning processing off never turns capture off: deliveries keep being
    # stored, they simply stay `captured` until processing is enabled again.
    easyweek_processing_enabled: bool = False
    # Creating queue-consumable EasyWeek jobs. Production default stays false
    # until PR-6; with it off the normalizer still keeps Client/Record current.
    #
    # Read by TWO long-running services, and differently by each: the EasyWeek
    # inbox worker gates PLANNING on it, and the shared outbox worker gates the
    # SEND of PR-12 retention on it. See the block above for why that asymmetry
    # is deliberate rather than an oversight.
    easyweek_notifications_enabled: bool = False

    # --- PR-8: reminders ------------------------------------------------------
    # TWO more independent gates, both fail-closed, and deliberately NOT one
    # flag. They govern different halves of the pipeline and are turned on at
    # different times during rollout:
    #
    #   easyweek_reminders_enabled           -> ONLY planning new reminder jobs
    #                                           (read by the easyweek inbox worker)
    #   easyweek_reminder_api_guard_enabled  -> the SEND FENCE for those jobs
    #                                           (read by the shared outbox worker)
    #
    # The rollout that this split exists for: turn planning on with the fence
    # still closed, so real reminder jobs accumulate as `queued` and can be
    # inspected by the read-only preflight against the live EasyWeek API before
    # a single message is sent. Only a green preflight opens the fence.
    #
    # Planning additionally requires easyweek_notifications_enabled: a reminder
    # is a customer notification, and the master notification switch must not be
    # bypassed by a second flag.
    easyweek_reminders_enabled: bool = False
    # False means EasyWeek reminder jobs are not claimed at all — they stay
    # `queued`, spend no attempts and keep their run_at. It is NOT a way to send
    # without the guard: when this is true the API guard still runs before every
    # single Meta attempt. There is no mode that sends a reminder unverified.
    easyweek_reminder_api_guard_enabled: bool = False

    # --- PR-7.4: exactly-two lifecycle/reminder notifications ------------
    # Independent default-false fences.  The first permits live proof,
    # persistence of the bounded snapshot and planning for exactly two services.
    # The second is the outbox send fence for jobs carrying that snapshot.
    # Neither changes the established single-service path.
    easyweek_multi_service_notifications_enabled: bool = False
    easyweek_multi_service_send_enabled: bool = False

    # §38.9: the controlled-canary restriction for the pair queue. One internal
    # `message_jobs.id`, and the ONLY EasyWeek pair job the outbox worker may
    # claim or send while it is set.
    #
    # It exists because `easyweek_multi_service_send_enabled` is global: opening
    # it releases EVERY due lifecycle/reminder job carrying the canonical pair
    # digest — including jobs of records that were since deleted or have already
    # started — which is strictly more than the structural preflight audits.
    #
    # A string rather than an int, for the same reason the PR-12 retention
    # canary is one: typing it as `int | None` would make a typo raise inside
    # `Settings()`, and every worker and the API would fail to start over a
    # rollout variable. Parsing at the point of use instead lets a malformed
    # value fail CLOSED in exactly one place — no pair job is claimed at all,
    # and both preflights report it as a configuration error.
    #
    # Empty means no restriction (bulk behaviour, only after the full release
    # audit). The restriction is scoped to EasyWeek lifecycle/reminder jobs
    # carrying the pair digest: single-service EasyWeek jobs, every Altegio job
    # and every review/retention/campaign/voucher job ignore it entirely.
    easyweek_multi_service_canary_job_id: str = ""

    # --- PR-7.5: Karlsruhe resource-shadow proof -------------------------
    # A third, independent default-false kill switch. It widens NOTHING on its
    # own: it only lets the shared proof recognise the one owner-approved
    # Karlsruhe contract's technical resource row, so bookings that today fail
    # closed as `multi_service_duplicate_ambiguous` reach ordinary category
    # eligibility instead. With it false every path behaves exactly as PR-7.4,
    # and no location, workspace or job value can widen a global false.
    #
    # It is read by the EasyWeek inbox worker (planning), the read-only
    # preflight, the operator recovery tool and the shared outbox worker, which
    # additionally HOLDS an already planned resource-aware job — queued, zero
    # attempts, no Meta/Chatwoot — while this flag is closed.
    easyweek_resource_shadow_proof_enabled: bool = False

    # --- PR-9: review_3d --------------------------------------------------
    # Same two-flag shape as PR-8, and for the same reason: planning and sending
    # are turned on at different points in the rollout.
    #
    #   easyweek_reviews_enabled      -> ONLY planning booking-succeeded ->
    #                                    review_3d (easyweek inbox worker)
    #   easyweek_review_send_enabled  -> the SEND FENCE (shared outbox worker)
    #
    # easyweek_notifications_enabled remains the master gate above both — over
    # PLANNING. It is deliberately not a second send fence for review: once a
    # `review_3d` job exists, `easyweek_review_send_enabled` is what decides
    # whether it goes out, and closing the master flag does not recall it.
    #
    # With planning on and the fence shut, real review jobs accumulate as
    # `queued` and can be audited against the live branch, template, sender and
    # review link before a single message goes out. Turning planning off does
    # not open the fence, and closing the fence does not cancel what is queued —
    # every job re-proves itself when the fence reopens.
    easyweek_reviews_enabled: bool = False
    easyweek_review_send_enabled: bool = False

    # --- PR-11: visits_total / completed-visit counter ------------------------
    # Reads the `visits_total` snapshot from a proven `booking-succeeded` and
    # stores it on the EasyWeek Client. Read by altegio-easyweek-inbox-worker
    # and by nothing else.
    #
    # Deliberately NOT under `easyweek_notifications_enabled`. That flag is a
    # customer-message fence, and this counter sends nothing: it records a fact
    # about a visit that already happened. Coupling the two would mean an
    # operator who pauses outbound messaging also silently stops the domain
    # bookkeeping PR-12 (`repeat_10d` / `comeback_3d`) will depend on, and the
    # missed snapshots could never be recovered — EasyWeek does not re-deliver.
    #
    # Turning it off stops future writes and keeps every value already proven:
    # the rollback is the flag, never a DELETE.
    easyweek_visit_counter_enabled: bool = False

    # --- PR-12: repeat_10d / comeback_3d retention ----------------------------
    # The same two-flag shape as PR-8 and PR-9, and for the same reason:
    # planning and sending are turned on at different points in the rollout.
    #
    #   easyweek_retention_enabled       -> ONLY planning repeat_10d and
    #                                       comeback_3d (easyweek inbox worker)
    #   easyweek_retention_send_enabled  -> the SEND FENCE (shared outbox worker)
    #
    # easyweek_notifications_enabled remains the master gate above both: a
    # retention message is a customer notification, and the master switch must
    # not be bypassed by a second flag. Retention is the ONE job family whose
    # SEND side it also gates — a narrow extension, not a global outbox fence:
    # lifecycle, reminders and review keep their own send-time contracts.
    #
    # Narrow ON PURPOSE. This pair permits exactly `repeat_10d` and
    # `comeback_3d` and nothing else — it is not a "marketing" or "campaigns"
    # switch. Newsletters, promo and the campaign runner stay Altegio-only, and
    # naming this flag after them would let a future job type inherit an
    # authorisation nobody granted it.
    #
    # Deliberately NOT merged with easyweek_visit_counter_enabled either. The
    # counter is domain bookkeeping that sends nothing and answers to no
    # notification fence; these two decide whether a real person is messaged.
    easyweek_retention_enabled: bool = False
    # False means EasyWeek retention jobs are not claimed at all — they stay
    # `queued`, spend no attempts and keep their run_at, which is exactly the
    # state the read-only preflight is meant to inspect. Closing it does not
    # cancel what is already queued, and turning planning off does not open it.
    #
    # `easyweek_notifications_enabled` gates SENDING as well as planning: a
    # retention job already in the queue is still a customer message, and the
    # master fence has to be able to stop one. Opening this fence while the
    # master is shut sends nothing.
    easyweek_retention_send_enabled: bool = False

    # The controlled-canary restriction: one internal `message_jobs.id`, and the
    # ONLY EasyWeek retention job the worker may claim or send while it is set.
    #
    # A string rather than an int on purpose. Typing it as `int | None` would
    # make a typo raise inside `Settings()` — every worker and the API would fail
    # to start over a rollout variable. Parsing at the point of use instead lets
    # a malformed value fail CLOSED in exactly one place: no retention job is
    # claimed at all, and the preflight reports it as a configuration error.
    #
    # Empty means no restriction (ordinary bulk behaviour). The restriction is
    # scoped to EasyWeek `repeat_10d` / `comeback_3d`: Altegio jobs and every
    # other EasyWeek job type ignore it entirely.
    easyweek_retention_canary_job_id: str = ""

    # PR-7.1: exact EasyWeek service-category allowlist as a JSON array of
    # strings. Parsing is deliberately deferred to the shared eligibility
    # helper so malformed input suppresses EasyWeek jobs without preventing the
    # API or the shared outbox worker from starting. Empty permits nothing.
    easyweek_allowed_service_categories: str = ""

    # Strict JSON registry of every EasyWeek branch this deployment owns.
    # Parsed at the security boundary by ``easyweek_locations``; malformed and
    # empty maps both keep processing off, while remaining distinguishable.
    easyweek_location_map: str = "{}"

    easyweek_inbox_worker_poll_sec: float = 1.0

    # --- PR-5: outbox rendering ----------------------------------------------
    # Comma-separated hosts every registry booking page is allowed to point at.
    #
    # Empty by default, and empty REJECTS EVERYTHING rather than allowing
    # everything: until the approved Durlach host is confirmed, a typo in the
    # booking page would otherwise pass every syntactic check and reach a
    # customer as the link they tap after a cancellation. Fail-closed stops the
    # activation instead; see easyweek_policy.validate_static_booking_page.
    # Example: EASYWEEK_BOOKING_PAGE_ALLOWED_HOSTS=book.example.com
    easyweek_booking_page_allowed_hosts: str = ""

    # Language used to look up EasyWeek message templates. Separate from the
    # Altegio per-company map: EasyWeek has its own location and its own
    # approved templates, and must not inherit an Altegio branch's language.
    easyweek_default_language: str = "de"

    # --- §35: controlled voucher mutation canary -----------------------------
    # An operator-only, one-off research flow that creates, pays for and refunds
    # exactly ONE real EasyWeek voucher order. Nothing in the running
    # application reads these: they are consumed by a manually invoked script
    # and by nothing else. No worker, no endpoint and no scheduler can reach it.
    #
    # The fence is false by default and stays false in every deployed
    # environment until the owner turns it on for the duration of one canary.
    # With it false the canary command performs no HTTP request at all — not
    # even the read-only plan.
    easyweek_voucher_canary_enabled: bool = False
    # The three runtime identities the owner named, supplied at run time and
    # deliberately NOT committed anywhere: a production customer, staffer and
    # payment-account UUID have no business in a repository. They are validated
    # as canonical UUIDs, used in memory to build one request, and survive into
    # the report and the ledger only as salted SHA-256 fingerprints.
    #
    # Empty by default so that an unset variable is a refusal, never a guess.
    easyweek_voucher_canary_customer_uuid: str = ""
    easyweek_voucher_canary_staffer_uuid: str = ""
    easyweek_voucher_canary_account_uuid: str = ""

    # --- §36: controlled voucher DELIVERY canary ------------------------------
    # One recipient, one voucher, one message. Unlike §35 this canary does reach
    # a real person, so its fence is separate: turning on the mutation canary
    # must never be what turns on sending.
    #
    # False everywhere by default. With it false every stage refuses before any
    # HTTP request — EasyWeek and Meta alike — including the read-only plan.
    easyweek_voucher_delivery_canary_enabled: bool = False

    # The voucher code is a bearer secret: whoever reads it can spend €15. It is
    # never stored, so the only way to prove later that the code we are about to
    # send is the code the paid order actually issued is a keyed MAC over it.
    #
    # A plain SHA-256 would not do. Voucher codes are short and drawn from a
    # small alphabet, so a digest of one is brute-forceable — the same reasoning
    # that keeps artifact values unhashed in §35. A secret key removes that
    # option from anyone holding the database alone.
    #
    # SecretStr, like the EasyWeek key: a settings repr reaches tracebacks and
    # debug endpoints, and this value must print as asterisks there.
    #
    # Empty by default, with no fallback. A missing key is a refusal the plan
    # reports diagnostically, never a reason to fall back to an unkeyed digest —
    # and the application, the workers and the API all start without it.
    easyweek_voucher_delivery_hmac_key: SecretStr = SecretStr("")
    # Names WHICH key produced a stored MAC, so a rotation invalidates old
    # bindings loudly instead of silently comparing against the wrong secret.
    easyweek_voucher_delivery_hmac_key_id: str = ""

    # --- §36.11: the one owner-approved test recipient ------------------------
    # The canary needs a person to send to, and the owner's test account cannot
    # pass the first-visit proof: its history cannot be cleared, and creating a
    # fresh account for every attempt is not a workable way to test.
    #
    # So the owner approved ONE pre-configured account as a test identity. That
    # is not an entitlement — nothing about this account proves a voucher was
    # earned — which is why it gets its own fence rather than riding on the
    # canary's. Both must be true before an operator can add it to a preview.
    easyweek_voucher_delivery_test_recipient_enabled: bool = False

    # WHICH account, decided by the server and only by the server. The browser
    # never sends a customer UUID: an operator UI that could name any customer
    # would be a way to point a real voucher at any real person. Empty is a
    # refusal, never a wildcard and never a guess.
    easyweek_voucher_delivery_test_customer_uuid: str = ""

    # --- §37.2: controlled MANUAL-BASIS voucher delivery canary ---------------
    # §36 delivers to an account whose entitlement was earned, or to the one
    # pre-configured test identity. This canary delivers to somebody an operator
    # picked by hand in a preview — a real customer, chosen by a human, with no
    # first-visit proof behind them.
    #
    # That is a different decision, so it gets a different fence. Turning on the
    # §36 canary must never be what authorises sending a voucher to a manually
    # selected person, and turning this one on must not reopen §36 either.
    #
    # False everywhere by default. With it false every stage refuses before any
    # HTTP request — EasyWeek and Meta alike — including the read-only plan.
    easyweek_manual_voucher_canary_enabled: bool = False

    # Who performs the sale and which POS account is charged. Production UUIDs
    # have no business in a repository: they arrive at run time, are validated as
    # canonical UUIDs, are used in memory to build one request, and survive into
    # the ledger and the report only as salted fingerprints.
    #
    # Empty by default so that an unset variable is a refusal, never a guess.
    easyweek_manual_voucher_staffer_uuid: str = ""
    easyweek_manual_voucher_account_uuid: str = ""

    # --- §41: controlled EasyWeek voucher snapshot BATCH (PR-18) -------------
    # §37.2 proved the whole irreversible sequence for one manually selected
    # person. This phase repeats it for a bounded handful — at most five, at
    # most €75 — out of one frozen preview snapshot.
    #
    # Its own fence, again. Turning on §36 or §37.2 must never be what
    # authorises a batch, and turning this one on must not reopen either of
    # them. False everywhere by default: with it false every stage refuses
    # before any HTTP request, the read-only plan included.
    #
    # The size limit is deliberately NOT here. Five recipients and €75 are
    # literals in the code and CHECK constraints in the database, because a
    # ceiling an environment variable could raise is not a ceiling.
    easyweek_voucher_snapshot_batch_enabled: bool = False

    # Who performs the sale and which POS account is charged. Production UUIDs
    # have no business in a repository: they arrive at run time and are
    # validated as canonical UUIDs. Empty is a refusal, never a guess.
    easyweek_voucher_snapshot_batch_staffer_uuid: str = ""
    easyweek_voucher_snapshot_batch_account_uuid: str = ""

    # --- §42: production manual-snapshot voucher MAILING (PR-19) -------------
    # §41 proved the whole irreversible sequence for a bounded handful of
    # manually selected people. This is the working mode: a real operator-
    # curated list, of whatever size that list honestly is, mailed one
    # confirmed stage at a time.
    #
    # Its own fence, again, and for the same reason as every fence before it.
    # Opening §36, §37.2 or §41 must never be what authorises a production
    # mailing, and opening this one must not reopen any of them. False
    # everywhere by default.
    #
    # With it false every acting stage refuses before any HTTP request, the
    # read-only plan included. Two things deliberately keep working with the
    # fence shut: `status`, because the moment an operator most needs to read
    # what a halted batch left behind is just after an emergency `false`; and
    # the delivery webhook, because `delivered` and `read` are facts about
    # messages that have ALREADY been sent, and dropping them would corrupt
    # the record of a mailing that really happened.
    #
    # There is deliberately no variable for the batch size or the exposure.
    # §41's ceiling of five was a real limit and this phase has no equivalent:
    # what bounds the money is the count and the exposure an operator states at
    # freeze time, which the database then pins to the composition. A ceiling an
    # environment variable could raise would not be a ceiling anyway.
    easyweek_voucher_production_mailing_enabled: bool = False

    # Who performs the sale and which POS account is charged. Production UUIDs
    # have no business in a repository: they arrive at run time and are
    # validated as canonical UUIDs. Empty is a refusal, never a guess.
    #
    # Separate from §41's pair, so that configuring the controlled batch never
    # configures the production mailing.
    easyweek_voucher_production_mailing_staffer_uuid: str = ""
    easyweek_voucher_production_mailing_account_uuid: str = ""

    # --- §43: operator-driven mailing from the Ops UI (PR-20) ----------------
    # A confirmed stage is executed by its own dedicated worker, not inside the
    # HTTP request that confirmed it and not by the generic campaign worker. This
    # flag says the deployment RUNS that worker, which is what lets a confirmation
    # refuse up front instead of parking in a queue nobody drains.
    #
    # It is not a second fence and it authorises nothing: with it true and
    # `..._MAILING_ENABLED` false, every stage still refuses. What it controls is
    # whether the UI believes a confirmation can be picked up at all.
    #
    # Deliberately a weak claim, and the UI says so: it means "this deployment
    # runs one", never "it is alive this second". An executor that died shows up as
    # an operation sitting in `queued` on the mailing page.
    easyweek_voucher_production_executor_enabled: bool = False

    # An isolated, one-ever free certificate test. It cannot send messages and
    # runs only while the production mailing fence is closed. Changing the
    # configured customer never resets its durable single-use grant.
    easyweek_voucher_owner_test_enabled: bool = False
    easyweek_voucher_owner_test_customer_uuid: str = ""

    # How long the executor sleeps when the operation queue is empty. Bounded in
    # the validator below, like every other worker interval.
    easyweek_voucher_production_executor_poll_sec: float = 2.0

    # --- §46.8: the voucher FOLLOW-UP send, and its own fence (PR-22.3) ------
    # The follow-up's own send fence, closed by default and separate on purpose.
    # `..._MAILING_ENABLED` above permits the PRIMARY mailing's create, pay and
    # deliver; it does not permit a repeat message, and nothing in the follow-up
    # code reads it. So a deployment running the production mailing still
    # refuses every follow-up plan, every confirmation and every claim until
    # this one is turned on deliberately.
    #
    # What it does NOT fence is the truth arriving about a follow-up that was
    # already sent: a delivered/read/failed callback about one of its messages
    # is recorded whatever this says, because dropping it would corrupt the
    # record of a send that really happened.
    easyweek_voucher_followup_send_enabled: bool = False

    # Does this deployment RUN the dedicated follow-up executor? A weak claim —
    # "one is deployed", never "it is alive this second" — which is what lets a
    # confirmation refuse up front instead of parking in a queue nobody drains.
    #
    # It is not a second fence and it authorises nothing: with it true and
    # `..._FOLLOWUP_SEND_ENABLED` false, every offer and every confirmation
    # still refuses.
    easyweek_voucher_followup_executor_enabled: bool = False

    # A confirmed primary mailing schedules nothing unless explicitly enabled.
    easyweek_voucher_followup_scheduler_enabled: bool = False

    # How long that executor sleeps when the run queue is empty. Bounded in the
    # validator below, like every other worker interval.
    easyweek_voucher_followup_executor_poll_sec: float = 2.0

    # ---------------------------------------------------------------------------
    # Worker polling intervals
    # ---------------------------------------------------------------------------
    # How long each worker sleeps (in seconds) when no events/jobs are found.
    # Valid range: 0.05 – 60.0.  Override via env to reduce latency in prod:
    #   INBOX_WORKER_POLL_SEC=0.2
    #   OUTBOX_WORKER_POLL_SEC=0.2
    #   WHATSAPP_INBOX_WORKER_POLL_SEC=0.5
    inbox_worker_poll_sec: float = 1.0
    outbox_worker_poll_sec: float = 1.0
    whatsapp_inbox_worker_poll_sec: float = 1.0

    @field_validator(
        "inbox_worker_poll_sec",
        "outbox_worker_poll_sec",
        "whatsapp_inbox_worker_poll_sec",
        "easyweek_inbox_worker_poll_sec",
        "easyweek_voucher_production_executor_poll_sec",
        "easyweek_voucher_followup_executor_poll_sec",
    )
    @classmethod
    def validate_worker_poll_sec(cls, v: float) -> float:
        if v < 0.05 or v > 60.0:
            raise ValueError(
                f"Worker poll_sec must be >= 0.05 and <= 60.0, "
                f"got {v}. Check INBOX_WORKER_POLL_SEC, "
                f"OUTBOX_WORKER_POLL_SEC, or "
                f"WHATSAPP_INBOX_WORKER_POLL_SEC."
            )
        return v


settings = Settings()
