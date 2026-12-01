"""Tests for the ops campaign HTML routes (/ops/campaigns/*)."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

import altegio_bot.ops.campaigns_api as campaigns_api_module
import altegio_bot.ops.router as ops_router_module
from altegio_bot.main import app
from altegio_bot.models.models import CampaignRecipient, CampaignRun, Client, MessageJob, Record
from altegio_bot.ops.auth import require_ops_auth


@pytest_asyncio.fixture
async def http_client(session_maker, monkeypatch) -> AsyncGenerator[AsyncClient, None]:
    monkeypatch.setattr(ops_router_module, "SessionLocal", session_maker)
    monkeypatch.setattr(campaigns_api_module, "SessionLocal", session_maker)
    monkeypatch.setitem(app.dependency_overrides, require_ops_auth, lambda: None)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest_asyncio.fixture
async def sample_run(session_maker) -> int:
    """Создаёт тестовый CampaignRun и возвращает его id."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                total_clients_seen=100,
                candidates_count=20,
                queued_count=15,
                cards_issued_count=10,
                sent_count=15,
                delivered_count=12,
                read_count=8,
                followup_enabled=False,
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    return run_id


@pytest_asyncio.fixture
async def sample_run_with_recipients(session_maker, sample_run) -> int:
    """Добавляет получателей к тестовому run."""
    run_id = sample_run
    async with session_maker() as session:
        async with session.begin():
            for i in range(3):
                recipient = CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    client_id=1,
                    altegio_client_id=i + 1,
                    phone_e164=f"+4915112345{i:02d}",
                    display_name=f"Test Client {i + 1}",
                    status="queued",
                )
                session.add(recipient)

    return run_id


# ---------------------------------------------------------------------------
# /ops/campaigns
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_campaigns_list_returns_200(http_client: AsyncClient) -> None:
    response = await http_client.get("/ops/campaigns")
    assert response.status_code == 200
    assert "Campaign Runs" in response.text
    assert "Campaigns" in response.text


@pytest.mark.asyncio
async def test_ops_campaigns_list_shows_run(
    http_client: AsyncClient,
    sample_run: int,
) -> None:
    response = await http_client.get("/ops/campaigns")
    assert response.status_code == 200
    assert str(sample_run) in response.text
    assert "completed" in response.text
    assert "altegio" in response.text


@pytest.mark.asyncio
async def test_ops_campaigns_list_filters(http_client: AsyncClient, sample_run: int) -> None:
    response = await http_client.get("/ops/campaigns?mode=send-real&status=completed")
    assert response.status_code == 200
    assert str(sample_run) in response.text


@pytest.mark.asyncio
async def test_ops_campaigns_list_empty_filter(http_client: AsyncClient) -> None:
    response = await http_client.get("/ops/campaigns?status=failed")
    assert response.status_code == 200
    assert "Нет рассылок" in response.text


# ---------------------------------------------------------------------------
# /ops/campaigns/{run_id}
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_campaign_run_detail_returns_200(
    http_client: AsyncClient,
    sample_run: int,
) -> None:
    response = await http_client.get(f"/ops/campaigns/{sample_run}")
    assert response.status_code == 200
    assert f"Run #{sample_run}" in response.text
    assert "Delivery" in response.text
    assert "Loyalty" in response.text
    assert "Excluded" in response.text
    assert "Follow-up" in response.text
    assert "Follow-up eligibility" in response.text
    assert "Provider" in response.text
    assert "altegio" in response.text


@pytest.mark.asyncio
async def test_ops_campaign_run_detail_not_found(http_client: AsyncClient) -> None:
    response = await http_client.get("/ops/campaigns/9999999")
    assert response.status_code == 200
    assert "not found" in response.text.lower()


@pytest.mark.asyncio
async def test_ops_campaign_run_detail_shows_json_links(
    http_client: AsyncClient,
    sample_run: int,
) -> None:
    response = await http_client.get(f"/ops/campaigns/{sample_run}")
    assert response.status_code == 200
    assert "JSON report" in response.text
    assert "JSON recipients" in response.text
    assert "JSON progress" in response.text


@pytest.mark.asyncio
async def test_ops_campaign_run_detail_shows_last_error(
    http_client: AsyncClient,
    session_maker,
) -> None:
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="failed",
                meta={"last_error": "Something went wrong during execution"},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    assert "Something went wrong during execution" in response.text
    assert "alert-danger" in response.text


# ---------------------------------------------------------------------------
# /ops/campaigns/{run_id}/recipients
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_campaign_recipients_returns_200(
    http_client: AsyncClient,
    sample_run_with_recipients: int,
) -> None:
    run_id = sample_run_with_recipients
    response = await http_client.get(f"/ops/campaigns/{run_id}/recipients")
    assert response.status_code == 200
    assert f"Run #{run_id}" in response.text
    assert "Recipients" in response.text


@pytest.mark.asyncio
async def test_ops_campaign_recipients_shows_data(
    http_client: AsyncClient,
    sample_run_with_recipients: int,
) -> None:
    run_id = sample_run_with_recipients
    response = await http_client.get(f"/ops/campaigns/{run_id}/recipients")
    assert response.status_code == 200
    assert "Test Client 1" in response.text
    assert "+4915112345" in response.text


@pytest.mark.asyncio
async def test_ops_campaign_recipients_not_found(http_client: AsyncClient) -> None:
    response = await http_client.get("/ops/campaigns/9999999/recipients")
    assert response.status_code == 200
    assert "not found" in response.text.lower()


@pytest.mark.asyncio
async def test_ops_campaign_recipients_filter_by_status(
    http_client: AsyncClient,
    sample_run_with_recipients: int,
) -> None:
    run_id = sample_run_with_recipients
    response = await http_client.get(f"/ops/campaigns/{run_id}/recipients?status=queued")
    assert response.status_code == 200
    assert "Test Client 1" in response.text

    response_empty = await http_client.get(f"/ops/campaigns/{run_id}/recipients?status=skipped")
    assert response_empty.status_code == 200
    assert "Нет получателей" in response_empty.text


# ---------------------------------------------------------------------------
# /ops/campaigns/dashboard
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_campaigns_dashboard_returns_200(http_client: AsyncClient) -> None:
    response = await http_client.get("/ops/campaigns/dashboard?year=2026&month=4")
    assert response.status_code == 200
    assert "Dashboard" in response.text
    assert "2026" in response.text


@pytest.mark.asyncio
async def test_ops_campaigns_dashboard_default_params(http_client: AsyncClient) -> None:
    response = await http_client.get("/ops/campaigns/dashboard")
    assert response.status_code == 200
    assert "Dashboard" in response.text


# ---------------------------------------------------------------------------
# /ops/campaigns/new-clients  – страница запуска кампании
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_new_clients_page_returns_200(http_client: AsyncClient) -> None:
    """Страница запуска кампании открывается без ошибок."""
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    assert "New Clients Campaign" in response.text


@pytest.mark.asyncio
async def test_ops_new_clients_page_default_period_is_last_month(
    http_client: AsyncClient,
) -> None:
    """По умолчанию форма заполнена прошлым месяцем."""
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    first_of_this_month = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    last_day_prev = first_of_this_month - timedelta(days=1)
    first_of_prev = last_day_prev.replace(day=1, hour=0, minute=0, second=0, microsecond=0)

    expected_start = first_of_prev.strftime("%Y-%m-%d")
    expected_end = last_day_prev.strftime("%Y-%m-%d")

    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    assert expected_start in response.text, f"Ожидался period_start={expected_start}"
    assert expected_end in response.text, f"Ожидался period_end={expected_end}"


@pytest.mark.asyncio
async def test_ops_new_clients_page_offers_only_easyweek_branches(http_client: AsyncClient) -> None:
    """§47.2: the branch list is EasyWeek's server-side registry and nothing else.

    The Altegio cabinet select is gone, so the human-readable Altegio branch
    names are gone with it. What the page offers is the configured EasyWeek
    registry, and when none is configured it says so instead of falling back.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert '<select id="f-ew-company"' in text
    assert 'id="f-company"' not in text
    assert "Список филиалов задан на сервере" in text or "registry не настроен" in text


@pytest.mark.asyncio
async def test_ops_new_clients_page_shows_the_easyweek_template_block(http_client: AsyncClient) -> None:
    """The read-only template block is EasyWeek's, proven per branch.

    The Altegio Meta template block is gone: it described a mailing this form no
    longer creates. What is left names the EasyWeek contract and asks the server
    whether THIS branch has a proven template row.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert "Шаблон EasyWeek" in text
    assert "new_client_voucher_10eur_v2" in text
    assert "только для просмотра" in text
    assert "easyweek-template-status" in text
    assert "kitilash_ka_newsletter_new_clients_monthly_v1" not in text


@pytest.mark.asyncio
async def test_ops_new_clients_page_ships_no_altegio_template_mapping(http_client: AsyncClient) -> None:
    """The Altegio company-to-template maps are not embedded any more.

    They existed to fill the Altegio template and follow-up blocks. Both blocks
    are gone, and the maps themselves still exist where they belong — in the
    planner and the workers — rather than in this page's script.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert "COMPANY_TEMPLATES" not in text
    assert "COMPANY_FOLLOWUP_TEMPLATES" not in text


@pytest.mark.asyncio
async def test_ops_new_clients_page_has_preview_button(http_client: AsyncClient) -> None:
    """На странице есть кнопка Create Preview."""
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    assert "Create Preview" in response.text
    assert "btn-preview" in response.text


@pytest.mark.asyncio
async def test_ops_new_clients_page_has_no_run_button(http_client: AsyncClient) -> None:
    """§47.2: this screen creates previews. It does not start a mailing.

    EasyWeek sending lives in «Ваучеры» behind its own confirmations, and the
    Altegio send-real button is gone with the Altegio form. There is no disabled
    button to re-enable and no click path to the run endpoint.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert "Run Campaign" not in text
    assert "btn-run" not in text
    assert "runCampaign" not in text
    assert "/new-clients/run" not in text
    assert "Create Preview" in text


@pytest.mark.asyncio
async def test_ops_campaigns_list_has_new_clients_button(http_client: AsyncClient) -> None:
    """The list still links to the new-mailing form, now named for its provider."""
    response = await http_client.get("/ops/campaigns")
    assert response.status_code == 200
    assert "/ops/campaigns/new-clients" in response.text
    assert "Новая рассылка (EasyWeek)" in response.text
    # And the list itself no longer offers to start a mailing from a preview.
    assert "runFromPreview" not in response.text


@pytest.mark.asyncio
async def test_ops_new_clients_page_has_recipients_section(http_client: AsyncClient) -> None:
    """На странице есть секция для отображения получателей после preview."""
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    assert "Только eligible" in response.text
    assert "Все записи" in response.text
    assert "recipients-table" in response.text


@pytest.mark.asyncio
async def test_ops_new_clients_page_has_no_progress_section(http_client: AsyncClient) -> None:
    """Nothing is sent from here, so there is no send to show progress for.

    The progress panel and its poller belonged to the Altegio send-real run this
    form no longer starts. Run progress is still on the run's own detail page,
    where the run is.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert "progress-section" not in text
    assert "pollProgress" not in text
    assert "startProgressPolling" not in text


@pytest.mark.asyncio
async def test_ops_new_clients_page_never_builds_a_send_real_request(
    http_client: AsyncClient,
) -> None:
    """``source_preview_run_id`` is a send-real field, and this page sends none.

    The field is what tied a run to the snapshot it was built from. The run
    endpoint and its contract are untouched for the consumers that have one;
    this page simply has no path to it.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert "source_preview_run_id" not in text
    # The preview it is showing is still tracked, by id, for reading its rows.
    assert "previewRunId" in text


# ---------------------------------------------------------------------------
# /ops/campaigns/new-clients/card-types  – JSON endpoint
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_card_types_endpoint_returns_data(
    http_client: AsyncClient,
    monkeypatch,
) -> None:
    """Endpoint возвращает список типов карт от Altegio."""
    from altegio_bot.altegio_loyalty import AltegioLoyaltyClient

    fake_types = [
        {"id": 46657, "title": "Kundenkarte - 10 %"},
        {"id": 46658, "title": "Kundenkarte - 20 %"},
    ]

    async def mock_get_card_types(self, location_id: int):
        return fake_types

    async def mock_aclose(self):
        pass

    monkeypatch.setattr(AltegioLoyaltyClient, "get_card_types", mock_get_card_types)
    monkeypatch.setattr(AltegioLoyaltyClient, "aclose", mock_aclose)

    response = await http_client.get("/ops/campaigns/new-clients/card-types?location_id=758285")
    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    assert len(data) == 2
    assert data[0]["title"] == "Kundenkarte - 10 %"
    assert data[0]["id"] == 46657


@pytest.mark.asyncio
async def test_card_types_endpoint_requires_location_id(
    http_client: AsyncClient,
) -> None:
    """Endpoint возвращает 422, если location_id не передан."""
    response = await http_client.get("/ops/campaigns/new-clients/card-types")
    assert response.status_code == 422


# ---------------------------------------------------------------------------
# Follow-up поля на странице
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_new_clients_page_has_no_followup_fields(http_client: AsyncClient) -> None:
    """Follow-up is a separate §46 decision with its own screen and its own fences.

    These four controls configured the Altegio follow-up on the run this form no
    longer creates. The EasyWeek follow-up is not opened or changed by removing
    them — it is simply not configured from here.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    for marker in ("f-followup-enabled", "f-followup-delay", "f-followup-policy", "f-followup-template"):
        assert marker not in text, marker
    assert "Follow-up включён" not in text


@pytest.mark.asyncio
async def test_ops_new_clients_buildpayload_states_easyweek_and_no_followup(
    http_client: AsyncClient,
) -> None:
    """The request this page builds, read off the shipped script.

    ``provider`` is stated rather than read from a control, and the only
    follow-up field left is the explicit ``false`` the API contract still takes.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert 'provider: "easyweek"' in text
    assert "followup_enabled: false" in text
    assert "followup_delay_days" not in text
    assert "followup_policy" not in text
    assert "followup_template_name" not in text
    assert "card_type_id: null" in text


# ---------------------------------------------------------------------------
# Company / филиал select (единый, заменяет отдельный location)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_new_clients_page_has_one_branch_select(http_client: AsyncClient) -> None:
    """One dropdown, and it is the EasyWeek branch. §47.2: the operator picks that.

    No provider select, no Altegio cabinet, no numeric location field — EasyWeek
    resolves the branch from ``company_id`` through its own registry and the
    location UUID never crosses the wire.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert 'id="f-ew-company"' in text
    assert "form-select" in text.split('id="f-ew-company"')[1][:200]
    assert 'id="f-company"' not in text
    assert 'id="f-location"' not in text
    assert 'id="f-provider"' not in text
    assert "location_id: null" in text


# ---------------------------------------------------------------------------
# Template text блок (с AJAX загрузкой)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_new_clients_page_loads_no_altegio_template_text(http_client: AsyncClient) -> None:
    """The Altegio template-text read is gone, control and request together.

    §47.2 is explicit that hiding a control is not enough while its request
    still fires on load. The ``/template-text`` endpoint itself is untouched for
    the consumers that use it.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert "template-text-block" not in text
    assert "loadTemplateText" not in text
    assert "/new-clients/template-text" not in text


@pytest.mark.asyncio
async def test_template_text_endpoint_returns_data(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Endpoint /template-text возвращает данные шаблона из БД (KA, с company_id)."""
    from altegio_bot.models.models import MessageTemplate

    async with session_maker() as session:
        async with session.begin():
            tpl = MessageTemplate(
                company_id=758285,
                code="newsletter_new_clients_monthly",
                language="de",
                body="Hallo {{1}}, buche jetzt: {{2}}. Deine Karte: {{3}}",
                is_active=True,
            )
            session.add(tpl)

    response = await http_client.get(
        "/ops/campaigns/new-clients/template-text"
        "?template_name=kitilash_ka_newsletter_new_clients_monthly_v1"
        "&company_id=758285"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["language"] == "de"
    assert "Hallo" in data["body"]
    assert data["code"] == "newsletter_new_clients_monthly"


@pytest.mark.asyncio
async def test_template_text_endpoint_returns_404_if_not_found(
    http_client: AsyncClient,
) -> None:
    """Endpoint /template-text возвращает 404 если шаблон не найден."""
    response = await http_client.get("/ops/campaigns/new-clients/template-text?template_name=nonexistent_template")
    assert response.status_code == 404
    data = response.json()
    assert "не найден" in data["detail"]


# ---------------------------------------------------------------------------
# template-text: per-company детерминированный поиск
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_template_text_endpoint_karlsruhe(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Endpoint возвращает шаблон для Karlsruhe (company_id=758285)."""
    from altegio_bot.models.models import MessageTemplate

    async with session_maker() as session:
        async with session.begin():
            session.add(
                MessageTemplate(
                    company_id=758285,
                    code="newsletter_new_clients_monthly",
                    language="de",
                    body="KA: Hallo {{1}}",
                    is_active=True,
                )
            )

    response = await http_client.get(
        "/ops/campaigns/new-clients/template-text"
        "?template_name=kitilash_ka_newsletter_new_clients_monthly_v1"
        "&company_id=758285"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["code"] == "newsletter_new_clients_monthly"
    assert data["company_id"] == 758285
    assert "KA:" in data["body"]


@pytest.mark.asyncio
async def test_template_text_endpoint_rastatt_falls_back_to_ka(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Rastatt использует KA-шаблон. Endpoint находит его через fallback."""
    from altegio_bot.models.models import MessageTemplate

    async with session_maker() as session:
        async with session.begin():
            # Только KA-запись в БД (Rastatt uses KA template per META_TEMPLATE_MAP)
            session.add(
                MessageTemplate(
                    company_id=758285,
                    code="newsletter_new_clients_monthly",
                    language="de",
                    body="Universal: Hallo {{1}}",
                    is_active=True,
                )
            )

    # RA campaign company, но template_name — KA (оба используют kitilash_ka_... шаблон)
    response = await http_client.get(
        "/ops/campaigns/new-clients/template-text"
        "?template_name=kitilash_ka_newsletter_new_clients_monthly_v1"
        "&company_id=1271200"
    )
    assert response.status_code == 200
    data = response.json()
    assert data["code"] == "newsletter_new_clients_monthly"
    # Нашли KA-запись через fallback (RA не имеет своей записи с этим кодом)
    assert data["company_id"] == 758285
    assert "Universal" in data["body"]


@pytest.mark.asyncio
async def test_template_text_no_substring_ambiguity(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Exact match: запрос на newsletter_new_clients_monthly не захватывает newsletter_new_clients."""
    from altegio_bot.models.models import MessageTemplate

    async with session_maker() as session:
        async with session.begin():
            # Короткий код — потенциальная ловушка substring matching
            session.add(
                MessageTemplate(
                    company_id=758285,
                    code="newsletter_new_clients",
                    language="de",
                    body="SHORT: body without monthly",
                    is_active=True,
                )
            )
            # Полный код — именно его ищем
            session.add(
                MessageTemplate(
                    company_id=758285,
                    code="newsletter_new_clients_monthly",
                    language="de",
                    body="FULL: body with monthly",
                    is_active=True,
                )
            )

    response = await http_client.get(
        "/ops/campaigns/new-clients/template-text?template_name=kitilash_ka_newsletter_new_clients_monthly_v1"
    )
    assert response.status_code == 200
    data = response.json()
    # Строгий exact match: должен вернуть именно newsletter_new_clients_monthly
    assert data["code"] == "newsletter_new_clients_monthly"
    assert "FULL" in data["body"]
    assert "SHORT" not in data["body"]


# ---------------------------------------------------------------------------
# Excluded breakdown после preview
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_ops_new_clients_page_has_excluded_breakdown_section(
    http_client: AsyncClient,
) -> None:
    """The breakdown is the run's own reasons, not a fixed Altegio list.

    EasyWeek's reason vocabulary is its own and grows — §47.1 alone adds several
    — so the page prints what the run reported, including codes it has never
    heard of. The hard-coded Altegio list would have shown a column of zeros
    against reasons that do not exist here and hidden the ones that do.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert "excluded-breakdown" in text
    assert "Причины исключения" in text
    assert "by_reason" in text
    # The §47.1 totals are shown beside them, with "not checked" kept apart.
    assert "history_verified_first_visit" in text
    assert "history_unverified_candidates" in text


# ---------------------------------------------------------------------------
# POST /ops/campaigns/runs/{run_id}/recompute
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def stale_send_real_run(session_maker) -> int:
    """Production-realistic run with stale counters.

    Reproduces the actual production path:
    - CampaignRecipient has message_job_id set (job was created)
    - outbox_message_id is NULL (back-reference never filled by worker)
    - OutboxMessage exists only via job_id FK
    - CampaignRun counters are stale (queued_count=0)

    recompute должен найти outbox через job_id, заполнить ссылку,
    обновить счётчики и синхронизировать статус получателя.
    """
    from altegio_bot.models.models import OutboxMessage

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                # Stale counters — queued=0 even though one message was sent
                total_clients_seen=3,
                candidates_count=1,
                queued_count=0,
                sent_count=0,
                provider_accepted_count=0,
                delivered_count=0,
                read_count=0,
                cards_issued_count=0,
                cleanup_failed_count=0,
                cards_deleted_count=0,
                followup_enabled=False,
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

            # Create the MessageJob that triggered the send
            job = MessageJob(
                company_id=758285,
                job_type="newsletter_new_clients_monthly",
                run_at=now,
                status="done",
                dedupe_key=f"test-recompute-stale-{run_id}",
                payload={
                    "campaign_run_id": run_id,
                    "campaign_recipient_id": 0,  # patched below
                },
            )
            session.add(job)
            await session.flush()
            job_id = job.id

            # OutboxMessage linked via job_id ONLY — no back-ref on recipient
            outbox = OutboxMessage(
                company_id=758285,
                job_id=job_id,
                phone_e164="+49151000001",
                template_code="newsletter_new_clients_monthly",
                language="de",
                body="Test body",
                status="sent",
                scheduled_at=now,
            )
            session.add(outbox)

            # Excluded recipient (opted_out)
            session.add(
                CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    altegio_client_id=10,
                    phone_e164="+49151000000",
                    display_name="Opted Out Client",
                    status="skipped",
                    excluded_reason="opted_out",
                )
            )
            # Excluded recipient (no_phone)
            session.add(
                CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    altegio_client_id=11,
                    phone_e164=None,
                    display_name="No Phone Client",
                    status="skipped",
                    excluded_reason="no_phone",
                )
            )
            # Eligible recipient: has message_job_id but outbox_message_id=NULL
            # This is the real production gap we're testing.
            eligible = CampaignRecipient(
                campaign_run_id=run_id,
                company_id=758285,
                altegio_client_id=12,
                phone_e164="+49151000001",
                display_name="Success Client",
                status="queued",
                loyalty_card_id="CARD-001",
                message_job_id=job_id,
                outbox_message_id=None,  # gap: never backfilled
            )
            session.add(eligible)

    return run_id


@pytest.mark.asyncio
async def test_recompute_endpoint_returns_200(
    http_client: AsyncClient,
    stale_send_real_run: int,
) -> None:
    """POST /recompute возвращает 200 с JSON summary."""
    run_id = stale_send_real_run
    response = await http_client.post(f"/ops/campaigns/runs/{run_id}/recompute")
    assert response.status_code == 200
    data = response.json()
    assert data["recomputed"] is True
    assert data["run_id"] == run_id
    assert "stats" in data


@pytest.mark.asyncio
async def test_recompute_fixes_stale_counters(
    http_client: AsyncClient,
    stale_send_real_run: int,
    session_maker,
) -> None:
    """После recompute счётчики в БД соответствуют реальному состоянию.

    Production regression scenario:
    - CampaignRecipient has message_job_id, outbox_message_id=NULL
    - OutboxMessage exists via job_id only
    - recompute должен найти outbox и выставить queued_count=1
    """
    run_id = stale_send_real_run

    # Counters are stale before recompute
    async with session_maker() as session:
        run_before = await session.get(CampaignRun, run_id)
    assert run_before.queued_count == 0

    response = await http_client.post(f"/ops/campaigns/runs/{run_id}/recompute")
    assert response.status_code == 200

    async with session_maker() as session:
        run_after = await session.get(CampaignRun, run_id)

    assert run_after.queued_count == 1, "queued_count должен стать 1 после recompute"
    assert run_after.sent_count == 1
    assert run_after.provider_accepted_count == 1  # outbox.status='sent'
    assert run_after.cards_issued_count == 1
    assert run_after.candidates_count == 1
    assert run_after.total_clients_seen == 3
    assert run_after.excluded_opted_out == 1
    assert run_after.excluded_no_phone == 1


@pytest.mark.asyncio
async def test_recompute_backfills_outbox_link_via_job_id(
    http_client: AsyncClient,
    stale_send_real_run: int,
    session_maker,
) -> None:
    """recompute заполняет outbox_message_id на recipient через job_id.

    Это основной regression test для production gap: outbox_worker создаёт
    OutboxMessage с job_id но не записывает обратную ссылку в recipient.
    После recompute recipient должен иметь outbox_message_id заполненным.
    """
    from altegio_bot.models.models import OutboxMessage

    run_id = stale_send_real_run

    # Verify precondition: eligible recipient has no outbox_message_id
    async with session_maker() as session:
        stmt = (
            select(CampaignRecipient)
            .where(CampaignRecipient.campaign_run_id == run_id)
            .where(CampaignRecipient.message_job_id.is_not(None))
        )
        recip_before = (await session.execute(stmt)).scalars().first()
        assert recip_before is not None
        assert recip_before.outbox_message_id is None, "precondition: outbox_message_id should be NULL before recompute"

    response = await http_client.post(f"/ops/campaigns/runs/{run_id}/recompute")
    assert response.status_code == 200

    # After recompute: outbox_message_id must be backfilled
    async with session_maker() as session:
        stmt = (
            select(CampaignRecipient)
            .where(CampaignRecipient.campaign_run_id == run_id)
            .where(CampaignRecipient.message_job_id.is_not(None))
        )
        recip_after = (await session.execute(stmt)).scalars().first()
        assert recip_after is not None
        assert recip_after.outbox_message_id is not None, "outbox_message_id should be backfilled by recompute"
        # Verify the linked outbox is real
        ob = await session.get(OutboxMessage, recip_after.outbox_message_id)
        assert ob is not None
        assert ob.status == "sent"


@pytest.mark.asyncio
async def test_recompute_syncs_recipient_status_from_outbox(
    http_client: AsyncClient,
    stale_send_real_run: int,
    session_maker,
) -> None:
    """После recompute статус получателя синхронизируется с outbox.

    Variant A: если outbox.status='sent', recipient.status должен стать
    'provider_accepted' (не оставаться 'queued').
    Это исправляет misleading recipients summary на detail page.
    """
    run_id = stale_send_real_run

    # Precondition: recipient status is 'queued'
    async with session_maker() as session:
        stmt = (
            select(CampaignRecipient)
            .where(CampaignRecipient.campaign_run_id == run_id)
            .where(CampaignRecipient.message_job_id.is_not(None))
        )
        r = (await session.execute(stmt)).scalars().first()
        assert r is not None
        assert r.status == "queued"

    response = await http_client.post(f"/ops/campaigns/runs/{run_id}/recompute")
    assert response.status_code == 200

    # After recompute: status should be 'provider_accepted' (outbox='sent')
    async with session_maker() as session:
        stmt = (
            select(CampaignRecipient)
            .where(CampaignRecipient.campaign_run_id == run_id)
            .where(CampaignRecipient.message_job_id.is_not(None))
        )
        r_after = (await session.execute(stmt)).scalars().first()
        assert r_after is not None

    assert r_after.status == "provider_accepted", (
        "recipient status должен быть 'provider_accepted' после recompute когда outbox.status='sent'"
    )


@pytest.mark.asyncio
async def test_recompute_delivery_counters_from_outbox(
    http_client: AsyncClient,
    stale_send_real_run: int,
    session_maker,
) -> None:
    """provider_accepted, delivered, read берутся из OutboxMessage.status."""
    from altegio_bot.models.models import OutboxMessage

    run_id = stale_send_real_run

    # Update the outbox to 'read' via job_id lookup (production path)
    async with session_maker() as session:
        async with session.begin():
            stmt = (
                select(CampaignRecipient)
                .where(CampaignRecipient.campaign_run_id == run_id)
                .where(CampaignRecipient.message_job_id.is_not(None))
            )
            recip = (await session.execute(stmt)).scalars().first()
            assert recip is not None
            # find outbox via job_id (production path)
            ob_stmt = (
                select(OutboxMessage)
                .where(OutboxMessage.job_id == recip.message_job_id)
                .order_by(OutboxMessage.id.desc())
                .limit(1)
            )
            ob = (await session.execute(ob_stmt)).scalars().first()
            assert ob is not None
            ob.status = "read"

    response = await http_client.post(f"/ops/campaigns/runs/{run_id}/recompute")
    assert response.status_code == 200

    async with session_maker() as session:
        run = await session.get(CampaignRun, run_id)

    # Cumulative: read => also delivered and provider_accepted
    assert run.read_count == 1
    assert run.delivered_count == 1
    assert run.provider_accepted_count == 1


@pytest.mark.asyncio
async def test_recompute_is_idempotent(
    http_client: AsyncClient,
    stale_send_real_run: int,
    session_maker,
) -> None:
    """Повторный вызов recompute даёт тот же результат."""
    run_id = stale_send_real_run

    resp1 = await http_client.post(f"/ops/campaigns/runs/{run_id}/recompute")
    resp2 = await http_client.post(f"/ops/campaigns/runs/{run_id}/recompute")

    assert resp1.status_code == 200
    assert resp2.status_code == 200

    async with session_maker() as session:
        run = await session.get(CampaignRun, run_id)

    assert run.queued_count == 1
    assert run.candidates_count == 1


@pytest.mark.asyncio
async def test_recompute_not_found(http_client: AsyncClient) -> None:
    """POST /recompute для несуществующего run возвращает 404."""
    response = await http_client.post("/ops/campaigns/runs/9999999/recompute")
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_recompute_button_present_for_send_real(
    http_client: AsyncClient,
    sample_run: int,
) -> None:
    """Кнопка Recompute stats доступна на detail page send-real run."""
    response = await http_client.get(f"/ops/campaigns/{sample_run}")
    assert response.status_code == 200
    assert "Recompute stats" in response.text
    assert "recomputeStats" in response.text


@pytest.mark.asyncio
async def test_recompute_button_disabled_for_preview(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Для preview run кнопка Recompute stats disabled."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="preview",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    assert "Recompute stats" in response.text
    # Button must be disabled for preview
    assert "disabled" in response.text


@pytest.mark.asyncio
async def test_recompute_attribution_counters(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """replied / booked_after / opted_out_after берутся из CampaignRecipient timestamps."""
    from altegio_bot.models.models import OutboxMessage

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                replied_count=0,
                booked_after_count=0,
                opted_out_after_count=0,
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

            outbox = OutboxMessage(
                company_id=758285,
                phone_e164="+49151000099",
                template_code="newsletter_new_clients_monthly",
                language="de",
                body="Test",
                status="read",
                scheduled_at=now,
            )
            session.add(outbox)
            await session.flush()

            session.add(
                CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    altegio_client_id=20,
                    phone_e164="+49151000099",
                    display_name="Attribution Client",
                    status="queued",
                    outbox_message_id=outbox.id,
                    replied_at=now,
                    booked_after_at=now,
                    opted_out_after_at=now,
                )
            )

    response = await http_client.post(f"/ops/campaigns/runs/{run_id}/recompute")
    assert response.status_code == 200

    async with session_maker() as session:
        run = await session.get(CampaignRun, run_id)

    assert run.replied_count == 1
    assert run.booked_after_count == 1
    assert run.opted_out_after_count == 1


@pytest.mark.asyncio
async def test_recompute_warning_js_present_in_page(
    http_client: AsyncClient,
    sample_run: int,
) -> None:
    """JS warning handler for service lookup failures is present in the run detail page."""
    response = await http_client.get(f"/ops/campaigns/{sample_run}")
    assert response.status_code == 200
    assert "booked_after_service_lookup_failed_count" in response.text
    assert "alert-warning" in response.text
    assert "may be undercounted" in response.text


@pytest.mark.asyncio
async def test_persistent_recompute_warning_shown_when_last_recompute_has_failures(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Persistent server-rendered warning appears on page load when last_recompute has failures (Case A)."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=False,
                meta={
                    "last_recompute": {
                        "booked_after_service_lookup_failed_count": 2,
                        "booked_after_service_lookup_failed_service_ids": [111, 222],
                        "booked_after_service_lookup_failed_record_count": 3,
                        "booked_after_service_lookup_checked_at": "2026-05-05T10:00:00+00:00",
                    }
                },
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    assert "alert-warning" in response.text
    assert "Booked after может быть занижен" in response.text
    assert "111" in response.text
    assert "222" in response.text
    assert "3" in response.text


@pytest.mark.asyncio
async def test_persistent_recompute_warning_absent_when_last_recompute_clean(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Persistent warning is NOT shown when last_recompute has no failures (Case B)."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=False,
                meta={
                    "last_recompute": {
                        "booked_after_service_lookup_failed_count": 0,
                        "booked_after_service_lookup_failed_service_ids": [],
                        "booked_after_service_lookup_failed_record_count": 0,
                    }
                },
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    assert "Booked after может быть занижен" not in response.text


# ---------------------------------------------------------------------------
# Preview runs hidden from list / accessible via direct link
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_preview_run_hidden_from_campaign_list(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Preview runs do not appear in the default campaign list; send-real runs do (Case A)."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            preview_run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="preview",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=False,
                meta={},
            )
            send_real_run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=False,
                meta={},
            )
            session.add(preview_run)
            session.add(send_real_run)
            await session.flush()
            preview_id = preview_run.id
            send_real_id = send_real_run.id

    response = await http_client.get("/ops/campaigns")
    assert response.status_code == 200
    # Send-real run must appear (its detail link)
    assert f'href="/ops/campaigns/{send_real_id}"' in response.text
    # Preview run detail link must NOT appear in default list
    assert f'href="/ops/campaigns/{preview_id}"' not in response.text

    # Explicit mode=preview filter must still show it
    response_preview = await http_client.get("/ops/campaigns?mode=preview")
    assert response_preview.status_code == 200
    assert f'href="/ops/campaigns/{preview_id}"' in response_preview.text


@pytest.mark.asyncio
async def test_preview_run_detail_accessible_via_direct_link(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Preview run detail page is accessible by direct URL even though hidden from list (Case B)."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="preview",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=False,
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    assert f"Run #{run_id}" in response.text
    assert "превью" in response.text.lower()


@pytest.mark.asyncio
async def test_send_real_detail_links_to_source_preview(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Send-real run detail shows link to its source preview run (Case C)."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            preview_run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="preview",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=False,
                meta={},
            )
            session.add(preview_run)
            await session.flush()
            preview_id = preview_run.id

            send_real_run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                source_preview_run_id=preview_id,
                followup_enabled=False,
                meta={},
            )
            session.add(send_real_run)
            await session.flush()
            send_real_id = send_real_run.id

    response = await http_client.get(f"/ops/campaigns/{send_real_id}")
    assert response.status_code == 200
    assert f"/ops/campaigns/{preview_id}" in response.text
    assert "превью" in response.text.lower()


@pytest.mark.asyncio
async def test_send_real_without_preview_shows_no_empty_preview_block(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Send-real run without source_preview_run_id shows no broken or empty preview link (Case D)."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                source_preview_run_id=None,
                followup_enabled=False,
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    assert "Открыть превью" not in response.text
    assert "Связанное превью" not in response.text


# ---------------------------------------------------------------------------
# UX fixes: auto card type loader & outstanding cards delete UX
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_campaign_new_page_loads_no_card_types(http_client: AsyncClient) -> None:
    """Loyalty cards are an Altegio concept and EasyWeek has none.

    The select, its loader and its three status sentences are gone, and so is
    the ``/card-types`` read they fired on load and on every branch change. The
    endpoint still exists for its other consumers.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert 'id="f-card-type"' not in text
    assert "loadCardTypes" not in text
    assert "/new-clients/card-types" not in text
    assert "Загрузка типов карт" not in text


@pytest.mark.asyncio
async def test_campaign_new_page_has_no_outstanding_cards_panel(
    http_client: AsyncClient,
) -> None:
    """The previous-period loyalty-card cleanup panel is gone from this form.

    §47.2 deactivates Altegio card management here. The panel deleted real
    loyalty cards from a screen whose only remaining job is building an EasyWeek
    preview, and its load-time read of ``/outstanding-cards`` was one of the
    background Altegio requests this revision removes. The endpoints and the
    cleanup behaviour itself are untouched.
    """
    response = await http_client.get("/ops/campaigns/new-clients")
    assert response.status_code == 200
    text = response.text
    assert 'id="outstanding-cards-section"' not in text
    assert 'id="outstanding-delete-result"' not in text
    assert "btn-delete-outstanding" not in text
    assert "deleteOutstandingCards" not in text
    assert "/outstanding-cards" not in text
    assert "/bulk-delete-cards" not in text


@pytest.mark.asyncio
async def test_the_loyalty_card_cleanup_endpoints_still_answer(
    http_client: AsyncClient,
) -> None:
    """Removing the panel removed no behaviour: both endpoints still exist.

    The UI for the cleanup left this form; the API other consumers call did not.
    """
    listed = await http_client.get(
        "/ops/campaigns/outstanding-cards",
        params={"campaign_code": "new_clients_monthly", "company_id": 758285, "provider": "altegio"},
    )
    assert listed.status_code == 200
    assert "cards" in listed.json()


# ---------------------------------------------------------------------------
# Follow-up eligibility block on run detail page
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def run_with_followup_recipients(session_maker) -> int:
    """Run with followup enabled + recipients in various funnel states."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                followup_delay_days=3,
                followup_policy="read_only",
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

            # Eligible now — delivered, no events, no followup_status
            session.add(
                CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    altegio_client_id=1,
                    phone_e164="+49151000001",
                    display_name="Eligible Client",
                    status="delivered",
                )
            )
            # Skipped read — status='read'
            session.add(
                CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    altegio_client_id=2,
                    phone_e164="+49151000002",
                    display_name="Read Client",
                    status="read",
                )
            )
            # Skipped booked — booked_after_at set
            session.add(
                CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    altegio_client_id=3,
                    phone_e164="+49151000003",
                    display_name="Booked Client",
                    status="delivered",
                    booked_after_at=now,
                )
            )

    return run_id


@pytest.mark.asyncio
async def test_run_detail_followup_eligibility_block_present(
    http_client: AsyncClient,
    run_with_followup_recipients: int,
) -> None:
    """Follow-up eligibility block appears on run detail page."""
    run_id = run_with_followup_recipients
    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    assert "Follow-up eligibility" in text
    assert "Eligible now" in text
    assert "Skipped read" in text
    assert "Skipped booked" in text


@pytest.mark.asyncio
async def test_run_detail_funnel_contacts_table_present(
    http_client: AsyncClient,
    run_with_followup_recipients: int,
) -> None:
    """Funnel contacts table shows sent-pipeline recipients."""
    run_id = run_with_followup_recipients
    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    assert "Funnel contacts" in text
    assert "Eligible Client" in text
    assert "Read Client" in text
    assert "Booked Client" in text
    assert "FU reason" in text


@pytest.mark.asyncio
async def test_run_detail_funnel_shows_fu_reason(
    http_client: AsyncClient,
    run_with_followup_recipients: int,
) -> None:
    """Funnel table shows correct follow-up reason per recipient."""
    run_id = run_with_followup_recipients
    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    assert "eligible" in text
    assert "read" in text
    assert "booked_after" in text


# ---------------------------------------------------------------------------
# Navbar: aria attributes and fallback JS
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_navbar_has_aria_attributes(http_client: AsyncClient) -> None:
    """Navbar toggler button has aria-controls, aria-expanded, aria-label."""
    response = await http_client.get("/ops/campaigns")
    assert response.status_code == 200
    text = response.text
    assert 'aria-controls="navmenu"' in text
    assert 'aria-expanded="false"' in text
    assert 'aria-label="Toggle navigation"' in text


@pytest.mark.asyncio
async def test_page_has_navbar_fallback_js(http_client: AsyncClient) -> None:
    """Page HTML contains fallback navbar JS that works without Bootstrap."""
    response = await http_client.get("/ops/campaigns")
    assert response.status_code == 200
    text = response.text
    assert "navbar-toggler" in text
    assert "window.bootstrap" in text
    assert "aria-expanded" in text
    assert "navmenu" in text


# ---------------------------------------------------------------------------
# Funnel contacts: truncation header
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_funnel_header_no_truncation(
    http_client: AsyncClient,
    run_with_followup_recipients: int,
) -> None:
    """When funnel total <= 200, header shows plain count without 'showing first'."""
    run_id = run_with_followup_recipients
    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    assert "Funnel contacts (3)" in text
    assert "showing first" not in text


@pytest.mark.asyncio
async def test_funnel_header_truncation_shown(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """When funnel total > 200, header shows 'showing first 200 of TOTAL'."""
    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

            for i in range(201):
                session.add(
                    CampaignRecipient(
                        campaign_run_id=run_id,
                        company_id=758285,
                        altegio_client_id=i + 1,
                        phone_e164=f"+4915100{i:04d}",
                        display_name=f"Client {i}",
                        status="delivered",
                    )
                )

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    assert "showing first 200 of 201" in text


# ---------------------------------------------------------------------------
# Follow-up template params display — static body (no variables)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Follow-up schedule / auto-run card + candidates table (Run #23 visibility)
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def due_unprocessed_run(session_maker) -> int:
    """Reproduce Run #23: due send-real run, empty followup_auto_status.

    Recipients: one eligible (delivered, unread) and one read (skipped).
    """
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                followup_delay_days=14,
                followup_policy="unread_or_not_booked",
                followup_template_name="kitilash_ka_newsletter_new_clients_followup_v1",
                completed_at=now - timedelta(days=15),  # due (15 > 14)
                meta={},  # followup_auto_status empty → not processed yet
            )
            session.add(run)
            await session.flush()
            run_id = run.id

            session.add(
                CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    altegio_client_id=1,
                    phone_e164="+49151000001",
                    display_name="Eligible Candidate",
                    status="delivered",
                )
            )
            session.add(
                CampaignRecipient(
                    campaign_run_id=run_id,
                    company_id=758285,
                    altegio_client_id=2,
                    phone_e164="+49151000002",
                    display_name="Read Candidate",
                    status="read",
                    read_at=now,
                )
            )

    return run_id


@pytest.mark.asyncio
async def test_run_detail_shows_followup_schedule_card(
    http_client: AsyncClient,
    due_unprocessed_run: int,
) -> None:
    """Run detail page renders the Follow-up schedule / auto-run card with due date."""
    response = await http_client.get(f"/ops/campaigns/{due_unprocessed_run}")
    assert response.status_code == 200
    text = response.text
    assert "Follow-up schedule / auto-run" in text
    assert "Follow-up due at" in text
    assert "Auto status (run.meta)" in text
    assert "Current app time" in text


@pytest.mark.asyncio
async def test_run_detail_warns_when_due_not_processed(
    http_client: AsyncClient,
    due_unprocessed_run: int,
) -> None:
    """Due run with empty followup_auto_status shows the warning badge."""
    response = await http_client.get(f"/ops/campaigns/{due_unprocessed_run}")
    assert response.status_code == 200
    text = response.text
    assert "Due now, not processed yet" in text


async def _make_terminal_skip_run(session_maker, auto_status: str, skip_reason: str) -> int:
    """A due run stamped with a terminal auto skip status (worker safety gate)."""
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                followup_delay_days=14,
                followup_policy="unread_or_not_booked",
                followup_template_name="kitilash_ka_newsletter_new_clients_followup_v1",
                completed_at=now - timedelta(days=40),
                meta={
                    "followup_auto_status": auto_status,
                    "followup_auto_started_at": now.isoformat(),
                    "followup_auto_completed_at": now.isoformat(),
                    "followup_auto_last_error": None,
                    "followup_auto_skip_reason": skip_reason,
                    "followup_auto_planned_count": 0,
                    "followup_auto_queued_count": 0,
                    "followup_auto_skipped_count": 0,
                    "followup_auto_failed_count": 0,
                },
            )
            session.add(run)
            await session.flush()
            return run.id


@pytest.mark.asyncio
async def test_run_detail_skipped_historical_status(http_client: AsyncClient, session_maker) -> None:
    """skipped_historical renders clearly and suppresses the due-now warning."""
    run_id = await _make_terminal_skip_run(
        session_maker,
        "skipped_historical",
        "followup_due_at is older than auto-follow-up safety window",
    )
    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    assert "skipped (historical)" in text
    assert "skipped_historical" in text  # raw auto status row
    assert "older than auto-follow-up safety window" in text  # skip reason row
    assert "Due now, not processed yet" not in text


@pytest.mark.asyncio
async def test_run_detail_skipped_already_processed_status(http_client: AsyncClient, session_maker) -> None:
    """skipped_already_processed renders clearly and suppresses the due-now warning."""
    run_id = await _make_terminal_skip_run(
        session_maker,
        "skipped_already_processed",
        "Run already has follow-up work; auto worker skipped to avoid duplicate sends",
    )
    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    assert "skipped (already processed)" in text
    assert "skipped_already_processed" in text  # raw auto status row
    assert "auto worker skipped to avoid duplicate sends" in text  # skip reason row
    assert "Due now, not processed yet" not in text


@pytest.mark.asyncio
async def test_run_detail_shows_candidates_table(
    http_client: AsyncClient,
    due_unprocessed_run: int,
) -> None:
    """Dedicated Follow-up candidates section lists candidates with FU reason."""
    response = await http_client.get(f"/ops/campaigns/{due_unprocessed_run}")
    assert response.status_code == 200
    text = response.text
    assert "Follow-up candidates" in text
    # Eligible recipient is visible and marked eligible.
    assert "Eligible Candidate" in text
    assert "eligible" in text
    # Read recipient is visible and marked read (not eligible).
    assert "Read Candidate" in text
    assert "read" in text
    # FU outbox / FU sent at columns present.
    assert "FU outbox" in text
    assert "FU sent at" in text


@pytest.mark.asyncio
async def test_run_detail_not_due_status(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """Run whose follow-up delay has not elapsed shows 'not due yet', no warning."""
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                followup_delay_days=14,
                followup_policy="unread_or_not_booked",
                followup_template_name="kitilash_ka_newsletter_new_clients_followup_v1",
                completed_at=now - timedelta(days=1),  # not yet due
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    assert "not due yet" in text
    assert "Due now, not processed yet" not in text


@pytest.mark.asyncio
async def test_run_detail_shows_auto_completed_counts(
    http_client: AsyncClient,
    session_maker,
) -> None:
    """When the worker has run, the card shows completed status and counts."""
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                followup_delay_days=14,
                followup_policy="unread_or_not_booked",
                followup_template_name="kitilash_ka_newsletter_new_clients_followup_v1",
                completed_at=now - timedelta(days=15),
                meta={
                    "followup_auto_status": "completed",
                    "followup_auto_started_at": (now - timedelta(minutes=2)).isoformat(),
                    "followup_auto_completed_at": now.isoformat(),
                    "followup_auto_planned_count": 3,
                    "followup_auto_queued_count": 3,
                    "followup_auto_skipped_count": 2,
                    "followup_auto_failed_count": 0,
                },
            )
            session.add(run)
            await session.flush()
            run_id = run.id

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    text = response.text
    # Status badge derived as completed, not the stuck warning.
    assert "Due now, not processed yet" not in text
    assert "Planned / Queued / Skipped / Failed" in text


# ---------------------------------------------------------------------------
# Follow-up candidate sorting: delivery statuses are not "skipped" (P3)
# ---------------------------------------------------------------------------


def _bare_recipient(**kw) -> CampaignRecipient:
    defaults = dict(
        campaign_run_id=1,
        company_id=758285,
        status="delivered",
        excluded_reason=None,
        read_at=None,
        replied_at=None,
        booked_after_at=None,
        followup_status=None,
    )
    defaults.update(kw)
    return CampaignRecipient(**defaults)


@pytest.mark.parametrize("fs", ["sent", "provider_accepted", "delivered", "read"])
def test_candidate_priority_delivery_statuses_not_skipped(fs: str) -> None:
    """Follow-up delivery statuses get the delivery bucket (2), never the skip bucket (4)."""
    from altegio_bot.ops.router import _followup_candidate_view

    priority, _reason = _followup_candidate_view(_bare_recipient(followup_status=fs), "unread_or_not_booked")
    assert priority == 2, f"{fs} must be a delivery status, not skipped"


@pytest.mark.parametrize(
    "fs",
    [
        "followup_skipped",
        "skipped_read",
        "skipped_replied",
        "skipped_booked_after",
        "skipped_opted_out",
        "skipped_future_record",
        "canceled",
    ],
)
def test_candidate_priority_skip_statuses_in_skip_bucket(fs: str) -> None:
    """Skip / cancel statuses stay in the skip bucket (4)."""
    from altegio_bot.ops.router import _followup_candidate_view

    priority, _reason = _followup_candidate_view(_bare_recipient(followup_status=fs), "unread_or_not_booked")
    assert priority == 4


def test_candidate_priority_planned_and_failed_buckets() -> None:
    from altegio_bot.ops.router import _followup_candidate_view

    for fs in ("followup_planned", "followup_processing", "followup_queued"):
        assert _followup_candidate_view(_bare_recipient(followup_status=fs), "unread_only")[0] == 1
    assert _followup_candidate_view(_bare_recipient(followup_status="followup_failed"), "unread_only")[0] == 3


def test_candidate_priority_eligible_bucket_local_fallback() -> None:
    """Unread/delivered with no followup_status and no preview → eligible (bucket 0)."""
    from altegio_bot.ops.router import _followup_candidate_view

    priority, reason = _followup_candidate_view(_bare_recipient(), "unread_or_not_booked")
    assert priority == 0
    assert reason == "eligible"


@pytest.mark.asyncio
async def test_candidate_table_legend_mentions_delivery_statuses(
    http_client: AsyncClient,
    due_unprocessed_run: int,
) -> None:
    """The candidate table legend reflects the delivery-aware sort order."""
    response = await http_client.get(f"/ops/campaigns/{due_unprocessed_run}")
    assert response.status_code == 200
    assert "sent/delivered/read" in response.text


# ---------------------------------------------------------------------------
# Ops "eligible now" uses final-guard semantics (P4)
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def run_with_guard_sensitive_candidates(session_maker) -> int:
    """Run with eligible / opted-out / future-record recipients (no followup_status)."""
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                followup_delay_days=14,
                followup_policy="unread_or_not_booked",
                followup_template_name="kitilash_ka_newsletter_new_clients_followup_v1",
                completed_at=now - timedelta(days=20),
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

            ok = Client(
                company_id=758285,
                altegio_client_id=5001,
                phone_e164="+49500000001",
                display_name="Clean",
                raw={},
                wa_opted_out=False,
            )
            opted = Client(
                company_id=758285,
                altegio_client_id=5002,
                phone_e164="+49500000002",
                display_name="OptedOut",
                raw={},
                wa_opted_out=True,
            )
            fut = Client(
                company_id=758285,
                altegio_client_id=5003,
                phone_e164="+49500000003",
                display_name="Future",
                raw={},
                wa_opted_out=False,
            )
            session.add_all([ok, opted, fut])
            await session.flush()

            for cid, aid, phone, name in (
                (ok.id, 5001, "+49500000001", "Eligible Now Client"),
                (opted.id, 5002, "+49500000002", "Opted Out Client"),
                (fut.id, 5003, "+49500000003", "Future Record Client"),
            ):
                session.add(
                    CampaignRecipient(
                        campaign_run_id=run_id,
                        company_id=758285,
                        client_id=cid,
                        altegio_client_id=aid,
                        phone_e164=phone,
                        display_name=name,
                        status="delivered",
                        sent_at=now - timedelta(days=20),
                    )
                )

            # Future active record for the "Future" client.
            session.add(
                Record(
                    company_id=758285,
                    altegio_record_id=6003,
                    client_id=fut.id,
                    altegio_client_id=5003,
                    starts_at=now + timedelta(days=365),
                    is_deleted=False,
                    raw={},
                )
            )

    return run_id


def _candidate_section(html: str) -> str:
    """Slice out just the Follow-up candidates card (it precedes Funnel contacts)."""
    start = html.index("🎯 Follow-up candidates")
    end = html.index("👥 Funnel contacts") if "👥 Funnel contacts" in html else len(html)
    return html[start:end]


@pytest.mark.asyncio
async def test_candidate_eligible_now_reflects_final_guard(
    http_client: AsyncClient,
    run_with_guard_sensitive_candidates: int,
) -> None:
    """Opt-out / future-record recipients must not show as eligible; clean one does."""
    response = await http_client.get(f"/ops/campaigns/{run_with_guard_sensitive_candidates}")
    assert response.status_code == 200
    section = _candidate_section(response.text)

    # All three appear in the candidate table.
    assert "Eligible Now Client" in section
    assert "Opted Out Client" in section
    assert "Future Record Client" in section

    # Final-guard preview reclassifies opt-out / future-record as skips,
    # surfacing their real reasons instead of "eligible".
    assert "opted_out" in section
    assert "future_record" in section
    # The clean recipient is still shown as eligible.
    assert "eligible" in section


@pytest.mark.asyncio
async def test_candidate_guard_preview_error_not_eligible(
    http_client: AsyncClient,
    session_maker,
    monkeypatch,
) -> None:
    """If final-guard preview raises for a row, it must not render as eligible."""
    from datetime import timedelta

    import altegio_bot.ops.router as ops_router_module
    from altegio_bot.campaigns.followup import FollowupFinalEligibilityResult

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                followup_delay_days=14,
                followup_policy="unread_or_not_booked",
                followup_template_name="kitilash_ka_newsletter_new_clients_followup_v1",
                completed_at=now - timedelta(days=20),
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

            good = CampaignRecipient(
                campaign_run_id=run_id,
                company_id=758285,
                altegio_client_id=7001,
                phone_e164="+49700000001",
                display_name="Good Client",
                status="delivered",
            )
            boom = CampaignRecipient(
                campaign_run_id=run_id,
                company_id=758285,
                altegio_client_id=7002,
                phone_e164="+49700000002",
                display_name="Boom Client",
                status="delivered",
            )
            session.add_all([good, boom])
            await session.flush()
            good_id, boom_id = good.id, boom.id

    # Final-guard preview raises only for "Boom Client".
    async def fake_guard(*, session, recipient, run, now):  # noqa: A002 - mirror real kwargs
        if recipient.display_name == "Boom Client":
            raise RuntimeError("simulated guard preview failure")
        return FollowupFinalEligibilityResult(
            eligible=True,
            skip_reason=None,
            followup_status=None,
            booked_after_at=None,
        )

    monkeypatch.setattr(ops_router_module, "check_followup_final_eligibility", fake_guard)

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    section = _candidate_section(response.text)

    assert "Good Client" in section
    assert "Boom Client" in section
    # The errored row surfaces guard_preview_error, not eligible.
    assert "guard_preview_error" in section
    # Eligible (Good) is sorted before the preview-error row (Boom).
    assert section.index("Good Client") < section.index("Boom Client")

    # Preview must not mutate the DB: both recipients keep followup_status NULL.
    async with session_maker() as session:
        g = await session.get(CampaignRecipient, good_id)
        b = await session.get(CampaignRecipient, boom_id)
    assert g.followup_status is None
    assert b.followup_status is None


@pytest.mark.asyncio
async def test_candidate_table_marks_non_delivered(http_client: AsyncClient, session_maker) -> None:
    """Candidate table shows not_delivered for provider_accepted/queued, eligible for delivered."""
    from datetime import timedelta

    now = datetime.now(timezone.utc)
    async with session_maker() as session:
        async with session.begin():
            run = CampaignRun(
                campaign_code="new_clients_monthly",
                mode="send-real",
                company_ids=[758285],
                period_start=now.replace(day=1, hour=0, minute=0, second=0, microsecond=0),
                period_end=now,
                status="completed",
                followup_enabled=True,
                followup_delay_days=14,
                followup_policy="unread_or_not_booked",
                followup_template_name="kitilash_ka_newsletter_new_clients_followup_v1",
                completed_at=now - timedelta(days=20),
                meta={},
            )
            session.add(run)
            await session.flush()
            run_id = run.id

            for status, aid, phone, name in (
                ("delivered", 9001, "+49900000001", "Delivered Eligible"),
                ("provider_accepted", 9002, "+49900000002", "Provider Accepted Row"),
                ("queued", 9003, "+49900000003", "Queued Row"),
            ):
                session.add(
                    CampaignRecipient(
                        campaign_run_id=run_id,
                        company_id=758285,
                        altegio_client_id=aid,
                        phone_e164=phone,
                        display_name=name,
                        status=status,
                        sent_at=now - timedelta(days=20),
                    )
                )

    response = await http_client.get(f"/ops/campaigns/{run_id}")
    assert response.status_code == 200
    section = _candidate_section(response.text)

    assert "Delivered Eligible" in section
    assert "Provider Accepted Row" in section
    assert "Queued Row" in section
    # provider_accepted / queued surface as not_delivered, not eligible.
    assert "not_delivered" in section
    # The delivered recipient is still shown as eligible.
    assert "eligible" in section
