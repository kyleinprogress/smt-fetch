import sqlite3
import pytest
from unittest.mock import patch, MagicMock
from aiohttp.test_utils import TestServer, TestClient

from dashboard import create_app
from db import add_provider


@pytest.fixture
def patched_app(seeded_db):
    """Create app with get_connection patched to return test DB.

    Wraps the connection so that handler calls to conn.close() are no-ops,
    since sqlite3.Connection.close is a read-only C-level attribute.
    """
    # Create a thin wrapper that delegates everything except close()
    wrapper = MagicMock(wraps=seeded_db)
    wrapper.close = MagicMock()  # no-op close
    # Ensure execute/executemany/etc. return real results (wraps handles this)
    # But row_factory needs to be explicitly forwarded for sqlite3.Row support
    wrapper.row_factory = seeded_db.row_factory

    with patch("dashboard.get_connection", return_value=wrapper), \
         patch("report.get_connection", return_value=wrapper):
        app = create_app()
        yield app


@pytest.fixture
async def client(patched_app):
    """Create test client using aiohttp test utilities."""
    server = TestServer(patched_app)
    client = TestClient(server)
    await client.start_server()
    yield client
    await client.close()


class TestDashboardEndpoints:
    @pytest.mark.asyncio
    async def test_index_returns_html(self, client):
        resp = await client.get("/")
        assert resp.status == 200
        assert "text/html" in resp.headers["Content-Type"]

    @pytest.mark.asyncio
    async def test_summary_returns_json(self, client):
        resp = await client.get("/api/summary")
        assert resp.status == 200
        data = await resp.json()
        assert "days_collected" in data
        assert "avg_daily_kwh" in data
        assert "total_kwh" in data
        assert data["days_collected"] == 2

    @pytest.mark.asyncio
    async def test_daily_returns_list(self, client):
        resp = await client.get("/api/daily")
        assert resp.status == 200
        data = await resp.json()
        assert isinstance(data, list)
        assert len(data) == 2

    @pytest.mark.asyncio
    async def test_daily_date_filter(self, client):
        resp = await client.get("/api/daily?from=2026-03-07&to=2026-03-07")
        data = await resp.json()
        assert len(data) == 1
        assert data[0]["date"] == "2026-03-07"

    @pytest.mark.asyncio
    async def test_intervals_returns_96_rows(self, client):
        resp = await client.get("/api/intervals?date=2026-03-02")
        assert resp.status == 200
        data = await resp.json()
        assert len(data) == 96

    @pytest.mark.asyncio
    async def test_intervals_requires_date(self, client):
        resp = await client.get("/api/intervals")
        assert resp.status == 400

    @pytest.mark.asyncio
    async def test_hourly_profile(self, client):
        resp = await client.get("/api/hourly-profile")
        assert resp.status == 200
        data = await resp.json()
        assert isinstance(data, list)
        assert len(data) > 0
        # Should have hour_of_day and day_type fields
        assert "hour_of_day" in data[0]
        assert "day_type" in data[0]

    @pytest.mark.asyncio
    async def test_weather_daily(self, client):
        resp = await client.get("/api/weather/daily")
        assert resp.status == 200
        data = await resp.json()
        assert isinstance(data, list)

    @pytest.mark.asyncio
    async def test_report_returns_pdf(self, client):
        resp = await client.get("/api/report")
        assert resp.status == 200
        assert resp.headers["Content-Type"] == "application/pdf"
        body = await resp.read()
        assert body[:4] == b'%PDF'

    @pytest.mark.asyncio
    async def test_intervals_invalid_date(self, client):
        resp = await client.get("/api/intervals?date=not-a-date")
        assert resp.status == 400

    @pytest.mark.asyncio
    async def test_intervals_sql_injection(self, client):
        resp = await client.get("/api/intervals?date='; DROP TABLE interval_usage;--")
        assert resp.status == 400

    @pytest.mark.asyncio
    async def test_daily_invalid_date(self, client):
        resp = await client.get("/api/daily?from=bad&to=2026-03-07")
        assert resp.status == 400

    @pytest.mark.asyncio
    async def test_weather_hourly_invalid_date(self, client):
        resp = await client.get("/api/weather/hourly?date=abc")
        assert resp.status == 400

    @pytest.mark.asyncio
    async def test_report_rate_limited(self, client):
        # First call should succeed (but previous test already called it)
        # Force the cooldown by calling twice rapidly
        import dashboard
        dashboard._last_report_time = 0  # reset
        resp1 = await client.get("/api/report")
        assert resp1.status == 200
        resp2 = await client.get("/api/report")
        assert resp2.status == 429


class TestCost:
    """seeded_db days: 0.5 kWh per interval, 1.5 kWh from 10:00-18:00 = 80 kWh/day.
    A 23:00-06:00 window covers 28 intervals = 14 kWh."""

    @pytest.mark.asyncio
    async def test_flat_rate_cost(self, client, seeded_db):
        add_provider(seeded_db, "Flat", "2026-01-01", 0.07, 0.05)
        data = await (await client.get("/api/cost/daily")).json()
        assert len(data) == 2
        assert data[0]["total_kwh"] == 80.0
        assert data[0]["free_kwh"] == 0
        assert data[0]["daily_cost"] == pytest.approx(80 * 0.12, abs=0.01)

    @pytest.mark.asyncio
    async def test_free_nights_cost(self, client, seeded_db):
        add_provider(seeded_db, "Night", "2026-01-01", 0.06, 0.07, free_start=23, free_end=6)
        data = await (await client.get("/api/cost/daily")).json()
        assert data[0]["total_kwh"] == 80.0
        assert data[0]["free_kwh"] == 14.0
        # TDU on all 80 kWh, energy charge on the 66 daytime kWh only
        assert data[0]["daily_cost"] == pytest.approx(80 * 0.07 + 66 * 0.06, abs=0.01)

    @pytest.mark.asyncio
    async def test_same_day_free_window(self, client, seeded_db):
        add_provider(seeded_db, "Midday", "2026-01-01", 0.06, 0.07, free_start=10, free_end=18)
        data = await (await client.get("/api/cost/daily")).json()
        assert data[0]["free_kwh"] == 48.0
        assert data[0]["daily_cost"] == pytest.approx(80 * 0.07 + 32 * 0.06, abs=0.01)

    @pytest.mark.asyncio
    async def test_provider_switch_uses_each_contract(self, client, seeded_db):
        add_provider(seeded_db, "Flat", "2026-01-01", 0.07, 0.05, end="2026-03-04")
        add_provider(seeded_db, "Night", "2026-03-05", 0.06, 0.07, free_start=23, free_end=6)
        data = await (await client.get("/api/cost/daily")).json()
        assert [d["provider_name"] for d in data] == ["Flat", "Night"]
        assert data[0]["daily_cost"] == pytest.approx(9.60, abs=0.01)
        assert data[1]["daily_cost"] == pytest.approx(9.56, abs=0.01)

        summary = await (await client.get("/api/cost/summary")).json()
        assert summary["total_cost"] == pytest.approx(19.16, abs=0.01)
        assert summary["current_provider"] == "Night"

    @pytest.mark.asyncio
    async def test_cost_split_without_fixed_charges(self, client, seeded_db):
        add_provider(seeded_db, "Night", "2026-01-01", 0.06, 0.07, free_start=23, free_end=6)
        data = await (await client.get("/api/cost/daily")).json()
        assert data[0]["energy_cost"] == pytest.approx(66 * 0.06, abs=0.01)
        assert data[0]["tdu_cost"] == pytest.approx(80 * 0.07, abs=0.01)
        assert data[0]["daily_cost"] == pytest.approx(9.56, abs=0.01)

    @pytest.mark.asyncio
    async def test_fixed_charges_prorated_by_month_length(self, client, seeded_db):
        # March has 31 days: 9.30/31 = 0.30 and 3.10/31 = 0.10 per day
        add_provider(seeded_db, "Night", "2026-01-01", 0.06, 0.07, free_start=23, free_end=6,
                     base_charge=9.30, tdu_fixed=3.10)
        data = await (await client.get("/api/cost/daily")).json()
        assert data[0]["energy_cost"] == pytest.approx(66 * 0.06 + 0.30, abs=0.01)
        assert data[0]["tdu_cost"] == pytest.approx(80 * 0.07 + 0.10, abs=0.01)
        assert data[0]["daily_cost"] == pytest.approx(9.96, abs=0.01)

        summary = await (await client.get("/api/cost/summary")).json()
        assert summary["energy_cost"] == pytest.approx(2 * 4.26, abs=0.01)
        assert summary["tdu_cost"] == pytest.approx(2 * 5.70, abs=0.01)
        assert summary["total_cost"] == pytest.approx(19.92, abs=0.01)

    @pytest.mark.asyncio
    async def test_cost_is_null_without_provider(self, client):
        data = await (await client.get("/api/cost/daily")).json()
        assert data[0]["daily_cost"] is None
        summary = await (await client.get("/api/cost/summary")).json()
        assert summary["total_cost"] == 0
