"""GET /api/v1/risk/point: the contract other services read."""

import httpx
import pytest
from conftest import LAT, LON, feature
from fastapi.testclient import TestClient

import main

URL = f"/api/v1/risk/point?lat={LAT}&lon={LON}"
client = TestClient(main.app)


def test_score_of_known_events(usgs):
    usgs.features = [
        feature("a", 6.0, lat=LAT + 0.9),  # 100.08 km
        feature("b", 4.0, lat=LAT + 0.45),  # 50.04 km
    ]
    r = client.get(URL)
    assert r.status_code == 200
    data = r.json()["data"]
    assert data.pop("assessed_at").endswith("+00:00")
    # Same keys in the same order as before, checked with the formula by hand:
    # 0.6 * 6/8 + 0.4 / (1 + 50.0377/50) = 0.649925
    assert list(data.items()) == [
        ("composite", pytest.approx(0.649925, abs=1e-6)),
        ("confidence", 0.44),
        ("exposure", 0.0667),
        ("vulnerability", 0.5),
        ("kecamatan_code", None),
        ("notes", ["USGS FDSN: 2 events, max M6.0, nearest 50 km", "lat=-0.6200 lon=100.3450"]),
    ]


def test_no_events_is_an_answer(usgs):
    data = client.get(URL).json()["data"]
    assert (data["composite"], data["confidence"], data["exposure"]) == (0.0, 0.4, 0.0)
    assert data["kecamatan_code"] is None
    assert data["notes"][0] == "no recent M>=2.5 earthquakes within 300 km / 30 days"


@pytest.mark.parametrize(
    "reply",
    [
        httpx.Response(429),
        httpx.Response(503),
        httpx.Response(200, text="not json"),
        httpx.Response(200, json={"type": "FeatureCollection"}),
        httpx.Response(200, json=[]),
        httpx.ConnectTimeout("slow"),
    ],
)
def test_a_failed_source_is_never_a_zero_score(usgs, reply):
    usgs.reply = reply
    r = client.get(URL)
    assert r.status_code == 502
    assert "data" not in r.json()
    assert r.json()["detail"].startswith("USGS upstream error")


def test_retries_once_but_not_after_429(usgs):
    usgs.reply = httpx.Response(503)
    client.get(URL)
    assert len(usgs.requests) == 2
    usgs.requests.clear()
    usgs.reply = httpx.Response(429)
    client.get(URL)
    assert len(usgs.requests) == 1


def test_a_point_is_cached_and_errors_are_not(usgs):
    usgs.reply = httpx.Response(429)
    client.get(URL)
    usgs.reply = None
    assert client.get(URL).status_code == 200
    assert client.get(URL).status_code == 200
    assert len(usgs.requests) == 2


def test_unreadable_events_are_skipped(usgs):
    usgs.features = [
        feature("a", 5.0),
        feature("b", None),
        {"id": "c"},
        feature("d", 9.0, lat="x"),
    ]
    assert client.get(URL).json()["data"]["notes"][0].startswith("USGS FDSN: 1 events, max M5.0")


@pytest.mark.parametrize("query", ["", "?lat=1", "?lat=91&lon=0", "?lat=0&lon=181", "?lat=nan&lon=0"])
def test_bad_points_are_refused(usgs, query):
    assert client.get("/api/v1/risk/point" + query).status_code in (400, 422)
    assert usgs.requests == []
