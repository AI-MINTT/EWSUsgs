"""Background collection, the event list and the summaries."""

import time

import httpx
import pytest
from conftest import LAT, LON, NOW, feature
from fastapi.testclient import TestClient

import main
from collector import Settings

client = TestClient(main.app)  # without "with": the background thread stays off


def get(path, status=200):
    r = client.get(path)
    assert r.status_code == status, r.text
    return r.json()


# --- requests to the USGS -------------------------------------------------
def test_asks_for_the_area_and_the_whole_window(collector, usgs):
    collector.refresh()
    q = dict(usgs.requests[0].url.params)
    assert usgs.requests[0].url.host == "earthquake.usgs.gov"
    assert (float(q["latitude"]), float(q["longitude"])) == (LAT, LON)
    assert (float(q["maxradiuskm"]), float(q["minmagnitude"])) == (300, 2.5)
    assert q["starttime"] == "2026-12-15T08:00:00"  # 31 days before
    assert q["eventtype"] == "earthquake"


def test_one_request_per_interval_also_after_a_restart(collector, make_collector, usgs, clock):
    assert collector.refresh() == 300
    clock.now += 100
    assert collector.refresh() == 200
    assert make_collector().refresh() == 200  # a second process on the same file
    assert len(usgs.requests) == 1
    clock.now += 200
    assert make_collector().refresh() == 300
    assert len(usgs.requests) == 2


@pytest.mark.parametrize("reply", [httpx.Response(429), httpx.Response(503), httpx.ReadTimeout("slow")])
def test_failures_wait_longer_each_time_up_to_an_hour(collector, usgs, clock, reply):
    usgs.reply = reply
    waits = []
    for _ in range(6):
        waits.append(collector.refresh())
        clock.now += waits[-1]
    assert waits == [600, 1200, 2400, 3600, 3600, 3600]
    assert len(usgs.requests) == 6
    usgs.reply = None
    assert collector.refresh() == 300  # back to normal


def test_retry_after_is_respected(collector, usgs, clock):
    usgs.reply = httpx.Response(429, headers={"Retry-After": "7200"})
    assert collector.refresh() == 7200
    clock.now += 7199
    assert collector.refresh() == 1
    assert len(usgs.requests) == 1
    clock.now += 1
    usgs.reply = httpx.Response(503, headers={"Retry-After": "Fri, 15 Jan 2027 20:00:00 GMT"})
    assert collector.refresh() == pytest.approx(10 * 3600)


def test_a_clock_set_back_does_not_stop_the_collection(collector, usgs, clock):
    collector.refresh()
    clock.now -= 400 * 86400
    assert collector.refresh() <= 86400


# --- the store ------------------------------------------------------------
def test_corrected_and_withdrawn_events_are_replaced(collector, usgs, clock):
    usgs.features = [feature("a", 5.0), feature("b", 4.5, hours_ago=5)]
    collector.refresh()
    usgs.features = [feature("a", 5.3)]
    clock.now += 300
    collector.refresh()
    events = get("/api/v1/events")["events"]
    assert [(e["id"], e["magnitude"]) for e in events] == [("a", 5.3)]


def test_events_survive_a_restart_and_a_failing_source(collector, make_collector, usgs, clock, monkeypatch):
    usgs.features = [feature("a", 5.0)]
    collector.refresh()
    usgs.reply = httpx.Response(503)
    clock.now += 300
    again = make_collector()
    again.refresh()
    monkeypatch.setattr(main, "collector", again)
    body = get("/api/v1/events")
    assert [e["id"] for e in body["events"]] == ["a"]
    assert body["source_ok"] is False
    assert body["updated_at"] == "2027-01-15T08:00:00Z"  # of the last good answer


def test_another_area_does_not_show_the_old_events(collector, make_collector, usgs, monkeypatch):
    usgs.features = [feature("a")]
    collector.refresh()
    moved = make_collector(lat=5.0)
    monkeypatch.setattr(main, "collector", moved)
    get("/api/v1/events", 503)
    usgs.features = []
    moved.refresh()
    assert get("/api/v1/events")["events"] == []


# --- GET /api/v1/events ---------------------------------------------------
def test_event_list(collector, usgs):
    usgs.features = [
        feature("old", 4.4, hours_ago=48, lat=LAT + 0.9, depth=None),
        feature("new", 5.0, hours_ago=2),
    ]
    collector.refresh()
    body = get("/api/v1/events?hours=720")
    assert body["source_ok"] is True and body["updated_at"] == "2027-01-15T08:00:00Z"
    assert body["area"] == {"lat": LAT, "lon": LON, "radius_km": 300.0, "min_magnitude": 2.5}
    assert body["count"] == 2
    assert body["events"][0] == {
        "id": "new", "time": "2027-01-15T06:00:00Z", "magnitude": 5.0, "magnitude_type": "mb",
        "depth_km": 30.0, "distance_km": 0.0, "latitude": LAT, "longitude": LON,
        "place": "somewhere",
    }
    assert body["events"][1]["depth_km"] is None
    assert body["events"][1]["distance_km"] == pytest.approx(100.1)
    assert [e["id"] for e in get("/api/v1/events?hours=24")["events"]] == ["new"]
    get("/api/v1/events?hours=23", 422)
    get("/api/v1/events?hours=721", 422)


@pytest.mark.parametrize("path", ["/api/v1/events", "/api/v1/summary/hourly", "/api/v1/summary/daily"])
def test_nothing_collected_yet_is_not_an_empty_list(collector, usgs, path):
    get(path, 503)
    usgs.reply = httpx.Response(200, json={"error": "x"})
    collector.refresh()
    get(path, 503)


def test_no_earthquakes_is_an_answer_when_the_source_said_so(collector, usgs):
    collector.refresh()
    body = get("/api/v1/events")
    assert body["events"] == [] and body["source_ok"] is True


def test_a_service_that_stopped_collecting_says_so(collector, usgs, clock):
    collector.refresh()
    clock.now += 901
    assert get("/api/v1/events")["source_ok"] is False


def test_unreadable_answers_do_not_wipe_the_store(collector, usgs, clock):
    usgs.features = [feature("a")]
    collector.refresh()
    clock.now += 300
    usgs.features = [{"id": "x"}]  # nothing readable in it
    collector.refresh()
    body = get("/api/v1/events")
    assert body["count"] == 1 and body["source_ok"] is False


# --- summaries ------------------------------------------------------------
def test_hourly_summary(collector, usgs, clock):
    clock.now = NOW + 1800  # 08:30
    usgs.features = [
        feature("a", 5.0, hours_ago=0.5, lat=LAT + 0.9),  # 07:30
        feature("b", 4.2, hours_ago=1.0),  # 07:00, belongs to the hour that begins
        feature("c", 4.6, hours_ago=-0.25),  # 08:15
    ]
    collector.refresh()
    hours = get("/api/v1/summary/hourly?hours=3")["hours"]
    assert hours == [
        {"start": "2027-01-15T06:00:00Z", "end": "2027-01-15T07:00:00Z", "count": 0,
         "max_magnitude": None, "nearest_km": None, "complete": True},
        {"start": "2027-01-15T07:00:00Z", "end": "2027-01-15T08:00:00Z", "count": 2,
         "max_magnitude": 5.0, "nearest_km": 0.0, "complete": True},
        {"start": "2027-01-15T08:00:00Z", "end": "2027-01-15T09:00:00Z", "count": 1,
         "max_magnitude": 4.6, "nearest_km": 0.0, "complete": False},
    ]
    assert len(get("/api/v1/summary/hourly?hours=720")["hours"]) == 720


def test_hours_after_the_last_good_answer_are_unknown_not_zero(collector, usgs, clock):
    collector.refresh()  # 08:00
    usgs.reply = httpx.Response(503)
    clock.now += 2.5 * 3600
    collector.refresh()
    body = get("/api/v1/summary/hourly?hours=4")
    assert body["source_ok"] is False
    assert [(h["count"], h["complete"]) for h in body["hours"]] == [
        (0, True), (None, False), (None, False), (None, False)
    ]


def test_daily_summary(collector, usgs):
    usgs.features = [
        feature("a", 5.0, hours_ago=8.5),  # 14 Jan 23:30
        feature("b", 4.1, hours_ago=8.0),  # 15 Jan 00:00
        feature("c", 4.3, hours_ago=1.0),
    ]
    collector.refresh()
    days = get("/api/v1/summary/daily?days=2")["days"]
    assert [(d["day"], d["count"], d["max_magnitude"], d["complete"]) for d in days] == [
        ("2027-01-14", 1, 5.0, True), ("2027-01-15", 2, 4.3, False)
    ]
    month = get("/api/v1/summary/daily")["days"]
    assert len(month) == 30 and sum(d["count"] for d in month) == 3
    get("/api/v1/summary/daily?days=31", 422)


# --- service --------------------------------------------------------------
def test_health_reports_the_collector(collector, usgs):
    body = get("/health")
    assert body["status"] == "ok" and body["service"] == "ews-usgs"
    assert body["collector"] == {
        "enabled": True, "source_ok": False, "updated_at": None, "error": None
    }
    usgs.reply = httpx.Response(429)
    collector.refresh()
    assert get("/health")["collector"]["error"] == "HTTP 429"


def test_a_broken_store_does_not_break_the_service(collector, usgs):
    collector.settings.db_path.parent.mkdir()
    collector.settings.db_path.write_text("this is not a database, " * 100)
    get("/api/v1/events", 503)
    assert get("/health")["collector"]["error"] == "store unavailable"
    assert client.get(f"/api/v1/risk/point?lat={LAT}&lon={LON}").status_code == 200


def test_the_service_collects_by_itself(collector, usgs):
    usgs.features = [feature("a")]
    with TestClient(main.app) as running:
        for _ in range(100):
            r = running.get("/api/v1/events")
            if r.status_code == 200:
                break
            time.sleep(0.05)
        assert r.json()["count"] == 1
    assert collector._thread is None  # stopped with the service


def test_collection_can_be_switched_off(make_collector, monkeypatch, usgs):
    off = make_collector(enabled=False)
    monkeypatch.setattr(main, "collector", off)
    with TestClient(main.app):
        assert off._thread is None
    assert usgs.requests == []


def test_settings_from_the_environment(monkeypatch, tmp_path):
    for name in ("EWS_AOI_LAT", "EWS_AOI_LON", "EWS_REFRESH_SECONDS", "EWS_REFRESH_ENABLED", "EWS_DB_PATH"):
        monkeypatch.delenv(name, raising=False)
    s = Settings.from_env(300.0, 2.5)
    assert (s.lat, s.lon, s.interval_s, s.enabled) == (LAT, LON, 300.0, True)
    assert s.db_path.parent.name == "var"
    monkeypatch.setenv("EWS_AOI_LAT", "5.1")
    monkeypatch.setenv("EWS_REFRESH_ENABLED", "false")
    monkeypatch.setenv("EWS_DB_PATH", str(tmp_path / "x.sqlite3"))
    s = Settings.from_env(300.0, 2.5)
    assert (s.lat, s.enabled, s.db_path) == (5.1, False, tmp_path / "x.sqlite3")
    for name, bad in (("EWS_REFRESH_SECONDS", "5"), ("EWS_AOI_LON", "nan"), ("EWS_AOI_LAT", "95")):
        monkeypatch.setenv(name, bad)
        with pytest.raises(ValueError, match=name):
            Settings.from_env(300.0, 2.5)
        monkeypatch.delenv(name)
