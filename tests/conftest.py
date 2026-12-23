"""A fake USGS: no test uses the network."""

import sys
from pathlib import Path

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import main
from collector import Collector, Settings

NOW = 1_800_000_000.0  # 2027-01-15T08:00:00Z
LAT, LON = -0.62, 100.345


def feature(event_id="a", mag=5.0, hours_ago=1.0, lat=LAT, lon=LON, depth=30.0, **props):
    """One earthquake as the USGS writes it, before NOW."""
    return {
        "type": "Feature",
        "id": event_id,
        "properties": {
            "mag": mag,
            "magType": "mb",
            "place": "somewhere",
            "time": int((NOW - hours_ago * 3600) * 1000),
            **props,
        },
        "geometry": {"type": "Point", "coordinates": [lon, lat, depth]},
    }


class FakeUsgs:
    """Answers with `reply`; keeps every request."""

    def __init__(self):
        self.requests = []
        self.features = []
        self.reply = None  # overrides the features: a Response or an exception

    def __call__(self, request):
        self.requests.append(request)
        if isinstance(self.reply, Exception):
            raise self.reply
        if self.reply is not None:
            return self.reply
        return httpx.Response(200, json={"type": "FeatureCollection", "features": self.features})


class Clock:
    def __init__(self):
        self.now = NOW

    def __call__(self):
        return self.now


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def usgs(monkeypatch):
    fake = FakeUsgs()
    client = httpx.Client(transport=httpx.MockTransport(fake))
    monkeypatch.setattr(main, "_client", client)
    monkeypatch.setattr(main, "RETRY_BACKOFF_S", 0.0)
    main._cache.clear()
    yield fake
    client.close()


@pytest.fixture
def make_collector(usgs, clock, tmp_path):
    def make(**settings):
        settings = {"db_path": tmp_path / "var" / "events.sqlite3", **settings}
        return Collector(
            Settings(**settings), main._client, main.USGS_BASE, main._haversine_km, clock
        )

    return make


@pytest.fixture
def collector(make_collector, monkeypatch):
    c = make_collector()
    monkeypatch.setattr(main, "collector", c)
    return c
