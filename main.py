"""
EWS Risk Service — USGS-backed, drop-in replacement for EWSStub.

Two parts:
    - GET /api/v1/risk/point: a score for any point, from the USGS on request.
      Described below.
    - GET /api/v1/events, /api/v1/summary/hourly and /api/v1/summary/daily: the
      earthquakes around one fixed area, collected in the background every
      5 minutes. See collector.py.

The original EWSStub returned deterministic hash-based scores. This version
sources real earthquake data from the USGS FDSN Web Service
(`https://earthquake.usgs.gov/fdsnws/event/1/`) and derives a risk score from
the recent seismicity around the queried point. The contract is identical to
EWSStub so the RiskAndHazardML inference client needs no changes.

Contract (mirrors `inference-contracts/output-schema.md`):
    GET /api/v1/risk/point?lat=<float>&lon=<float>
    -> 200 { "data": {
            "composite": float in [0, 1],
            "confidence": float in [0, 1],
            "exposure": float in [0, 1],
            "vulnerability": float in [0, 1],
            "kecamatan_code": str | null,
            "assessed_at": iso8601,
            "notes": list[str]
        } }

Scoring (intentionally simple; this docstring is the reference):
    - Pull the 200 largest M>=2.5 earthquakes within 300 km of the point,
      from 00:00 UTC 30 days ago (so a 30-31 day window). USGS FDSN keeps
      this fast and free.
    - The USGS catalogue does not reach M2.5 everywhere: around West Sumatra
      its smallest of 54 events in the 12 months to December 2026 is M4.0.
      "No events" there means none of about M4 or more.
    - composite = clamp(0.6 * mag_factor + 0.4 * proximity_factor, 0, 1)
        mag_factor      = min(1, max_magnitude / 8.0)
        proximity_factor = min(1, 1 / (1 + min_distance_km / 50))
      The largest and the nearest event need not be the same one, the distance
      is to the epicentre and depth is not used. The weights were chosen by
      hand: this is an indicator of recent activity, not a probability.
    - exposure = clamp(event_count / 30, 0, 1). The name is from the contract;
      it says nothing about people or buildings.
    - vulnerability = 0.5 (placeholder; can be replaced with BNPB InaRisk data
      later when the proper layer id is identified)
    - confidence = 0.4 if no events, else min(1, 0.3 + 0.07 * event_count),
      which reaches 1.0 at 10 events. One event gives 0.37, slightly below
      the no-event value.
    - kecamatan_code: null. This service has no boundary layer and does not
      make a code up.

Upstream handling:
    - USGS results are cached per point for 60 s (bounded at 1024 points).
    - Timeouts, network errors and 5xx are retried once within a 12 s budget.
    - Any failed or malformed USGS response returns 502, never a zero score.
"""
from __future__ import annotations

import logging
import math
import sqlite3
import threading
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Query

from collector import Collector, Settings, Snapshot, buckets, iso


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncIterator[None]:
    collector.start()
    yield
    collector.stop()


app = FastAPI(title="EWS Risk (USGS)", version="0.3.0-usgs", lifespan=_lifespan)
log = logging.getLogger("ews_usgs")

USGS_BASE = "https://earthquake.usgs.gov/fdsnws/event/1/query"
WINDOW_DAYS = 30
RADIUS_KM = 300.0
MIN_MAGNITUDE = 2.5
QUERY_LIMIT = 200
HTTP_TIMEOUT_S = 8.0
# The gateway waits 15 s for this service (Ews:TimeoutSeconds), so all USGS
# attempts plus backoff must fit in this budget.
HTTP_BUDGET_S = 12.0
HTTP_ATTEMPTS = 2
RETRY_BACKOFF_S = 1.0
# 429 is deliberately not retried: USGS is asking clients to slow down.
RETRY_STATUS = frozenset({500, 502, 503, 504})
# Identical points are answered from memory for this long, so a dashboard that
# polls one point does not turn into one USGS query per request.
CACHE_TTL_S = 60.0
CACHE_MAX_ENTRIES = 1024

_started_at = time.time()
# One pooled client per process instead of a new TLS connection per request.
_client = httpx.Client(
    timeout=HTTP_TIMEOUT_S,
    headers={"User-Agent": f"AI-MINT-EWSUsgs/{app.version}"},
)
_cache: dict[tuple[float, float], tuple[float, list[dict]]] = {}
_cache_lock = threading.Lock()


def _cache_get(key: tuple[float, float]) -> Optional[list[dict]]:  # noqa: UP045 - Qodana's default Python level rejects X | None
    with _cache_lock:
        hit = _cache.get(key)
    if hit is None or time.monotonic() - hit[0] >= CACHE_TTL_S:
        return None
    return hit[1]


def _cache_put(key: tuple[float, float], events: list[dict]) -> None:
    now = time.monotonic()
    with _cache_lock:
        _cache.pop(key, None)
        if len(_cache) >= CACHE_MAX_ENTRIES:
            # Expired entries first, then the oldest, so a caller cycling
            # through distinct points cannot grow memory without bound.
            expired = [k for k, (t, _) in _cache.items() if now - t >= CACHE_TTL_S]
            for k in expired:
                del _cache[k]
            while len(_cache) >= CACHE_MAX_ENTRIES:
                del _cache[next(iter(_cache))]
        _cache[key] = (now, events)


def _score(events: list[dict], lat: float, lon: float) -> dict:
    if not events:
        return {
            "composite": 0.0,
            "confidence": 0.4,
            "exposure": 0.0,
            "vulnerability": 0.5,
            "kecamatan_code": None,
            "assessed_at": datetime.now(UTC).isoformat(),
            "notes": [
                (
                    f"no recent M>={MIN_MAGNITUDE} earthquakes within "
                    f"{RADIUS_KM:.0f} km / {WINDOW_DAYS} days"
                ),
                f"lat={lat:.4f} lon={lon:.4f}",
            ],
        }

    max_mag = float(max(e["magnitude"] for e in events))
    min_dist = float(min(e["distance_km"] for e in events))

    mag_factor = min(1.0, max_mag / 8.0)
    proximity_factor = 1.0 / (1.0 + min_dist / 50.0)
    composite = max(0.0, min(1.0, 0.6 * mag_factor + 0.4 * proximity_factor))

    exposure = min(1.0, len(events) / 30.0)

    # Confidence: scale with sample size; fully confident from 10 events.
    confidence = min(1.0, 0.3 + 0.07 * len(events))

    notes = [
        (
            f"USGS FDSN: {len(events)} events, max M{max_mag:.1f}, "
            f"nearest {min_dist:.0f} km"
        ),
        f"lat={lat:.4f} lon={lon:.4f}",
    ]
    if len(events) >= QUERY_LIMIT:
        # USGS returns the largest events first, so in a dense sequence the
        # nearest small event can fall outside the page.
        notes.append(
            f"USGS query limit of {QUERY_LIMIT} events reached; "
            "nearest distance may be overstated"
        )

    return {
        "composite": round(composite, 6),
        "confidence": round(confidence, 4),
        "exposure": round(exposure, 4),
        "vulnerability": 0.5,
        "kecamatan_code": None,
        "assessed_at": datetime.now(UTC).isoformat(),
        "notes": notes,
    }


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _get_usgs_json(params: dict[str, str | int | float]) -> object:
    """GET the FDSN query; one retry with backoff on timeouts, network errors
    and 5xx, as long as a useful attempt still fits in HTTP_BUDGET_S."""
    deadline = time.monotonic() + HTTP_BUDGET_S
    attempt = 1
    while True:
        try:
            r = _client.get(
                USGS_BASE,
                params=params,
                timeout=min(HTTP_TIMEOUT_S, deadline - time.monotonic()),
            )
            r.raise_for_status()
            return r.json()
        except (httpx.TransportError, httpx.HTTPStatusError) as e:
            transient = isinstance(e, httpx.TransportError) or (
                e.response.status_code in RETRY_STATUS
            )
            backoff = RETRY_BACKOFF_S * attempt
            if (
                not transient
                or attempt >= HTTP_ATTEMPTS
                or deadline - time.monotonic() < backoff + 2.0
            ):
                raise
            log.warning("USGS attempt %d failed (%r), retrying", attempt, e)
            time.sleep(backoff)
            attempt += 1


def _fetch_usgs(lat: float, lon: float) -> list[dict]:
    """Returns list of {magnitude, distance_km, place, time} dicts.

    Results are cached per point (rounded to 4 decimals, ~11 m) for
    CACHE_TTL_S; errors are not cached.
    """
    key = (round(lat, 4), round(lon, 4))
    cached = _cache_get(key)
    if cached is not None:
        return cached
    start = (datetime.now(UTC) - timedelta(days=WINDOW_DAYS)).strftime("%Y-%m-%d")
    params: dict[str, str | int | float] = {
        "format": "geojson",
        "starttime": start,
        "latitude": lat,
        "longitude": lon,
        "maxradiuskm": RADIUS_KM,
        "minmagnitude": MIN_MAGNITUDE,
        "limit": QUERY_LIMIT,
        "orderby": "magnitude",
    }
    try:
        payload = _get_usgs_json(params)
    except httpx.HTTPStatusError as e:
        # The gateway forwards our error body verbatim, so keep the upstream
        # URL and exception text in our log rather than in the response.
        log.warning("USGS returned HTTP %s", e.response.status_code)
        raise HTTPException(
            status_code=502,
            detail=f"USGS upstream error: HTTP {e.response.status_code}",
        ) from e
    except (httpx.HTTPError, ValueError) as e:
        log.warning("USGS request failed: %r", e)
        raise HTTPException(
            status_code=502, detail=f"USGS upstream error: {type(e).__name__}"
        ) from e

    # A body without a "features" list is not "no earthquakes": scoring it as
    # an empty list would publish a false all-clear (composite 0.0).
    features = payload.get("features") if isinstance(payload, dict) else None
    if not isinstance(features, list):
        log.warning("USGS response is not a GeoJSON FeatureCollection")
        raise HTTPException(
            status_code=502, detail="USGS upstream error: malformed GeoJSON"
        )
    out: list[dict] = []
    for f in features:
        try:
            mag = float(f["properties"]["mag"])
            # GeoJSON order is [lon, lat, depth_km]; depth is not scored.
            coords = f["geometry"]["coordinates"]
            lon_eq, lat_eq = float(coords[0]), float(coords[1])
        except (KeyError, IndexError, ValueError, TypeError):
            continue
        if not all(math.isfinite(v) for v in (mag, lat_eq, lon_eq)):
            continue
        out.append({
            "magnitude": mag,
            "distance_km": _haversine_km(lat, lon, lat_eq, lon_eq),
            "place": f["properties"].get("place", ""),
            "time": f["properties"].get("time"),
        })
    _cache_put(key, out)
    return out


@app.get("/api/v1/risk/point")
def risk_point(
    lat: float = Query(..., ge=-90, le=90),
    lon: float = Query(..., ge=-180, le=180),
) -> dict:
    if math.isnan(lat) or math.isnan(lon) or math.isinf(lat) or math.isinf(lon):
        raise HTTPException(status_code=400, detail="lat/lon must be finite")
    events = _fetch_usgs(lat, lon)
    return {"data": _score(events, lat, lon)}


collector = Collector(Settings.from_env(RADIUS_KM, MIN_MAGNITUDE), _client, USGS_BASE, _haversine_km)


def _snapshot() -> Snapshot:
    """The collected events; 503 while there is nothing to answer from.

    An empty list would read as "no earthquakes", so it is only given when the
    USGS said so.
    """
    try:
        snapshot = collector.snapshot()
    except sqlite3.Error as e:
        log.error("cannot read the event store: %r", e)
        raise HTTPException(status_code=503, detail="earthquake store unavailable") from e
    if snapshot.updated_at is None:
        raise HTTPException(status_code=503, detail="no earthquake data collected yet")
    return snapshot


def _answer(snapshot: Snapshot, **content: object) -> dict:
    s = collector.settings
    return {
        "updated_at": iso(snapshot.updated_at) if snapshot.updated_at else None,
        "source_ok": snapshot.source_ok,
        "source": "USGS FDSN event service",
        "area": {
            "lat": s.lat,
            "lon": s.lon,
            "radius_km": s.radius_km,
            "min_magnitude": s.min_magnitude,
        },
        **content,
    }


@app.get("/api/v1/events")
def list_events(hours: int = Query(720, ge=24, le=720)) -> dict:
    """Collected earthquakes of the last hours, newest first."""
    snapshot = _snapshot()
    since_ms = (collector.now() - timedelta(hours=hours)).timestamp() * 1000
    events = [
        {k: v for k, v in e.items() if k != "time_ms"}
        for e in snapshot.events
        if e["time_ms"] >= since_ms
    ]
    return _answer(snapshot, window_hours=hours, count=len(events), events=events)


@app.get("/api/v1/summary/hourly")
def hourly_summary(hours: int = Query(24, ge=1, le=720)) -> dict:
    """One entry per UTC hour, oldest first; the last one is the current hour."""
    snapshot = _snapshot()
    end = collector.now().replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    edges = [end - timedelta(hours=h) for h in range(hours, -1, -1)]
    return _answer(snapshot, hours=buckets(snapshot, edges))


@app.get("/api/v1/summary/daily")
def daily_summary(days: int = Query(30, ge=1, le=30)) -> dict:
    """One entry per UTC day, oldest first; the last one is today."""
    snapshot = _snapshot()
    end = collector.now().replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
    edges = [end - timedelta(days=d) for d in range(days, -1, -1)]
    items = [{"day": b["start"][:10], **b} for b in buckets(snapshot, edges)]
    return _answer(snapshot, days=items)


def _collector_state() -> dict:
    state: dict[str, object] = {"enabled": collector.settings.enabled}
    try:
        snapshot = collector.snapshot()
    except sqlite3.Error:
        return {**state, "source_ok": False, "updated_at": None, "error": "store unavailable"}
    return {
        **state,
        "source_ok": snapshot.source_ok,
        "updated_at": iso(snapshot.updated_at) if snapshot.updated_at else None,
        "error": snapshot.error,
    }


@app.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": "ews-usgs",
        "version": app.version,
        "uptime_seconds": int(time.time() - _started_at),
        "collector": _collector_state(),
    }
