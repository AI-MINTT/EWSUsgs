"""Automatic collection of the earthquakes around one area.

A background thread asks the USGS once per interval for every earthquake of the
last 30 days in the area and keeps the answer in a small SQLite file, so the
list and the hourly/daily summaries need no request to the USGS and survive a
restart.

Rules this module keeps:
    - One request per interval, also after a restart and with several worker
      processes: the time of the next request is stored in the database.
    - HTTP 429, 5xx and network errors double the wait up to MAX_BACKOFF_S; a
      Retry-After header is respected.
    - Every request covers the whole window, so events the USGS changed or
      withdrew are corrected, and a gap while the service was off is filled.
    - "Not known" is never written as zero: see Snapshot.
"""
from __future__ import annotations

import logging
import math
import os
import sqlite3
import threading
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from itertools import pairwise
from pathlib import Path

import httpx

log = logging.getLogger("ews_usgs.collector")

WINDOW_DAYS = 30
# One day more than the endpoints show, so the oldest hour is complete.
FETCH_DAYS = WINDOW_DAYS + 1
MIN_INTERVAL_S = 60.0
MAX_BACKOFF_S = 3600.0
MAX_RETRY_AFTER_S = 86400.0
# After this many intervals without a good answer the data count as old.
STALE_INTERVALS = 3
FETCH_LIMIT = 20000  # the most the USGS returns for one query


@dataclass(frozen=True)
class Settings:
    """Read from the environment; the defaults are DAS Batang Anai."""

    lat: float = -0.62
    lon: float = 100.345
    radius_km: float = 300.0
    min_magnitude: float = 2.5
    interval_s: float = 300.0
    enabled: bool = True
    db_path: Path = Path(__file__).resolve().parent / "var" / "events.sqlite3"

    @classmethod
    def from_env(cls, radius_km: float, min_magnitude: float) -> Settings:
        def number(name: str, default: float, low: float, high: float) -> float:
            text = os.getenv(name, "").strip()
            value = float(text) if text else default
            if not low <= value <= high:  # also refuses NaN
                raise ValueError(f"{name} must be between {low:g} and {high:g}")
            return value

        path = os.getenv("EWS_DB_PATH", "").strip()
        return cls(
            lat=number("EWS_AOI_LAT", cls.lat, -90, 90),
            lon=number("EWS_AOI_LON", cls.lon, -180, 180),
            radius_km=radius_km,
            min_magnitude=min_magnitude,
            interval_s=number("EWS_REFRESH_SECONDS", cls.interval_s, MIN_INTERVAL_S, 86400),
            enabled=os.getenv("EWS_REFRESH_ENABLED", "true").strip().lower() != "false",
            db_path=Path(path) if path else cls.db_path,
        )

    @property
    def area_key(self) -> str:
        return f"{self.lat:.4f},{self.lon:.4f},{self.radius_km:g},{self.min_magnitude:g}"


@dataclass(frozen=True)
class Snapshot:
    """What is known now.

    updated_at is the time of the last good answer. Up to then the list is
    complete; after it nothing is known, even when no event is stored.
    None means that there has never been a good answer for this area.
    """

    updated_at: datetime | None
    source_ok: bool
    error: str | None
    events: list[dict]


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_events(payload: object) -> list[dict]:
    """Events of a USGS GeoJSON answer; ValueError when it is not one.

    A body without a "features" list is an error, not "no earthquakes".
    """
    features = payload.get("features") if isinstance(payload, dict) else None
    if not isinstance(features, list):
        raise ValueError("malformed GeoJSON")
    events = []
    for f in features:
        try:
            props = f["properties"]
            coords = f["geometry"]["coordinates"]
            event = {
                "id": str(f["id"]),
                "time_ms": int(props["time"]),
                "magnitude": float(props["mag"]),
                "magnitude_type": props.get("magType"),
                "longitude": float(coords[0]),
                "latitude": float(coords[1]),
                "depth_km": None,
                "place": props.get("place") or "",
            }
            if len(coords) > 2 and coords[2] is not None and math.isfinite(float(coords[2])):
                event["depth_km"] = float(coords[2])
        except (KeyError, IndexError, TypeError, ValueError, OverflowError):
            continue
        if all(math.isfinite(event[k]) for k in ("magnitude", "longitude", "latitude")):
            events.append(event)
    if features and not events:
        raise ValueError("no readable event in the answer")
    return events


class Store:
    """The SQLite file. One short connection per call, safe across threads."""

    def __init__(self, path: Path):
        self.path = path

    def _connect(self) -> sqlite3.Connection:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        db.execute(
            "CREATE TABLE IF NOT EXISTS events (id TEXT PRIMARY KEY, time_ms INTEGER NOT NULL,"
            " magnitude REAL NOT NULL, magnitude_type TEXT, latitude REAL NOT NULL,"
            " longitude REAL NOT NULL, depth_km REAL, place TEXT NOT NULL)"
        )
        db.execute("CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT)")
        return db

    @staticmethod
    def _get(db: sqlite3.Connection, key: str) -> str | None:
        row = db.execute("SELECT value FROM state WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    @staticmethod
    def _set(db: sqlite3.Connection, **values: object) -> None:
        for key, value in values.items():
            db.execute(
                "INSERT INTO state VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, None if value is None else str(value)),
            )

    def claim(self, area_key: str, now: float, interval_s: float) -> float:
        """0 when the caller may ask the USGS now, else the seconds to wait.

        Claiming and moving the next time forward is one transaction: of
        several processes only one gets the turn. A changed area starts empty,
        because the stored events belong to another place.
        """
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                if self._get(db, "area") != area_key:
                    db.execute("DELETE FROM events")
                    db.execute("DELETE FROM state")
                    self._set(db, area=area_key)
                # A clock that was set back must not stop the collection.
                due = min(float(self._get(db, "next_at") or 0), now + MAX_RETRY_AFTER_S)
                if due <= now:
                    self._set(db, next_at=now + interval_s)
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise
        return max(0.0, due - now)

    def save(self, events: list[dict], since_ms: int, now: float) -> None:
        """Replace everything from since_ms on. Older events stay."""
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                db.execute("DELETE FROM events WHERE time_ms >= ?", (since_ms,))
                db.executemany(
                    "INSERT OR REPLACE INTO events VALUES (:id, :time_ms, :magnitude,"
                    " :magnitude_type, :latitude, :longitude, :depth_km, :place)",
                    events,
                )
                self._set(db, updated_at=now, failures=0, error=None)
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise

    def fail(self, error: str, now: float, interval_s: float, retry_after_s: float) -> float:
        """Remember the failure and push the next request back; the wait in seconds."""
        with closing(self._connect()) as db:
            failures = int(self._get(db, "failures") or 0) + 1
            wait = min(interval_s * 2 ** min(failures, 16), MAX_BACKOFF_S)
            wait = max(wait, interval_s, min(retry_after_s, MAX_RETRY_AFTER_S))
            self._set(db, failures=failures, error=error, next_at=now + wait)
        return wait

    def read(self, area_key: str) -> tuple[float | None, str | None, list[dict]]:
        """(time of the last good answer, last error, events), newest first."""
        with closing(self._connect()) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            if self._get(db, "area") != area_key:
                return None, None, []
            updated = self._get(db, "updated_at")
            error = self._get(db, "error")
            rows = [dict(r) for r in db.execute("SELECT * FROM events ORDER BY time_ms DESC, id")]
        return (float(updated) if updated else None), error, rows


def _retry_after(response: httpx.Response, now: float) -> float:
    """Seconds of a Retry-After header, given as a number or a date; else 0."""
    text = response.headers.get("Retry-After", "").strip()
    if not text:
        return 0.0
    try:
        seconds = float(text) if text.isdigit() else parsedate_to_datetime(text).timestamp() - now
        return max(0.0, seconds)
    except (ValueError, TypeError, OverflowError):
        return 0.0


class Collector:
    def __init__(
        self,
        settings: Settings,
        client: httpx.Client,
        url: str,
        distance_km: Callable[[float, float, float, float], float],
        clock: Callable[[], float] = time.time,
    ):
        self.settings = settings
        self.store = Store(settings.db_path)
        self._client = client
        self._url = url
        self._distance_km = distance_km
        self._clock = clock
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def now(self) -> datetime:
        return datetime.fromtimestamp(self._clock(), UTC)

    # --- collecting -------------------------------------------------------
    def refresh(self) -> float:
        """Ask the USGS if it is time to. Returns the seconds until the next try."""
        s = self.settings
        now = self._clock()
        wait = self.store.claim(s.area_key, now, s.interval_s)
        if wait > 0:
            return wait
        since = datetime.fromtimestamp(now, UTC) - timedelta(days=FETCH_DAYS)
        error, retry_after = "", 0.0
        try:
            response = self._client.get(
                self._url,
                params={
                    "format": "geojson",
                    "eventtype": "earthquake",
                    "starttime": since.strftime("%Y-%m-%dT%H:%M:%S"),
                    "latitude": s.lat,
                    "longitude": s.lon,
                    "maxradiuskm": s.radius_km,
                    "minmagnitude": s.min_magnitude,
                    "limit": FETCH_LIMIT,
                    "orderby": "time",
                },
            )
            response.raise_for_status()
            events = parse_events(response.json())
        except httpx.HTTPStatusError as e:
            error = f"HTTP {e.response.status_code}"
            retry_after = _retry_after(e.response, now)
        except httpx.HTTPError as e:
            error = type(e).__name__
        except ValueError:
            error = "malformed answer"
        else:
            # starttime has whole seconds, so events from that second on are in it.
            self.store.save(events, int(since.timestamp()) * 1000, now)
            log.info("USGS: %d earthquakes in the last %d days", len(events), FETCH_DAYS)
            return s.interval_s
        wait = self.store.fail(error, now, s.interval_s, retry_after)
        log.warning("USGS refresh failed (%s), next try in %.0f s", error, wait)
        return wait

    def _run(self) -> None:
        while not self._stop.is_set():
            # Deliberately broad: a full disk or a locked file must not end the
            # collection for as long as the service runs.
            # noinspection PyBroadException
            try:
                wait = self.refresh()
            except Exception:
                log.exception("refresh failed")
                wait = self.settings.interval_s
            self._stop.wait(max(1.0, wait))

    def start(self) -> None:
        if self.settings.enabled and self._thread is None:
            self._stop.clear()
            self._thread = threading.Thread(target=self._run, name="usgs-refresh", daemon=True)
            self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None

    # --- reading ----------------------------------------------------------
    def snapshot(self) -> Snapshot:
        s = self.settings
        updated, error, rows = self.store.read(s.area_key)
        if updated is None:
            return Snapshot(None, False, error, [])
        fresh = self._clock() - updated <= STALE_INTERVALS * s.interval_s
        events = [
            {
                "id": r["id"],
                "time": iso(datetime.fromtimestamp(r["time_ms"] / 1000, UTC)),
                "time_ms": r["time_ms"],
                "magnitude": r["magnitude"],
                "magnitude_type": r["magnitude_type"],
                "depth_km": r["depth_km"],
                "distance_km": round(
                    self._distance_km(s.lat, s.lon, r["latitude"], r["longitude"]), 1
                ),
                "latitude": r["latitude"],
                "longitude": r["longitude"],
                "place": r["place"],
            }
            for r in rows
        ]
        return Snapshot(datetime.fromtimestamp(updated, UTC), fresh and not error, error, events)


def buckets(snapshot: Snapshot, edges: list[datetime]) -> list[dict]:
    """Count, largest magnitude and nearest distance between neighbouring edges.

    Oldest first. A bucket that begins after the last good answer has count
    null, not 0. One that was only partly over by then has the count so far
    and complete = false.
    """
    known = snapshot.updated_at
    out = []
    for start, end in pairwise(edges):
        inside = [
            e for e in snapshot.events
            if start.timestamp() * 1000 <= e["time_ms"] < end.timestamp() * 1000
        ]
        unknown = known is None or start >= known
        out.append({
            "start": iso(start),
            "end": iso(end),
            "count": None if unknown else len(inside),
            "max_magnitude": max((e["magnitude"] for e in inside), default=None),
            "nearest_km": min((e["distance_km"] for e in inside), default=None),
            "complete": known is not None and end <= known,
        })
    return out
