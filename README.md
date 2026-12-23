# EWSUsgs

Small FastAPI service with the recent earthquakes around an area, from the public
[USGS earthquake catalogue](https://earthquake.usgs.gov/fdsnws/event/1/). It

- gives a simple activity score for any point, asked from the USGS on request, and
- collects the earthquakes within 300 km of DAS Batang Anai (West Sumatra) every
  5 minutes by itself, and answers lists and hourly/daily counts from its own store.

No account or key is needed.

## Run

```bash
pip install -r requirements.txt
uvicorn main:app --port 8006
```

Python 3.11 or newer. `.env.example` lists the settings; all have defaults. The service has
no login: expose it to the gateway only.

## Endpoints

### `GET /api/v1/risk/point?lat=<float>&lon=<float>`

```json
{"data": {"composite": 0.580721, "confidence": 0.44, "exposure": 0.0667, "vulnerability": 0.5,
          "kecamatan_code": null, "assessed_at": "2026-12-23T02:35:28.124296+00:00",
          "notes": ["USGS FDSN: 2 events, max M5.0, nearest 47 km", "lat=-0.6200 lon=100.3450"]}}
```

| Field | Meaning |
|---|---|
| `composite` | `0.6 * min(1, max_magnitude / 8) + 0.4 / (1 + nearest_km / 50)`; 0 without events |
| `confidence` | `min(1, 0.3 + 0.07 * events)`; 0.4 without events |
| `exposure` | `min(1, events / 30)`: a count of earthquakes, not of people or buildings |
| `vulnerability` | always 0.5, a placeholder |
| `kecamatan_code` | always null: the service has no boundary data |

Based on the 200 largest earthquakes of M 2.5 or more within 300 km in the last 30 days.
The weights were chosen by hand and not checked against damage. **The score describes recent
activity. It is not a forecast and not a probability of an earthquake.**

When the USGS does not answer, the response is 502, never a score of 0. The same point is
answered from memory for 60 seconds.

### `GET /api/v1/events?hours=24..720`

Collected earthquakes, newest first (default 720 hours).

```json
{"updated_at": "2026-12-23T02:35:22Z", "source_ok": true, "source": "USGS FDSN event service",
 "area": {"lat": -0.62, "lon": 100.345, "radius_km": 300.0, "min_magnitude": 2.5},
 "window_hours": 720, "count": 1,
 "events": [{"id": "us6000uf1n", "time": "2026-12-02T13:17:45Z", "magnitude": 5.0,
             "magnitude_type": "mww", "depth_km": 89.57, "distance_km": 47.2,
             "latitude": -0.6022, "longitude": 99.9207,
             "place": "22 km W of Pariaman, Indonesia"}]}
```

`distance_km` is from the centre of the area to the epicentre.

### `GET /api/v1/summary/hourly?hours=1..720` and `GET /api/v1/summary/daily?days=1..30`

The same head, with `hours` or `days` as a list, oldest first. Defaults: 24 hours, 30 days.
Hours and days are UTC; the last entry is the current one.

```json
{"day": "2026-12-02", "start": "2026-12-02T00:00:00Z", "end": "2026-12-03T00:00:00Z",
 "count": 1, "max_magnitude": 5.0, "nearest_km": 47.2, "complete": true}
```

(`day` only in the daily list.) `count` is **null** when nothing is known about that time, because
the USGS could not be reached. It is 0 only when the USGS reported none. `complete` is false when the
hour or day was not over at `updated_at`.

### `GET /health`

`status`, `service`, `version`, `uptime_seconds`, and `collector` with `enabled`, `source_ok`,
`updated_at` and `error`.

## How the collection works

- One request per interval for the last 31 days. The time of the next request is stored, so
  restarts and extra worker processes do not add requests.
- HTTP 429, 5xx and network errors double the wait, up to one hour. A `Retry-After` header is
  respected.
- `updated_at` is the last good answer. `source_ok` is false after a failed request, or when
  the last good answer is older than three intervals. Stored events stay available.
- Before the first good answer, `/events` and the summaries answer 503, not an empty list.
- Events that the USGS corrects or withdraws are corrected here within one interval.
- Older events stay in `var/events.sqlite3`. The file can be deleted; the last 31 days come back.

## Limits of the data

- Around West Sumatra the USGS lists hardly anything below M4: of 54 events within 300 km in the
  12 months to December 2026, the smallest was M4.0. No events means none of about that size.
- The USGS publishes an event some minutes after it happened, so the newest hour can still grow.
- This is not a tsunami or earthquake warning. Official warnings for Indonesia come from BMKG.

## Tests

```bash
pip install -r requirements-dev.txt
python -m pytest
```

They use a fake USGS and no network.
