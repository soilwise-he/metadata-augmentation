# SoilWise Spatial Extent – NLP module

HTTP service implementing section 5 of the *SoilWise Spatial Extent – Integration Spec v1.1*.
It finds place names in a record's title, abstract and keywords with a spaCy NER model, geocodes
each distinct place with Nominatim and returns one extent (`bbox` + optional GeoJSON `geometry`) per place.

Keywords give the model little context, so they are also matched against the European countries and
aliases in `gazetteer.py`. A whole keyword (or comma-separated part) must match, ignoring case; aliases
such as `Deutschland` and `Germany` count as one place. Regions are only found if the model tags them.

The module is stateless: it never touches the database; everything comes in the request.

## Run

```bash
uv sync
uv run uvicorn NER_extractor:app --port 8000
# or
docker build -t soilwise-nlp-extent . && docker run -p 8000:8000 soilwise-nlp-extent
```

Endpoints: `POST /v1/extract`, `GET /health`, `GET /version`. Tests: `uv run pytest tests`.

## Behaviour

| Case | Result |
|---|---|
| ≥1 place geocoded | `extracted`, one extent per distinct place (case-insensitive; names resolving to the same OSM object are merged), `place_name` as first written |
| No place recognised / none resolvable | `no_location` |
| Nominatim failing/timing out for every place, or internal error | `module_error` (retryable) |
| Malformed body, missing `title`, >50 records | HTTP 400 `{"error": "..."}` |

- **Confidence** is not sent (no calibrated score exists); the orchestrator then accepts the extents.
- **Geometry**: Polygon/MultiPolygon only, simplified (`SIMPLIFY_TOLERANCE`), 6 decimals; `bbox` always encloses it.
- **Time budget**: each record gets `RECORD_TIMEOUT` (9 s) in total; places not geocoded in time are listed in `message`.
- **Caching/rate limiting**: in-memory cache, one Nominatim request per `NOMINATIM_MIN_INTERVAL` seconds (1.2 s default).

## Configuration (environment variables)

`MODEL_PATH`, `NOMINATIM_DOMAIN`, `NOMINATIM_SCHEME`, `NOMINATIM_MIN_INTERVAL`, `NOMINATIM_TIMEOUT`,
`RECORD_TIMEOUT`, `INCLUDE_GEOMETRY`, `SIMPLIFY_TOLERANCE`, `LOG_LEVEL` – see the header of `NER_extractor.py`.

## OpenStreetMap licence

Coordinates come from OpenStreetMap via Nominatim: © OpenStreetMap contributors, ODbL 1.0
(<https://openstreetmap.org/copyright>). Consumers displaying or redistributing these extents must attribute OSM.
For catalogue-scale volumes use a private Nominatim instance (`NOMINATIM_DOMAIN`, `NOMINATIM_SCHEME`)
instead of the public one, which allows at most 1 request/s (4/min for jobs running over 24 h).
