"""SoilWise Spatial Extent - NLP module (Integration Spec v1.1, section 5).

Stateless HTTP service: receives records (title/abstract/keywords) on
POST /v1/extract, finds place names with a trained spaCy NER model (plus a country
gazetteer for keywords), geocodes them
with Nominatim and returns one bbox (plus optional polygon) per distinct place.

Run:  uvicorn NER_extractor:app --host 0.0.0.0 --port 8000

Configuration (environment variables only):
  MODEL_PATH                spaCy model dir (default: trained_models/20260204_output/model-best)
  NOMINATIM_DOMAIN          default nominatim.openstreetmap.org
  NOMINATIM_SCHEME          default https
  NOMINATIM_MIN_INTERVAL    seconds between geocoding requests (default 1.2; use 15 for >24h bulk
                            jobs on the public OSM instance, or 0 for a private instance)
  NOMINATIM_TIMEOUT         max seconds for one Nominatim call (default 8)
  RECORD_TIMEOUT            seconds budget per record (default 9, spec limit is 10)
  INCLUDE_GEOMETRY          "true"/"false", return simplified polygons (default true)
  SIMPLIFY_TOLERANCE        polygon simplification in degrees (default 0.001, 0 disables)
  LOG_LEVEL                 default INFO

Geocoded data (c) OpenStreetMap contributors, ODbL 1.0: https://openstreetmap.org/copyright
"""

import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Set, Tuple

import numpy as np
import shapely
import spacy
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from geopy.exc import GeopyError
from geopy.geocoders import Nominatim
from pydantic import BaseModel, ConfigDict, Field
from shapely.geometry import mapping, shape

from gazetteer import canonical_country

MODULE_VERSION = "0.1.0"
MAX_BATCH_SIZE = 100
LOCATION_LABEL = "Location_positive"
OSM_ATTRIBUTION = "Data © OpenStreetMap contributors, ODbL 1.0: https://openstreetmap.org/copyright"

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("ner_extractor")


def _env_bool(name: str, default: bool) -> bool:
    return os.environ.get(name, str(default)).strip().lower() in ("1", "true", "yes")


# --------------------------------------------------------------------------- #
# Contract models (spec section 5)
# --------------------------------------------------------------------------- #
class RecordIn(BaseModel):
    model_config = ConfigDict(extra="ignore")
    record_id: str
    title: str
    abstract: Optional[str] = None
    keywords: Optional[List[str]] = None
    language: Optional[str] = None


class ExtractRequest(BaseModel):
    model_config = ConfigDict(extra="ignore")
    records: List[RecordIn] = Field(max_length=MAX_BATCH_SIZE)


class Extent(BaseModel):
    bbox: List[float]  # [west, south, east, north], EPSG:4326, lon/lat
    place_name: str
    geometry: Optional[Dict[str, Any]] = None  # GeoJSON Polygon/MultiPolygon

    #TODO: Consider adding a confidence score for the extent if available from the NER model or geocoding service.
    # confidence is currently deliberately omitted: the NER model and Nominatim provide no
    # calibrated score, and the spec lets the orchestrator accept such extents.


class RecordResult(BaseModel):
    record_id: str
    status: Literal["extracted", "no_location", "module_error"]
    extents: List[Extent]
    message: Optional[str] = None


class ExtractResponse(BaseModel):
    module_version: str
    results: List[RecordResult]


# --------------------------------------------------------------------------- #
# Geocoding
# --------------------------------------------------------------------------- #
class GeocodeUnavailable(Exception):
    """Temporary geocoding failure (timeout, 5xx, rate limit, no time left)."""


@dataclass(frozen=True)
class Place:
    bbox: List[float]
    geometry: Optional[Dict[str, Any]]
    osm_key: Optional[Tuple[str, int]] = None  # (osm_type, osm_id); ids repeat across types


def _round6(coords: np.ndarray) -> np.ndarray:
    return np.round(coords, 6)


class Geocoder:
    """Nominatim client with an in-memory cache and a global rate limit.

    Complies with the OSM usage policy: identifying User-Agent, caching, and a
    serialised request rate. Only definitive answers (found / not found) are cached.
    """

    def __init__(self) -> None:
        self.min_interval = float(os.environ.get("NOMINATIM_MIN_INTERVAL", "1.2"))
        self.timeout = float(os.environ.get("NOMINATIM_TIMEOUT", "8"))
        self.include_geometry = _env_bool("INCLUDE_GEOMETRY", True)
        self.simplify_tolerance = float(os.environ.get("SIMPLIFY_TOLERANCE", "0.001"))
        self._client = Nominatim(
            user_agent=f"SoilWise-spatial-extent-nlp/{MODULE_VERSION}",
            domain=os.environ.get("NOMINATIM_DOMAIN", "nominatim.openstreetmap.org"),
            scheme=os.environ.get("NOMINATIM_SCHEME", "https"),
            timeout=self.timeout,
        )
        self._cache: Dict[str, Optional[Place]] = {}
        self._lock = threading.Lock()
        self._next_slot = 0.0

    def geocode(self, name: str, deadline: float) -> Optional[Place]:
        """Return the Place, None if definitively unknown; raise GeocodeUnavailable otherwise."""
        key = name.casefold()
        if key in self._cache:
            return self._cache[key]

        with self._lock:
            if key in self._cache:
                return self._cache[key]
            wait = max(0.0, self._next_slot - time.monotonic())
            if time.monotonic() + wait >= deadline:
                raise GeocodeUnavailable("record time budget exhausted")
            time.sleep(wait)
            timeout = min(self.timeout, deadline - time.monotonic())
            if timeout <= 0:
                raise GeocodeUnavailable("record time budget exhausted")
            try:
                location = self._client.geocode(
                    name, exactly_one=True, geometry="geojson", timeout=timeout
                )
            except GeopyError as e:
                raise GeocodeUnavailable(f"{type(e).__name__}: {e}") from e
            finally:
                self._next_slot = time.monotonic() + self.min_interval

            place = self._to_place(location.raw) if location else None
            self._cache[key] = place
            return place

    def _to_place(self, raw: Dict[str, Any]) -> Optional[Place]:
        try:
            south, north, west, east = (float(v) for v in raw["boundingbox"])
        except (KeyError, TypeError, ValueError):
            return None
        geometry = self._polygon(raw.get("geojson"))

        minx, miny, maxx, maxy = west, south, east, north
        if geometry:
            gx0, gy0, gx1, gy1 = shape(geometry).bounds
            minx, miny, maxx, maxy = min(minx, gx0), min(miny, gy0), max(maxx, gx1), max(maxy, gy1)
        # bbox must enclose geometry; geometry coords are already rounded to 6 decimals
        bbox = [round(v, 6) for v in (minx, miny, maxx, maxy)]
        if geometry:
            gx0, gy0, gx1, gy1 = shape(geometry).bounds
            bbox = [min(bbox[0], gx0), min(bbox[1], gy0), max(bbox[2], gx1), max(bbox[3], gy1)]

        if not (-180 <= bbox[0] <= bbox[2] <= 180 and -90 <= bbox[1] <= bbox[3] <= 90):
            logger.warning("Discarding out-of-range bbox %s", bbox)
            return None
        osm_type, osm_id = raw.get("osm_type"), raw.get("osm_id")
        osm_key = (osm_type, osm_id) if osm_type and osm_id is not None else None
        return Place(bbox=bbox, geometry=geometry, osm_key=osm_key)

    def _polygon(self, geojson: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
        """Simplified, 6-decimal Polygon/MultiPolygon from Nominatim GeoJSON, else None."""
        if not self.include_geometry or not geojson:
            return None
        if geojson.get("type") not in ("Polygon", "MultiPolygon"):
            return None
        try:
            geom = shape(geojson)
            if self.simplify_tolerance > 0:
                geom = geom.simplify(self.simplify_tolerance, preserve_topology=True)
            geom = shapely.transform(geom, _round6)
            if geom.is_empty or not geom.is_valid:
                return None
            return mapping(geom)
        except Exception as e:
            logger.warning("Could not process polygon: %s", e)
            return None


# --------------------------------------------------------------------------- #
# Extraction
# --------------------------------------------------------------------------- #
class Extractor:
    def __init__(self, model_path: str, geocoder: Geocoder) -> None:
        self.nlp = spacy.load(model_path)
        self.geocoder = geocoder
        self.record_timeout = float(os.environ.get("RECORD_TIMEOUT", "9"))

    def find_places(self, record: RecordIn) -> List[Tuple[str, str]]:
        """Distinct places as (name as first written, geocoding query).

        NER runs on all texts; keywords are additionally matched against known countries.
        Aliases of one country count as one place.
        """
        # The model was used on "title | abstract"; splitting them changes what it detects
        texts = [" | ".join([record.title, record.abstract or ""]), *(record.keywords or [])]
        places: Dict[str, Tuple[str, str]] = {}

        def add(name: str) -> None:
            query = canonical_country(name) or name
            places.setdefault(query.casefold(), (name, query))

        for doc in self.nlp.pipe(t for t in texts if t and t.strip()):
            for ent in doc.ents:
                if ent.label_ == LOCATION_LABEL and ent.text.strip():
                    add(ent.text.strip())
        for keyword in record.keywords or []:
            for part in keyword.split(","):
                if canonical_country(part):
                    add(part.strip())
        return list(places.values())

    def process(self, record: RecordIn) -> RecordResult:
        deadline = time.monotonic() + self.record_timeout
        try:
            places = self.find_places(record)
            if not places:
                return RecordResult(
                    record_id=record.record_id, status="no_location", extents=[],
                    message="No place names recognised in the text",
                )

            extents: List[Extent] = []
            seen_osm: Set[Tuple[str, int]] = set()
            unresolved: List[str] = []
            failed: List[str] = []
            last_error = ""
            for name, query in places:
                try:
                    place = self.geocoder.geocode(query, deadline)
                except GeocodeUnavailable as e:
                    failed.append(name)
                    last_error = str(e)
                    continue
                if place is None:
                    unresolved.append(name)
                    continue
                if place.osm_key:
                    if place.osm_key in seen_osm:
                        continue  # another name for a place already added; the first name wins
                    seen_osm.add(place.osm_key)
                extents.append(Extent(bbox=place.bbox, place_name=name, geometry=place.geometry))

            if extents:
                message = None
                if failed:
                    message = f"Temporarily unable to geocode: {', '.join(failed)} ({last_error})"
                return RecordResult(
                    record_id=record.record_id, status="extracted", extents=extents, message=message
                )
            if failed:
                return RecordResult(
                    record_id=record.record_id, status="module_error", extents=[],
                    message=f"Geocoding unavailable for: {', '.join(failed)} ({last_error})",
                )
            return RecordResult(
                record_id=record.record_id, status="no_location", extents=[],
                message=f"Places not resolvable to coordinates: {', '.join(unresolved)}",
            )
        except Exception as e:
            logger.exception("Record %s failed", record.record_id)
            return RecordResult(
                record_id=record.record_id, status="module_error", extents=[],
                message=f"{type(e).__name__}: {e}",
            )


# --------------------------------------------------------------------------- #
# HTTP app
# --------------------------------------------------------------------------- #
DEFAULT_MODEL = Path(__file__).parent / "trained_models" / "20260204_output" / "model-best"


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.extractor = None
    model_path = os.environ.get("MODEL_PATH", str(DEFAULT_MODEL))
    try:
        app.state.extractor = Extractor(model_path, Geocoder())
        logger.info("Model loaded from %s. %s", model_path, OSM_ATTRIBUTION)
    except Exception:
        logger.exception("Could not load model from %s", model_path)
    yield


app = FastAPI(title="SoilWise Spatial Extent - NLP module", version=MODULE_VERSION, lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def validation_handler(request: Request, exc: RequestValidationError):
    problems = "; ".join(
        f"{'.'.join(str(p) for p in e['loc'])}: {e['msg']}" for e in exc.errors()
    )
    return JSONResponse(status_code=400, content={"error": f"Malformed request: {problems}"})


@app.exception_handler(Exception)
async def unhandled_handler(request: Request, exc: Exception):
    logger.exception("Unhandled error")
    return JSONResponse(status_code=500, content={"error": "Internal error"})


@app.post("/v1/extract", response_model=ExtractResponse, response_model_exclude_none=True)
def extract(request: ExtractRequest, http: Request) -> ExtractResponse:
    extractor: Optional[Extractor] = http.app.state.extractor
    if extractor is None:
        raise RuntimeError("Model not loaded")  # whole batch fails with 5xx; orchestrator retries
    return ExtractResponse(
        module_version=MODULE_VERSION,
        results=[extractor.process(r) for r in request.records],
    )


@app.get("/health")
def health(http: Request):
    if http.app.state.extractor is None:
        return JSONResponse(status_code=503, content={"status": "not ready"})
    return {"status": "ok"}


@app.get("/version")
def version():
    return {"module_version": MODULE_VERSION}
