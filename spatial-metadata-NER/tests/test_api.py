import time

import pytest
from fastapi.testclient import TestClient

import NER_extractor as ner

SQUARE = {"type": "Polygon", "coordinates": [[[10, 50], [11, 50], [11, 51], [10, 51], [10, 50]]]}


class FakeGeocoder:
    def __init__(self):
        self.calls = []

    def geocode(self, name, deadline):
        self.calls.append(name)
        if name == "Flanders":
            return ner.Place(bbox=[2.5, 50.7, 5.9, 51.5], geometry=SQUARE)
        if name == "Down":
            raise ner.GeocodeUnavailable("timeout")
        return None


class FakeNlp:
    """Tags every capitalised word as a location."""

    def pipe(self, texts):
        for t in texts:
            yield type("Doc", (), {"ents": [
                type("Ent", (), {"label_": ner.LOCATION_LABEL, "text": w.strip(".,")})()
                for w in t.split() if w[0].isupper()
            ]})()


@pytest.fixture
def client(monkeypatch):
    extractor = ner.Extractor.__new__(ner.Extractor)
    extractor.nlp, extractor.geocoder, extractor.record_timeout = FakeNlp(), FakeGeocoder(), 9
    monkeypatch.setattr(ner, "Extractor", lambda *a, **k: extractor)
    with TestClient(ner.app) as c:
        c.extractor = extractor
        yield c


def post(client, records):
    return client.post("/v1/extract", json={"records": records})

import json
def test_extracted_with_dedup_and_exclusions(client):
    r = post(client, [{"record_id": "a", "title": "Soil of Flanders", "abstract": "Flanders, Mars.",
                       "keywords": None}])
    body = r.json()
    print(json.dumps(body, indent=2))
    assert body["module_version"] == ner.MODULE_VERSION
    res = body["results"][0]
    assert res["status"] == "extracted"
    assert [e["place_name"] for e in res["extents"]] == ["Flanders"]
    assert res["extents"][0]["bbox"] == [2.5, 50.7, 5.9, 51.5]
    assert res["extents"][0]["geometry"]["type"] == "Polygon"
    assert "confidence" not in res["extents"][0]
    assert client.extractor.geocoder.calls.count("Flanders") == 1


def test_no_location_and_module_error(client):
    res = post(client, [
        {"record_id": "n", "title": "nothing here"},
        {"record_id": "u", "title": "Mars"},
        {"record_id": "d", "title": "Down"},
    ]).json()["results"]
    assert [(x["record_id"], x["status"]) for x in res] == [
        ("n", "no_location"), ("u", "no_location"), ("d", "module_error")]
    assert all(x["extents"] == [] and x["message"] for x in res)


def test_malformed_and_oversized_requests_get_400(client):
    assert post(client, [{"record_id": "x"}]).status_code == 400
    assert "error" in post(client, [{"record_id": "x"}]).json()
    too_many = [{"record_id": str(i), "title": "t"} for i in range(101)]
    assert post(client, too_many).status_code == 400


def test_health_and_version(client):
    assert client.get("/health").status_code == 200
    assert client.get("/version").json() == {"module_version": ner.MODULE_VERSION}


def test_geocoder_builds_valid_place_and_enclosing_bbox():
    g = ner.Geocoder()
    place = g._to_place({"boundingbox": ["50.2", "50.8", "10.2", "10.8"], "geojson": SQUARE})
    assert place.bbox == [10.0, 50.0, 11.0, 51.0]  # widened to enclose the polygon
    assert g._to_place({"boundingbox": ["50", "95", "10", "11"]}) is None


def test_geocoder_deadline_raises_unavailable():
    g = ner.Geocoder()
    with pytest.raises(ner.GeocodeUnavailable):
        g.geocode("Anywhere", time.monotonic() - 1)
