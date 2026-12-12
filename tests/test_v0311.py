"""
0.3.11: readiness, the modelling sample read, bulk traces, terrain fetch +
status, block models, and ``set=`` on assay_results. Mocked transport.
"""

import json

import pytest

import geodb

from test_writes import FakeResponse, client as write_client


class Resp(FakeResponse):
    pass


class Session:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, **kw):
        self.calls.append(("GET", url, params))
        return self.responses.pop(0)

    def post(self, url, **kw):
        self.calls.append(("POST", url, kw))
        return self.responses.pop(0)


def _client(*payloads):
    s = Session(*[Resp(200, p) for p in payloads])
    return geodb.Client(token="gdbg_x", base_url="http://t", session=s), s


def test_version():
    assert geodb.__version__ == "0.3.13"


def test_readiness_asks_for_the_preset():
    verdict = {"ready": False, "attention": [{"check": "x"}], "clear": [], "skipped_checks": []}
    gx, s = _client(verdict)
    assert gx.readiness(project=12) == verdict
    assert s.calls == [("GET", "http://t/api/v2/project-health/",
                        {"preset": "readiness", "project_id": 12})]


def test_readiness_without_a_project_sends_only_the_preset():
    gx, s = _client({"ready": True})
    gx.readiness()
    assert s.calls[0][2] == {"preset": "readiness"}


def test_modelling_samples_sends_the_shape_and_comma_joined_elements():
    page = {"count": 1, "next": None, "source_type": "lab", "sources_used": ["lab"],
            "source_defaulted": True, "field_xrf_left_out": {"values": 3},
            "results": [{"id": 1, "values": {"Au": 0.4, "Cu": None}}]}
    gx, s = _client(page)
    rows = gx.modelling_samples(12, ["Au", "Cu"], merge_settings_id=4, source_type="lab")
    assert list(rows) == page["results"]
    assert rows.envelope["source_defaulted"] is True
    assert rows.envelope["field_xrf_left_out"] == {"values": 3}
    _, url, params = s.calls[0]
    assert url == "http://t/api/v2/drill-samples/"
    assert params == {"shape": "modelling", "elements": "Au,Cu", "merge_settings_id": 4,
                      "source_type": "lab", "project": 12, "limit": 2000}


def test_modelling_samples_accepts_a_comma_string_and_assay_config():
    gx, s = _client({"count": 0, "next": None, "results": []})
    list(gx.modelling_samples(12, "Au, Cu", assay_config_id=9, set="Pass 2"))
    params = s.calls[0][2]
    assert params["elements"] == "Au,Cu" and params["assay_config_id"] == 9
    assert params["set"] == "Pass 2" and "merge_settings_id" not in params


def test_modelling_samples_needs_an_element():
    gx, _ = _client()
    with pytest.raises(ValueError):
        gx.modelling_samples(12, [], merge_settings_id=4)


def test_modelling_samples_follows_the_servers_smaller_page():
    first = {"count": 3, "next": "http://t/api/v2/drill-samples/?shape=modelling&elements=Au"
                                 "&merge_settings_id=4&project=12&limit=2&offset=2",
             "results": [{"id": 1}, {"id": 2}]}
    second = {"count": 3, "next": None, "results": [{"id": 3}]}
    gx, s = _client(first, second)
    assert [r["id"] for r in gx.modelling_samples(12, ["Au"], merge_settings_id=4)] == [1, 2, 3]


def test_traces_include_the_trace_by_default():
    gx, s = _client({"count": 1, "next": None, "results": [{"trace_data": []}]})
    assert list(gx.traces(project=12)) == [{"trace_data": []}]
    assert s.calls[0][1] == "http://t/api/v2/drill-traces/"
    assert s.calls[0][2] == {"include_trace": "true", "project": 12, "limit": 500}


def test_traces_lean_rows():
    gx, s = _client({"count": 0, "next": None, "results": []})
    list(gx.traces(12, include_trace=False))
    assert s.calls[0][2]["include_trace"] == "false"


def test_assay_results_takes_a_sample_set():
    gx, s = _client({"count": 0, "next": None, "results": []})
    list(gx.assay_results(project=12, set="Infill 2026"))
    assert s.calls[0][2]["set"] == "Infill 2026"
    gx, s = _client({"count": 0, "next": None, "results": []})
    list(gx.assay_results(project=12))
    assert "set" not in s.calls[0][2]


DRY = {"model": "Project", "intent": "fetch_terrain", "dry_run": True, "write_id": None,
       "confirm": "abc123", "summary": {"accepted": 1},
       "rows": [{"index": 0, "status": "accepted",
                 "effect": {"data_source": "USGS_3DEP_10M", "replaces_active": None}}]}
DONE = {"model": "Project", "intent": "fetch_terrain", "dry_run": False, "write_id": "w-5",
        "summary": {"accepted": 1},
        "rows": [{"index": 0, "status": "accepted",
                  "result": {"elevation_id": 5, "status": "PENDING",
                             "status_read": "GET /api/v2/projects/ABC/elevation/5/"}}]}


def test_fetch_terrain_is_a_dry_run_by_default():
    gx, s = write_client(FakeResponse(200, DRY))
    plan = gx.fetch_terrain(12)
    body = s.calls[0][2]["json"]
    assert body == {"model": "Project", "intent": "fetch_terrain", "dry_run": True,
                    "records": [{"id": 12}]}
    assert plan.dry_run and plan["confirm"] == "abc123"


def test_fetch_terrain_confirms_with_the_dry_runs_value():
    gx, s = write_client(FakeResponse(200, DONE))
    gx.fetch_terrain(12, "USGS_3DEP_10M", dry_run=False, confirm="abc123")
    body = s.calls[0][2]["json"]
    assert body["records"] == [{"id": 12, "data_source": "USGS_3DEP_10M"}]
    assert body["dry_run"] is False and body["confirm"] == "abc123"


def test_terrain_status_reads_the_named_path_from_a_string_or_the_result():
    status = {"id": 5, "status": "COMPLETED"}
    gx, s = _client(status, status)
    assert gx.terrain_status("GET /api/v2/projects/ABC/elevation/5/") == status
    assert s.calls[0][1] == "http://t/api/v2/projects/ABC/elevation/5/"
    gx.terrain_status(geodb.WriteResult(gx, DONE))
    assert s.calls[1][1] == "http://t/api/v2/projects/ABC/elevation/5/"


def test_terrain_status_of_a_dry_run_says_nothing_was_queued():
    gx, _ = _client()
    with pytest.raises(geodb.GeodbError):
        gx.terrain_status(geodb.WriteResult(gx, DRY))
    with pytest.raises(ValueError):
        gx.terrain_status("GET /api/v2/projects/")


def test_block_models_pages_by_offset():
    one = {"block_models": [{"id": 1}], "next": "http://t/api/v2/block-models/?offset=1"}
    two = {"block_models": [{"id": 2}], "next": None}
    gx, s = _client(one, two)
    assert gx.block_models(project=12) == [{"id": 1}, {"id": 2}]
    assert s.calls[0][2] == {"limit": 500, "project_id": 12, "offset": 0}
    assert s.calls[1][2]["offset"] == 1


def test_block_models_one_model():
    gx, s = _client({"block_models": [], "next": None})
    assert gx.block_models(12, id=3) == []
    assert s.calls[0][2]["id"] == 3


def test_modelling_samples_takes_fields_as_a_list_or_string():
    gx, s = _client({"count": 0, "next": None, "results": []})
    list(gx.modelling_samples(12, ["Au"], merge_settings_id=4, fields=["name", "values"]))
    assert s.calls[0][2]["fields"] == "name,values"
    gx, s = _client({"count": 0, "next": None, "results": []})
    list(gx.modelling_samples(12, ["Au"], merge_settings_id=4, fields="name"))
    assert s.calls[0][2]["fields"] == "name"
    gx, s = _client({"count": 0, "next": None, "results": []})
    list(gx.modelling_samples(12, ["Au"], merge_settings_id=4))
    assert "fields" not in s.calls[0][2]


def test_the_drill_reads_take_fields():
    for method in ("samples", "lithology", "structures", "rqd"):
        gx, s = _client({"count": 0, "next": None, "results": []})
        list(getattr(gx, method)(project=12, fields=("depth_from", "depth_to")))
        assert s.calls[0][2]["fields"] == "depth_from,depth_to", method
        assert "fields=" in getattr(gx, method).__doc__
    gx, _ = _client()
    assert "fields=" not in gx.collars.__doc__
