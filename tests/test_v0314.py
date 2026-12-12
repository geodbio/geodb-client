"""
0.3.14: the modelling-input reads. Mocked transport.
"""

import geodb

from test_v0311 import _client


def test_version():
    assert geodb.__version__ == "0.3.14"


def test_model_contacts_sends_one_set_and_lists_as_commas():
    c, s = _client({"contacts": [], "counts": {}})
    c.model_contacts("lithology", 7, units=["GRN", "BSL"], set="Logging B", holes=["H1", "H2"],
                     orientations=False)
    method, url, params = s.calls[0]
    assert (method, url.endswith("/api/v2/model-contacts/")) == ("GET", True)
    assert params == {"family": "lithology", "project_id": 7, "set": "Logging B", "units": "GRN,BSL",
                      "holes": "H1,H2", "orientations": "false"}


def test_structural_model_inputs_names_its_tables():
    c, s = _client({"tables": {}})
    c.structural_model_inputs(7, tables=["fault_orientations", "fault_edges"])
    _method, url, params = s.calls[0]
    assert url.endswith("/api/v2/structural-model-inputs/")
    assert params == {"project_id": 7, "tables": "fault_orientations,fault_edges"}


def test_a_string_is_never_split_into_letters():
    c, s = _client({"contacts": []}, {"tables": {}})
    c.model_contacts("lithology", units="Granite", holes=17)
    assert s.calls[0][2]["units"] == "Granite"
    assert s.calls[0][2]["holes"] == "17"
    c.structural_model_inputs(tables="folds")
    assert s.calls[1][2]["tables"] == "folds"


def test_every_page_is_read_and_joined():
    page1 = {"count": 3, "offset": 0, "page_holes": ["H1", "H2"], "next": "https://x/?offset=2", "previous": None,
             "contacts": [{"hole": "H1"}, {"hole": "H2"}], "gaps": [], "counts": {"contacts": 2, "rows": 5},
             "orientations": {"planes": [{"id": 1}], "lines": [], "note": "n"}, "frame": {"frame": "local_grid"}}
    page2 = {"count": 3, "offset": 2, "page_holes": ["H3"], "next": None, "previous": "https://x/",
             "contacts": [{"hole": "H3"}], "gaps": [{"hole": "H3"}], "counts": {"contacts": 1, "rows": 2},
             "orientations": {"planes": [{"id": 2}], "lines": [{"id": 3}], "note": "n"}, "frame": {"frame": "x"}}
    c, s = _client(page1, page2)
    body = c.model_contacts("lithology", 7)
    assert [call[2].get("offset") for call in s.calls] == [None, 2]
    assert [r["hole"] for r in body["contacts"]] == ["H1", "H2", "H3"]
    assert body["page_holes"] == ["H1", "H2", "H3"] and body["gaps"] == [{"hole": "H3"}]
    assert [p["id"] for p in body["orientations"]["planes"]] == [1, 2]
    assert body["orientations"]["lines"] == [{"id": 3}]
    assert body["counts"] == {"contacts": 3, "rows": 7}
    assert body["frame"] == {"frame": "local_grid"} and body["next"] is None


def test_limit_or_offset_reads_one_page():
    c, s = _client({"tables": {}, "next": "https://x/?offset=10", "page_holes": ["H1"]})
    body = c.structural_model_inputs(7, limit=10, offset=0)
    assert len(s.calls) == 1 and s.calls[0][2] == {"project_id": 7, "limit": 10, "offset": 0}
    assert body["next"] == "https://x/?offset=10"
