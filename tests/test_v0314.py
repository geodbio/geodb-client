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
