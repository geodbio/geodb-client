"""
0.3.15: a dataset says the unit its files' depths and elevations are in. The
server has always taken ``depth_units`` / ``elevation_units`` on a MEMBER
(``protocol/writes/dataset_reader.MEMBER_KEYS``) and nowhere else in a dataset
request; this client refused them, so scripts that stated the unit failed.

The first four calls are the ones real scripts sent. Mocked transport.
"""

import json

import pandas as pd
import pytest

import geodb
from test_datasets import WRITE_BODY, Resp, _client, answer, uploaded, write_done

COLLARS = pd.DataFrame({"name": ["GS-01"], "longitude": ["466300.33"], "latitude": ["5005653.62"],
                        "epsg": ["26911"], "elevation": ["8294.19"], "total_depth": ["974.02"]})
SURVEYS = pd.DataFrame({"bhid": ["GS-01"], "depth_at": ["100"], "azimuth": ["125.6"], "dip": ["-45.8"]})


def test_version():
    assert geodb.__version__ == "0.3.15"


def sent(members, *more, **call):
    """Rehearse ``members``; the member entries the server was sent, by record type."""
    gx, session = _client(*(uploaded(812 + n) for n in range(len(members))), Resp(200, answer()), *more)
    plan = gx.validate_dataset(7731, members, **call)
    (body,) = session.records_posts()
    assert set(body) == {"model", "intent", "project", "dry_run", "dataset"}     # no unit beside the members:
    assert set(body["dataset"]) == {"members"}                                   # the server refuses one there
    return {m["model"]: m for m in body["dataset"]["members"]}, plan, session


def units(entry):
    return {k: entry[k] for k in ("depth_units", "elevation_units") if k in entry}


# ── the calls that failed ────────────────────────────────────────────────────
def test_the_feet_script():
    got, _plan, _s = sent({"DrillCollar": {"data": COLLARS, "depth_units": "FT", "elevation_units": "FT"},
                           "DrillSurvey": {"data": SURVEYS, "depth_units": "FT"}})
    assert got["DrillCollar"] == {"document": 812, "model": "DrillCollar",
                                  "depth_units": "FT", "elevation_units": "FT"}
    assert got["DrillSurvey"] == {"document": 813, "model": "DrillSurvey", "depth_units": "FT"}


def test_the_second_feet_script():
    got, _plan, _s = sent({"DrillCollar": {"data": COLLARS, "depth_units": "FT"},
                           "DrillSurvey": {"data": SURVEYS, "depth_units": "FT"}})
    assert units(got["DrillCollar"]) == {"depth_units": "FT"}       # elevations follow it, on the server


def test_the_script_with_no_coordinate_system():
    got, _plan, _s = sent({"DrillCollar": {"data": COLLARS, "depth_units": "M", "elevation_units": "M"},
                           "DrillSurvey": {"data": SURVEYS, "depth_units": "M"}})
    assert units(got["DrillCollar"]) == {"depth_units": "M", "elevation_units": "M"}


def test_the_script_with_no_elevations_stated_it_on_the_call():
    got, _plan, _s = sent({"DrillCollar": COLLARS, "DrillSurvey": SURVEYS}, depth_units="M")
    assert [units(e) for e in got.values()] == [{"depth_units": "M"}] * 2


# ── every way to give a member ───────────────────────────────────────────────
def test_a_path_and_an_uploaded_document(tmp_path):
    path = tmp_path / "collars.csv"
    COLLARS.to_csv(path, index=False)
    gx, session = _client(uploaded(812), Resp(200, answer()))
    gx.validate_dataset(7731, {"DrillCollar": {"path": path, "depth_units": "FT", "elevation_units": "M"},
                               "DrillSurvey": {"document": 99, "depth_units": "FT", "intent": "upsert"}})
    (body,) = session.records_posts()
    assert body["dataset"]["members"] == [
        {"document": 812, "model": "DrillCollar", "depth_units": "FT", "elevation_units": "M"},
        {"document": 99, "model": "DrillSurvey", "intent": "upsert", "depth_units": "FT"}]


# ── the call's unit is the default, a member's own wins, key by key ──────────
def test_a_member_that_states_its_own_unit_keeps_it():
    got, _plan, _s = sent({"DrillCollar": {"data": COLLARS, "depth_units": "M"}, "DrillSurvey": SURVEYS},
                          depth_units="FT", elevation_units="M")
    assert units(got["DrillCollar"]) == {"depth_units": "M", "elevation_units": "M"}
    assert units(got["DrillSurvey"]) == {"depth_units": "FT", "elevation_units": "M"}


# ── never a guess ────────────────────────────────────────────────────────────
def test_nothing_stated_sends_nothing():
    got, _plan, _s = sent({"DrillCollar": COLLARS, "DrillSurvey": {"data": SURVEYS, "depth_units": None}})
    assert [units(e) for e in got.values()] == [{}, {}]


@pytest.mark.parametrize("blank", ["", "  "])
def test_a_blank_unit_is_refused_before_any_upload(blank):
    """The server reads an empty unit as "not stated", which is metres."""
    gx, session = _client()
    for members, call in (({"DrillCollar": {"data": COLLARS, "depth_units": blank}}, {}),
                          ({"DrillCollar": COLLARS}, {"elevation_units": blank})):
        with pytest.raises(ValueError, match="units.*blank"):
            gx.validate_dataset(7731, members, **call)
    assert session.calls == []


def test_the_unit_goes_as_written_and_the_server_judges_it():
    """'GRID' (a mine grid's own elevations) and spellings are the server's to know."""
    got, _plan, _s = sent({"DrillCollar": {"data": COLLARS, "depth_units": "ft", "elevation_units": "GRID"}})
    assert units(got["DrillCollar"]) == {"depth_units": "ft", "elevation_units": "GRID"}


def test_an_unknown_key_is_still_refused_and_the_accepted_ones_are_named():
    gx, session = _client()
    with pytest.raises(ValueError) as refused:
        gx.validate_dataset(7731, {"DrillCollar": {"data": COLLARS, "length_units": "FT"}})
    assert "no key(s) length_units" in str(refused.value)
    assert "'depth_units'?" in str(refused.value) and "'elevation_units'?" in str(refused.value)
    with pytest.raises(TypeError, match="length_units"):
        gx.validate_dataset(7731, {"DrillCollar": COLLARS}, length_units="FT")
    assert session.calls == []


# ── the write ────────────────────────────────────────────────────────────────
def test_the_write_is_the_approved_plan_and_names_no_unit():
    """The signed plan carries each member's unit; the write body takes none."""
    _got, plan, session = sent({"DrillCollar": {"data": COLLARS, "depth_units": "FT"}}, Resp(200, write_done()))
    assert plan.write().done
    assert session.records_posts()[1] == WRITE_BODY
    assert "units" not in json.dumps(session.records_posts()[1])
