"""
0.3.9: constraint methods, model-run methods, and the id of an uploaded project
file. Mocked transport (the recording session of test_writes).
"""

import hashlib
import json

import pytest

import geodb
from geodb import DownloadHashMismatch, NotFoundError, WriteResult

from test_writes import FakeResponse, client


class Body(FakeResponse):
    """A FakeResponse that also streams raw bytes (a download)."""

    def __init__(self, status_code=200, payload=None, body=b"", headers=None):
        super().__init__(status_code, payload)
        if body:
            self.content = body
        self.headers = headers or {}

    def raise_for_status(self):
        assert self.ok

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def iter_content(self, chunk_size=1):
        yield self.content


def _sent(session, i=0):
    return session.calls[i][2]["json"]


# ── upload_project_file: the id ───────────────────────────────────────────────

def test_upload_project_file_result_carries_the_new_files_id(tmp_path):
    f = tmp_path / "pit.glb"
    f.write_bytes(b"glb")
    start = {"model": "ProjectFile", "intent": "upload_start", "dry_run": False, "rows": [
        {"index": 0, "status": "ready", "result": {
            "slot": "s1", "storage_host": "h", "put": {"url_template": "http://blob/{block_id}"},
            "blocks": [{"id": "b0", "offset": 0, "length": 3}]}}]}
    commit = {"model": "ProjectFile", "intent": "upload_commit", "write_id": "w9",
              "summary": {"created": 1}, "rows": [
                  {"index": 0, "status": "created", "id": 431,
                   "result": {"id": 431, "read": "project-files/431/"}}]}

    class S:
        calls = []

        def post(self, url, **kw):
            self.calls.append(url)
            return FakeResponse(200, start if len(self.calls) == 1 else commit)

        def put(self, url, **kw):
            return FakeResponse(201, {})
    gx = geodb.Client(token="gdbg_x", base_url="http://t", session=S())
    result = gx.upload_project_file(f, project=12, category="3D")
    assert isinstance(result, WriteResult)          # the type is unchanged
    assert result.id == 431 and result.file_id == 431
    assert result.write_id == "w9" and result["rows"][0]["status"] == "created"


def test_write_result_id_is_none_for_a_dry_run_or_a_refusal():
    assert WriteResult(None, {"rows": [{"status": "refused", "id": 5}]}).id is None
    assert WriteResult(None, {"rows": []}).id is None
    assert WriteResult(None, {"rows": [{"status": "created", "result": {"id": 8}}]}).id == 8


# ── constraints ───────────────────────────────────────────────────────────────

SETS = {"project": 12, "grid_identity": {"x": 1}, "count": 2, "sets": [
    {"id": 3, "name": "Fault F2", "constraints": [{"id": 41, "kind": "point_on",
                                                    "points": [[1, 2, 3]]}]},
    {"id": 4, "name": "Contact", "constraints": [{"id": 50, "kind": "trend"}]}]}


def test_constraint_sets_reads_the_endpoint_with_project_id_and_set():
    gx, s = client(FakeResponse(200, SETS))
    assert gx.constraint_sets(project=12, set=3)["count"] == 2
    method, url, kw = s.calls[0]
    assert (method, url) == ("GET", "http://t/api/v2/constraint-sets/")
    assert kw["params"] == {"project_id": 12, "set": 3}


def test_constraints_is_flat_and_names_its_set():
    gx, s = client(FakeResponse(200, SETS))
    flat = gx.constraints(project=12)
    assert [(c["id"], c["set_id"], c["set_name"]) for c in flat] == [
        (41, 3, "Fault F2"), (50, 4, "Contact")]


def test_create_constraint_set_is_one_records_write():
    gx, s = client(FakeResponse(200, {"rows": [{"index": 0, "status": "created", "id": 9}]}))
    result = gx.create_constraint_set("Fault F2", project=12, description="d", dry_run=True)
    assert _sent(s) == {"model": "ConstraintSet", "intent": "create", "dry_run": True,
                        "records": [{"name": "Fault F2", "description": "d"}], "project": 12}
    assert result.id == 9


def test_add_constraints_puts_the_set_on_every_row():
    gx, s = client(FakeResponse(200, {"rows": []}))
    gx.add_constraints(3, [{"kind": "point_on", "points": [[1, 2, 3]]},
                           {"kind": "trend", "params": {"azimuth": 30, "plunge": 10}}],
                       project=12, idempotency_key="k1")
    body = _sent(s)
    assert (body["model"], body["intent"], body["dry_run"]) == ("Constraint", "create", False)
    assert [r["set"] for r in body["records"]] == [3, 3]
    assert s.calls[0][2]["headers"]["Idempotency-Key"] == "k1"


def test_update_constraints_sends_update_rows_as_given():
    gx, s = client(FakeResponse(200, {"rows": []}))
    gx.update_constraints([{"id": 41, "note": "up 5 m"}], project=12)
    assert _sent(s)["intent"] == "update"
    assert _sent(s)["records"] == [{"id": 41, "note": "up 5 m"}]


def test_retract_constraints_needs_the_confirm_like_every_retract():
    gx, s = client(FakeResponse(200, {"rows": []}), FakeResponse(200, {"rows": []}))
    gx.retract_constraints([41, "42"], project=12, dry_run=True)
    gx.retract_constraints([41], project=12, confirm=True)
    first, second = _sent(s, 0), _sent(s, 1)
    assert first["records"] == [{"id": 41}, {"id": 42}] and "confirm" not in first
    assert (first["intent"], second["intent"]) == ("retract", "retract")
    assert second["confirm"] == "retract" and second["model"] == "Constraint"


# ── model runs ────────────────────────────────────────────────────────────────

RUN = {"id": 7, "kind": "variogram", "name": "V1", "version": 2,
       "versions": [{"number": 2, "run": {"manifest_file": 71}},
                    {"number": 1, "run": {"manifest_file": 61}}],
       "run": {"manifest_file": 71, "recipe_file": 72, "log_file": None}}


def test_model_runs_filters_and_follows_next_pages():
    p1 = {"project": 12, "count": 2, "next": "http://t/x?offset=1", "previous": None,
          "runs": [{"id": 8}]}
    p2 = {"project": 12, "count": 2, "next": None, "previous": "x", "runs": [{"id": 7}]}
    gx, s = client(FakeResponse(200, p1), FakeResponse(200, p2))
    assert [r["id"] for r in gx.model_runs(project=12, kind="variogram")] == [8, 7]
    assert s.calls[0][1] == "http://t/api/v2/model-runs/"
    assert s.calls[0][2]["params"] == {"limit": 500, "project_id": 12, "kind": "variogram",
                                       "offset": 0}
    assert s.calls[1][2]["params"]["offset"] == 1


def test_model_run_and_versions_read_one_run():
    page = {"count": 1, "next": None, "runs": [RUN]}
    gx, s = client(FakeResponse(200, page), FakeResponse(200, page))
    assert gx.model_run(7, project=12)["kind"] == "variogram"
    assert s.calls[0][2]["params"]["id"] == 7
    assert [v["number"] for v in gx.model_run_versions(7, project=12)] == [2, 1]


def test_model_run_not_found_raises():
    gx, s = client(FakeResponse(200, {"count": 0, "next": None, "runs": []}))
    with pytest.raises(NotFoundError):
        gx.model_run(99, project=12)


def test_file_model_run_sends_manifest_recipe_inline(tmp_path):
    manifest = tmp_path / "m.json"
    manifest.write_text(json.dumps({"manifest_version": 1, "kind": "variogram"}))
    recipe = tmp_path / "r.py"
    recipe.write_text("print('hi')\n")
    gx, s = client(FakeResponse(200, {"rows": [{"status": "created", "id": 7}]}))
    result = gx.file_model_run(manifest, recipe, project=12, name="V1", dry_run=True)
    assert _sent(s) == {"model": "ModelRun", "intent": "create", "dry_run": True, "project": 12,
                        "records": [{"run": {"manifest": {"manifest_version": 1,
                                                          "kind": "variogram"},
                                             "recipe": "print('hi')\n"}, "name": "V1"}]}
    assert result.id == 7


def test_file_model_run_takes_a_dict_and_script_text_and_a_log():
    gx, s = client(FakeResponse(200, {"rows": []}))
    gx.file_model_run({"kind": "validation"}, "x = 1\n", log="done", recipe_name="r.py")
    run = _sent(s)["records"][0]["run"]
    assert run == {"manifest": {"kind": "validation"}, "recipe": "x = 1\n",
                   "recipe_name": "r.py", "log": "done"}


def test_update_model_run_version_actions_and_new_version():
    gx, s = client(FakeResponse(200, {"rows": []}), FakeResponse(200, {"rows": []}))
    gx.update_model_run(7, make_current=1, project=12)
    assert _sent(s)["records"] == [{"id": 7, "make_current": 1}]
    gx.update_model_run(7, manifest={"k": 1}, recipe="x\n")
    assert _sent(s, 1)["records"] == [{"id": 7, "run": {"manifest": {"k": 1}, "recipe": "x\n"}}]
    with pytest.raises(ValueError):
        gx.update_model_run(7, manifest={"k": 1})


def _download_client(content, sha, tmp_path):
    run = dict(RUN, run=dict(RUN["run"], manifest_sha256=sha))
    page = FakeResponse(200, {"count": 1, "next": None, "runs": [run]})
    gx, s = client(page, Body(200, body=content))
    return gx, s, str(tmp_path / "manifest.json")


def test_download_model_run_file_fetches_the_file_and_checks_the_hash(tmp_path):
    data = b'{"manifest_version": 1}'
    gx, s, out = _download_client(data, hashlib.sha256(data).hexdigest(), tmp_path)
    assert gx.download_model_run_file(7, "manifest", out, project=12) == out
    assert open(out, "rb").read() == data
    assert s.calls[1][1] == "http://t/api/v2/project-files/71/download/"


def test_download_model_run_file_removes_a_file_that_does_not_match(tmp_path):
    gx, s, out = _download_client(b"tampered", "0" * 64, tmp_path)
    with pytest.raises(DownloadHashMismatch):
        gx.download_model_run_file(7, "manifest", out, project=12)
    assert not (tmp_path / "manifest.json").exists()


def test_download_model_run_file_a_kept_version_and_a_missing_file(tmp_path):
    data = b"old"
    run = dict(RUN)
    run["versions"] = [{"number": 1, "run": {"manifest_file": 61,
                                             "manifest_sha256": hashlib.sha256(data).hexdigest()}}]
    page = FakeResponse(200, {"count": 1, "next": None, "runs": [run]})
    gx, s = client(page, Body(200, body=data), page)
    gx.download_model_run_file(7, "manifest", str(tmp_path / "o"), version=1)
    assert s.calls[1][1].endswith("/project-files/61/download/")
    with pytest.raises(NotFoundError):
        gx.download_model_run_file(7, "log", str(tmp_path / "l"))
    with pytest.raises(ValueError):
        gx.download_model_run_file(7, "bogus", str(tmp_path / "l"))


def test_model_run_package_downloads_the_zip_and_raises_typed_refusals(tmp_path):
    gx, s = client(Body(200, body=b"PK\x03zip"))
    out = gx.model_run_package(7, str(tmp_path / "p.zip"), version=1)
    assert open(out, "rb").read() == b"PK\x03zip"
    assert s.calls[0][1] == "http://t/api/v2/model-runs/7/package/?version=1"
    busy = {"reason_code": "run_package_busy", "remedy": "ask again in half a minute"}
    gx, s = client(FakeResponse(429, busy))
    with pytest.raises(geodb.GeodbError) as exc:
        gx.model_run_package(7, str(tmp_path / "q.zip"))
    assert exc.value.reason_code == "run_package_busy"
    assert not (tmp_path / "q.zip").exists()


def test_version_is_0_3_11():
    assert geodb.__version__ == "0.3.11"
