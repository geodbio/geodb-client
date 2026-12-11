"""
geodb-client 0.3.3: uploads (protocol 0.3.3) — documents and photos as
multipart POSTs to the API host; a project file in blocks straight to storage
(start → PUT → commit), aborted with a plain-English StorageUnreachable when
the storage host cannot be reached (a sandbox's network allowlist).
"""

import json

import pytest
import requests

import geodb
from geodb import StorageUnreachable

from test_writes import FakeResponse


class Session:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def _next(self, method, url, **kw):
        self.calls.append((method, url, kw))
        nxt = self.responses.pop(0)
        if isinstance(nxt, Exception):
            raise nxt
        return nxt

    def post(self, url, **kw):
        return self._next("POST", url, **kw)

    def get(self, url, **kw):
        return self._next("GET", url, **kw)

    def put(self, url, **kw):
        return self._next("PUT", url, **kw)


def _client(*responses):
    session = Session(*responses)
    return geodb.Client(token="gdbg_x", base_url="http://t", session=session), session


def _row(status="created", **result):
    return {"model": "Document", "intent": "upload", "dry_run": False, "write_id": "w1",
            "summary": {status: 1}, "rows": [{"index": 0, "status": status,
                                               "result": result or None}]}


def test_upload_document_posts_multipart_with_the_key(tmp_path):
    pdf = tmp_path / "memo.pdf"
    pdf.write_bytes(b"%PDF-1.4 x")
    gx, s = _client(FakeResponse(200, _row(read="documents/5/")))
    result = gx.upload_document(pdf, project=12, category="MM", title="Memo")
    method, url, kw = s.calls[0]
    assert (method, url) == ("POST", "http://t/api/v2/documents/")
    assert kw["files"] == {"document": ("memo.pdf", b"%PDF-1.4 x")}
    assert kw["data"] == {"project": "12", "category": "MM", "file_name": "memo.pdf",
                          "title": "Memo"}
    assert kw["headers"]["Authorization"] == "Grant gdbg_x"
    assert "Content-Type" not in kw["headers"]
    assert result.write_id == "w1"
    assert result.rows[0]["result"]["read"] == "documents/5/"


def test_upload_photo_from_bytes_needs_a_name():
    gx, _s = _client()
    with pytest.raises(ValueError):
        gx.upload_photo(b"\x89PNG", project=1)


def test_attach_drill_box_image_sends_attach_to_as_json():
    gx, s = _client(FakeResponse(200, _row()))
    gx.attach_drill_box_image(88, b"\xff\xd8\xff", project=3, file_name="box.jpg")
    _m, url, kw = s.calls[0]
    assert url == "http://t/api/v2/photos/"
    assert json.loads(kw["data"]["attach_to"]) == {"model": "DrillPhoto", "id": 88}
    assert kw["data"]["category"] == "DH"
    assert kw["files"] == {"image": ("box.jpg", b"\xff\xd8\xff")}


def test_a_refused_upload_request_raises_write_refused():
    gx, _s = _client(FakeResponse(403, {"reason_code": "person_key_required",
                                        "detail": "x", "remedy": "y"}))
    with pytest.raises(geodb.WriteRefused) as err:
        gx.upload_photo(b"x", project=1, file_name="a.png")
    assert err.value.reason_code == "person_key_required"


def _start(blocks, host="acct.blob.core.windows.net"):
    return {"model": "ProjectFile", "intent": "upload_start", "dry_run": False,
            "write_id": None, "summary": {"ready": 1},
            "rows": [{"index": 0, "status": "ready", "result": {
                "slot": "S", "storage_host": host, "blocks": blocks,
                "put": {"method": "PUT",
                        "url_template": f"https://{host}/c/k?comp=block&blockid={{block_id}}&sig=x"}}}]}


def test_upload_project_file_puts_each_block_without_the_key_then_commits(tmp_path):
    f = tmp_path / "pit.glb"
    f.write_bytes(b"glTF" + b"0123456789")
    blocks = [{"id": "YQ==", "offset": 0, "length": 8},
              {"id": "Yg==", "offset": 8, "length": 6}]
    commit = {"model": "ProjectFile", "intent": "upload_commit", "write_id": "w9",
              "summary": {"created": 1}, "rows": [{"index": 0, "status": "created",
                                                   "id": 4, "result": {"read": "project-files/4/"}}]}
    gx, s = _client(FakeResponse(200, _start(blocks)), FakeResponse(201, {}),
                    FakeResponse(201, {}), FakeResponse(200, commit))
    result = gx.upload_project_file(f, project=12, category="3D")
    start_body = s.calls[0][2]["json"]
    assert start_body["intent"] == "upload_start"
    assert start_body["records"] == [{"project": 12, "file_name": "pit.glb", "size": 14,
                                      "category": "3D"}]
    puts = [c for c in s.calls if c[0] == "PUT"]
    assert [p[2]["data"] for p in puts] == [b"glTF0123", b"456789"]
    assert puts[0][1].endswith("blockid=YQ%3D%3D&sig=x")
    assert all("headers" not in p[2] for p in puts), "no key goes to the storage host"
    assert s.calls[-1][2]["json"] == {"model": "ProjectFile", "intent": "upload_commit",
                                      "records": [{"slot": "S"}]}
    assert result.write_id == "w9"


def test_an_unreachable_storage_host_aborts_and_says_what_to_do(tmp_path):
    f = tmp_path / "grid.tif"
    f.write_bytes(b"II*\x00rest")
    blocks = [{"id": "YQ==", "offset": 0, "length": 8}]
    abort = {"model": "ProjectFile", "intent": "upload_abort", "summary": {"aborted": 1},
             "rows": [{"index": 0, "status": "aborted"}]}
    gx, s = _client(FakeResponse(200, _start(blocks)),
                    requests.ConnectionError("blocked by proxy"), FakeResponse(200, abort))
    with pytest.raises(StorageUnreachable) as err:
        gx.upload_project_file(f, project=12, category="MG")
    assert s.calls[-1][2]["json"]["intent"] == "upload_abort"
    message = str(err.value)
    assert "acct.blob.core.windows.net" in message
    assert "local agent" in message and "web app" in message and "All domains" in message


def test_a_start_the_server_refused_is_returned_not_uploaded(tmp_path):
    f = tmp_path / "x.exe"
    f.write_bytes(b"MZ")
    refused = {"model": "ProjectFile", "intent": "upload_start", "write_id": None,
               "summary": {"refused": 1}, "rows": [{"index": 0, "status": "refused",
                                                    "reason_code": "file_type_not_allowed"}]}
    gx, s = _client(FakeResponse(200, refused))
    result = gx.upload_project_file(f, project=12)
    assert result.refused[0]["reason_code"] == "file_type_not_allowed"
    assert len(s.calls) == 1


# --- 0.3.4: an interrupted upload is re-sent under the SAME Idempotency-Key ---
# A 78 MB upload hit a Cloudflare 524 AFTER it had landed (2026-10-14); a blind
# retry would have stored it twice. The server replays a key's first answer.

@pytest.fixture
def no_wait(monkeypatch):
    waits = []
    monkeypatch.setattr("geodb.uploads.time.sleep", waits.append)
    return waits


def _doc(tmp_path):
    pdf = tmp_path / "big.pdf"
    pdf.write_bytes(b"%PDF-1.4 big")
    return pdf


def _keys(s):
    return [kw["headers"]["Idempotency-Key"] for _m, _u, kw in s.calls]


def test_the_same_file_twice_sends_the_same_derived_key(tmp_path, no_wait):
    gx, s = _client(FakeResponse(200, _row()), FakeResponse(200, _row()))
    gx.upload_document(_doc(tmp_path), project=12, category="RP")
    gx.upload_document(_doc(tmp_path), project=12, category="RP")
    keys = _keys(s)
    assert keys[0].startswith("upload-document-") and keys[0] == keys[1]
    assert len(keys[0]) <= 255


def test_different_content_project_name_or_target_changes_the_key(tmp_path, no_wait):
    gx, s = _client(*[FakeResponse(200, _row()) for _ in range(5)])
    gx.upload_document(b"one", project=12, category="RP", file_name="a.pdf")
    gx.upload_document(b"two", project=12, category="RP", file_name="a.pdf")
    gx.upload_document(b"one", project=13, category="RP", file_name="a.pdf")
    gx.upload_document(b"one", project=12, category="RP", file_name="b.pdf")
    gx.upload_document(b"one", project=12, file_name="a.pdf",
                       attach_to={"model": "Certificate", "id": 4})
    assert len(set(_keys(s))) == 5


def test_an_explicit_key_wins_over_the_derived_one(tmp_path, no_wait):
    gx, s = _client(FakeResponse(200, _row()))
    gx.upload_document(_doc(tmp_path), project=12, category="RP", idempotency_key="mine-2")
    assert _keys(s) == ["mine-2"]


def test_a_large_file_is_hashed_in_chunks_and_a_photo_gets_a_derived_key(no_wait):
    from geodb.uploads import _HASH_CHUNK
    big = b"x" * (2 * _HASH_CHUNK + 5)
    gx, s = _client(FakeResponse(200, _row()), FakeResponse(200, _row()))
    gx.upload_photo(big, project=1, file_name="a.jpg")
    gx.upload_photo(big, project=1, file_name="a.jpg")
    k = _keys(s)
    assert k[0] == k[1] and k[0].startswith("upload-photo-")


def test_the_docstring_example_matches_the_answer(tmp_path):
    gx, _s = _client(FakeResponse(200, {
        "model": "Document", "write_id": "w1", "summary": {"created": 1},
        "rows": [{"index": 0, "status": "created", "id": 345,
                  "result": {"read": "documents/345/"}}]}))
    r = gx.upload_document(_doc(tmp_path), project=12, category="RP")
    assert r.id == r.rows[0]["id"] == 345
    assert isinstance(r.rows[0]["result"]["read"], str)
    assert r.rows[0]["result"]["read"] == "documents/345/"
    assert "result.id" in gx.upload_document.__doc__


def test_an_edge_timeout_is_re_sent_under_the_same_key(tmp_path, no_wait):
    gx, s = _client(FakeResponse(524, None), FakeResponse(200, _row(read="documents/9/")))
    result = gx.upload_document(_doc(tmp_path), project=12, category="RP")
    assert result.rows[0]["status"] == "created"
    keys = {kw["headers"]["Idempotency-Key"] for _m, _u, kw in s.calls}
    assert len(s.calls) == 2 and len(keys) == 1
    assert no_wait == [2]


def test_a_dropped_connection_is_re_sent_and_a_named_key_is_used(tmp_path, no_wait):
    gx, s = _client(requests.ConnectionError("reset"), FakeResponse(200, _row()))
    gx.upload_photo(_doc(tmp_path), project=12, idempotency_key="mine-1")
    assert [kw["headers"]["Idempotency-Key"] for _m, _u, kw in s.calls] == ["mine-1", "mine-1"]


def test_a_refusal_is_not_re_sent(tmp_path, no_wait):
    gx, s = _client(FakeResponse(200, _row(status="refused")))
    result = gx.upload_document(_doc(tmp_path), project=12, category="RP")
    assert result.rows[0]["status"] == "refused" and len(s.calls) == 1 and no_wait == []


def test_it_gives_up_after_the_last_wait(tmp_path, no_wait):
    gx, s = _client(*[FakeResponse(524, None)] * 4)
    with pytest.raises(geodb.WriteRefused):
        gx.upload_document(_doc(tmp_path), project=12, category="RP")
    assert len(s.calls) == 4 and no_wait == [2, 5, 15]


# --- 0.3.5: a certificate's own file beside its lab job (server W2b) ---------
# The server's upload door: attach_to {"model": "Certificate", "id": N} as a JSON
# string in the multipart form links the document to that certificate (same
# project), and the category then defaults to CT (protocol/writes/upload_face.py).

def test_upload_document_attaches_to_a_certificate_and_category_defaults_server_side():
    gx, s = _client(FakeResponse(200, _row(read="documents/9/")))
    gx.upload_document(b"%PDF-1.7", project=12, file_name="lab_certificate.pdf",
                       attach_to={"model": "Certificate", "id": 412})
    _m, url, kw = s.calls[0]
    assert url == "http://t/api/v2/documents/"
    assert json.loads(kw["data"]["attach_to"]) == {"model": "Certificate", "id": 412}
    assert "category" not in kw["data"]          # the server gives it CT
    assert kw["files"] == {"document": ("lab_certificate.pdf", b"%PDF-1.7")}


def test_upload_document_attach_to_keeps_a_category_you_send():
    gx, s = _client(FakeResponse(200, _row()))
    gx.upload_document(b"a,b\n", project=12, category="QC", file_name="qc.csv",
                       attach_to={"model": "Certificate", "id": 3}, dry_run=True)
    data = s.calls[0][2]["data"]
    assert data["category"] == "QC" and data["dry_run"] == "true"
    assert json.loads(data["attach_to"]) == {"model": "Certificate", "id": 3}


def test_upload_document_needs_a_category_unless_it_attaches():
    gx, s = _client()
    with pytest.raises(ValueError, match="category"):
        gx.upload_document(b"%PDF", project=12, file_name="x.pdf")
    assert s.calls == []


def test_upload_document_keeps_category_positional():
    gx, s = _client(FakeResponse(200, _row()))
    gx.upload_document(b"%PDF", 12, "RP", file_name="r.pdf")
    assert s.calls[0][2]["data"]["category"] == "RP"
    assert "attach_to" not in s.calls[0][2]["data"]
