"""
The geoDB Open Exploration Protocol Python client.

    import geodb
    gx = geodb.Client(token="gdbg_...", base_url="https://api.geodb.io")
    df = gx.collars().to_dataframe()

A ``Client`` authenticates with an access grant (``Authorization: Grant
<token>``) scoped to the project(s) it was given. geoDB keeps no current
project between calls: when the key reads several, name one on every read —
``gx.collars(project=12)`` — or the server answers ``ProjectRequired`` with the
choices; ``company=`` names a company (the company-level tables), and
``scope="company", company=…`` reads every project of one company. An interval
table over a project with several sets answers ``SetChoiceRequired`` until you
name one (``set=<id or name>``) or ask for all (``set="all"``). Knox tokens work
too (``auth_scheme="Token"``) for first-party use.
"""

import time

from ._tls import new_session
from .errors import (AuthError, BatchTooLarge, GeodbError, NotFoundError, APIError,
                     ExportConcurrency, ExportError, ExportInterrupted, ProtocolVersionMismatch,
                     Throttled, WriteRefused, error_for, write_refused_for)
from .datasets import DatasetsMixin
from .modelling import ModellingMixin
from .reads import ReadsMixin
from .uploads import UploadsMixin
from .writes import (WriteResult, batch_rows, idempotency_header, merge_batch_answers,
                     rows_from)

__all__ = ["Client", "PROTOCOL_VERSION", "client_requirement"]

#: The protocol version this client was built for (geoDB's
#: ``api/protocol_version.py``). Sent on every request and compared with the
#: server's ``X-GeoDB-Protocol-Version``: a different major.minor raises
#: :class:`ProtocolVersionMismatch` naming the install line.
PROTOCOL_VERSION = "0.3.3"
VERSION_HEADER = "X-GeoDB-Protocol-Version"


def _minor(version):
    try:
        major, minor = (int(p) for p in str(version).split(".")[:2])
        return major, minor
    except (TypeError, ValueError):
        return None


def client_requirement(version):
    """The geodb-client releases that speak protocol ``version``."""
    major, minor = _minor(version)
    return f"geodb-client>={major}.{minor},<{major}.{minor + 1}"

#: The records door's batch limit for every record type (``describe(model)
#: ["batch_limit"]``). A write over it asks describe for the exact limit
#: first; the notes and report faces have smaller limits, which the server's
#: ``batch_too_large`` refusal reports (raised as :class:`BatchTooLarge`).
DEFAULT_BATCH_LIMIT = 1000

#: Intents whose dry run is never split: the count the user says yes to (what
#: a retract takes with it, what an undo or a restore brings back) must come
#: from ONE request.
UNSPLIT_INTENTS = ("retract", "restore", "undo")

_DEFAULT_TIMEOUT = 60
_DEFAULT_BASE = "https://api.geodb.io"
_DEFAULT_PREFIX = "/api/v2"


class Paginated:
    """A lazy iterator over a v2 LimitOffset endpoint.

    Iterate for records; call :meth:`to_dataframe` to pull everything into a
    pandas DataFrame. Pages come in ORDER. Once the first page says the total
    (``count``), the rest are fetched ``parallel`` at a time (default 4) by
    offset; ``parallel=1`` — or ``skip_count=True``, which asks the server not
    to count — follows ``next`` one page at a time.
    """

    def __init__(self, client, path, params=None, page_size=500, *, parallel=None):
        self._client = client
        self._path = path
        self._params = dict(params or {})
        self._params.setdefault("limit", page_size)
        if self._params.get("skip_count") in (True, "1", "true", "True", 1):
            self._params["skip_count"] = "1"
        elif self._params.get("skip_count") in (False, None, "0", "false", 0):
            self._params.pop("skip_count", None)
        self._parallel = max(1, int(parallel if parallel is not None
                                    else getattr(client, "parallel", 4)))
        self._count = None
        #: The first page's envelope keys other than ``results`` (``withheld``,
        #: ``limit_clamped``, …) — what the server said about the whole read.
        self.envelope = {}

    # -- page links -------------------------------------------------------
    def _link(self, next_link, **changes):
        """A page link built on the CONFIGURED base URL (the key only ever
        goes there), carrying the query of the server's ``next`` link —
        every parameter the read sent, repeated ones kept — with ``changes``
        applied."""
        from urllib.parse import parse_qsl, urlencode, urlsplit
        pairs = [(k, v) for k, v in parse_qsl(urlsplit(next_link).query,
                                              keep_blank_values=True)
                 if k not in changes]
        pairs += [(k, str(v)) for k, v in changes.items()]
        return self._client._url(self._path) + "?" + urlencode(pairs, doseq=True)

    @staticmethod
    def _step(next_link):
        """``(offset, page size)`` the server's ``next`` link names — the
        stride is the server's page size, never the first page's length (a
        page may come back short)."""
        from urllib.parse import parse_qs, urlsplit
        query = parse_qs(urlsplit(next_link).query)
        try:
            return int(query["offset"][-1]), int(query["limit"][-1])
        except (KeyError, ValueError, IndexError):
            return None

    def _pages_by_offset(self, data):
        """The pages after the first when its total is known, fetched
        ``parallel`` at a time and yielded IN ORDER (each page's whole
        envelope); None when they cannot be (no count, no next page,
        skip_count, parallel=1, a next link without offset/limit). A page that
        fails raises its error where it falls — the pages before it are
        yielded, nothing after it, never a silent gap."""
        step = self._step(data["next"]) if data.get("next") else None
        if (self._parallel < 2 or step is None or self._count is None
                or "skip_count" in self._params):
            return None
        first_offset, size = step
        if size < 1:
            return None
        offsets = range(first_offset, self._count, size)
        if not offsets:
            return None
        from concurrent.futures import ThreadPoolExecutor
        next_link = data["next"]

        def page(offset):
            return self._client._get_url(self._link(next_link, limit=size, offset=offset))

        def pages():
            with ThreadPoolExecutor(max_workers=self._parallel) as pool:
                for result in pool.map(page, offsets):
                    yield result
        return pages()

    def __iter__(self):
        params = dict(self._params)
        url = self._client._url(self._path)
        data = self._client._get_url(url, params=params)
        if not isinstance(data, dict) or "results" not in data:
            # non-paginated payload (shouldn't happen on v2 list endpoints)
            for row in (data if isinstance(data, list) else [data]):
                yield row
            return
        if data.get("count") is not None:
            self._count = data["count"]       # the envelope's total, kept
        self.envelope = {k: v for k, v in data.items() if k != "results"}
        for row in data["results"]:
            yield row
        rest = self._pages_by_offset(data)
        if rest is not None:
            for page in rest:
                for row in page.get("results") or []:
                    yield row
                data = page
        # Follow ``next`` from wherever the pages stopped: the sequential read,
        # or rows added past the first page's count during a parallel one.
        while data.get("next"):
            data = self._client._get_url(self._link(data["next"]))
            for row in data.get("results") or []:
                yield row

    def to_dataframe(self):
        """Materialise all records into a :class:`pandas.DataFrame`."""
        import pandas as pd
        return pd.DataFrame(list(self))

    def count(self):
        """Total matching records: the list envelope's ``count`` — no extra
        round trip once the rows were read; otherwise one ``limit=1`` page."""
        if self._count is None:
            params = {k: v for k, v in self._params.items() if k != "skip_count"}
            data = self._client._get(self._path, params={**params, "limit": 1})
            self._count = data.get("count") if isinstance(data, dict) else None
        return self._count


class Asset:
    """A STAC asset — download it via the authenticated short-SAS redirect."""

    def __init__(self, client, key, data):
        self.key = key
        self.href = data.get("href")
        self.type = data.get("type")
        self.roles = data.get("roles", [])
        self.title = data.get("title")
        self.size = data.get("file:size")
        self._client = client
        self._raw = data

    def download(self, path, chunk_size=1 << 20):
        """Stream this asset to ``path`` (follows the 302 to a short-lived URL)."""
        return self._client._download(self.href, path, chunk_size=chunk_size)

    def __repr__(self):
        return f"<Asset {self.key} {self.type or ''}>"


class StacItem:
    """A STAC item with convenient asset access."""

    def __init__(self, client, data):
        self._client = client
        self._raw = data
        self.id = data.get("id")
        self.collection = data.get("collection")
        self.geometry = data.get("geometry")
        self.bbox = data.get("bbox")
        self.properties = data.get("properties", {})
        self.assets = {k: Asset(client, k, v) for k, v in data.get("assets", {}).items()}

    def asset(self, key):
        """Return the named :class:`Asset`, or ``None``."""
        return self.assets.get(key)

    def __repr__(self):
        return f"<StacItem {self.id} ({self.collection})>"


class StacCatalog:
    """Walk the project's STAC 1.1 catalog (the assets lane)."""

    def __init__(self, client):
        self._client = client

    def landing(self):
        """The STAC landing Catalog (dict)."""
        return self._client._get("/stac/")

    def collections(self):
        """List collection dicts."""
        return self._client._get("/stac/collections/").get("collections", [])

    def collection(self, collection_id):
        return self._client._get(f"/stac/collections/{collection_id}/")

    def items(self, collection_id, **filters):
        """Iterate :class:`StacItem` for a collection (paged)."""
        path = f"/stac/collections/{collection_id}/items/"
        params = dict(filters)
        params.setdefault("limit", 100)
        url = self._client._url(path)
        first = True
        while url:
            fc = self._client._get_url(url, params=params if first else None)
            first = False
            for feat in fc.get("features", []):
                yield StacItem(self._client, feat)
            nxt = [l["href"] for l in fc.get("links", []) if l.get("rel") == "next"]
            url = nxt[0] if nxt else None

    def item(self, collection_id, item_id):
        data = self._client._get(
            f"/stac/collections/{collection_id}/items/{item_id}/")
        return StacItem(self._client, data)


#: Seconds between status polls when a 202 carries no ``Retry-After`` (the
#: server's own value is 10; every poll counts against the key's hourly rate).
_POLL_FALLBACK_SECONDS = 10
#: Seconds before re-asking for a slot when a 429 carries no ``Retry-After``.
_SLOT_FALLBACK_SECONDS = 30
_INFLIGHT = ("queued", "running")


def _retry_after(headers):
    try:
        value = int((headers or {}).get("Retry-After"))
    except (TypeError, ValueError):
        return None
    return value if value >= 0 else None


def _interrupted(message):
    """Whether an export's error says its build was interrupted (the server's
    ``liveness.interrupted_error_message``: "… was interrupted. Create the
    export again …")."""
    return "interrupted" in (message or "").lower()


def _error_id(message):
    import re
    match = re.search(r"error_id=([0-9A-Za-z_-]+)", message or "")
    return match.group(1) if match else None


#: What a job's ``settle(data)`` answers to keep polling, or to restart the
#: stall clock (the job was created again).
_PENDING = object()
_RESTARTED = object()


def _sleep_capped(seconds, start, timeout):
    """Sleep ``seconds``, never past the hard cap (``start`` + ``timeout``)."""
    remaining = timeout - (time.monotonic() - start)
    seconds = min(seconds, max(remaining, 0))
    if seconds > 0:
        time.sleep(seconds)


def _wait_job(job, settle, *, poll_seconds=None, timeout=3 * 3600, stall_timeout=900,
              on_progress=None):
    """THE wait for a job the server builds in the background — an export
    (:meth:`ExportJob.wait`) or a dataset rehearsal / write / undo
    (``geodb.datasets.DatasetJob``). One loop, so both poll alike:

    * ``job.status()`` is one poll; it refreshes the job (its progress and
      ``job.retry_after``, the server's ``Retry-After`` while in flight);
    * ``on_progress(job)`` after every poll;
    * ``settle(data)`` decides: :data:`_PENDING` keeps polling,
      :data:`_RESTARTED` keeps polling with the stall clock reset, anything
      else is returned (or ``settle`` raises);
    * the next poll follows the server's ``Retry-After`` (10 s when absent; a
      smaller ``poll_seconds`` is raised to it); a 429 ``throttled`` poll waits
      its own ``Retry-After`` and polls again;
    * ``stall_timeout``: give up when ``job.progress_key()`` did not change for
      that long (``job.stalled(stall_timeout)`` is raised) — except while the
      server says the job is waiting its turn (``job.waiting_for``, a dataset
      job queued behind another on its project: up to 30 min of nothing
      moving, by design); ``timeout`` is the hard cap on the whole wait
      (``job.timed_out(timeout)``)."""
    clock = time.monotonic
    start = last_moved = clock()
    last_seen = None
    while True:
        try:
            data = job.status()
        except Throttled as exc:
            data = None
            _sleep_capped(exc.retry_after if exc.retry_after is not None
                          else _POLL_FALLBACK_SECONDS, start, timeout)
        if data is not None:
            if on_progress is not None:
                on_progress(job)
            verdict = settle(data)
            if verdict is _RESTARTED:
                last_moved, last_seen = clock(), None
                continue
            if verdict is not _PENDING:
                return verdict
            seen = job.progress_key()
            if seen != last_seen or getattr(job, "waiting_for", None):
                last_seen, last_moved = seen, clock()
        now = clock()
        if now - start >= timeout:
            raise job.timed_out(timeout)
        if now - last_moved >= stall_timeout:
            raise job.stalled(stall_timeout)
        if data is None:
            continue
        if poll_seconds is None:
            wait = job.retry_after if job.retry_after is not None else _POLL_FALLBACK_SECONDS
        else:
            wait = max(poll_seconds, job.retry_after or 0)
        _sleep_capped(wait, start, timeout)


def _pause(seconds):
    """One deliberate wait between re-sends (the module clock tests replace)."""
    if seconds > 0:
        time.sleep(seconds)


class ExportJob:
    """A bulk export job of one project's WHOLE table, for analysis — never to
    check an import (the write's dry run answers that). Poll it to completion
    with :meth:`wait`, then :meth:`download` the file.

    While it builds, each status poll refreshes ``state``, ``progress_pct``,
    ``rows_done``, ``rows_total``, ``progress_message`` and
    ``elapsed_seconds`` on the job.
    """

    def __init__(self, client, create_response, create_body=None):
        self._client = client
        self._create_body = create_body
        self.progress_pct = self.rows_done = self.rows_total = None
        self.progress_message = None
        self.elapsed_seconds = None
        #: The server's ``Retry-After`` on the last 202 poll (seconds), if any.
        self.retry_after = None
        #: How many times :meth:`wait` created the export again after the
        #: server reported its build interrupted, and the ``error_id`` of each.
        self.restarts = 0
        self.interrupted_error_ids = []
        #: The guide sections to read before reporting from this table
        #: (``[{topic, section, url, why}]``; fetch one with
        #: ``client.guide(topic, section)``) and what the file merged — both
        #: from the job's status.
        self.see_guide = []
        self.notes = {}
        self._adopt(create_response)

    def _adopt(self, create_response):
        self.id = create_response.get("id")
        self.model = create_response.get("model")
        self.format = create_response.get("format")
        self.state = create_response.get("state", "queued")
        self.reused = create_response.get("reused")
        self._status_url = create_response.get("status_url")

    def status(self):
        """Current status dict (``state`` plus progress / download_url); the
        job's own attributes are refreshed from it."""
        data, headers = self._client._poll(f"/exports/{self.id}/")
        self.state = data.get("state", self.state)
        for key in ("progress_pct", "rows_done", "rows_total", "progress_message",
                    "elapsed_seconds"):
            if key in data:
                setattr(self, key, data[key])
        self.retry_after = _retry_after(headers) if self.state in _INFLIGHT else None
        self.see_guide = data.get("see_guide") or self.see_guide
        self.notes = data.get("notes") or self.notes
        return data

    def wait(self, poll_seconds=None, timeout=3 * 3600, *, stall_timeout=900,
             on_progress=None, restart_interrupted=1):
        """Block until the job is ``done`` (returns self), or raise.

        Args:
            poll_seconds: seconds between polls when the server names none.
                Each 202 poll is followed after the server's ``Retry-After``
                (10 s when absent); a smaller ``poll_seconds`` is raised to it.
            timeout: the HARD cap on the whole wait (seconds, default 3 h).
            stall_timeout: give up when NOTHING moved for this long (seconds,
                default 900): any change in ``state``, ``rows_done``,
                ``progress_pct`` or ``progress_message`` restarts the clock, so
                a large table that keeps building is waited for.
            on_progress: called with the job after every poll — read
                ``job.state``, ``job.rows_done`` / ``job.rows_total``,
                ``job.progress_pct``, ``job.progress_message``.
            restart_interrupted: how many times to create the export again
                when the server reports its build interrupted (the machine
                building it stopped; the job will never finish). Default 1,
                never silently: each restart warns (``RuntimeWarning``) and is
                counted in ``job.restarts``; the job takes the new job's id.
                Past it, :class:`geodb.ExportInterrupted` ("create the export
                again"). 0 raises at the first interruption.

        Raises :class:`geodb.ExportError` on a failed build, an empty export,
        a stall or the hard cap. A 429 ``throttled`` poll waits its
        ``Retry-After`` and polls again. (The loop is THE one the dataset
        jobs wait on too: ``_wait_job``.)
        """
        def settle(data):
            state = data.get("state")
            if state == "done":
                self.state = "done"
                if data.get("empty"):
                    raise ExportError("Export contained no data.")
                return self
            if state == "error":
                message = data.get("error_message") or "Export failed."
                if not _interrupted(message):
                    raise ExportError(message)
                self.interrupted_error_ids.append(_error_id(message))
                if self.restarts >= restart_interrupted or self._create_body is None:
                    raise ExportInterrupted(self.id, message, _error_id(message))
                self._restart(message)
                return _RESTARTED
            return _PENDING

        return _wait_job(self, settle, poll_seconds=poll_seconds, timeout=timeout,
                         stall_timeout=stall_timeout, on_progress=on_progress)

    # -- what _wait_job asks of a job -----------------------------------------
    def progress_key(self):
        """What counts as movement for the stall clock."""
        return (self.state, self.rows_done, self.progress_pct, self.progress_message)

    def timed_out(self, timeout):
        return ExportError(f"Export {self.id} did not finish within {timeout} s "
                           f"(state {self.state}, {self.rows_done} of "
                           f"{self.rows_total} rows).")

    def stalled(self, stall_timeout):
        return ExportError(f"Export {self.id} made no progress for {stall_timeout} s "
                           f"(state {self.state}, {self.rows_done} of "
                           f"{self.rows_total} rows).")

    def _restart(self, message):
        """Create the same export again and wait on the new job (one line of
        warning: never a silent retry)."""
        import warnings
        old = self.id
        warnings.warn(f"geodb-client: export {old} ({self.model}) was interrupted on the "
                      f"server (error_id={_error_id(message)}); creating it again "
                      f"(restart {self.restarts + 1}).", RuntimeWarning, stacklevel=3)
        self._adopt(self._client._create_export(self._create_body))
        self.restarts += 1
        self.progress_pct = self.rows_done = self.progress_message = None

    def download(self, path, chunk_size=1 << 20):
        """Download the finished artifact (follows the short-SAS 302)."""
        url = self._client._url(f"/exports/{self.id}/download/")
        return self._client._download(url, path, chunk_size=chunk_size)


class Client(UploadsMixin, DatasetsMixin, ModellingMixin, ReadsMixin):
    """A grant-scoped geoDB protocol client.

    Args:
        token: the access grant (``gdbg_…``) or a Knox token.
        base_url: the geoDB base URL (default ``https://api.geodb.io``).
        auth_scheme: ``"Grant"`` (default) or ``"Token"`` for Knox first-party use.
        api_prefix: path prefix for the v2 API (default ``/api/v2``; use ``/v2``
            behind the api.* subdomain rewrite).
        timeout: per-request timeout (seconds).
        parallel: pages fetched at once when a list's total is known
            (default 4; 1 reads one page at a time).
        os_trust_store: verify TLS against the operating system's certificate
            store (``truststore``; default True), so the client works behind
            HTTPS-inspecting antivirus and corporate proxies. Without
            truststore (Python 3.9, or not installed) it falls back to certifi
            after one warning; ``False`` uses certifi. Only this client's own
            session is changed (``tls_trust`` says ``"os"`` or ``"certifi"``);
            a ``session=`` you pass is used as it is (``"caller"``).
    """

    def __init__(self, token, base_url=_DEFAULT_BASE, *, auth_scheme="Grant",
                 api_prefix=_DEFAULT_PREFIX, timeout=_DEFAULT_TIMEOUT, session=None,
                 check_protocol=True, parallel=4, os_trust_store=True):
        if not token:
            raise ValueError("token is required")
        #: Compare the server's protocol version with :data:`PROTOCOL_VERSION`
        #: (once, on the first response that carries it).
        self.check_protocol = check_protocol
        self.parallel = max(1, int(parallel))
        self.server_protocol_version = None
        self.base_url = base_url.rstrip("/")
        self.api_prefix = "/" + api_prefix.strip("/")
        self.timeout = timeout
        self._auth_header = f"{auth_scheme} {token}"
        if session is not None:
            self._session, self.tls_trust = session, "caller"
        else:
            self._session, self.tls_trust = new_session(os_trust_store)
        #: The exports this client started that had not finished when last
        #: seen — what a 429 ``export_concurrency`` waits on.
        self._export_jobs = []

    # ── HTTP core ──────────────────────────────────────────────────────────
    def _url(self, path):
        return f"{self.base_url}{self.api_prefix}/{path.lstrip('/')}"

    def _headers(self):
        return {"Authorization": self._auth_header, "Accept": "application/json",
                VERSION_HEADER: PROTOCOL_VERSION}

    def _check_protocol(self, resp):
        """Raise :class:`ProtocolVersionMismatch` when the server's protocol
        major.minor differs from the one this client speaks. A response
        without the header (an older server, a proxy page) is not judged."""
        if not self.check_protocol:
            return
        server = self.server_protocol_version
        if server is None:
            headers = getattr(resp, "headers", None) or {}
            server = headers.get(VERSION_HEADER)
            if not server:
                return
            self.server_protocol_version = server
        # Raised on EVERY call once known (review #2 nit), never just the first.
        if _minor(server) is not None and _minor(server) != _minor(PROTOCOL_VERSION):
            raise ProtocolVersionMismatch(server, PROTOCOL_VERSION,
                                          f'pip install "{client_requirement(server)}"')

    def _get(self, path, params=None, raw_status=False):
        return self._get_url(self._url(path), params=params, raw_status=raw_status)

    def _get_url(self, url, params=None, raw_status=False):
        resp = self._session.get(url, params=params, headers=self._headers(),
                                 timeout=self.timeout)
        self._check_protocol(resp)
        return self._handle(resp, raw_status=raw_status)

    def _poll(self, path, *, records=False):
        """``(body, headers)`` of a job status poll: 202 in flight; 200 once
        it ended — an export ``done``, a dataset job ``done`` OR ``failed`` /
        ``cancelled`` (its refusal's ``reason_code`` and original
        ``status_code`` top-level: the BODY says which, ``DatasetJob.wait``
        settles it); 500 with ``state: error`` an export that failed (a
        dataset job on an older server too). Any other refusal raises its
        typed exception (a 429 ``throttled`` too; ``records``: see
        :meth:`_refused`)."""
        resp = self._session.get(self._url(path), headers=self._headers(),
                                 timeout=self.timeout)
        self._check_protocol(resp)
        if resp.status_code in (200, 202, 500):
            body = self._body(resp)
            # A failed job answers 500 WITH its status (an export's "state", a
            # dataset job's "status"); a bare 500 is an error page.
            if isinstance(body, dict) and (resp.status_code != 500 or "state" in body
                                           or "status" in body):
                return body, getattr(resp, "headers", None) or {}
            if resp.status_code != 500:
                return {}, getattr(resp, "headers", None) or {}
        raise self._refused(resp, records=records)

    def _refused(self, resp, *, records=False):
        """THE exception for a refused GET (:func:`errors.error_for`). On a
        records path (``records``: a dataset job's poll or detail file) a 403
        is the records door's own: :class:`geodb.WriteForbidden` — the class
        the same refusal raises when it answers the POST (e.g.
        ``project_not_in_scope`` once the key lost the job's project)."""
        if records and resp.status_code == 403:
            return write_refused_for(403, self._body(resp), resp.url,
                                     headers=getattr(resp, "headers", None))
        return error_for(resp.status_code, self._body(resp), resp.url,
                         text=resp.text[:300], headers=getattr(resp, "headers", None))

    def _post(self, path, json=None):
        resp = self._session.post(self._url(path), json=json,
                                  headers=self._headers(), timeout=self.timeout)
        self._check_protocol(resp)
        return self._handle(resp)

    @staticmethod
    def _body(resp):
        try:
            return resp.json()
        except ValueError:
            return None

    def _handle(self, resp, raw_status=False):
        # Export status uses 202 (running) / 200 (done) / 500 (error) as signal.
        if raw_status and resp.status_code in (200, 202, 500):
            try:
                return resp.json()
            except ValueError:
                return {}
        if not resp.ok:
            # One exception class per kind of refusal, each carrying the
            # server's reason_code + remedy (errors.error_for).
            raise error_for(resp.status_code, self._body(resp), resp.url,
                            text=resp.text[:300], headers=resp.headers)
        if resp.content:
            return resp.json()
        return {}

    def _download(self, url, path, chunk_size=1 << 20, *, records=False, typed=False):
        # The first hop is the authenticated asset/export redirect endpoint. Do
        # NOT auto-follow: the 302 Location is a self-authenticating URL (a
        # short-lived signed blob URL in prod, or a dev media URL) and the grant
        # token must never travel to it — the read-only grant gate rejects the
        # grant header on any non-API path (a same-host dev redirect would 403).
        # So resolve the redirect ourselves and fetch the target UNauthenticated.
        resp = self._session.get(url, headers=self._headers(),
                                 allow_redirects=False, timeout=self.timeout)
        if records and resp.status_code in (401, 403):
            raise self._refused(resp, records=True)          # the API's own refusal, typed
        if typed and resp.status_code >= 400:
            raise self._refused(resp)                        # any refusal, as its typed exception
        if resp.status_code in (301, 302, 303, 307, 308):
            target = resp.headers.get("Location")
            if not target:
                raise APIError(resp.status_code, "redirect without Location", url)
            from urllib.parse import urljoin
            resp = self._session.get(urljoin(url, target), stream=True,
                                     timeout=self.timeout)
        if resp.status_code in (401, 403):
            raise AuthError("Access denied downloading asset.")
        if resp.status_code == 404:
            raise NotFoundError(f"Asset not found: {url}")
        resp.raise_for_status()
        with resp:
            with open(path, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=chunk_size):
                    if chunk:
                        fh.write(chunk)
        return path

    # ── Records lane ───────────────────────────────────────────────────────
    def project(self):
        """The credential's context (dict): its companies and projects (each
        with its per-family set counts), whether it may write, its limits."""
        return self._get("/grant-context/")

    grant_context = project

    def assay_results(self, project=None, *, company=None, scope=None, set=None, **filters):
        """The flat assay table — one row per sample × element × method, with
        the method, certificate and laboratory by id (join ``methods/``):
        ``gx.assay_results(project=12).to_dataframe()``. Takes the assay
        list's filters; pages of 2,000, fetched in parallel. For a WHOLE
        project, ``gx.export("assay_results", project=12)`` is faster: one
        file, every flag kept, with the method / certificate / laboratory
        names. ``element="Au"`` filters to one element; ``name=`` to the
        samples named (one, or a list sent comma-joined). Assays whose sample
        is in the Trash are withheld (the envelope's ``withheld``);
        ``include_trashed_samples="true"`` returns them, marked. A row's
        ``data_warnings`` flag a value outside its method's limits.
        ``set=<id or exact name>`` reads only the values of the samples in
        ONE sampling pass (``"all"``: no narrowing; a pass the key cannot
        read is refused, listing those it can); the same ``set=`` narrows
        ``export("assay_results", set=…)``."""
        return Paginated(self, "/assay-results/",
                         read_params(filters, project=project, company=company, scope=scope,
                                     set=set),
                         page_size=2000)

    def record_counts(self, project):
        """How many records of each type ``project`` (id or exact name) holds
        — ``GET /api/v2/record-counts/``, one small read to plan with before
        any table is read: ``{"project", "counts": {type: {"live": n,
        "in_trash": n}}, "company_wide", "in_trash_counted", "not_readable"}``.
        ``in_trash`` is counted for a key acting as a person only; the
        company-wide catalogs (laboratories, methods, standards) are counted
        for the project's company and named in ``company_wide``; a type this
        key cannot read is named in ``not_readable``. A type at 0 needs no
        overlap check; a large one is read filtered (``name=`` / ``bhid=``),
        never paged whole."""
        return self._get("/record-counts/", params={"project": project})

    def methods(self, company=None, *, project=None, **filters):
        """The laboratory methods (a company-level table: name the company, or
        a project to read its company's), each with its elements, units and
        detection limits — a reference table small enough to read whole.
        ``include_trashed=True`` (a key acting as a person) also returns the
        methods in the Trash, marked ``in_trash: true``: a name a trashed
        method holds is refused on create — tell the user, offer restore."""
        return Paginated(self, "/methods/",
                         read_params(filters, project=project, company=company))

    def laboratories(self, company=None, *, project=None, **filters):
        """The laboratories (a company-level table). ``include_trashed=True``
        (a key acting as a person) also returns those in the Trash, marked
        ``in_trash: true``."""
        return Paginated(self, "/laboratories/",
                         read_params(filters, project=project, company=company))

    # ── Writing (the ONE write endpoint) ───────────────────────────────────
    # Every write is POST /api/v2/records/ with {model, intent, records}; a
    # key writes only if project() says read_only is false. Answers are per
    # ROW (WriteResult.rows / .refused); only a refusal of the whole request
    # raises WriteRefused. Each write returns a write_id that undo() reverses.

    def _records_response(self, body, idempotency_key=None, path="/records/"):
        """THE records POST: the raw response (a 401 raised). ``_records`` reads
        it as one write's answer; the dataset helpers read the dataset shapes
        from it (``geodb.datasets``)."""
        headers = self._headers()
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_header(idempotency_key)
        resp = self._session.post(self._url(path), json=body, headers=headers,
                                  timeout=self.timeout)
        self._check_protocol(resp)
        if resp.status_code == 401:
            self._handle(resp)
        return resp

    def _records(self, body, idempotency_key=None):
        resp = self._records_response(body, idempotency_key)
        if resp.status_code != 200:
            raise write_refused_for(resp.status_code, self._body(resp), resp.url,
                                    headers=getattr(resp, "headers", None))
        return WriteResult(self, self._body(resp) or {})

    def describe(self, model, project=None):
        """The live write contract for ``model``: its fields (and choices), the
        identifying fields, the set its rows belong to (with the project's
        sets and which this key may write), the coordinate rule, and which
        intents need the user's go-ahead first."""
        params = {"project": project} if project is not None else None
        return self._get(f"/records/describe/{model}/", params=params)

    def write(self, model, rows, intent="create", *, logging_set=None, project=None,
              idempotency_key=None, dry_run=False, acknowledge=None, confirm=None,
              layer=None, depth_units=None, elevation_units=None, set=None):
        """Write ``rows`` (a list of dicts or a DataFrame) through the one gate.

        Every change to the user's geoDB is this ONE call (``POST /api/v2/
        records/``), answered per row. Read the live contract first
        (:meth:`describe`), dry-run (``dry_run=True`` or :meth:`validate`), then
        send; every write that changed something returns a ``write_id`` that
        :meth:`undo` reverses.

        Args:
            model: the record type, e.g. ``"DrillCollar"``, ``"DrillSample"``,
                ``"DrillLithology"``, ``"Assay"`` (``describe`` /
                ``project()["writes"]["models"]`` list them), or one of the
                faces below.
            intent: what the write does (the intents below). Anything but
                ``"create"`` and ``"undo"`` changes what exists: dry-run first,
                tell the user exactly what will change, and send it only after
                their yes.
            logging_set: the SET the rows belong to — sent as the body's
                ``"set"``, for every set-aware family (lithology, alteration, …
                and drill-sample sets alike): an existing set's name, or
                ``{"name": "…", "create": True}`` for a new one. Required for
                set-aware models; never guess it, ask the user. ``set=`` is
                the same argument under the body's own name (as
                :meth:`export` takes it); send one of the two.
            project: the project the rows belong to (geoDB keeps no current
                project; name it).
            idempotency_key: send one (e.g. a uuid you keep) to make a retry of
                the same request safe: it replays the first answer. Any string
                works: one that is not printable ASCII (an en dash copied from
                a name) is sent as its sha256, the same header every time.
                More rows than the record type's ``batch_limit`` raise
                :class:`geodb.BatchTooLarge` before anything is sent (a dry
                run is split instead: see :meth:`validate`).
            dry_run: True validates — the same per-row outcomes, nothing written.
            acknowledge: consents the user gave, e.g.
                ``["create_catalog_entries"]``, ``["replace_values"]``,
                ``["crs_implausible"]`` (``describe`` lists them; ask first).
            confirm: the value a dry run returned for an intent that needs one
                (``"retract"`` for a retract; ``make_default_set``,
                ``make_export_set``, ``qaqc_verdict``, ``publish`` and every
                ``Project`` intent return their own).
            layer: ``VectorLayer`` only — the layer the rows (its features)
                land in: ``{"name": …, "kind": …}`` (optional
                ``display_name``, ``attribution``, ``style``, ``activate``;
                ``describe("VectorLayer")["layer"]`` lists the kinds). Each row
                is one feature: ``geometry`` (WKT) in its ``epsg``, other keys
                kept as its attributes. One write lands one new layer (a draft
                unless ``activate`` — ask first); the answer's ``layer`` gives
                its id and where the draft can be read; Undo removes it with
                its features.
            depth_units: ``"M"`` or ``"FT"`` — the unit the rows' depths and
                lengths ARE IN, whatever unit the project displays. geoDB
                stores metres and converts for you: never multiply them
                yourself. A number copied from a read is ``"M"``. Not sent:
                metres. A row's own ``length_units`` is only a LABEL and
                never converts: with no ``depth_units`` a row labelled
                other than ``"M"`` is refused ``units_conflict``; state the
                unit with ``depth_units`` (ask the user when a file states
                none). The dry run's ``units`` shows a few of your numbers as
                they will display; show the user before writing.
            elevation_units: ``"M"`` or ``"FT"`` — only when the elevations are
                in another unit than ``depth_units`` (they follow it otherwise).

        The intents (protocol 0.3, the v0.4 surface):

        * ``"create"`` — adds records; an existing record with other values is
          skipped and every differing field named (``conflicts``); never
          overwrites.
        * ``"upsert"`` — adds new records and overwrites exactly the fields
          sent on existing ones. On a long-form record (an ``Assay``'s
          results, a method's limits, a standard's certified values) it ADDS a
          value the record lacks; overwriting a stored result needs
          ``acknowledge=["replace_values"]``. Send a result as the lab wrote
          it: a below-detection ``"<0.005"``, ``"BDL"``, ``"ND"`` or a negative
          is stored as the sentinel -1 (a write never stores a limit on the
          method: the method's own limit, a floating method's per-sample
          limit, or none, as the write says); never
          send 0 or half the limit. ``"N.D."`` / ``"N/D"`` is refused
          ``ambiguous_nd``: ask the user (not detected → ``"BDL"``; not
          determined → leave the value out).
        * ``"update"`` — changes the fields sent on EXISTING records (by
          identity or geoDB ``id``); never creates. ``"field": None`` empties a
          field. A unit correction on an ``Assay`` is ONE update naming the
          ``certificate``, the ``element`` and the true ``unit``.
        * ``"retract"`` — to the Trash with everything that belongs to them;
          use :meth:`retract` (it sends ``confirm="retract"``).
        * ``"restore"`` — a removed batch back; use :meth:`restore`.
        * ``"make_default_set"`` / ``"make_export_set"`` — make a set what
          everyone sees / what exports and ODBC read; a person's own key only.
        * ``"qaqc_verdict"`` (model ``"Certificate"``) — approve, reject or
          link a re-assay, ONLY on the user's explicit request.
        * ``"qc_reconnect"`` (model ``"QCSample"``) — reconnect a QC sample
          to its withdrawn result.
        * ``"undo"`` — reverse one write by its ``write_id``; use :meth:`undo`.

        The faces (the same call; ``describe(model)`` is each one's contract):

        * ``Project`` (one per request): ``"create"`` (needs ``company``: ask
          the user which) · ``"update"`` · ``"set_coordinate_system"`` ·
          ``"set_state"`` · ``"retract"`` · ``"restore"``; each real request
          sends the ``confirm`` its dry run returned.
        * ``Report`` (``"create"`` · ``"update"`` · ``"publish"``, an informal
          report only and only when asked), ``ReportSection`` (``"create"`` ·
          ``"update"`` with the ``expected_revision`` you read ·
          ``"retract"``) and ``ReportFigure`` (``"create"``).
        * Settings — ``CustomFieldSchema`` (custom columns),
          ``ColumnConfiguration``, ``AssayMergeSettings``,
          ``AssayRangeConfiguration`` and ``MetalEquivalentConfig`` (price
          decks): ``"create"`` · ``"update"`` (children edited through the
          parent, each ``{"action": "add"|"change"|"remove", …}``) ·
          ``"retract"`` · ``"restore"``; ``QAQCProtocol``: ``"create"`` ·
          ``"update"``; ``QCConfiguration`` and ``ODBCSettings`` (the
          project's own, one each): ``"update"``. A person's own key only,
          with their permission for the area; each answers its web page as
          ``url``. A change that moves QC verdicts answers its dry run with
          ``verdicts`` and a ``confirm``: send that ``confirm=`` after the
          user's yes.
        * ``VectorLayer`` — ``"create"`` with ``layer=`` (above).

        Coordinates carry their own ``epsg``, in the numbers you have; never
        pre-convert. Returns a :class:`WriteResult`.

        ``make_default_set``, ``make_export_set`` and ``qaqc_verdict`` have no
        methods of their own on purpose: each changes what everyone on the
        project sees, runs only through a PERSON's own key (a vendor key is
        always refused) and only on their explicit request. Send them through
        this call with a dry run first, then again with
        ``confirm=<the dry run's "confirm">`` after the user's yes — e.g.
        ``write(model, [], intent="make_default_set", logging_set="<set>",
        dry_run=True)``, or ``write("Certificate", [{...}],
        intent="qaqc_verdict", dry_run=True)``. ``qc_reconnect`` (model
        ``"QCSample"``) also goes through this call: dry-run it and ask first,
        as for any change to existing records; it needs no confirm value.
        """
        if set is not None:
            if logging_set is not None and logging_set != set:
                raise ValueError("send the set once: set= and logging_set= are the same "
                                 "argument")
            logging_set = set
        records = rows_from(rows)
        body = {"model": model, "intent": intent, "records": records,
                "dry_run": bool(dry_run)}
        if logging_set is not None:
            body["set"] = logging_set
        if project is not None:
            body["project"] = project
        if acknowledge:
            body["acknowledge"] = list(acknowledge)
        if confirm is not None:
            body["confirm"] = confirm
        if layer is not None:
            body["layer"] = layer
        if depth_units is not None:
            body["depth_units"] = depth_units
        if elevation_units is not None:
            body["elevation_units"] = elevation_units
        known = self._batch_limit(model, project) if len(records) > DEFAULT_BATCH_LIMIT else None
        if known is not None and len(records) > known[0]:
            limit, long_form, group_field = known
            if dry_run and not long_form and intent not in UNSPLIT_INTENTS:
                return self._validate_in_batches(body, limit, group_field, idempotency_key)
            raise BatchTooLarge.before_sending(
                model, len(records), limit, long_form=long_form,
                consent=intent if dry_run and intent in UNSPLIT_INTENTS else None)
        return self._records(body, idempotency_key)

    def _batch_limit(self, model, project):
        """``(batch_limit, long_form, group_field)`` from ``describe(model)``
        (``group_field`` = its FIRST identifying field, e.g. the hole of an
        interval table, or None), cached per (model, project) for this
        client's life; None when describe does not answer a limit (the request
        is then sent, and a server ``batch_too_large`` refusal raises
        :class:`BatchTooLarge` all the same)."""
        cache = self.__dict__.setdefault("_batch_limits", {})
        key = (model, project)
        if key not in cache:
            known = None
            try:
                contract = self.describe(model, project=project)
            except (GeodbError, OSError):
                contract = None
            limit = contract.get("batch_limit") if isinstance(contract, dict) else None
            if isinstance(limit, int) and not isinstance(limit, bool) and limit > 0:
                identity = contract.get("identifying_fields")
                group = identity[0] if isinstance(identity, list) and identity \
                    and isinstance(identity[0], str) else None
                known = (limit, bool(contract.get("long_form")), group)
            cache[key] = known
        return cache[key]

    def _validate_in_batches(self, body, limit, group_field=None, idempotency_key=None):
        """A dry run over more rows than ``limit``: one request per batch of at
        most ``limit`` rows, answered as ONE :class:`WriteResult`
        (``merge_batch_answers``). Rows sharing the value of ``group_field``
        (the record type's first identifying field) are never cut apart, so a
        hole's intervals are judged together; a single group over the limit
        raises :class:`BatchTooLarge` naming it. Each batch carries its own
        Idempotency-Key (``<key>:batch-<n>``): one key on several different
        bodies would be refused by the server."""
        records = body["records"]
        batches = batch_rows(records, limit, group_field)
        if isinstance(batches, tuple):              # (group value, its row count)
            value, size = batches
            raise BatchTooLarge.before_sending(
                body.get("model"), len(records), limit,
                group=(group_field, value, size))
        answers = []
        for n, positions in enumerate(batches, start=1):
            chunk = dict(body, records=[records[i] for i in positions])
            key = f"{idempotency_key}:batch-{n}" if idempotency_key else None
            answers.append(self._records(chunk, key).body)
        return WriteResult(self, merge_batch_answers(answers, batches, limit, group_field))

    def validate(self, model, rows, intent="create", **kwargs):
        """``write(..., dry_run=True)``: every row's outcome, nothing written.

        More rows than the record type's ``batch_limit`` (``describe``) are
        validated in batches of at most the limit, never parting rows that
        share its first identifying field (a hole's intervals), and answered
        as ONE result: row indexes are positions in ``rows``, counts summed,
        and what the batches answered differently kept per batch in
        ``result["batches"]["per_batch"]``. Checks across rows (duplicates,
        overlaps) run within each batch only: write the same rows in the SAME
        batches. Never split, raising :class:`geodb.BatchTooLarge` before
        sending: a long-form record type (``describe(model)["long_form"]``,
        e.g. ``Assay``: a cut could split one record's values), a
        ``retract`` / ``restore`` / ``undo`` dry run (its count is what the
        user agrees to), and one group larger than the limit."""
        kwargs["dry_run"] = True
        return self.write(model, rows, intent, **kwargs)

    def retract(self, model, rows, *, confirm=False, dry_run=False, project=None,
                idempotency_key=None):
        """Move records — and everything that belongs to them — to the Trash.

        Run it with ``dry_run=True`` first and show the user what it lists
        (``result["cascade"]``); send it with ``confirm=True`` only after their
        yes. Without the confirm the server refuses (``confirm_required``).
        Each row names a record by its identifying fields or its geoDB ``id``.
        Undo (or :meth:`restore`) brings everything back; nothing is ever
        purged through the API."""
        return self.write(model, rows, "retract", dry_run=dry_run, project=project,
                          idempotency_key=idempotency_key,
                          confirm="retract" if confirm else None)

    def restore(self, write_id=None, *, audit_batch_id=None, dry_run=False,
                idempotency_key=None):
        """Bring a removed batch back from the Trash: a retract's ``write_id``,
        or any Trash batch's ``audit_batch_id``. A restore is a write of its own."""
        if (write_id is None) == (audit_batch_id is None):
            raise ValueError("name exactly one of write_id or audit_batch_id")
        body = {"intent": "restore", "dry_run": bool(dry_run)}
        if write_id is not None:
            body["write_id"] = str(write_id)
        else:
            body["audit_batch_id"] = str(audit_batch_id)
        return self._records(body, idempotency_key)

    def undo(self, write_id, dry_run=False, *, idempotency_key=None):
        """Reverse one earlier write by its ``write_id``. Rows changed by a later
        write are left as they are and named (``undo_stale``); the result's
        ``complete`` says whether every row was reversed. A retry with the same
        ``idempotency_key`` replays the first answer."""
        return self._records({"intent": "undo", "write_id": str(write_id),
                              "dry_run": bool(dry_run)}, idempotency_key)

    def writes(self, write_id=None, **filters):
        """What this key wrote, newest first (each with its undo handle), as a
        paginated iterator — or one write (with its rows) when ``write_id`` is
        given. Filters: ``model``, ``intent``, ``project``, ``undone``."""
        if write_id is not None:
            return self._get(f"/records/writes/{write_id}/")
        if "undone" in filters and isinstance(filters["undone"], bool):
            filters["undone"] = "true" if filters["undone"] else "false"
        return Paginated(self, "/records/writes/", filters, page_size=50)

    # ── The dataset dry run (W7b) ──────────────────────────────────────────
    # validate_dataset(project, members, intent=…) -> DatasetPlan (.summary(),
    # .write() -> DatasetWrite with .undo() / .rehearse_rest()) lives in
    # geodb/datasets.py (DatasetsMixin); its routes are datasets.ROUTES, its
    # background jobs wait on _wait_job like the exports.

    # ── The domain guide ───────────────────────────────────────────────────
    def guide(self, topic=None, section=None):
        """geoDB's domain guide: the topic index, a whole topic, or one
        section (``gx.guide("assay-values", "below-detection")``) — what a
        read's ``see_guide`` points at."""
        if topic is None:
            return self._get("/guide/")
        return self._get(f"/guide/{topic}/" + (f"{section}/" if section else ""))

    # ── Assets lane ────────────────────────────────────────────────────────
    def stac(self):
        """The project's STAC 1.1 catalog walker."""
        return StacCatalog(self)

    # ── Bulk lane ──────────────────────────────────────────────────────────
    def export(self, model, format="geoparquet", include_assays=True, *, project=None,
               company=None, scope=None, set=None, merge_settings_id=None,
               include_trashed_samples=None, wait_for_slot=True, slot_timeout=1800):
        """Create a bulk export job of ONE project's WHOLE table, for ANALYSIS
        (statistics, charts, models over the whole table) — never to check an
        import: the write's dry run answers that (``validate``), and filtered
        or modest reads page the lists (``name=``, ``bhid=``). Returns an
        :class:`ExportJob`; ``.wait()`` follows the server's ``Retry-After``
        and reports progress (``on_progress=``):
        ``gx.export("assay_results", project=12).wait().download("a.parquet")``.

        A key holds at most a few unfinished exports. When the server answers
        429 ``export_concurrency``, this call does NOT resend at once: with
        ``wait_for_slot`` (default) it waits the ``Retry-After``, polls the
        exports this client already started, and creates again once one has
        finished (up to ``slot_timeout`` seconds). Exports started elsewhere
        (another session on the same key) cannot be polled from here, so then
        :class:`geodb.ExportConcurrency` is raised at once.

        ``model`` names the table — ``"assay_results"`` is every assay value
        (one row per sample × element × method, below-detection / over-range
        / withheld flags and detection limits kept: the table for
        statistics); ``"drill_samples"`` has the values MERGED per the
        project's settings (one value per element, flags not kept — or one
        column per method when the settings' ``merge_mode`` says so), or per
        ``merge_settings_id`` (``drill_samples``, ``point_samples``,
        ``qc_samples``) — the job's answer states the settings applied
        (``merge_settings``) and names any method / element pairs whose
        below-detection results have no detection limit. ``project``
        is needed when the key reads several projects; ``set`` (id, name or
        ``"all"``) when the table's project holds several sets of it. A
        parameter the export cannot honour is refused, never answered with an
        empty file."""
        body = {"model": model, "format": format, "include_assays": include_assays}
        body.update(read_params({}, project=project, company=company, scope=scope, set=set))
        if merge_settings_id is not None:
            body["merge_settings_id"] = merge_settings_id
        if include_trashed_samples is not None:
            # assay_results: assays whose sample is in the Trash are left out
            # by default; True includes them, marked.
            body["include_trashed_samples"] = bool(include_trashed_samples)
        job = ExportJob(self, self._create_export(body, wait_for_slot=wait_for_slot,
                                                  slot_timeout=slot_timeout), body)
        self._export_jobs = [j for j in self._export_jobs if j.state in _INFLIGHT] + [job]
        return job

    def _create_export(self, body, *, wait_for_slot=True, slot_timeout=1800):
        """THE export create: ``POST exports/`` → the create answer. On 429
        ``export_concurrency`` it never resends blindly: it polls this
        client's own unfinished jobs (after each ``Retry-After``) and
        resends only once one of them has finished."""
        deadline = time.monotonic() + slot_timeout
        while True:
            try:
                return self._post("/exports/", json=body)
            except ExportConcurrency as exc:
                mine = [j for j in self._export_jobs if j.state in _INFLIGHT]
                if not wait_for_slot or not mine:
                    raise
                while True:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise exc
                    time.sleep(min(exc.retry_after if exc.retry_after is not None
                                   else _SLOT_FALLBACK_SECONDS, remaining))
                    for job in mine:
                        try:
                            job.status()
                        except Throttled:
                            pass
                    if any(j.state not in _INFLIGHT for j in mine):
                        break


#: The list filters that take several values. The server reads ONE comma
#: list (``name=A,B``); a repeated parameter would be read as its last value.
_MULTI_VALUE_FILTERS = ("name", "bhid", "fields")
#: (Module level: inside read_params ``set`` is the set= parameter.)
_SEVERAL = (list, tuple, set, frozenset)

#: The key filters, as every list's docstring states them.
_KEY_FILTERS_DOC = (" ``name=`` / ``bhid=`` (on the lists that filter by them) take one "
                    "value or several — a list, sent comma-joined: read only the records "
                    "you need instead of paging the table.")
_TRASH_DOC = (" ``include_trashed=True`` (a key acting as a person) also returns the "
              "records in the Trash, each marked ``in_trash: true`` (a vendor key is "
              "refused ``trash_needs_person_key``).")


def read_params(filters, *, project=None, company=None, scope=None, set=None):
    """A read's query: the caller's filters plus the scope question (only
    what was named — the server keeps no current project). ``name`` /
    ``bhid`` given as a list are sent comma-joined; a True / False filter is
    sent as ``true`` / ``false``."""
    params = {}
    for key, value in filters.items():
        if key in _MULTI_VALUE_FILTERS and isinstance(value, _SEVERAL):
            value = ",".join(str(v) for v in value)
        elif isinstance(value, bool):
            value = "true" if value else "false"
        params[key] = value
    for key, value in (("project", project), ("company", company),
                       ("scope", scope), ("set", set)):
        if value is not None:
            params[key] = value
    return params


#: THE table registry: (method, path, export models, sets?, what it is). The
#: list methods, the README's table and the contract test all read it.
TABLES = (
    ("collars", "/drill-collars/", ("drill_collars",), False,
     "Collar location, orientation, total depth"),
    ("drill_surveys", "/drill-surveys/", ("drill_surveys",), False,
     "Downhole survey stations (depth, azimuth, dip)"),
    ("lithology", "/drill-lithologies/", ("drill_lithology",), True,
     "Downhole lithology intervals"),
    ("alteration", "/drill-alterations/", ("drill_alteration",), True,
     "Downhole alteration intervals"),
    ("samples", "/drill-samples/", ("drill_samples",), True,
     "Drill samples (the assay by id; expand=\"assay\" for the record)"),
    ("structures", "/drill-structures/", ("drill_structure_point", "drill_structure_zone"),
     False, "Structural measurements; point (a depth) vs zone (an interval)"),
    ("mineralization", "/drill-mineralizations/", ("drill_mineralization",), True,
     "Mineralization intervals + mineral percentages"),
    ("veins", "/drill-veins/", ("drill_veins",), True,
     "Vein intervals (type, width, mineral contents)"),
    ("rqd", "/drill-rqds/", ("drill_rqd",), True, "Geotech: core recovery + rock mass"),
    ("spectral", "/drill-spectral-intervals/", ("drill_spectral",), True,
     "Spectral intervals (geounit abundances)"),
    ("custom_intervals", "/drill-custom-intervals/", ("drill_custom_intervals",), True,
     "User-defined intervals (TYPE IS DATA)"),
    ("point_samples", "/point-samples/", ("point_samples",), False,
     "Surface / soil / rock-chip samples"),
    ("qc_samples", "/qc-samples/", ("qc_samples",), False,
     "QA/QC (standards, blanks, duplicates)"),
    ("assays", "/assays/", ("assay_results",), False,
     "Assay results (flat table: assay_results(); every value: export(\"assay_results\"))"),
    ("surveys", "/geophysical-surveys/", ("geophysical_surveys",), False,
     "GEOPHYSICAL surveys (metadata + WGS84 footprint) — downhole surveys are "
     "drill_surveys()"),
)


#: The lists whose rows a grant key may narrow to chosen columns (``fields=``,
#: protocol 0.3: the drill samples and the downhole lists).
_FIELDS_SELECTABLE = frozenset({
    "/drill-samples/", "/drill-lithologies/", "/drill-alterations/", "/drill-mineralizations/",
    "/drill-veins/", "/drill-rqds/", "/drill-spectral-intervals/", "/drill-custom-intervals/",
    "/drill-structures/"})

_FIELDS_DOC = (" ``fields=[\"name\", \"depth_from\"]`` (or a comma string) returns only those "
               "columns, named as a row you already read names them (``id`` is always kept): "
               "a smaller, faster page, and a column left out that costs work is not computed. "
               "An unknown name is refused with the columns the read has.")

#: The lists that take ``include_trashed`` (the server's reference reads,
#: ``api/trash_read.TRASH_READ_MODELS``, that this client lists).
_TRASH_READABLE = frozenset({"/drill-collars/", "/methods/", "/laboratories/"})

#: Lists the server pages at 2,000 rows for an access grant (protocol 0.3:
#: assay-results/ and the lean drill-samples/ rows); every other list at 500.
_PAGE_SIZE = {"/drill-samples/": 2000}


def _list_method(name, path, sets, what):
    page_size = _PAGE_SIZE.get(path, 500)
    selectable = path in _FIELDS_SELECTABLE
    if sets:
        def method(self, project=None, *, company=None, scope=None, set=None, fields=None,
                   **filters):
            if fields is not None:
                filters["fields"] = fields
            return Paginated(self, path, read_params(
                filters, project=project, company=company, scope=scope, set=set),
                page_size=page_size)
        extra = (' When the project holds several sets of it, name one with '
                 '``set=<id or name>`` or read them all with ``set="all"`` (each row '
                 'says its ``set_id`` / ``set_name``).')
    else:
        def method(self, project=None, *, company=None, scope=None, fields=None, **filters):
            if fields is not None:
                filters["fields"] = fields
            return Paginated(self, path, read_params(
                filters, project=project, company=company, scope=scope),
                page_size=page_size)
        extra = ''
    method.__name__ = name
    method.__qualname__ = f"Client.{name}"
    method.__doc__ = (f"{what} — ``GET /api/v2{path}``. ``project`` names the "
                      f"project (needed when the key reads several); "
                      f"``scope=\"company\", company=…`` reads one company's."
                      + extra + _KEY_FILTERS_DOC
                      + (_TRASH_DOC if path in _TRASH_READABLE else "")
                      + (_FIELDS_DOC if selectable else ""))
    return method


for _name, _path, _exports, _sets, _what in TABLES:
    setattr(Client, _name, _list_method(_name, _path, _sets, _what))
