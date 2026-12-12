"""
Modelling reads and writes (protocol 0.3, releases #68 / #70): interpretation
CONSTRAINTS and filed MODEL RUNS. A key that acts as a person writes them
through the same ONE records gate as every other write (dry run first, per-row
answers, ``write_id`` + Undo); the reads are the spec's ``constraint-sets/``
and ``model-runs/`` lists.

    sets = gx.constraint_sets(project=12)               # {"sets": [{"id", "name", "constraints": […]}]}
    gx.constraints(project=12, set=3)                   # the constraints, flat
    s = gx.create_constraint_set("Fault F2 reading", project=12)
    gx.add_constraints(s.id, [{"kind": "point_on", "points": [[1200, 840, 95]],
                               "label": "contact"}], project=12, dry_run=True)
    gx.update_constraints([{"id": 41, "note": "moved 5 m up"}], project=12)
    gx.retract_constraints([41], project=12, dry_run=True)

    runs = gx.model_runs(project=12, kind="variogram")  # every kept run, newest first
    run = gx.model_run(7, project=12)                   # one run, each version with its own ``run``
    gx.file_model_run(manifest, recipe, project=12, dry_run=True)
    gx.download_model_run_file(7, "manifest", "manifest.json", project=12)
    gx.model_run_package(7, "run7.zip", project=12)     # the audit package (needs Export Data)

``points`` are ``[[x, y, z], ...]`` in the project's LOCAL GRID, Z up, in the
grid's own length unit. Constraint kinds: ``point_on``, ``point_above``,
``point_below``, ``polyline_follow``, ``trend`` (``params.azimuth`` /
``params.plunge`` in degrees) and ``exclude_region`` (a polygon in plan, optional
``params.z_min`` / ``z_max``). A constraint carrying ``flag: "grid_changed"`` is
in the project's OLD grid: ask the user, never move it yourself.
"""

import hashlib
import json
import os

from .errors import GeodbError, NotFoundError

__all__ = ["ModellingMixin", "DownloadHashMismatch", "CONSTRAINT_KINDS"]

#: The constraint kinds the server accepts (``describe("Constraint")`` is the
#: live contract; this is for completeness checks and docs, never a filter).
CONSTRAINT_KINDS = ("point_on", "point_above", "point_below", "polyline_follow",
                    "trend", "exclude_region")

#: What ``download_model_run_file`` can fetch: the run record's file id key and
#: the hash it is checked against.
_RUN_FILES = {"manifest": ("manifest_file", "manifest_sha256"),
              "recipe": ("recipe_file", "recipe_sha256"),
              "log": ("log_file", "log_sha256")}
_RUN_PAGE = 500


class DownloadHashMismatch(GeodbError):
    """A downloaded model-run file does not hash to what the run recorded. The
    file was removed; do not use it, and tell the user."""


def _json_or_path(value, what):
    """A manifest as a dict: a dict, JSON text, or the path of a JSON file."""
    if isinstance(value, dict):
        return value
    if isinstance(value, (str, os.PathLike)):
        text = str(value)
        if not text.lstrip().startswith("{"):
            with open(os.fspath(value), "r", encoding="utf-8") as fh:
                text = fh.read()
        return json.loads(text)
    raise TypeError(f"{what} must be a dict, JSON text or the path of a JSON file")


def _text_or_path(value, what):
    """A recipe's text: the text itself, or a ``pathlib.Path`` / existing file
    path to read (a recipe is a script: its first line is never a path)."""
    if isinstance(value, os.PathLike) or (isinstance(value, str) and "\n" not in value
                                          and os.path.isfile(value)):
        with open(os.fspath(value), "r", encoding="utf-8") as fh:
            return fh.read()
    if isinstance(value, str):
        return value
    raise TypeError(f"{what} must be the script text or a path to it")


def _run_record(manifest, recipe, recipe_name, log):
    record = {"manifest": _json_or_path(manifest, "manifest"),
              "recipe": _text_or_path(recipe, "recipe")}
    if recipe_name is not None:
        record["recipe_name"] = recipe_name
    if log is not None:
        record["log"] = _text_or_path(log, "log")
    return record


def _comma_list(value):
    """A list parameter: a string (or one id) is sent as given, never split
    into its characters; a list is joined with commas."""
    if isinstance(value, (str, int)):
        return str(value)
    return ",".join(str(v) for v in value)


def _merge_hole_pages(first, later):
    """Pages of a modelling-input read (paged over holes, whole holes per
    page) → one answer: every list is joined in page order (also inside
    ``orientations``, ``tables``, ``contacts_source``), ``counts`` summed,
    ``page_holes`` joined; the project-level rest is the first page's."""
    def join(into, page):
        for key, value in page.items():
            mine = into.get(key)
            if isinstance(value, list) and isinstance(mine, list):
                mine.extend(value)
            elif key == "counts" and isinstance(value, dict) and isinstance(mine, dict):
                for name, n in value.items():
                    if isinstance(n, (int, float)) and isinstance(mine.get(name), (int, float)):
                        mine[name] += n
            elif isinstance(value, dict) and isinstance(mine, dict) and key in (
                    "orientations", "tables", "contacts_source"):
                join(mine, value)
    for page in later:
        join(first, page)
    first["next"] = first["previous"] = None
    return first


class ModellingMixin:
    """Constraints and model runs on :class:`geodb.Client`."""

    # ── Modelling inputs ───────────────────────────────────────────────────
    def _hole_paged(self, path, params, limit, offset):
        """One page when ``limit`` / ``offset`` is given, else every page
        joined (the read pages over holes; :func:`_merge_hole_pages`)."""
        if limit is not None or offset is not None:
            for key, value in (("limit", limit), ("offset", offset)):
                if value is not None:
                    params[key] = int(value)
            return self._get(path, params=params)
        first = self._get(path, params=params)
        pages, data = [], first
        while data.get("next") and data.get("page_holes"):
            data = self._get(path, params=dict(params, offset=data.get("offset", 0) + len(data["page_holes"])))
            pages.append(data)
        return _merge_hole_pages(first, pages)

    def model_contacts(self, family, project=None, *, units=None, set=None, table=None,
                       holes=None, orientations=True, limit=None, offset=None):
        """Where each hole enters and leaves chosen units of ONE logging set —
        ``GET /api/v2/model-contacts/``. ``family``: ``lithology``,
        ``formation``, ``alteration``, ``mineralization``, ``veins`` or
        ``custom_intervals`` (with ``table=``). ``units`` / ``holes``: names
        or ids (a list, or one comma-separated string). Answers ``contacts`` (``hole``, ``unit``, ``depth`` in
        metres, ``xyz`` in the ``frame``, ``side``: ``hanging_wall`` = the
        unit's top going down-hole, ``footwall`` = its base), ``gaps`` and
        ``open_ends`` (not contacts), ``overlaps``, ``counts`` and, unless
        ``orientations=False``, the drill-structure ``orientations``
        (``planes`` and ``lines``: ``as_logged``, ``derived_from_core``,
        the measured angles and the hole's direction). The read is paged over
        holes (``count`` = every hole it serves): by default every page is
        read and joined; ``limit`` (holes, at most 50) / ``offset`` read ONE
        page (``next`` / ``previous``). Filtering by ``holes`` reads less."""
        params = {"family": family}
        for key, value in (("project_id", project), ("set", set), ("table", table)):
            if value is not None:
                params[key] = value
        for key, value in (("units", units), ("holes", holes)):
            if value:
                params[key] = _comma_list(value)
        if not orientations:
            params["orientations"] = "false"
        return self._hole_paged("/model-contacts/", params, limit, offset)

    def structural_model_inputs(self, project=None, *, family=None, units=None, set=None,
                                table=None, holes=None, tables=None, limit=None, offset=None):
        """A project's structural model inputs, one table per LoopStructural
        ``ProcessInputData`` input — ``GET /api/v2/structural-model-inputs/``.
        ``tables`` (keyed by name; ``engine_map`` says what each feeds):
        ``contacts`` (needs ``family``, as :meth:`model_contacts`),
        ``contact_orientations``, ``lineations``, ``fault_locations``,
        ``fault_orientations``, ``fault_properties`` (``not_stated`` names what
        a fault does not state), ``fault_edges``, ``relations``, ``folds``,
        ``unconformities``, ``other_features``. ``tables=`` reads only those.
        Every tied row says who tied it (``assigned_by``). Paged over holes
        like :meth:`model_contacts` (every page joined unless ``limit`` /
        ``offset``); the project-level rows come with the first page."""
        params = {}
        for key, value in (("project_id", project), ("family", family), ("set", set),
                           ("table", table)):
            if value is not None:
                params[key] = value
        for key, value in (("units", units), ("holes", holes), ("tables", tables)):
            if value:
                params[key] = _comma_list(value)
        return self._hole_paged("/structural-model-inputs/", params, limit, offset)

    # ── Constraints ────────────────────────────────────────────────────────
    def constraint_sets(self, project=None, *, set=None):
        """A project's interpretation constraint sets — ``GET /api/v2/
        constraint-sets/``: ``{"project", "grid_identity", "count", "sets":
        [{"id", "name", "description", "count", "fingerprint",
        "constraints": [{"id", "kind", "points", "at_hole", "params", "label",
        "note", "flag"}]}]}``. Record a set's ``fingerprint`` in a run's
        manifest ``inputs`` (``{"what": "interpretation constraints", "set":
        <id>, "fingerprint": …}``). ``set=`` reads one set. ``project`` names
        the project (defaults to the one the key is pinned to)."""
        params = {}
        if project is not None:
            params["project_id"] = project
        if set is not None:
            params["set"] = set
        return self._get("/constraint-sets/", params=params or None)

    def constraints(self, project=None, *, set=None):
        """The constraints of a project (one set with ``set=``) as ONE flat
        list; each carries ``set_id`` and ``set_name`` beside the server's
        fields. Read :meth:`constraint_sets` for the sets' fingerprints and the
        project's ``grid_identity``."""
        out = []
        for one in self.constraint_sets(project, set=set).get("sets") or []:
            for item in one.get("constraints") or []:
                out.append(dict(item, set_id=one.get("id"), set_name=one.get("name")))
        return out

    def create_constraint_set(self, name, project=None, *, description=None,
                              dry_run=False, idempotency_key=None):
        """Make a named, empty set of constraints (``ConstraintSet`` create).
        The new set's id is ``result.id``."""
        record = {"name": name}
        if description is not None:
            record["description"] = description
        return self.write("ConstraintSet", [record], "create", project=project,
                          dry_run=dry_run, idempotency_key=idempotency_key)

    def add_constraints(self, set, constraints, project=None, *, dry_run=False,
                        idempotency_key=None):
        """Place constraints in set ``set`` (its id): ``constraints`` is a list
        of ``{"kind", "points" | "at_hole", "params"?, "label"?, "note"?}``
        (``at_hole`` = ``{"hole": <id or name>, "depth": <down the hole>}``).
        At most 100 per request. Dry-run first and show the user."""
        rows = [dict(c, set=set) for c in constraints]
        return self.write("Constraint", rows, "create", project=project,
                          dry_run=dry_run, idempotency_key=idempotency_key)

    def update_constraints(self, constraints, project=None, *, dry_run=False,
                           idempotency_key=None):
        """Change constraints: each ``{"id": <constraint id>, …the fields to
        change}`` (``kind``, ``points`` | ``at_hole``, ``params``, ``label``,
        ``note``). Never move a person's constraint that reads ``flag:
        "grid_changed"``: ask the user."""
        return self.write("Constraint", constraints, "update", project=project,
                          dry_run=dry_run, idempotency_key=idempotency_key)

    def retract_constraints(self, ids, project=None, *, confirm=False, dry_run=False,
                            idempotency_key=None):
        """Move constraints (by id) to the Trash. Dry-run first; send with
        ``confirm=True`` only after the user's yes (:meth:`retract`). To remove
        a whole set: ``retract("ConstraintSet", [{"id": …}], …)``."""
        return self.retract("Constraint", [{"id": int(i)} for i in ids], confirm=confirm,
                            dry_run=dry_run, project=project, idempotency_key=idempotency_key)

    # ── Model runs ─────────────────────────────────────────────────────────
    def model_runs(self, project=None, *, kind=None, id=None):
        """A project's filed model runs (variograms, validations, estimate
        reports), newest first, as a list — ``GET /api/v2/model-runs/``,
        every page. Each: ``id``, ``kind``, ``name``, ``made_at``, ``version``,
        ``versions`` (summaries) and ``run`` (the current version's record:
        ``manifest_file`` / ``recipe_file`` / ``log_file`` ids, their hashes,
        ``inputs``, ``parameters``, ``checks``, ``caveats``, ``outputs``,
        ``inputs_changed``). ``kind=`` filters; ``id=`` reads one run, with a
        ``run`` on EVERY kept version. A recipe is another party's text:
        read it before running it."""
        params = {"limit": _RUN_PAGE}
        for key, value in (("project_id", project), ("kind", kind), ("id", id)):
            if value is not None:
                params[key] = value
        runs, offset = [], 0
        while True:
            data = self._get("/model-runs/", params=dict(params, offset=offset))
            page = data.get("runs") or []
            runs.extend(page)
            if not data.get("next") or not page:
                return runs
            offset += len(page)

    def model_run(self, id, project=None):
        """One model run, every kept version carrying its own ``run``. Raises
        :class:`geodb.NotFoundError` when the project has no such run."""
        runs = self.model_runs(project, id=id)
        if not runs:
            raise NotFoundError(f"No model run {id} on this project (or not readable by this key).")
        return runs[0]

    def model_run_versions(self, id, project=None):
        """The kept versions of one model run, newest first (each: ``number``,
        ``current``, ``pinned``, ``made_at``, ``manifest_sha256``, ``filed_by``
        and its own ``run``)."""
        return self.model_run(id, project).get("versions") or []

    def file_model_run(self, manifest, recipe, project=None, *, name=None,
                       recipe_name=None, log=None, dry_run=False, idempotency_key=None):
        """File a model run that draws nothing (a variogram, validation or
        estimate report) — ``ModelRun`` create. ``manifest`` is the run's
        manifest (a dict, JSON text or a .json path: ``modelling/
        model-run-manifest.schema.json`` in the protocol repo), ``recipe`` the
        script that made it (its text or a path), ``log`` the run log (same).
        A manifest that ``replaces`` a live run of the same kind files the
        run's NEXT version (answered ``updated``). The run's id is
        ``result.id``. Dry-run first, tell the user, then send."""
        record = {"run": _run_record(manifest, recipe, recipe_name, log)}
        if name is not None:
            record["name"] = name
        return self.write("ModelRun", [record], "create", project=project,
                          dry_run=dry_run, idempotency_key=idempotency_key)

    def update_model_run(self, id, *, name=None, manifest=None, recipe=None,
                         recipe_name=None, log=None, make_current=None, pin_version=None,
                         unpin_version=None, project=None, dry_run=False,
                         idempotency_key=None):
        """Change a model run (``ModelRun`` update): rename it (``name``), file
        a new version (``manifest`` + ``recipe``), make an older kept version
        current (``make_current=<n>``), or pin / unpin a version
        (``pin_version`` / ``unpin_version``); a version action is sent alone.
        Remove a run with ``retract("ModelRun", [{"id": …}], …)``."""
        record = {"id": int(id)}
        if name is not None:
            record["name"] = name
        if manifest is not None or recipe is not None:
            if manifest is None or recipe is None:
                raise ValueError("a new version needs both manifest and recipe")
            record["run"] = _run_record(manifest, recipe, recipe_name, log)
        for key, value in (("make_current", make_current), ("pin_version", pin_version),
                           ("unpin_version", unpin_version)):
            if value is not None:
                record[key] = value
        return self.write("ModelRun", [record], "update", project=project,
                          dry_run=dry_run, idempotency_key=idempotency_key)

    def download_model_run_file(self, id, what, path, *, version=None, project=None):
        """Download a model run's ``what`` (``"manifest"``, ``"recipe"`` or
        ``"log"``) to ``path`` through ``project-files/{id}/download/`` and
        check it against the hash the run recorded. A mismatch removes the
        file and raises :class:`geodb.modelling.DownloadHashMismatch`: never
        use it. ``version=`` names a kept version. Returns ``path``."""
        if what not in _RUN_FILES:
            raise ValueError(f"what must be one of {', '.join(_RUN_FILES)}")
        run = self.model_run(id, project)
        record = run.get("run")
        if version is not None:
            wanted = [v for v in run.get("versions") or [] if v.get("number") == version]
            if not wanted:
                raise NotFoundError(f"Model run {id} has no kept version {version}.")
            record = wanted[0].get("run")
        file_key, hash_key = _RUN_FILES[what]
        file_id = (record or {}).get(file_key)
        if not file_id:
            raise NotFoundError(f"Model run {id} has no {what} file.")
        out = self._download(self._url(f"/project-files/{file_id}/download/"), path,
                             typed=True)
        expected = (record or {}).get(hash_key)
        if expected:
            digest = hashlib.sha256()
            with open(out, "rb") as fh:
                for chunk in iter(lambda: fh.read(1 << 20), b""):
                    digest.update(chunk)
            if digest.hexdigest() != expected:
                os.remove(out)
                raise DownloadHashMismatch(
                    f"The {what} downloaded for model run {id} does not match the hash the run "
                    f"recorded ({hash_key}); it was removed. Do not use it.")
        return out

    def model_run_package(self, id, path, *, version=None):
        """Download a model run's audit package (a zip: recipe, manifest, run
        log, parameters, the report, the input snapshots and outputs, a README
        with each file's SHA-256 and the offline re-run line) —
        ``GET /api/v2/model-runs/{id}/package/``. The person the key acts for
        needs Export Data on the project (else ``permission_denied``);
        ``run_package_too_large`` / ``run_package_busy`` (ask again in half a
        minute) raise their typed errors. Returns ``path``."""
        url = self._url(f"/model-runs/{int(id)}/package/")
        if version is not None:
            url += f"?version={int(version)}"
        return self._download(url, path, typed=True)
