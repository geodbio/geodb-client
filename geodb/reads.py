"""
Reads for modelling (protocol 0.3, connector waves 1-2 and 3D block models):
the readiness check, the compact modelling sample read, hole traces in one
read, the terrain fetch and the block models of a project's 3D.

    gx.readiness(project=12)                                  # ready? what needs attention?
    rows = gx.modelling_samples(12, ["Au", "Cu"], merge_settings_id=4)
    for row in rows: row["values"]["Au"]                      # one number per element, one source
    rows.envelope["source_type"]                              # the source the values come from
    gx.traces(project=12).to_dataframe()                      # every hole's trace, one paged read

    plan = gx.fetch_terrain(12)                               # DRY RUN: area, source, size, what it replaces
    done = gx.fetch_terrain(12, dry_run=False, confirm=plan["confirm"])   # only after the user's yes
    gx.terrain_status(done)                                   # poll until "status" is COMPLETED

    gx.block_models(project=12)                               # metadata only; the file is project-files/{id}/download/
"""

import re

from .errors import GeodbError

__all__ = ["ReadsMixin"]

#: The block-models read pages by limit/offset (the server's own page size).
_BLOCK_PAGE = 500
#: The modelling read's page at the server's largest (it shrinks the page as
#: more elements are asked, up to 8 elements at 2,000 rows: ``limit_clamped``
#: says so, and the paging follows the server's own ``next`` link).
_MODELLING_PAGE = 2000


def _elements(elements):
    """The asked elements as the server's one comma list."""
    if isinstance(elements, str):
        names = [e.strip() for e in elements.split(",")]
    else:
        names = [str(e).strip() for e in elements]
    names = [n for n in names if n]
    if not names:
        raise ValueError("name at least one element, e.g. elements=['Au', 'Cu']")
    return ",".join(names)


class ReadsMixin:
    """Readiness, modelling samples, traces, terrain and block models on
    :class:`geodb.Client`."""

    # ── Is the project ready to model? ─────────────────────────────────────
    def readiness(self, project=None):
        """A compact verdict on whether a project's data is ready for
        modelling — ``GET /api/v2/project-health/?preset=readiness``. The
        same findings as the project-health read, narrowed to the setup
        checks (coordinate system, surveys, collar locations and elevations,
        total depths, collars outside the claims): ``{"ready": bool,
        "attention": [one entry per check that found something, with at most
        3 examples], "clear": [checks that found nothing], "skipped_checks":
        […]}``. ``ready`` is false when any check warns or errors. Read it
        before a modelling run and tell the user what needs attention.
        ``project`` names the project (defaults to the one the key is pinned
        to)."""
        params = {"preset": "readiness"}
        if project is not None:
            params["project_id"] = project
        return self._get("/project-health/", params=params)

    # ── The compact modelling sample read ──────────────────────────────────
    def modelling_samples(self, project, elements, merge_settings_id=None, source_type=None, *,
                          assay_config_id=None, set=None, fields=None, **filters):
        """Drill samples as flat modelling rows —
        ``GET /api/v2/drill-samples/?shape=modelling&elements=…``. Each row:
        ``id``, ``name``, ``hole``, ``depth_from``, ``depth_to``,
        ``xyz_from``, ``xyz_to``, ``xyz_status``, ``values`` (``{element:
        merged value or None}``), ``units``, and why a value is empty:
        ``excluded``, ``excluded_reason``, ``excluded_by_certificate``,
        ``excluded_elements``. The values are MERGED, so name the merge
        settings: ``merge_settings_id=`` (``assay-merge-settings/``) or
        ``assay_config_id=``; a read naming neither is refused by the server.
        ONE source per read: lab values unless ``source_type="lab"`` or
        ``"field_xrf"`` says otherwise; field-XRF readings are never mixed
        in. After iterating, ``.envelope`` states what the read served:
        ``source_type``, ``sources_used``, ``source_defaulted`` and, on a lab
        read, ``field_xrf_left_out`` (how many XRF values were left out and
        how to read them). Pages up to the server's page size (2,000 rows for
        up to 8 elements, smaller for more: ``limit_clamped``); iterate for
        all rows, or ``.to_dataframe()``. A set with several passes: name one
        with ``set=``. ``fields=["name", "values"]`` (or a comma string) returns only
        those columns, named as the rows name them (``id`` is always kept): a
        smaller page, and ``values`` left out is not computed (then the
        envelope states no ``sources_used``). An unknown name is refused with
        the columns the read has. Depths are metres."""
        params = {"shape": "modelling", "elements": _elements(elements)}
        if merge_settings_id is not None:
            params["merge_settings_id"] = merge_settings_id
        if assay_config_id is not None:
            params["assay_config_id"] = assay_config_id
        if source_type is not None:
            params["source_type"] = source_type
        if fields is not None:
            filters["fields"] = fields
        params.update(filters)
        from .client import Paginated, read_params
        return Paginated(self, "/drill-samples/",
                         read_params(params, project=project, set=set),
                         page_size=_MODELLING_PAGE)

    # ── Hole traces ────────────────────────────────────────────────────────
    def traces(self, project=None, include_trace=True, *, company=None, scope=None, **filters):
        """The desurveyed hole traces — ``GET /api/v2/drill-traces/``.
        ``include_trace=True`` (default) returns each row's FULL trace in the
        one paged read (``trace_data``: the collar, each survey station and
        the end of the hole, on the project's local grid; ``geometry_wgs84``;
        ``coordinate_frames``), so a whole project's holes need no read per
        hole. ``include_trace=False`` returns the lean rows."""
        from .client import Paginated, read_params
        return Paginated(self, "/drill-traces/",
                         read_params(dict(filters, include_trace=bool(include_trace)),
                                     project=project, company=company, scope=scope))

    # ── Terrain ────────────────────────────────────────────────────────────
    def fetch_terrain(self, project, data_source=None, dry_run=True, *, confirm=None,
                      idempotency_key=None):
        """Queue a project's terrain (its elevation model, with the imagery
        draped on it) — the ``Project`` intent ``fetch_terrain``. ``project``
        is the project's id. A person's key whose person holds the Manage
        Elevation right on the project; one terrain job runs per project at a
        time.

        The default is a DRY RUN, which writes nothing: it states the area,
        the source and how it was chosen, an estimated size, and
        ``replaces_active`` (a finished fetch REPLACES the project's active
        terrain, an uploaded survey too). Show all of that to the user. Only
        after their yes send it again with ``dry_run=False`` and
        ``confirm=<the dry run's "confirm" value>``: the answer's row result
        carries ``elevation_id`` and ``status_read``; poll
        :meth:`terrain_status` until ``status`` is ``COMPLETED`` (or
        ``FAILED``, with ``error_message``). A named ``data_source`` may be
        no finer than the automatic choice for the area (the dry run's
        ``estimated_size.largest_allowed``). Not undoable. Returns a
        :class:`WriteResult`."""
        record = {"id": int(project)}
        if data_source is not None:
            record["data_source"] = data_source
        return self.write("Project", [record], "fetch_terrain", dry_run=dry_run,
                          confirm=confirm, idempotency_key=idempotency_key)

    def terrain_status(self, status_read):
        """How a queued terrain job is doing — the read a ``fetch_terrain``
        answer names (``status_read``, ``GET /api/v2/projects/{code}/
        elevation/{id}/``): ``status``, ``error_message``, and the meshes and
        imagery once built. ``status_read`` is that string (``"GET /api/v2/
        …"``, or its path), or the :class:`WriteResult` of the real
        ``fetch_terrain`` call."""
        if hasattr(status_read, "rows"):
            found = None
            for row in status_read.rows or []:
                found = (row.get("result") or {}).get("status_read") or found
            if not found:
                raise GeodbError("this answer carries no status_read: nothing was queued "
                                 "(a dry run, a refusal, or terrain that is already there)")
            status_read = found
        match = re.search(r"(/projects/[^/\s?]+/elevation/\d+/?)", str(status_read))
        if not match:
            raise ValueError(f"not a terrain status path: {status_read!r}")
        return self._get(match.group(1))

    # ── Block models ───────────────────────────────────────────────────────
    def block_models(self, project=None, *, id=None):
        """The block (resource) models drawn in a project's 3D, as a list —
        ``GET /api/v2/block-models/``, every page. METADATA only, never a
        cell: ``id``, ``name``, ``origin`` (``uploaded`` | ``ai_made``),
        ``project_file`` (the id of the CSV / Parquet project file it draws;
        download it with ``project-files/{id}/download/``), ``blocks``,
        ``grid`` (``origin`` = the lower south-west corner of the first cell,
        ``block_size``, ``count``, in the file's ``crs_epsg``),
        ``attributes`` (name, kind, min / max, missing, categories),
        ``bounds_local`` and ``drawn`` (false with ``not_drawn_because``).
        ``id=`` reads one model."""
        params = {"limit": _BLOCK_PAGE}
        for key, value in (("project_id", project), ("id", id)):
            if value is not None:
                params[key] = value
        models, offset = [], 0
        while True:
            data = self._get("/block-models/", params=dict(params, offset=offset))
            page = data.get("block_models") or []
            models.extend(page)
            if not data.get("next") or not page:
                return models
            offset += len(page)
