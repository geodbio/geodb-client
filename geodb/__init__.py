"""
geodb-client — the Python client for the geoDB Open Exploration Protocol.

    import geodb
    gx = geodb.Client(token="gdbg_...", base_url="https://api.geodb.io")
    gx.project()                                  # the companies and projects it reads
    collars = gx.collars(project=12).to_dataframe()
    table = gx.assay_results(project=12).to_dataframe()

    # with a key that may write (see describe / write / undo):
    result = gx.write("DrillCollar", [{"name": "DH-1", "latitude": 4189978.5,
                                       "longitude": 712671.5, "epsg": 26915}])
    gx.undo(result.write_id)

    # files, with a key that acts as a person (see geodb.uploads):
    gx.upload_document("report.pdf", project=12, category="RP")
    gx.upload_project_file("pit_shell.glb", project=12)

    # several dependent record types at once (see geodb.datasets):
    plan = gx.validate_dataset(12, {"Method": methods_df, "Assay": assays_df})
    print(plan.summary())                         # show the user; nothing written yet
    done = plan.write()                           # only after their yes; done.undo() = one Undo

See https://github.com/geodbio/geodb-protocol for the protocol spec.
"""

from .client import Client, PROTOCOL_VERSION
from .errors import (
    GeodbError, AuthError, PermissionDenied, NotFoundError, APIError, InvalidRequest,
    ProjectRequired, CompanyRequired, SetChoiceRequired, Conflict, Throttled, ExportError,
    ExportConcurrency, ExportInterrupted,
    ProtocolVersionMismatch, WriteRefused, RowsRefused, WriteThrottled,
    DatasetRefused, DatasetFileUnreadable, DatasetColumnForbidden, DatasetTooLarge,
    DatasetNotGrouped, DatasetPlanInvalid, DatasetPlanExpired, DatasetPlanChanged,
    DatasetFileChanged, DatasetAlreadyWritten, DatasetBusy, DatasetInProgress,
    DatasetRowsBusy, DatasetWriteFailed, DatasetProjectBusy, DatasetInterrupted,
    DatasetJobFailed, WriteForbidden, WritesSwitchedOff, UndoNeedsCompanyReach, BatchTooLarge,
)
from .uploads import StorageUnreachable
from .writes import WriteResult
from .modelling import DownloadHashMismatch

__version__ = "0.3.11"

__all__ = [
    "Client", "PROTOCOL_VERSION", "ProtocolVersionMismatch",
    "GeodbError", "AuthError", "PermissionDenied", "NotFoundError", "APIError",
    "InvalidRequest", "ProjectRequired", "CompanyRequired", "SetChoiceRequired",
    "Conflict", "Throttled", "ExportError", "ExportConcurrency", "ExportInterrupted", "WriteRefused", "RowsRefused", "WriteThrottled", "WriteResult",
    "StorageUnreachable",
    "DatasetRefused", "DatasetFileUnreadable", "DatasetColumnForbidden", "DatasetTooLarge",
    "DatasetNotGrouped", "DatasetPlanInvalid", "DatasetPlanExpired", "DatasetPlanChanged",
    "DatasetFileChanged", "DatasetAlreadyWritten", "DatasetBusy", "DatasetInProgress",
    "DatasetRowsBusy", "DatasetWriteFailed", "DatasetProjectBusy", "DatasetInterrupted",
    "DatasetJobFailed", "WriteForbidden", "WritesSwitchedOff", "UndoNeedsCompanyReach",
    "BatchTooLarge", "DownloadHashMismatch",
    "__version__",
]
