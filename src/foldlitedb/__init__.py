"""Foldlite DB: immutable document logs and rebuildable native Wasm views."""

from .types import (
    ChangePage,
    CursorExpired,
    DatabaseError,
    Document,
    DocumentConflict,
    FilteredChangePage,
    GenerationMismatch,
    IngestResult,
    Row,
    Snapshot,
    SourceOrderError,
)
from .database import Database, OrderedFold, RustReducer, View, portable_assets

PortableDatabase = Database
PortableView = View

__version__ = "0.7.0"

__all__ = [
    "ChangePage", "CursorExpired", "Database", "DatabaseError", "Document",
    "DocumentConflict", "FilteredChangePage", "GenerationMismatch", "IngestResult", "OrderedFold",
    "PortableDatabase", "PortableView", "Row", "RustReducer",
    "Snapshot", "SourceOrderError", "View", "portable_assets",
]
