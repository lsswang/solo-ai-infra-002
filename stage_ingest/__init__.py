"""Incremental, resumable stage-subtitle XML consumer.

Modules:

* :mod:`stage_ingest.framing` -- persistent byte-budget streaming XML scanner.
* :mod:`stage_ingest.ledger` -- per-show semantic ledger (dedupe, conflicts,
  revocations, audit receipts).
* :mod:`stage_ingest.engine` -- glue: feed bytes with per-show byte origins,
  track incomplete-record offsets, checkpoint/resume.
* :mod:`stage_ingest.cli` -- the ``stage-ingest`` command.
"""

from .engine import Engine, FeedOutcome, ResumePoint, ShowState, canonical_texts
from .ledger import Ledger, Receipt
from .framing import FramedStream, FrameError, Record, TextPiece

__all__ = [
    "Engine",
    "FeedOutcome",
    "ResumePoint",
    "ShowState",
    "canonical_texts",
    "Ledger",
    "Receipt",
    "FramedStream",
    "FrameError",
    "Record",
    "TextPiece",
]
